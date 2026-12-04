import { fmtRate, h, setText } from './util.js';

const RANGES = [[60, 15], [300, 60], [1800, 360]]; // window and axis tick spacing, in seconds
export const DEFAULT_SPEED_RANGE = 300;
const LONG_RANGE = 1800;
const KIB = 1024;
const RATE_STEPS = [1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10];
const PLOT_WIDTH = 1000, PLOT_HEIGHT = 100;

export function isSpeedRange(seconds) {
  return RANGES.some(([range]) => range === seconds);
}

function rate(value) {
  return Number.isFinite(value) && value >= 0 ? value : 0;
}

function points(samples, end, duration) {
  return samples.map((sample, i) => ({
    second: end - (samples.length - i - 1) * duration, duration,
    download: rate(sample?.download), upload: rate(sample?.upload),
  }));
}

/** Align the engine's elapsed seconds to the browser's monotonic clock. */
export class SpeedHistory {
  short = [];
  long = [];
  live = [];
  gaps = [];

  advance(now) {
    this.second = Math.floor(now / 1000);
    const oldest = this.second - LONG_RANGE;
    while (this.live[0]?.second <= oldest) this.live.shift();
    // A ten-second bucket overlapping the window can still touch an older gap.
    while (this.gaps[0]?.end <= oldest - 10) this.gaps.shift();
  }

  receive(history, now) {
    this.advance(now);
    const second = history?.sampled_through;
    const through = Number.isSafeInteger(second) && second > 0 ? second : 0;
    if (through && through !== this.through) {
      this.historyEnd = this.second;
      this.live = [];
    }
    this.through = through;
    const end = through ? this.historyEnd : this.second;
    const short = Array.isArray(history?.one_second) ? history.one_second.slice(-300) : [];
    const long = Array.isArray(history?.ten_seconds) ? history.ten_seconds.slice(-180) : [];
    this.short = points(short, end, 1);
    const bucketEnd = end - through % 10;
    // Include the seconds after the last completed bucket without counting them twice.
    this.long = [...points(long, bucketEnd, 10), ...this.short.filter((p) => p.second > bucketEnd)];
  }

  sample(row, now) {
    this.advance(now);
    if (!row) return;
    const { second } = this;
    const download = rate(row.download_rate), upload = rate(row.upload_rate);
    if (!this.short.length && !this.long.length && !this.live.length && !download && !upload) return;
    const last = this.live.at(-1)?.second ?? (this.through ? this.historyEnd : -Infinity);
    if (second > last) this.live.push({ second, duration: 1, download, upload });
  }

  addGap(from, until) {
    const start = Math.floor(from / 1000);
    const end = Math.floor(until / 1000);
    if (end > start) this.gaps.push({ start, end });
  }

  chart(range, row) {
    const history = range === LONG_RANGE ? this.long : this.short;
    const start = this.second - range;
    let gap = 0;
    const series = [...history, ...this.live].filter((p) => {
      if (p.second <= start) return false;
      const from = p.second - p.duration;
      while (this.gaps[gap]?.end <= from) gap++;
      // An aggregate that overlaps the outage would also skew the visible average.
      return !(this.gaps[gap]?.start < p.second);
    });
    const last = series.at(-1);
    if (!last) return null;
    const download = rateStats(series, start, 'download', row === null ? null : row?.download_rate ?? last.download);
    const upload = rateStats(series, start, 'upload', row === null ? null : row?.upload_rate ?? last.upload);
    const max = niceRateMax(Math.max(download.peak, upload.peak));
    return { download, upload, max, ...chartPaths(series, start, range, max) };
  }
}

function rateStats(series, start, key, value) {
  const current = value === null ? null : rate(value);
  let seconds = 0, sum = 0, peak = current ?? 0;
  for (const point of series) {
    const duration = Math.min(point.duration, point.second - start);
    seconds += duration;
    sum += point[key] * duration;
    peak = Math.max(peak, point[key]);
  }
  return { current, average: sum / seconds, peak };
}

/** Round the axis up to a readable step in its binary rate unit, with a nonzero floor. */
export function niceRateMax(peak) {
  const speed = rate(peak);
  let unit = KIB;
  while (speed >= unit * 1024) unit *= 1024;
  const value = Math.max(1, speed / unit);
  const magnitude = 10 ** Math.floor(Math.log10(value));
  const step = RATE_STEPS.find((factor) => value <= factor * magnitude);
  return Math.min(step * magnitude, 1024) * unit;
}

function chartPaths(series, start, range, max) {
  const x = (second) => ((second - start) * PLOT_WIDTH / range).toFixed(1);
  const y = (speed) => (PLOT_HEIGHT * (1 - speed / max)).toFixed(1);
  let downPath = '', upPath = '', areaPath = '', end = null;
  const closeArea = () => `V${PLOT_HEIGHT}Z`;
  for (const sample of series) {
    const from = Math.max(start, sample.second - sample.duration);
    const down = y(sample.download), up = y(sample.upload);
    if (from !== end) {
      // Start a new segment after a gap, e.g. when the browser suspended polling.
      if (end != null) areaPath += closeArea();
      const left = x(from);
      downPath += `M${left},${down}`;
      upPath += `M${left},${up}`;
      areaPath += `M${left},${PLOT_HEIGHT}V${down}`;
    }
    const right = x(sample.second);
    downPath += `L${right},${down}`;
    upPath += `L${right},${up}`;
    areaPath += `L${right},${down}`;
    end = sample.second;
  }
  return { downPath, upPath, areaPath: areaPath + closeArea() };
}

export function speedTimeLabels(range) {
  const step = RANGES.find(([seconds]) => seconds === range)[1];
  const labels = [];
  for (let seconds = range; seconds > 0; seconds -= step) {
    labels.push(seconds % 60 === 0 ? `-${seconds / 60}m` : `-${seconds}s`);
  }
  return [...labels, 'now'];
}

function svg(tag, attrs) {
  const el = document.createElementNS('http://www.w3.org/2000/svg', tag);
  for (const [key, value] of Object.entries(attrs)) el.setAttribute(key, value);
  return el;
}

const displayRate = (n) => fmtRate(Math.round(n)) ?? '0 KiB/s';

function stat(label, direction) {
  const current = h('div', { class: 'speed-current' });
  const avg = h('span'), peak = h('span');
  return {
    el: h('div', {},
      h('div', { class: 'speed-label' }, h('i', { class: `speed-swatch speed-${direction}`, 'aria-hidden': 'true' }), label),
      current, h('div', { class: 'speed-summary' }, avg, peak)),
    update({ current: value, average, peak: high }) {
      const now = value === null ? '—' : displayRate(value);
      const avgRate = displayRate(average), peakRate = displayRate(high);
      setText(current, now);
      setText(avg, `avg ${avgRate}`);
      setText(peak, `peak ${peakRate}`);
      return `${label} ${value === null ? 'current rate unavailable' : `${now} current`}, ${avgRate} average, ${peakRate} peak.`;
    },
  };
}

export class SpeedView {
  constructor(onRange) {
    this.buttons = RANGES.map(([range]) =>
      h('button', { type: 'button', onclick: () => onRange(range) }, `${range / 60} min`));
    const controls = h('div', { class: 'speed-ranges', role: 'group', 'aria-label': 'Speed history range' }, this.buttons);
    this.message = h('div', { class: 'quiet', role: 'status' });
    this.svg = svg('svg', {
      class: 'speed-plot', role: 'img', viewBox: `0 0 ${PLOT_WIDTH} ${PLOT_HEIGHT}`, preserveAspectRatio: 'none',
    });
    this.paths = ['area', 'download', 'upload'].map((name) => svg('path', { class: `speed-${name}` }));
    this.svg.append(
      svg('path', { class: 'speed-rule', d: `M0,0H${PLOT_WIDTH} M0,50H${PLOT_WIDTH}` }),
      svg('path', { class: 'speed-rule speed-baseline', d: `M0,${PLOT_HEIGHT}H${PLOT_WIDTH}` }),
      ...this.paths);
    this.yLabels = [h('span'), h('span'), h('span')];
    this.xLabels = h('div', { class: 'speed-x', 'aria-hidden': 'true' });
    const plot = h('div', { class: 'speed-chart' }, this.svg,
      h('div', { class: 'speed-y', 'aria-hidden': 'true' }, this.yLabels), this.xLabels);
    this.download = stat('Download', 'download');
    this.upload = stat('Upload', 'upload');
    this.body = h('div', { class: 'speed-body', hidden: true }, plot,
      h('div', { class: 'speed-stats' }, this.download.el, this.upload.el));
    this.el = h('div', { class: 'view' }, controls, this.message, this.body);
  }

  update(chart, range, message) {
    if (this.range !== range) {
      this.range = range;
      this.buttons.forEach((button, i) => button.setAttribute('aria-pressed', String(RANGES[i][0] === range)));
      this.xLabels.replaceChildren(...speedTimeLabels(range).map((text) => h('span', {}, text)));
    }
    this.body.hidden = !chart;
    this.message.hidden = !!chart;
    if (!chart) { setText(this.message, message); return; }
    const { max, areaPath, downPath, upPath } = chart;
    [areaPath, downPath, upPath].forEach((path, i) => this.paths[i].setAttribute('d', path));
    [max, max / 2, 0].forEach((value, i) => setText(this.yLabels[i], fmtRate(value, max)));
    const download = this.download.update(chart.download);
    const upload = this.upload.update(chart.upload);
    const minutes = range / 60;
    this.svg.setAttribute('aria-label', `Transfer rates over ${minutes} ${minutes === 1 ? 'minute' : 'minutes'}. ${download} ${upload}`);
  }
}
