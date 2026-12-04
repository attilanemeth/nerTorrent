import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DEFAULT_SPEED_RANGE, niceRateMax, SpeedHistory, SpeedView } from '../detail-speed.js';
import { installSheetDom } from './fixtures/sheet-dom.js';

const KIB = 1024, MIB = 1024 * KIB;
const point = (download, upload = 0) => ({ download, upload });

test('nice speed maximum scales from an idle axis through KiB/s and MiB/s', () => {
  assert.equal(niceRateMax(0), KIB);
  assert.equal(niceRateMax(174 * KIB), 200 * KIB);
  assert.equal(niceRateMax(1001 * KIB), MIB);
  assert.equal(niceRateMax(2.22 * MIB), 2.5 * MIB);
  assert.equal(niceRateMax(5.3 * MIB), 6 * MIB);
  assert.equal(niceRateMax(8.7 * MIB), 10 * MIB);
  assert.equal(niceRateMax(8 * 1024 * MIB), 8 * 1024 * MIB);
});

test('short history is right-aligned on the selected time axis and both lines share the scale', () => {
  const history = new SpeedHistory();
  history.receive({ sampled_through: 20, one_second: [point(MIB, 2 * MIB), point(MIB, 0)] }, 0);
  const chart = history.chart(60);
  assert.equal(chart.max, 2 * MIB);
  assert.equal(chart.downPath, 'M966.7,50.0L983.3,50.0L1000.0,50.0');
  assert.equal(chart.upPath, 'M966.7,0.0L983.3,0.0L1000.0,100.0');
  assert.equal(chart.areaPath, 'M966.7,100V50.0L983.3,50.0L1000.0,50.0V100Z');
  assert.deepEqual(chart.upload, { current: 0, average: MIB, peak: 2 * MIB });
});

test('1 and 5 minutes select one-second samples and 30 minutes weights buckets and recent seconds', () => {
  const history = new SpeedHistory();
  const seconds = Array.from({ length: 300 }, (_, i) => point(i >= 240 ? 2 * KIB : KIB));
  history.receive({ sampled_through: 403, one_second: seconds, ten_seconds: [point(15 * KIB)] }, 0);
  assert.equal(history.chart(60).download.average, 2 * KIB);
  assert.equal(history.chart(DEFAULT_SPEED_RANGE).download.average, 1.2 * KIB);
  const long = history.chart(1800);
  assert.equal(long.download.average, (150 + 6) * KIB / 13);
  assert.equal(long.download.peak, 15 * KIB);
  assert.ok(long.downPath.startsWith('M992.8,0.0'));
});

test('a live transfer appears immediately after empty history in all ranges', () => {
  const history = new SpeedHistory();
  const row = { download_rate: 3 * KIB, upload_rate: KIB };
  const empty = { sampled_through: 0, one_second: [], ten_seconds: [] };
  history.receive(empty, 0);
  history.sample({ download_rate: 0, upload_rate: 0 }, 500);
  assert.equal(history.chart(60), null);
  history.sample(row, 1000);
  history.receive(empty, 1500);
  for (const range of [60, 300, 1800]) {
    const chart = history.chart(range, row);
    assert.deepEqual(chart.download, { current: 3 * KIB, average: 3 * KIB, peak: 3 * KIB });
    assert.ok(chart.downPath.endsWith('L1000.0,0.0'));
  }
});

test('live snapshots advance the graph once a second and fetched samples replace them', () => {
  const history = new SpeedHistory();
  const row = { download_rate: 3 * KIB, upload_rate: KIB };
  history.receive({ sampled_through: 10, one_second: [point(KIB)] }, 1000);
  history.sample(row, 1999);
  assert.equal(history.chart(60, row).download.average, KIB);
  history.sample(row, 2000);
  history.sample(row, 2500);
  assert.equal(history.chart(60, row).download.average, 2 * KIB);
  history.receive({ sampled_through: 11, one_second: [point(KIB), point(2 * KIB)] }, 2600);
  assert.equal(history.chart(60, row).download.average, 1.5 * KIB);
  history.receive({ sampled_through: 1, one_second: [point(6 * KIB)] }, 3000);
  assert.equal(history.chart(60).download.average, 6 * KIB);
});

test('speed range controls update the axis and chart accessibility summary', () => {
  installSheetDom();
  document.createElementNS = (_, tag) => document.createElement(tag);
  const changes = [];
  const view = new SpeedView((range) => changes.push(range));
  view.update(null, DEFAULT_SPEED_RANGE, 'No speed history yet');
  assert.equal(view.message.textContent, 'No speed history yet');
  assert.deepEqual(view.buttons.map((b) => b['aria-pressed']), ['false', 'true', 'false']);
  view.buttons[2].click();
  assert.deepEqual(changes, [1800]);
  const history = new SpeedHistory();
  history.receive({ sampled_through: 10, one_second: [point(KIB)], ten_seconds: [point(KIB)] }, 0);
  view.update(history.chart(1800), 1800);
  assert.deepEqual(view.download.el.querySelector('.speed-summary').children.map((el) => el.textContent),
    ['avg 1.00 KiB/s', 'peak 1.00 KiB/s']);
  assert.equal(view.svg.children[1].class, 'speed-rule speed-baseline');
  assert.equal(view.svg.children.at(-1), view.paths[2]);
  assert.deepEqual(view.buttons.map((b) => b['aria-pressed']), ['false', 'false', 'true']);
  assert.equal(view.xLabels.children[0].textContent, '-30m');
  assert.equal(view.xLabels.children.at(-1).textContent, 'now');
  assert.deepEqual(view.yLabels.map((label) => label.textContent), ['1.00 KiB/s', '0.50 KiB/s', '0 KiB/s']);
  assert.equal(view.svg.role, 'img');
  assert.match(view.svg['aria-label'], /Download .* current, .* average, .* peak\. Upload .* current, .* average, .* peak\./);
});
