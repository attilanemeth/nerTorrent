import { fmtInt, h, setText } from './util.js';

const MISSING = 0, HAVE = 1, DOWNLOADING = 2, SKIPPED = 3;
const MAX_PIECES = 2_097_152;

/** Decode the base64 envelope, keeping four two-bit states per byte. */
export function unpackPieceMap(map) {
  const { piece_count: count, packed } = map ?? {};
  if (!Number.isInteger(count) || count < 0 || count > MAX_PIECES || typeof packed !== 'string') return null;
  const length = Math.ceil(count / 4);
  if (packed.length !== 4 * Math.ceil(length / 3)) return null;
  try {
    const bytes = atob(packed);
    if (bytes.length !== length || (count % 4 && bytes.charCodeAt(length - 1) >> (2 * (count % 4)))) return null;
    return { count, bytes };
  } catch {
    return null;
  }
}

/** Evenly partition metainfo order into at most one bin per CSS pixel. */
export function binPieces({ count, bytes }, width) {
  const bins = [];
  let verified = 0, downloading = 0;
  const size = Math.min(count, Math.floor(width));
  for (let bin = 0, start = 0; bin < size; bin++) {
    const end = Math.floor((bin + 1) * count / size);
    let have = 0, down = 0, skipped = 0;
    for (let i = start; i < end; i++) {
      const state = (bytes.charCodeAt(i >> 2) >> (2 * (i & 3))) & 3;
      have += Number(state === HAVE);
      down += Number(state === DOWNLOADING);
      skipped += Number(state === SKIPPED);
    }
    // Downloading takes precedence. Mixed bins tint the track by their verified
    // fraction, so only a wholly verified bin uses the full accent.
    const fraction = have / (end - start);
    const state = down ? DOWNLOADING : fraction === 1 ? HAVE : skipped === end - start ? SKIPPED : MISSING;
    bins.push({ start, end, have, down, state, fraction });
    verified += have;
    downloading += down;
    start = end;
  }
  return { bins, verified, downloading };
}

const LEGEND = ['Missing', 'Have', 'Downloading', 'Skipped'];
const COLORS = ['--track', '--accent', '--checking', '--paused'];
let mapId = 0;

export class PieceMapView {
  constructor() {
    const tooltipId = `piece-tooltip-${++mapId}`;
    this.summary = h('span');
    this.legend = h('div', { class: 'piece-legend', hidden: true }, [HAVE, DOWNLOADING, MISSING, SKIPPED].map((state) =>
      h('span', {}, h('i', { class: `piece-swatch piece-state-${state}`, 'aria-hidden': 'true' }), LEGEND[state])));
    this.tooltip = h('div', { id: tooltipId, class: 'piece-tooltip', role: 'tooltip', hidden: true });
    this.canvas = h('canvas', {
      class: 'piece-map', role: 'img', tabindex: 0, hidden: true,
      'aria-label': 'Piece map. Use the arrow keys to inspect piece ranges.',
      'aria-describedby': tooltipId,
      onpointermove: (e) => {
        const { left, width } = this.canvas.getBoundingClientRect();
        this.hover = (e.clientX - left) / width;
        this.describeBin();
      },
      onpointerleave: () => { this.hover = null; this.describeBin(); },
      onfocus: () => { this.focusBin = 0; this.describeBin(); },
      onblur: () => { this.focusBin = null; this.describeBin(); },
      onkeydown: (e) => this.key(e),
    });
    this.el = h('section', { class: 'pieces', hidden: true },
      h('div', { class: 'pieces-head' }, h('strong', {}, 'Pieces'), this.summary, this.legend),
      h('div', { class: 'piece-track' }, this.canvas, this.tooltip));
    this.bins = [];
    this.resize = new ResizeObserver(() => this.draw());
    this.resize.observe(this.canvas);
    this.redraw = () => this.draw();
    this.theme = new MutationObserver(this.redraw);
    this.theme.observe(document.documentElement, { attributeFilter: ['data-theme'] });
    this.scheme = matchMedia('(prefers-color-scheme: dark)');
    this.scheme.addEventListener('change', this.redraw);
  }

  destroy() {
    this.resize.disconnect();
    this.theme.disconnect();
    this.scheme.removeEventListener('change', this.redraw);
  }

  update(map, hasMetadata) {
    this.el.hidden = !hasMetadata;
    if (!hasMetadata || map === this.source) {
      if (hasMetadata && map === undefined) setText(this.summary, 'Loading piece map…');
      return;
    }
    if (map && map.packed === this.source?.packed && map.piece_count === this.source.piece_count) return;
    this.source = map;
    this.map = unpackPieceMap(map);
    this.width = null;
    this.bins = [];
    this.draw();
  }

  draw() {
    if (this.el.hidden) return;
    const available = !!this.map?.count;
    this.canvas.hidden = this.legend.hidden = !available;
    if (!available) {
      setText(this.summary, this.source === undefined ? 'Loading piece map…' : 'Piece map unavailable');
      this.describeBin();
      return;
    }

    const { width, height } = this.canvas.getBoundingClientRect();
    if (width < 1 || height === 0) return;
    const pixels = Math.floor(width);
    if (this.width !== pixels) {
      this.width = pixels;
      const { bins, verified, downloading } = binPieces(this.map, pixels);
      this.bins = bins;
      setText(this.summary, `${fmtInt(verified)} of ${fmtInt(this.map.count)} verified · ${fmtInt(downloading)} downloading`);
    }
    const ctx = this.canvas.getContext('2d');
    if (ctx) {
      const css = getComputedStyle(this.canvas);
      const colors = COLORS.map((token) => css.getPropertyValue(token).trim());
      const scale = window.devicePixelRatio || 1;
      this.canvas.width = Math.round(width * scale);
      this.canvas.height = Math.round(height * scale);
      for (const [i, bin] of this.bins.entries()) {
        if (bin.state === MISSING && !bin.fraction) continue; // CSS paints the track.
        ctx.fillStyle = colors[bin.state === MISSING ? HAVE : bin.state];
        ctx.globalAlpha = bin.state === MISSING ? bin.fraction : 1;
        const start = Math.round(i * this.canvas.width / this.bins.length);
        const end = Math.round((i + 1) * this.canvas.width / this.bins.length);
        ctx.fillRect(start, 0, end - start, this.canvas.height);
      }
    }
    this.describeBin();
  }

  key(e) {
    const last = this.bins.length - 1;
    const index = this.focusBin ?? 0;
    switch (e.key) {
      case 'ArrowLeft': this.focusBin = Math.max(0, index - 1); break;
      case 'ArrowRight': this.focusBin = Math.min(last, index + 1); break;
      case 'Home': this.focusBin = 0; break;
      case 'End': this.focusBin = last; break;
      case 'Escape': this.focusBin = null; break;
      default: return;
    }
    e.preventDefault();
    e.stopPropagation();
    this.hover = null;
    this.describeBin();
  }

  describeBin() {
    const n = this.bins.length;
    const index = this.hover == null ? this.focusBin : Math.floor(this.hover * n);
    const bin = index == null || this.canvas.hidden ? null : this.bins[Math.max(0, Math.min(n - 1, index))];
    this.tooltip.hidden = !bin;
    setText(this.tooltip, bin
      ? `Pieces ${fmtInt(bin.start + 1)}–${fmtInt(bin.end)}: ${fmtInt(bin.have)} have, ${fmtInt(bin.down)} downloading`
      : '');
  }
}
