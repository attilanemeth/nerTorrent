// Bottom detail pane for the selected torrent.

import { ctx, errText, invoke } from './api.js';
import { PieceMapView } from './detail-pieces.js';
import { DEFAULT_SPEED_RANGE, isSpeedRange, SpeedHistory, SpeedView } from './detail-speed.js';
import { openMenu } from './menu.js';
import { editTrackersSheet } from './sheets.js';
import { STATES, completionMoveText, fmtBytes, fmtDate, fmtEta, fmtGoals, fmtInt, fmtRate, h, setText, toast } from './util.js';

const TABS = [['general', 'General'], ['speed', 'Speed'], ['files', 'Files'], ['trackers', 'Trackers'], ['peers', 'Peers']];
// Trackers also shows web seeds and Peers shows a summary from the torrent stats.
const DETAIL_REQUEST = {
  general: { general: true, parts: {} },
  speed: { general: false, parts: { rateHistory: true } },
  files: { general: false, parts: { files: true } },
  trackers: { general: true, parts: { trackers: true } },
  peers: { general: true, parts: { peers: true } },
};
const MAX_ROWS = 2000;
const PIECE_POLL_MS = 2000, HISTORY_POLL_MS = 10_000;

const mod = (e) => (ctx.isMac ? e.metaKey : e.ctrlKey);
const na = (el, text) => { setText(el, text ?? '—'); el.classList.toggle('na', text == null); };
const yn = (v) => (v ? 'Yes' : 'No');

/** A keyed key/value grid whose cells are updated in place. */
class KV {
  constructor(parent) {
    this.el = h('dl', { class: 'kvgrid' });
    parent.append(this.el);
    this.keys = '';
    this.cells = new Map();
  }

  /** rows: [key, label, value, {wide, mono, err}] */
  set(rows) {
    const keys = rows.map((r) => r[0]).join('|');
    if (keys !== this.keys) {
      this.keys = keys;
      this.cells.clear();
      this.el.replaceChildren();
      for (const [key, label, , opt = {}] of rows) {
        const dd = h('dd', { class: `${opt.mono ? 'mono' : ''}${opt.err ? ' err' : ''}` });
        this.cells.set(key, dd);
        this.el.append(h('div', { class: `kv${opt.wide ? ' wide' : ''}` }, h('dt', {}, label), dd));
      }
    }
    for (const [key, , value] of rows) setText(this.cells.get(key), value == null ? '—' : String(value));
  }
}

/** A 4px progress bar and a percentage, as in the main table. ppm is in millionths or null. */
function progressCell() {
  const fill = h('i');
  const pct = h('span', { class: 'pct' });
  const el = h('div', { class: 'dc progress' }, h('div', { class: 'bar' }, fill), pct);
  return {
    el,
    set(ppm) {
      const known = ppm != null;
      const w = known ? `${(ppm / 10000).toFixed(1)}%` : '0%';
      if (fill._w !== w) { fill._w = w; fill.style.width = w; }
      setText(pct, known ? `${ppm >= 1000000 ? 100 : Math.floor(ppm / 10000)}%` : '—');
      pct.classList.toggle('muted', !known);
    },
  };
}

let gridSeq = 0;

/**
 * A dense grid with keyed rows: fixed column widths, in-place updates, multi-selection that
 * survives refreshes. `build(key)` returns { el, update(data) } with one `.dc` per column.
 */
class Grid {
  constructor({ label, template, minWidth, cols, build, onSort, onMenu, selectable = true }) {
    this.build = build;
    this.onSort = onSort;
    this.onMenu = onMenu;
    this.template = template;
    this.uid = `g${++gridSeq}`;
    this.rows = new Map(); // key -> { el, update }
    this.domIds = new Map(); // key -> unique DOM id suffix (never reused within this grid)
    this.selected = new Set();
    this.anchor = null;
    this.focused = null;
    this.order = [];
    this.head = h('div', { class: 'drow dhead', role: 'row' },
      cols.map((c) => (c.sort
        ? h('button', { class: `th${c.r ? ' r' : ''}`, type: 'button', role: 'columnheader', 'data-key': c.key, title: c.title, onclick: () => onSort(c.key) },
          c.r ? h('span', { class: 'chev', 'aria-hidden': 'true' }) : null, h('span', {}, c.label), c.r ? null : h('span', { class: 'chev', 'aria-hidden': 'true' }))
        : h('div', { class: `th${c.r ? ' r' : ''}`, role: 'columnheader', title: c.title }, h('span', {}, c.label)))));
    this.head.style.gridTemplateColumns = template;
    this.body = h('div', { class: 'dbody', role: 'rowgroup' });
    this.el = h('div', { class: 'dgrid', role: 'grid', 'aria-label': label, 'aria-multiselectable': selectable ? 'true' : null, tabindex: selectable ? 0 : null },
      this.head, this.body);
    this.el.style.minWidth = `${minWidth}px`;
    if (selectable) {
      this.body.addEventListener('mousedown', (e) => this.mouse(e));
      this.el.addEventListener('keydown', (e) => this.key(e));
      this.el.addEventListener('contextmenu', (e) => {
        e.preventDefault();
        const row = e.target.closest('.drow');
        if (!row || !row.dataset.key || row === this.head) return;
        if (!this.selected.has(row.dataset.key)) this.only(row.dataset.key);
        this.paint();
        this.onMenu?.([...this.selected], e.clientX, e.clientY);
      });
    }
  }

  /** Marks the sorted column. */
  markSort(key, dir) {
    for (const b of this.head.children) {
      const on = b.dataset.key === key;
      if (on) b.setAttribute('aria-sort', dir > 0 ? 'ascending' : 'descending'); else b.removeAttribute('aria-sort');
      const chev = b.querySelector('.chev');
      if (chev) chev.innerHTML = `<svg class="i sm" viewBox="0 0 24 24" aria-hidden="true"><path d="${dir > 0 ? 'm18 15-6-6-6 6' : 'm6 9 6 6 6-6'}"/></svg>`;
    }
  }

  /** items: [{ key, data }] in display order. */
  sync(items) {
    const seen = new Set(items.map((i) => i.key));
    for (const [k, r] of this.rows) if (!seen.has(k)) { r.el.remove(); this.rows.delete(k); }
    let ref = this.body.firstChild;
    for (const { key, data } of items) {
      let r = this.rows.get(key);
      if (!r) {
        r = this.build(key);
        r.el.classList.add('drow');
        r.el.setAttribute('role', 'row');
        r.el.dataset.key = key;
        if (!this.domIds.has(key)) this.domIds.set(key, this.domIds.size);
        r.el.id = `${this.uid}-r${this.domIds.get(key)}`;
        r.el.style.gridTemplateColumns = this.template;
        this.rows.set(key, r);
      }
      r.update(data);
      if (r.el === ref) ref = ref.nextSibling; else this.body.insertBefore(r.el, ref);
    }
    this.order = items.map((i) => i.key);
    for (const k of [...this.selected]) if (!seen.has(k)) this.selected.delete(k);
    if (this.focused != null && !seen.has(this.focused)) this.focused = this.order.find((k) => this.selected.has(k)) ?? this.order[0] ?? null;
    if (this.anchor != null && !seen.has(this.anchor)) this.anchor = this.focused;
    this.paint();
  }

  paint() {
    for (const [k, r] of this.rows) {
      r.el.setAttribute('aria-selected', String(this.selected.has(k)));
      r.el.classList.toggle('focused', k === this.focused);
    }
    if (this.focused != null && this.rows.has(this.focused)) this.el.setAttribute('aria-activedescendant', this.rows.get(this.focused).el.id);
    else this.el.removeAttribute('aria-activedescendant');
  }

  only(k) { this.selected.clear(); this.selected.add(k); this.anchor = k; this.focused = k; }

  range(to) {
    const a = this.order.indexOf(this.anchor), b = this.order.indexOf(to);
    if (a < 0 || b < 0) { this.only(to); return; }
    this.selected.clear();
    for (let i = Math.min(a, b); i <= Math.max(a, b); i++) this.selected.add(this.order[i]);
    this.focused = to;
  }

  mouse(e) {
    if (e.button !== 0) return;
    const el = e.target.closest('.drow');
    const k = el?.dataset.key;
    if (k == null || e.target.closest('select')) return;
    if (mod(e)) { if (this.selected.has(k)) this.selected.delete(k); else this.selected.add(k); this.anchor = k; this.focused = k; }
    else if (e.shiftKey) this.range(k);
    else this.only(k);
    this.paint();
  }

  key(e) {
    if (e.target.closest('select, button')) return;
    const go = (k) => { if (k == null) return; if (e.shiftKey) this.range(k); else this.only(k); this.paint(); this.rows.get(k)?.el.scrollIntoView({ block: 'nearest' }); };
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
      e.preventDefault();
      const i = this.order.indexOf(this.focused);
      go(this.order[Math.max(0, Math.min(this.order.length - 1, i < 0 ? 0 : i + (e.key === 'ArrowDown' ? 1 : -1)))]);
    } else if (e.key === 'Home' || e.key === 'End') {
      e.preventDefault();
      go(e.key === 'Home' ? this.order[0] : this.order[this.order.length - 1]);
    } else if (mod(e) && e.key.toLowerCase() === 'a') {
      e.preventDefault();
      this.order.forEach((k) => this.selected.add(k));
      this.anchor = this.order[0] ?? null; this.focused ??= this.anchor;
      this.paint();
    } else if (e.key === 'ContextMenu' || (e.key === 'F10' && e.shiftKey)) {
      e.preventDefault();
      if (this.focused == null) return;
      if (!this.selected.has(this.focused)) { this.only(this.focused); this.paint(); }
      const r = this.rows.get(this.focused)?.el.getBoundingClientRect();
      this.onMenu?.([...this.selected], r ? r.left + 24 : 24, r ? r.bottom : 60);
    }
  }
}

const compareBy = (get, dir) => (a, b) => {
  const va = get(a), vb = get(b);
  if (va == null && vb == null) return a.addr.localeCompare(b.addr, undefined, { numeric: true });
  if (va == null) return 1; // unknowns last, whatever the direction
  if (vb == null) return -1;
  const d = typeof va === 'string' ? va.localeCompare(vb, undefined, { numeric: true, sensitivity: 'base' }) : va - vb;
  return d !== 0 ? d * dir : a.addr.localeCompare(b.addr, undefined, { numeric: true });
};

// ---- Views: one per tab, created when the tab or the torrent changes ----

/** A torrent's own cap in bytes per second; null (no cap) reads "No limit". */
const fmtLimit = (bytes) => (bytes == null ? 'No limit' : bytes === 0 ? 'Stopped' : `${fmtBytes(bytes)}/s`);

const goalsText = (g) => {
  const goals = fmtGoals(g);
  if (!goals) return 'None';
  const source = {
    custom: 'custom',
    ratio_inherited: 'default ratio',
    time_inherited: 'default time',
  }[g.source] ?? 'default';
  return `${goals} (${source})`;
};

class GeneralView {
  constructor() {
    this.pieces = new PieceMapView();
    this.el = h('div', { class: 'view' }, this.pieces.el);
    this.kv = new KV(this.el);
  }

  destroy() { this.pieces.destroy(); }

  update({ detail: d, api, pieces }, r) {
    this.pieces.update(pieces, d.has_metadata);
    const s = d.stats;
    const rows = [
      ['name', 'Name', d.name, { wide: true }],
      ['status', 'Status', r?.awaiting_file_selection ? 'Choose files…' : r ? (STATES[r.state]?.label ?? r.state) : null],
      ['format', 'Format', d.format ?? null],
    ];
    if (d.info_hash_v1) rows.push(['h1', 'Info hash (v1)', d.info_hash_v1, { wide: true, mono: true }]);
    if (d.info_hash_v2) rows.push(['h2', 'Info hash (v2)', d.info_hash_v2, { wide: true, mono: true }]);
    rows.push(
      ['size', 'Size', d.content_size != null ? `${fmtBytes(d.content_size)} (${fmtInt(d.content_size)} bytes)` : null],
      ['pieces', 'Pieces', d.piece_count != null ? `${fmtInt(d.piece_count)} × ${fmtBytes(d.piece_length)}` : null],
      ['have', 'Pieces verified', s ? `${fmtInt(s.pieces_have)} of ${fmtInt(s.pieces_total)}` : null],
      ['verified', 'Verified', s ? fmtBytes(s.verified_bytes) : null],
      ['down', 'Downloaded', s ? fmtBytes(s.downloaded) : null],
      ['up', 'Uploaded', s ? fmtBytes(s.uploaded) : null],
      ['ratio', 'Ratio', s && s.downloaded > 0 ? (s.uploaded / s.downloaded).toFixed(2) : null],
      ['fail', 'Hash failures', s ? fmtInt(s.hash_failures) : null],
      ['waste', 'Wasted', s ? fmtBytes(s.wasted_bytes) : null],
      ['resumed', 'Resumed / rechecked', s ? `${fmtInt(s.pieces_resumed)} / ${fmtInt(s.pieces_rechecked)}` : null],
      ['durable', 'Saved to disk', s ? yn(s.durable) : null],
      ['private', 'Private', d.has_metadata ? yn(d.private) : null],
      ['dlimit', 'Download limit', api ? fmtLimit(api.limits.download) : null],
      ['ulimit', 'Upload limit', api ? fmtLimit(api.limits.upload) : null],
      ['goals', 'Seeding goals', api ? goalsText(api.seeding_goals) : null],
      ['queue', 'Queue position', r?.queue_position != null ? `#${r.queue_position + 1}` : null],
      ['auto', 'Auto-managed', r ? yn(r.auto_managed) : null],
      ['seq', 'Sequential', r ? yn(r.sequential) : null],
      ['path', 'Save path', r?.save_path ?? d.save_path, { wide: true }],
    );
    const completion = completionMoveText(r);
    if (completion) rows.push(['complete-path', 'Completion move', completion, { wide: true }]);
    if (r?.move_error) rows.push(['move-error', 'Move error', r.move_error, { wide: true, err: true }]);
    // Only for torrents that have link entries (BEP 47) and a symlink pass to report.
    const l = api?.symlinks;
    if (l && l.created + l.skipped + l.errors > 0) {
      rows.push(['links', 'Symlinks', `${fmtInt(l.created)} created · ${fmtInt(l.skipped)} skipped · ${fmtInt(l.errors)} errors`]);
    }
    if (d.comment) rows.push(['comment', 'Comment', d.comment, { wide: true }]);
    if (d.created_by) rows.push(['by', 'Created by', d.created_by]);
    if (d.creation_date != null) rows.push(['date', 'Created', fmtDate(d.creation_date)]);
    const err = s?.error ?? r?.error;
    if (err) rows.push(['error', 'Error', err, { wide: true, err: true }]);
    this.kv.set(rows);
  }
}

const PRIORITIES = [['skip', 'Skip'], ['low', 'Low'], ['normal', 'Normal'], ['high', 'High']];

class FilesView {
  constructor(pane) {
    this.pane = pane;
    this.prio = new Map(); // key -> current priority
    this.msg = h('div', { class: 'quiet' });
    this.more = h('div', { class: 'note more', hidden: true });
    this.grid = new Grid({
      label: 'Files',
      template: 'minmax(0, 1fr) 88px 88px 104px',
      minWidth: 480,
      cols: [{ label: 'Name' }, { label: 'Size', r: true }, { label: 'Progress' }, { label: 'Priority' }],
      build: (key) => this.buildRow(key),
      onMenu: (keys, x, y) => this.menu(keys, x, y),
    });
    this.el = h('div', { class: 'view' }, this.msg, this.grid.el, this.more);
  }

  buildRow(key) {
    const name = h('div', { class: 'dc' });
    const size = h('div', { class: 'dc r' });
    const prog = progressCell();
    const select = h('select', { 'aria-label': 'Priority', onchange: () => this.apply(key, select.value) },
      PRIORITIES.map(([v, l]) => h('option', { value: v }, l)));
    const el = h('div', {}, name, size, prog.el, h('div', { class: 'dc' }, select));
    (this.selects ??= new Map()).set(key, select);
    return {
      el,
      update: (f) => {
        if (name._t !== f.path) name.title = f.path;
        setText(name, f.path);
        name.classList.toggle('muted', f.priority === 'skip');
        setText(size, fmtBytes(f.size));
        prog.set(f.progress);
        this.prio.set(key, f.priority);
        select.setAttribute('aria-label', `Priority of ${f.path}`);
        select.disabled = this.awaitingSelection;
        if (document.activeElement !== select && select.value !== f.priority) select.value = f.priority;
      },
    };
  }

  /** The files a change applies to: the selection if the row is in it, else just the row. */
  targets(key) {
    return this.grid.selected.has(key) && this.grid.selected.size > 1 ? [...this.grid.selected] : [key];
  }

  async apply(key, priority, keys = this.targets(key)) {
    try {
      await invoke('set_file_priorities', { id: this.pane.id, files: keys.map((k) => [k, priority]) });
    } catch (e) {
      toast(errText(e), true);
      // Put the selects back to what the engine last reported.
      for (const k of keys) {
        const sel = this.selects?.get(k), p = this.prio.get(k);
        if (sel && p != null) sel.value = p;
      }
    }
    this.pane.poll();
  }

  menu(keys, x, y) {
    if (this.awaitingSelection) return;
    openMenu(['high', 'normal', 'low', 'skip'].map((p) => ({
      label: PRIORITIES.find(([v]) => v === p)[1], on: true, check: keys.every((k) => this.prio.get(k) === p), run: () => this.apply(keys[0], p, keys),
    })), x, y);
  }

  update({ files, filesTotal }, row) {
    this.awaitingSelection = !!row?.awaiting_file_selection;
    const list = files ?? [];
    const hidden = (filesTotal ?? list.length) - Math.min(list.length, MAX_ROWS);
    const none = list.length === 0;
    this.msg.hidden = !none;
    this.grid.el.hidden = none;
    if (none) setText(this.msg, row && row.pieces_total === 0 ? 'Waiting for metadata' : 'No files');
    this.grid.sync(list.slice(0, MAX_ROWS).map((f) => ({ key: String(f.index), data: f })));
    this.more.hidden = hidden <= 0;
    setText(this.more, `… ${hidden} more files`);
  }
}

const TRACKER_STATES = {
  working: ['Working', 'var(--seeding)'],
  updating: ['Updating', 'var(--checking)'],
  error: ['Error', 'var(--error)'],
  not_contacted: ['Not contacted', 'var(--paused)'],
  disabled: ['Disabled', 'var(--paused)'],
};

class TrackersView {
  constructor(pane) {
    this.pane = pane;
    this.reannounce = h('button', { class: 'tbtn', type: 'button', onclick: () => this.again() }, 'Reannounce');
    this.grid = new Grid({
      label: 'Trackers',
      template: 'minmax(0, 1fr) 40px 112px 64px 64px 96px 80px',
      minWidth: 560,
      selectable: false,
      cols: [{ label: 'URL' }, { label: 'Tier', r: true }, { label: 'Status' }, { label: 'Seeds', r: true }, { label: 'Peers', r: true },
        { label: 'Downloaded', r: true }, { label: 'Next', r: true, title: 'Next announce' }],
      build: () => this.buildRow(),
    });
    this.seedsEl = h('div', { class: 'wseeds' });
    this.seedsKey = null;
    this.msg = h('div', { class: 'quiet', hidden: true }, 'No trackers or web seeds');
    const edit = h('button', { class: 'tbtn', type: 'button', onclick: () => {
      editTrackersSheet(this.pane.data.detail, () => this.pane.poll());
    } }, 'Edit trackers…');
    this.top = h('div', { class: 'viewbar tracker-actions' }, this.reannounce, edit);
    this.el = h('div', { class: 'view' }, this.top, this.msg, this.grid.el, this.seedsEl);
  }

  async again() {
    try { await invoke('force_reannounce', { ids: [this.pane.id] }); } catch (e) { toast(errText(e), true); }
    this.pane.poll();
  }

  buildRow() {
    const url = h('div', { class: 'dc' });
    const tier = h('div', { class: 'dc r' });
    const dot = h('span', { class: 'dot' });
    const status = h('span');
    const seeds = h('div', { class: 'dc r' });
    const peers = h('div', { class: 'dc r' });
    const done = h('div', { class: 'dc r' });
    const next = h('div', { class: 'dc r' });
    const err = h('div', { class: 'derr', hidden: true });
    const el = h('div', { class: 'trk' }, url, tier, h('div', { class: 'dc state' }, dot, status), seeds, peers, done, next, err);
    return {
      el,
      update: (t) => {
        if (url._t !== t.url) url.title = t.url;
        setText(url, t.url);
        setText(tier, String(t.tier + 1));
        const [label, color] = TRACKER_STATES[t.status] ?? [t.status, 'var(--paused)'];
        setText(status, label);
        if (dot._c !== color) { dot._c = color; dot.style.background = color; }
        na(seeds, t.seeders == null ? null : fmtInt(t.seeders));
        na(peers, t.leechers == null ? null : fmtInt(t.leechers));
        na(done, t.downloaded == null ? null : fmtInt(t.downloaded));
        na(next, t.next_announce_secs == null ? null : t.next_announce_secs === 0 ? 'now' : fmtEta(t.next_announce_secs));
        err.hidden = !t.last_error;
        setText(err, t.last_error ?? '');
        if (t.last_error) err.title = t.last_error;
      },
    };
  }

  update({ trackers, detail }, row) {
    const list = trackers ?? [];
    const seeds = detail.web_seeds ?? [];
    const none = !list.length && !seeds.length;
    this.msg.hidden = !none;
    this.grid.el.hidden = !list.length;
    this.reannounce.disabled = !list.length || row?.state === 'paused';
    this.grid.sync(list.map((t) => ({ key: `${t.tier}|${t.url}`, data: t })));
    const key = seeds.join('\n');
    if (key !== this.seedsKey) {
      this.seedsKey = key;
      this.seedsEl.replaceChildren(...(seeds.length ? [h('div', { class: 'tier' }, 'Web seeds'), ...seeds.map((u) => h('div', { class: 'url' }, u))] : []));
    }
  }
}

const FLAG_LEGEND = [
  ['D', 'downloading from'], ['U', 'uploading to'], ['O', 'optimistic unchoke'], ['S', 'snubbed'],
  ['E', 'encrypted'], ['H', 'holepunched'], ['I', 'incoming'], ['µ', 'uTP'],
];
const SOURCES = { tracker: 'Tracker', dht: 'DHT', pex: 'PEX', lsd: 'LSD', incoming: 'Incoming', manual: 'Manual', holepunch: 'Punched' };

function peerFlags(p) {
  return [p.down_rate > 0, p.up_rate > 0, p.flags.optimistic, p.flags.snubbed, p.encrypted, p.flags.holepunched, p.flags.incoming, p.transport === 'utp']
    .map((on, i) => (on ? FLAG_LEGEND[i][0] : '')).join('');
}

const PEER_COLS = {
  addr: (p) => p.addr,
  client: (p) => p.client || null,
  flags: (p) => peerFlags(p) || null,
  progress: (p) => p.progress,
  down: (p) => (p.down_rate > 0 ? p.down_rate : null),
  up: (p) => (p.up_rate > 0 ? p.up_rate : null),
  source: (p) => SOURCES[p.source] ?? p.source,
};

class PeersView {
  constructor() {
    this.sortKey = 'down';
    this.sortDir = -1;
    this.last = [];
    this.summary = h('p', { class: 'note' });
    this.grid = new Grid({
      label: 'Peers',
      template: 'minmax(0, 1fr) 140px 72px 88px 88px 88px 80px',
      minWidth: 660,
      cols: [
        { key: 'addr', label: 'Address', sort: true }, { key: 'client', label: 'Client', sort: true },
        { key: 'flags', label: 'Flags', sort: true, title: FLAG_LEGEND.map(([l, t]) => `${l}  ${t}`).join('\n') },
        { key: 'progress', label: 'Progress', sort: true }, { key: 'down', label: 'Down', sort: true, r: true },
        { key: 'up', label: 'Up', sort: true, r: true }, { key: 'source', label: 'Source', sort: true },
      ],
      build: () => this.buildRow(),
      onSort: (k) => {
        if (this.sortKey === k) this.sortDir = -this.sortDir; else { this.sortKey = k; this.sortDir = 1; }
        this.render();
      },
    });
    this.msg = h('div', { class: 'quiet', hidden: true }, 'No peers connected');
    this.el = h('div', { class: 'view' }, this.summary, this.msg, this.grid.el);
  }

  buildRow() {
    const addr = h('div', { class: 'dc' });
    const client = h('div', { class: 'dc' });
    const flags = h('div', { class: 'dc flags' });
    const prog = progressCell();
    const down = h('div', { class: 'dc r' });
    const up = h('div', { class: 'dc r' });
    const source = h('div', { class: 'dc' });
    return {
      el: h('div', {}, addr, client, flags, prog.el, down, up, source),
      update: (p) => {
        setText(addr, p.addr);
        na(client, p.client || null);
        client.title = p.client ?? '';
        const f = peerFlags(p);
        setText(flags, f);
        const legend = FLAG_LEGEND.filter(([l]) => f.includes(l)).map(([l, t]) => `${l}  ${t}`).join('\n');
        if (flags.title !== legend) flags.title = legend;
        prog.set(p.progress);
        na(down, fmtRate(p.down_rate));
        na(up, fmtRate(p.up_rate));
        setText(source, SOURCES[p.source] ?? p.source);
      },
    };
  }

  render() {
    const sorted = [...this.last].sort(compareBy(PEER_COLS[this.sortKey], this.sortDir));
    this.grid.markSort(this.sortKey, this.sortDir);
    this.grid.sync(sorted.map((p) => ({ key: p.addr, data: p })));
  }

  update({ peers, detail }) {
    const s = detail.stats;
    const v = (n) => (s ? fmtInt(n) : '—');
    setText(this.summary, `${v(s?.peers)} connected · ${v(s?.connecting)} connecting · ${v(s?.candidates)} known · ${v(s?.peers_encrypted)} encrypted · ${v(s?.peers_utp)} uTP`);
    this.last = peers ?? [];
    this.msg.hidden = this.last.length > 0;
    this.grid.el.hidden = this.last.length === 0;
    this.render();
  }
}

const VIEWS = {
  general: () => new GeneralView(),
  speed: (pane) => new SpeedView((range) => pane.selectSpeedRange(range)),
  files: (pane) => new FilesView(pane),
  trackers: (pane) => new TrackersView(pane),
  peers: () => new PeersView(),
};

export class DetailPane {
  constructor({ tabs, panel }) {
    this.tabsEl = tabs;
    this.panel = panel;
    this.tab = 'general';
    this.id = null;
    this.row = null;
    this.data = {}; // latest sample per detail part
    this.view = null;
    this.viewKey = '';
    this.open = true;
    this.timer = null;
    this.busy = false;
    this.again = false;
    this.piecesRequestedAt = -Infinity;
    this.speedRange = DEFAULT_SPEED_RANGE;
    this.resetSpeed();
    tabs.replaceChildren(...TABS.map(([id, label]) =>
      h('button', { class: 'tab', role: 'tab', id: `tab-${id}`, type: 'button', 'data-tab': id, onclick: () => this.select(id) }, label)));
    tabs.addEventListener('keydown', (e) => {
      const i = TABS.findIndex(([id]) => id === this.tab);
      const d = e.key === 'ArrowRight' ? 1 : e.key === 'ArrowLeft' ? -1 : 0;
      if (d) {
        e.preventDefault();
        this.select(TABS[(i + d + TABS.length) % TABS.length][0]);
        this.tabsEl.querySelector('[aria-selected="true"]').focus();
      }
    });
    this.markTabs();
    this.quiet('Select a torrent');
  }

  markTabs() {
    for (const b of this.tabsEl.children) {
      const on = b.dataset.tab === this.tab;
      b.setAttribute('aria-selected', String(on));
      b.tabIndex = on ? 0 : -1;
    }
    this.panel.setAttribute('aria-labelledby', `tab-${this.tab}`);
  }

  select(tab) {
    if (tab === this.tab) return;
    this.tab = tab;
    if (tab === 'speed') this.resetSpeed();
    this.markTabs();
    this.render();
    this.poll();
  }

  quiet(text) {
    this.view?.destroy?.();
    this.viewKey = `quiet:${text}`;
    this.view = null;
    this.panel.replaceChildren(h('div', { class: 'quiet' }, text));
  }

  /** The pane polls once a second while it is open and a torrent is selected. */
  setOpen(open) {
    if (open && !this.open && this.tab === 'speed') this.resetSpeed();
    this.open = open;
    this.schedule();
  }

  schedule() {
    const want = this.open && this.id != null;
    if (want && !this.timer) this.timer = setInterval(() => this.poll(), 1000);
    else if (!want && this.timer) { clearInterval(this.timer); this.timer = null; }
  }

  /** Called when the selection changes (row is the single selected row, or null). */
  show(row, count = row ? 1 : 0) {
    const id = row?.id ?? null;
    this.count = count;
    if (id !== this.id) {
      this.id = id;
      this.data = {};
      this.resetSpeed();
    }
    this.row = row;
    this.schedule();
    this.render();
    this.poll();
  }

  /** The selected row changed (state, queue position…): redraw from the last sample. */
  setRow(row) {
    if (row?.id !== this.id) return;
    this.row = row;
    if (this.tab !== 'speed') this.render();
  }

  resetSpeed() {
    this.speed = new SpeedHistory();
    this.historyRequestedAt = -Infinity;
    this.speedMessage = 'Loading speed history…';
  }

  pauseSpeed() {
    this.snapshotPausedAt ??= performance.now();
    // Invalidate any outstanding history request and refresh after the new snapshot.
    this.historyRequestedAt = -Infinity;
  }

  resumeSpeed() {
    if (this.snapshotPausedAt == null) return;
    this.speed.addGap(this.snapshotPausedAt, performance.now());
    this.snapshotPausedAt = null;
  }

  selectSpeedRange(range) {
    if (this.tab !== 'speed' || range === this.speedRange || !isSpeedRange(range)) return;
    this.speedRange = range;
    this.historyRequestedAt = -Infinity;
    this.poll();
  }

  async poll(now = performance.now()) {
    if (!this.open || this.id == null || document.hidden) return;
    const { id, tab, data, speed } = this;
    if (tab === 'speed') {
      speed.sample(this.snapshotPausedAt == null ? this.row : null, now);
      this.render();
      if (this.snapshotPausedAt != null || now - this.historyRequestedAt < HISTORY_POLL_MS) return;
    }
    if (this.busy) { this.again = true; return; }
    let request = DETAIL_REQUEST[tab];
    if (tab === 'general' && this.row?.pieces_total > 0 && now - this.piecesRequestedAt >= PIECE_POLL_MS) {
      request = { ...request, parts: { pieces: true } };
      this.piecesRequestedAt = now;
    }
    if (tab === 'speed') this.historyRequestedAt = now;
    this.busy = true;
    let reply = null;
    try {
      reply = await invoke('get_detail', { id, ...request });
    } catch { /* the torrent is gone or the engine is busy: keep the old sample */ }
    this.busy = false;
    if (data === this.data) {
      if (tab === 'speed') {
        if (speed === this.speed && now === this.historyRequestedAt) {
          const history = reply?.parts?.rate_history;
          if (history) speed.receive(history, performance.now());
          this.speedMessage = history ? 'No speed history yet' : 'Speed history unavailable. Retrying…';
        }
      } else {
        if (reply?.detail) data.detail = reply.detail;
        if (reply?.parts) {
          const { pieces, ...parts } = reply.parts;
          data.api = parts;
          if (request.parts.pieces) data.pieces = pieces ?? null;
          if (tab !== 'general') data[tab] = parts[tab];
          if (tab === 'files') data.filesTotal = reply.files_total;
        }
      }
      if (this.open && !document.hidden && tab === this.tab) this.render();
    }
    if (this.again) { this.again = false; this.poll(); }
  }

  ready() {
    const d = this.data;
    switch (this.tab) {
      case 'general': return !!d.detail;
      case 'speed': return true;
      case 'files': return d.files !== undefined;
      default: return d[this.tab] !== undefined && !!d.detail;
    }
  }

  render() {
    if (this.id == null) {
      const text = this.count > 1 ? `${this.count} torrents selected` : 'Select a torrent';
      if (this.viewKey !== `quiet:${text}`) this.quiet(text);
      return;
    }
    if (!this.ready()) { if (this.viewKey !== 'quiet:Loading…') this.quiet('Loading…'); return; }
    const key = `${this.id}:${this.tab}`;
    if (this.viewKey !== key) {
      this.view?.destroy?.();
      this.view = VIEWS[this.tab](this);
      this.viewKey = key;
      this.panel.replaceChildren(this.view.el);
    }
    if (this.tab === 'speed') {
      const paused = this.snapshotPausedAt != null;
      const chart = this.speed.chart(this.speedRange, paused ? null : this.row);
      this.view.update(chart, this.speedRange, paused ? 'Waiting for a fresh snapshot…' : this.speedMessage);
    } else this.view.update(this.data, this.row);
  }
}
