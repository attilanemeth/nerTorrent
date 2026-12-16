// Dense keyed grid shared by the detail tabs.

import { ctx } from './api.js';
import { h, setText } from './util.js';

const mod = (e) => (ctx.isMac ? e.metaKey : e.ctrlKey);

/** A 4px progress bar and a percentage, as in the main table. ppm is in millionths or null. */
export function progressCell() {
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
export class Grid {
  constructor({ label, template, minWidth, cols, build, onSort, onMenu, onOpen, onBack, selectable = true }) {
    this.build = build;
    this.onSort = onSort;
    this.onMenu = onMenu;
    this.onOpen = onOpen;
    this.onBack = onBack;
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
      this.body.addEventListener('dblclick', (e) => {
        const k = e.target.closest('.drow')?.dataset.key;
        if (k != null && !e.target.closest('select, button')) this.onOpen?.(k);
      });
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
    } else if (e.key === 'Enter' && this.onOpen && this.focused != null) {
      e.preventDefault();
      this.onOpen(this.focused);
    } else if (e.key === 'Backspace' && this.onBack) {
      e.preventDefault();
      this.onBack();
    } else if (e.key === 'ContextMenu' || (e.key === 'F10' && e.shiftKey)) {
      e.preventDefault();
      if (this.focused == null) return;
      if (!this.selected.has(this.focused)) { this.only(this.focused); this.paint(); }
      const r = this.rows.get(this.focused)?.el.getBoundingClientRect();
      this.onMenu?.([...this.selected], r ? r.left + 24 : 24, r ? r.bottom : 60);
    }
  }
}
