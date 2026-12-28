// Torrent list cells, keyed by column so layout changes can reuse existing nodes.
import { labelsText } from './filter.js';
import { torrentWarningGlyph, updateTorrentWarning } from './suspicious-files.js';
import { columnByKey, PHONE_COLUMN_KEYS } from './torrent-columns.js';
import { STATES, completionMoveText, fmtBytes, fmtEta, fmtRate, h, isVerifying, presentationState, setText } from './util.js';

const PHONE_COLUMNS = PHONE_COLUMN_KEYS.map(columnByKey);
const fullDate = new Intl.DateTimeFormat(undefined, { dateStyle: 'full', timeStyle: 'long' });
const pad2 = (n) => String(n).padStart(2, '0');

function na(el, text) {
  const missing = text == null;
  setText(el, text ?? '—');
  if (el._na !== missing) {
    el._na = missing;
    el.classList.toggle('na', missing);
  }
}

function updateDate({ el }, row, get) {
  const secs = get(row);
  if (el._secs === secs) return;
  el._secs = secs;
  const date = secs === null ? null : new Date(secs * 1000);
  if (!date || !Number.isFinite(date.getTime())) {
    el.removeAttribute('title');
    na(el, null);
    return;
  }
  const day = `${String(date.getFullYear()).padStart(4, '0')}-${pad2(date.getMonth() + 1)}-${pad2(date.getDate())}`;
  na(el, `${day} ${pad2(date.getHours())}:${pad2(date.getMinutes())}`);
  el.title = fullDate.format(date);
}

function createCell({ key, num }) {
  const el = h('div', { class: `cell${num ? ' r' : ''} ${key}`, role: 'gridcell', 'data-key': key });
  if (key === 'name') {
    const name = h('span', { class: 'row-name' });
    const warning = torrentWarningGlyph();
    const move = h('span', { class: 'move-note', hidden: true, 'aria-hidden': 'true' });
    el.append(h('div', { class: 'row-name-line' }, name, warning), move);
    return { el, name, warning, move };
  }
  if (key === 'progress') {
    const fill = h('i');
    const pct = h('span', { class: 'pct' });
    el.append(h('div', { class: 'bar' }, fill), pct);
    return { el, fill, pct };
  }
  if (key === 'state') {
    const dot = h('span', { class: 'dot' });
    const state = h('span');
    el.append(dot, state);
    return { el, dot, state };
  }
  return { el };
}

const updateCell = {
  name({ name, warning, move }, r, get, row) {
    if (name._t !== r.name) name.title = r.name;
    setText(name, r.name);
    if (warning._risk !== r.content_risk) {
      warning._risk = r.content_risk;
      updateTorrentWarning(warning, r.content_risk);
    }

    const completion = completionMoveText(r);
    const moveError = r.move_error ? `Move failed: ${r.move_error}` : null;
    const moveNote = moveError ?? completion;
    setText(move, moveNote ?? '');
    if (move.hidden !== !moveNote) {
      move.hidden = !moveNote;
      row.classList.toggle('has-move-note', !!moveNote);
    }
    if (move._error !== !!moveError) {
      move._error = !!moveError;
      move.classList.toggle('err', move._error);
    }
    const description = [r.error, moveError, completion].filter(Boolean).join('\n');
    if (row._description !== description) {
      row._description = description;
      if (description) {
        row.title = description;
        row.setAttribute('aria-description', description);
      } else {
        row.removeAttribute('title');
        row.removeAttribute('aria-description');
      }
    }
  },
  labels({ el }, r) {
    const labels = labelsText(r);
    if (el._t !== (labels ?? '—')) el.title = labels ?? '';
    na(el, labels);
  },
  size({ el }, r, get) {
    const bytes = get(r);
    na(el, bytes === null ? null : fmtBytes(bytes));
  },
  progress({ fill, pct }, r) {
    const known = !r.awaiting_file_selection && r.state !== 'fetching_metadata';
    const percent = r.progress / 10000;
    const width = known ? `${percent.toFixed(1)}%` : '0%';
    if (fill._w !== width) { fill._w = width; fill.style.width = width; }
    const text = known ? `${Math.min(100, Math.floor(percent))}%` : '—';
    if (pct._t !== text) {
      setText(pct, text);
      pct.classList.toggle('muted', !known);
    }
  },
  state({ dot, state }, r) {
    const key = presentationState(r);
    const st = STATES[key] ?? { label: key, color: 'var(--paused)' };
    setText(state, r.awaiting_file_selection ? 'Choose files…' : st.label);
    state.title = state.textContent;
    if (dot._c !== st.color) { dot._c = st.color; dot.style.background = st.color; }
  },
  down({ el }, r) { na(el, fmtRate(r.download_rate)); },
  up({ el }, r) { na(el, fmtRate(r.upload_rate)); },
  peers({ el }, r) { na(el, r.state === 'paused' ? null : String(r.peers)); },
  eta({ el }, r) { na(el, fmtEta(isVerifying(r) ? null : r.eta_secs)); },
  added: updateDate,
  completed: updateDate,
  ratio({ el }, r, get) {
    const value = get(r);
    na(el, value === null ? null : (value / 1000).toFixed(2));
  },
  seeds({ el }, r, get) {
    const value = get(r);
    na(el, value === null ? null : String(value));
  },
  queue({ el }, r, get) {
    const value = get(r);
    na(el, value === null ? null : `#${value + 1}`);
  },
};

function layoutCells(row, columns) {
  const order = columns.map(({ key }) => key);
  const signature = order.join(',');
  if (row._columnSignature === signature) return;
  row._columnSignature = signature;
  const cells = row._c;
  const keys = new Set(order);
  for (const [key, { el }] of cells) {
    if (!keys.has(key)) { el.remove(); cells.delete(key); }
  }
  let ref = row.firstChild;
  for (const column of columns) {
    const { key } = column;
    if (!cells.has(key)) cells.set(key, createCell(column));
    const { el } = cells.get(key);
    if (el === ref) ref = ref.nextSibling; else row.insertBefore(el, ref);
  }
}

export function createRow(id) {
  const row = h('div', { class: 'row', role: 'row', id: `row-${id}`, 'data-id': id });
  row._c = new Map();
  return row;
}

export function updateRow(el, row, columns, phone) {
  const shown = phone ? PHONE_COLUMNS : columns;
  if (el._columns !== shown) {
    layoutCells(el, shown);
    el._columns = shown;
  }
  for (const { key, get } of shown) updateCell[key](el._c.get(key), row, get, el);
}
