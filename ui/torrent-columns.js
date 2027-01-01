// Torrent list column definitions and state transitions. Safe to use without a DOM.
import { labelsSortKey } from './filter.js';
import { STATES, isVerifying, presentationState } from './util.js';

const finiteOrNull = (value) => Number.isFinite(value) ? value : null;

export const COLUMNS = Object.freeze([
  { key: 'name', label: 'Name', defaultWidth: null, minWidth: 192, maxWidth: 4096, pinned: true, get: (r) => r.name },
  { key: 'labels', label: 'Labels', defaultWidth: 140, minWidth: 72, get: labelsSortKey },
  { key: 'size', label: 'Size', defaultWidth: 88, minWidth: 64, num: true,
    get: (r) => r.content_size ?? (r.total_bytes > 0 ? r.total_bytes : null) },
  { key: 'progress', label: 'Progress', defaultWidth: 132, minWidth: 96,
    get: (r) => (r.state === 'fetching_metadata' ? null : r.progress) },
  { key: 'state', label: 'State', defaultWidth: 144, minWidth: 88, get: (r) => STATES[presentationState(r)]?.order ?? 99 },
  { key: 'down', label: 'Down', defaultWidth: 96, minWidth: 72, num: true,
    get: (r) => (r.download_rate > 0 ? r.download_rate : null) },
  { key: 'up', label: 'Up', defaultWidth: 96, minWidth: 72, num: true,
    get: (r) => (r.upload_rate > 0 ? r.upload_rate : null) },
  { key: 'peers', label: 'Peers', defaultWidth: 68, minWidth: 56, num: true,
    get: (r) => (r.state === 'paused' ? null : r.peers) },
  { key: 'eta', label: 'ETA', defaultWidth: 76, minWidth: 60, num: true, get: (r) => isVerifying(r) ? null : r.eta_secs },
  { key: 'added', label: 'Added', defaultWidth: 152, minWidth: 112, get: (r) => finiteOrNull(r.added_at) },
  { key: 'completed', label: 'Completed', defaultWidth: 152, minWidth: 112, defaultVisible: false,
    get: (r) => finiteOrNull(r.completed_at) },
  { key: 'ratio', label: 'Ratio', defaultWidth: 80, minWidth: 64, num: true, defaultVisible: false,
    get: (r) => finiteOrNull(r.ratio_milli) },
  { key: 'seeds', label: 'Seeds', defaultWidth: 72, minWidth: 60, num: true, defaultVisible: false,
    get: (r) => finiteOrNull(r.seeds) },
  { key: 'queue', label: 'Queue', defaultWidth: 80, minWidth: 64, num: true, defaultVisible: false,
    get: (r) => finiteOrNull(r.queue_position) },
].map((def) => Object.freeze({ num: false, maxWidth: 1024, defaultVisible: true, pinned: false, ...def })));

const BY_KEY = new Map(COLUMNS.map((def) => [def.key, def]));
const VERSION = 1;

export const PHONE_COLUMN_KEYS = Object.freeze(['name', 'state', 'progress', 'down', 'up']);
export const DEFAULT_SORT = Object.freeze({ key: 'name', dir: 1 });

export function columnByKey(key) {
  return BY_KEY.get(key);
}

export function defaultColumns() {
  return {
    order: COLUMNS.map(({ key }) => key),
    hidden: COLUMNS.filter(({ defaultVisible }) => !defaultVisible).map(({ key }) => key),
    widths: {},
  };
}

const isRecord = (value) => value !== null && typeof value === 'object' && !Array.isArray(value);

function normalizedWidth(def, width) {
  if (!Number.isFinite(width)) return null;
  return Math.min(def.maxWidth, Math.max(def.minWidth, Math.round(width)));
}

/** Restores a saved layout while admitting new catalogue entries with their defaults. */
export function normalizeColumns(value) {
  if (!isRecord(value) || value.version !== VERSION || !Array.isArray(value.order)) return defaultColumns();

  const savedKeys = new Set(value.order.filter((key) => key !== 'name' && BY_KEY.has(key)));
  const order = ['name', ...savedKeys];
  const hidden = new Set(Array.isArray(value.hidden)
    ? value.hidden.filter((key) => savedKeys.has(key))
    : [...savedKeys].filter((key) => !columnByKey(key).defaultVisible));
  const widths = {};
  const savedWidths = isRecord(value.widths) ? value.widths : {};

  for (const def of COLUMNS) {
    const { key } = def;
    if (!def.pinned && !savedKeys.has(key)) {
      order.push(key);
      if (!def.defaultVisible) hidden.add(key);
    }
    if (Object.hasOwn(savedWidths, key)) {
      const width = normalizedWidth(def, savedWidths[key]);
      if (width !== null) widths[key] = width;
    }
  }
  return { order, hidden: [...hidden], widths };
}

export function normalizeSort(value) {
  if (!isRecord(value) || !BY_KEY.has(value.key)) return { ...DEFAULT_SORT };
  return { key: value.key, dir: value.dir === -1 ? -1 : 1 };
}

function copyColumns({ order, hidden, widths }) {
  return { order: [...order], hidden: [...hidden], widths: { ...widths } };
}

export function serializeColumns(state) {
  return { version: VERSION, ...copyColumns(state) };
}

export function serializeSort(sort) {
  return { version: VERSION, ...normalizeSort(sort) };
}

export function isVisible(state, key) {
  const def = columnByKey(key);
  return def !== undefined && (def.pinned || !state.hidden.includes(key));
}

export function visibleColumns(state) {
  return state.order.filter((key) => isVisible(state, key)).map(columnByKey);
}

export function toggleColumn(state, key) {
  const next = copyColumns(state);
  const def = columnByKey(key);
  if (!def || def.pinned) return next;

  const index = next.hidden.indexOf(key);
  if (index === -1) next.hidden.push(key);
  else next.hidden.splice(index, 1);
  return next;
}

function adjacentColumn(state, key, delta) {
  if (key === 'name' || (delta !== -1 && delta !== 1)) return undefined;
  const keys = state.order.filter((key) => isVisible(state, key));
  const index = keys.indexOf(key);
  if (index === -1 || index + delta < 1) return undefined;
  return keys[index + delta];
}

export function canMove(state, key, delta) {
  return adjacentColumn(state, key, delta) !== undefined;
}

export function moveColumn(state, key, delta) {
  const next = copyColumns(state);
  const adjacent = adjacentColumn(state, key, delta);
  if (adjacent === undefined) return next;

  const from = state.order.indexOf(key);
  const to = state.order.indexOf(adjacent);
  next.order[from] = adjacent;
  next.order[to] = key;
  return next;
}

/** Reorders the visible columns while keeping hidden columns in their existing slots. */
export function moveColumnBefore(state, key, beforeKey) {
  const next = copyColumns(state);
  if (key === 'name' || beforeKey === 'name' || key === beforeKey) return next;

  const keys = state.order.filter((key) => isVisible(state, key));
  const from = keys.indexOf(key);
  if (from === -1 || (beforeKey !== null && !keys.includes(beforeKey))) return next;

  keys.splice(from, 1);
  keys.splice(beforeKey === null ? keys.length : keys.indexOf(beforeKey), 0, key);
  let index = 0;
  next.order = state.order.map((key) => isVisible(state, key) ? keys[index++] : key);
  return next;
}

export function columnWidth(state, key) {
  const def = columnByKey(key);
  if (!def) return null;
  const width = Object.hasOwn(state.widths, key) ? normalizedWidth(def, state.widths[key]) : null;
  return width ?? def.defaultWidth;
}

export function resizeColumn(state, key, width) {
  const next = copyColumns(state);
  const def = columnByKey(key);
  const pixels = def ? normalizedWidth(def, width) : null;
  if (pixels !== null) next.widths[key] = pixels;
  return next;
}

export function resetColumnWidth(state, key) {
  const next = copyColumns(state);
  if (BY_KEY.has(key)) delete next.widths[key];
  return next;
}

export function columnTemplate(state) {
  let minWidth = 0;
  const tracks = visibleColumns(state).map(({ key, minWidth: minimum }) => {
    const width = columnWidth(state, key);
    minWidth += width ?? minimum;
    return width === null ? `minmax(${minimum}px, 1fr)` : `${width}px`;
  });
  return { template: tracks.join(' '), minWidth };
}

export function nextSort(sort, key) {
  return { key, dir: sort.key === key ? -sort.dir : 1 };
}

export function sortGetter(key) {
  return (columnByKey(key) ?? columnByKey(DEFAULT_SORT.key)).get;
}
