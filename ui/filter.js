// Pure helpers for the filter bar, the Labels column and the Labels sheet (no DOM).
import { presentationState } from './util.js';

/** State filter buttons, in display order. `states` lists the engine states each one covers. */
export const STATE_FILTERS = [
  { key: 'all', label: 'All', states: null },
  { key: 'downloading', label: 'Downloading', states: ['downloading', 'fetching_metadata'] },
  { key: 'seeding', label: 'Seeding', states: ['seeding'] },
  { key: 'checking', label: 'Checking', states: ['checking', 'queued_verification'] },
  { key: 'paused', label: 'Paused', states: ['paused'] },
  { key: 'error', label: 'Error', states: ['error'] },
];

export const NO_FILTER = Object.freeze({ state: 'all', label: '', query: '' });

const fold = (s) => s.toLowerCase();

/** Labels as shown in the table cell, or null when the torrent has none. */
export function labelsText(row) {
  return row.labels?.length ? row.labels.join(', ') : null;
}

/** Sort key of the Labels column: case-insensitive text, null (sorted last) without labels. */
export function labelsSortKey(row) {
  const text = labelsText(row);
  return text == null ? null : fold(text);
}

/** Whether `row` passes the label part of the filter (`label` is '' for all). */
export function matchesLabel(row, label) {
  if (!label) return true;
  const want = fold(label);
  return (row.labels ?? []).some((l) => fold(l) === want);
}

/** Whether `row` passes the name search (case-insensitive substring, blank matches all). */
export function matchesQuery(row, query) {
  const q = query.trim().toLowerCase();
  return !q || row.name.toLowerCase().includes(q);
}

/** Whether `row` is in the state filter `key` ('all' covers every state, including Checking). */
export function matchesState(row, key) {
  const f = STATE_FILTERS.find((s) => s.key === key);
  return !f?.states || f.states.includes(presentationState(row));
}

export function matchesFilter(row, f) {
  return matchesState(row, f.state) && matchesLabel(row, f.label) && matchesQuery(row, f.query);
}

/** Rows that pass the filter, in their original order. */
export function applyFilter(rows, f) {
  return rows.filter((r) => matchesFilter(r, f));
}

/** Count per state filter key, over the rows that pass the label and name parts of `f`. */
export function stateCounts(rows, f) {
  const base = rows.filter((r) => matchesLabel(r, f.label) && matchesQuery(r, f.query));
  return Object.fromEntries(STATE_FILTERS.map((s) => [s.key, base.filter((r) => matchesState(r, s.key)).length]));
}

/** Every label in use, without case-insensitive duplicates (first spelling wins), sorted ignoring case. */
export function allLabels(rows) {
  const seen = new Map();
  for (const r of rows) for (const l of r.labels ?? []) if (!seen.has(fold(l))) seen.set(fold(l), l);
  return [...seen.values()].sort((a, b) => a.localeCompare(b, undefined, { sensitivity: 'base' }) || (a < b ? -1 : a > b ? 1 : 0));
}

/** Label options, the current spelling, and counts from the same snapshot. */
export function filterBarState(rows, filter) {
  const labels = allLabels(rows);
  const key = fold(filter.label);
  const label = key ? labels.find((l) => fold(l) === key) ?? '' : '';
  return { labels, label, counts: stateCounts(rows, { ...filter, label }) };
}

/** Union of the rows' labels in order of first appearance, without case-insensitive duplicates. */
export function labelUnion(rows) {
  const seen = new Set();
  const out = [];
  for (const r of rows) {
    for (const l of r.labels ?? []) if (!seen.has(fold(l))) { seen.add(fold(l)); out.push(l); }
  }
  return out;
}

/**
 * Adds one or more labels typed or pasted by the user to `list`. A comma separates labels (a
 * label cannot contain one). Blank parts and case-insensitive duplicates are skipped. Returns a
 * new array; the engine does the final validation.
 */
export function addLabels(list, text) {
  const out = [...list];
  const have = new Set(out.map(fold));
  for (const part of text.split(',')) {
    const label = part.trim();
    if (label && !have.has(fold(label))) { have.add(fold(label)); out.push(label); }
  }
  return out;
}

/**
 * View model of the Labels sheet chips: every label of the selection (plus the `added` ones) that
 * is not in `removed`, in order of first appearance. `count` is how many of the `total` rows have
 * it; an added label counts as on every row. `partial` is true when only some rows have it.
 */
export function labelChips(rows, added = [], removed = []) {
  const total = rows.length;
  const gone = new Set(removed.map(fold));
  const adds = new Set(added.map(fold));
  const chips = [];
  for (const label of addLabels(labelUnion(rows), added.join(','))) {
    const key = fold(label);
    if (gone.has(key)) continue;
    const count = adds.has(key) ? total : rows.filter((r) => matchesLabel(r, label)).length;
    chips.push({ label, count, total, partial: count < total });
  }
  return chips;
}

/**
 * Plans the `set_labels` calls for a delta edit of several rows ([{id, labels}]): every label in
 * `removed` is taken off every row, every label in `added` is put on every row, all other labels
 * stay as they are. Matching ignores case; a row keeps the spelling it already has, an added label
 * uses the typed spelling. Rows whose labels do not change are skipped; rows with the same
 * resulting labels share one {ids, labels} group (set_labels sets the same labels on all its ids).
 */
export function planLabelEdits(rows, added = [], removed = []) {
  const gone = new Set(removed.map(fold));
  const groups = new Map();
  for (const r of rows) {
    const before = r.labels ?? [];
    const kept = before.filter((l) => !gone.has(fold(l)));
    const after = addLabels(kept, added.join(','));
    if (after.length === before.length && after.every((l, i) => l === before[i])) continue;
    const key = JSON.stringify([...after].sort());
    const g = groups.get(key);
    if (g) g.ids.push(r.id);
    else groups.set(key, { ids: [r.id], labels: after });
  }
  return [...groups.values()];
}

/** Selected ids that are currently shown, in display order. Hidden selected ids are ignored. */
export function visibleSelection(selected, visibleIds) {
  return visibleIds.filter((id) => selected.has(id));
}

/**
 * Orders two rows by `get` (a value extractor): unknown (null) values last whatever the
 * direction, strings compared naturally ignoring case, ties broken by name.
 */
export function compareRows(a, b, get, dir) {
  const va = get(a), vb = get(b);
  if (va == null && vb == null) return a.name.localeCompare(b.name);
  if (va == null) return 1;
  if (vb == null) return -1;
  const d = typeof va === 'string' ? va.localeCompare(vb, undefined, { numeric: true, sensitivity: 'base' }) : va - vb;
  return d !== 0 ? d * dir : a.name.localeCompare(b.name);
}
