import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  COLUMNS, PHONE_COLUMN_KEYS, canMove, columnByKey, columnTemplate, columnWidth, defaultColumns,
  isVisible, moveColumn, moveColumnBefore, normalizeColumns, resetColumnWidth, resizeColumn,
  serializeColumns, toggleColumn, visibleColumns,
} from '../torrent-columns.js';

const DEFAULT_ORDER = [
  'name', 'labels', 'size', 'progress', 'state', 'down', 'up', 'peers', 'eta', 'added',
  'completed', 'ratio', 'seeds', 'queue',
];
const visibleKeys = (state) => visibleColumns(state).map(({ key }) => key);

test('default layout adds the 152 px Added track after ETA', () => {
  const state = defaultColumns();
  assert.deepEqual(COLUMNS.map(({ key }) => key), DEFAULT_ORDER);
  assert.deepEqual(state, { order: DEFAULT_ORDER, hidden: DEFAULT_ORDER.slice(10), widths: {} });
  assert.equal(visibleColumns(state).length, 10);
  assert.deepEqual(visibleKeys(state), DEFAULT_ORDER.slice(0, 10));
  assert.deepEqual(columnTemplate(state), {
    template: 'minmax(192px, 1fr) 140px 88px 132px 144px 96px 96px 68px 76px 152px',
    minWidth: 1024 + 8 + 152, // Peers widened from 60 to 68 px so its header fits
  });
});

test('catalogue definitions are frozen and only Name is pinned', () => {
  assert.ok(Object.isFrozen(COLUMNS));
  assert.ok(COLUMNS.every(Object.isFrozen));
  assert.deepEqual(COLUMNS.filter(({ pinned }) => pinned).map(({ key }) => key), ['name']);
  assert.equal(columnByKey('added'), COLUMNS[9]);
  for (const key of ['removed', '__proto__', 'constructor']) assert.equal(columnByKey(key), undefined);
});

test('Name stays first and visible for toggle, adjacent move and drag', () => {
  const state = defaultColumns();
  assert.ok(isVisible(state, 'name'));
  assert.ok(!isVisible(state, 'unknown'));
  assert.equal(canMove(state, 'name', 1), false);
  assert.equal(canMove(state, 'labels', -1), false);
  assert.deepEqual(toggleColumn(state, 'name'), state);
  assert.deepEqual(moveColumn(state, 'name', 1), state);
  assert.deepEqual(moveColumn(state, 'labels', -1), state);
  assert.deepEqual(moveColumnBefore(state, 'name', null), state);
  assert.deepEqual(moveColumnBefore(state, 'added', 'name'), state);
});

test('normalization rejects invalid records, versions and order fields', () => {
  const invalid = [
    null, undefined, true, 1, 'columns', [], {}, { order: [] },
    { version: 2, order: ['size'] }, { version: '1', order: ['size'] },
    { version: 1, widths: { name: 350 } }, { version: 1, order: 'size' },
    { version: 1, order: { 0: 'size' } },
  ];
  for (const value of invalid) assert.deepEqual(normalizeColumns(value), defaultColumns());
});

test('normalization drops unknown and duplicate keys and appends missing columns with their defaults', () => {
  const state = normalizeColumns({
    version: 1,
    order: ['ratio', 'size', 'name', 'labels', 'size', 'name', 'removed', '__proto__', 'constructor', null],
    hidden: ['ratio', 'labels', 'ratio', 'name', 'removed', 'added'],
  });
  assert.deepEqual(state.order, [
    'name', 'ratio', 'size', 'labels', 'progress', 'state', 'down', 'up', 'peers', 'eta',
    'added', 'completed', 'seeds', 'queue',
  ]);
  assert.deepEqual(state.hidden, ['ratio', 'labels', 'completed', 'seeds', 'queue']);
  assert.ok(isVisible(state, 'added'));
  assert.ok(isVisible(state, 'name'));
});

test('normalization restores default visibility when the hidden field is malformed', () => {
  const state = normalizeColumns({ version: 1, order: DEFAULT_ORDER, hidden: 'labels' });
  assert.deepEqual(state, defaultColumns());
});

test('width normalization keeps rounded finite numbers and ignores junk and prototype keys', () => {
  const widths = JSON.parse(`{
    "__proto__": { "name": 700 }, "constructor": 300, "removed": 210,
    "size": "200", "eta": "minmax(10px, 1fr)", "down": null, "seeds": true,
    "name": 9000, "labels": -100, "peers": 61.6
  }`);
  Object.assign(widths, { progress: NaN, state: Infinity, up: -Infinity });
  const state = normalizeColumns({ version: 1, order: DEFAULT_ORDER, widths });
  assert.deepEqual(state.widths, { name: 4096, labels: 72, peers: 62 });
  assert.equal(Object.getPrototypeOf(state.widths), Object.prototype);
  assert.equal(columnWidth(state, 'eta'), 76);
  assert.deepEqual(normalizeColumns({ version: 1, order: DEFAULT_ORDER, widths: [300] }).widths, {});
  assert.deepEqual(normalizeColumns({
    version: 1, order: DEFAULT_ORDER, widths: Object.create({ name: 350 }),
  }).widths, {});
});

test('toggle preserves the position and width when a hidden column is shown again', () => {
  const state = resizeColumn(defaultColumns(), 'labels', 175);
  const hidden = toggleColumn(state, 'labels');
  assert.ok(!visibleKeys(hidden).includes('labels'));
  assert.deepEqual(hidden.order, state.order);
  assert.equal(columnWidth(hidden, 'labels'), 175);
  assert.deepEqual(toggleColumn(hidden, 'labels'), state);
  assert.deepEqual(toggleColumn(state, 'removed'), state);
});

test('adjacent moves skip hidden columns and respect the visible boundaries', () => {
  const state = toggleColumn(defaultColumns(), 'size');
  assert.equal(canMove(state, 'labels', 1), true);
  assert.equal(canMove(state, 'progress', -1), true);
  assert.equal(canMove(state, 'size', -1), false);
  assert.equal(canMove(state, 'added', 1), false);
  assert.equal(canMove(state, 'labels', 2), false);
  const moved = moveColumn(state, 'labels', 1);
  assert.deepEqual(moved.order.slice(0, 5), ['name', 'progress', 'size', 'labels', 'state']);
  assert.deepEqual(visibleKeys(moved).slice(0, 4), ['name', 'progress', 'labels', 'state']);
  assert.deepEqual(moveColumn(moved, 'labels', -1), state);
});

test('drag inserts before a visible target or at the end and preserves hidden slots', () => {
  const state = toggleColumn(defaultColumns(), 'size');
  const moved = moveColumnBefore(state, 'added', 'labels');
  assert.deepEqual(moved.order.slice(0, 5), ['name', 'added', 'size', 'labels', 'progress']);
  assert.equal(moved.order.indexOf('size'), state.order.indexOf('size'));
  assert.deepEqual(moveColumnBefore(moved, 'added', null), state);
  assert.deepEqual(moveColumnBefore(state, 'labels', 'size'), state);
  assert.deepEqual(moveColumnBefore(state, 'size', 'progress'), state);
  assert.deepEqual(moveColumnBefore(state, 'labels', 'removed'), state);
  assert.deepEqual(moveColumnBefore(state, 'labels', 'labels'), state);
});

test('resize clamps integer widths and resets individual columns to their defaults', () => {
  let state = defaultColumns();
  assert.equal(columnWidth(state, 'name'), null);
  assert.equal(columnWidth(resizeColumn(state, 'name', 100), 'name'), 192);
  assert.equal(columnWidth(resizeColumn(state, 'name', 5000), 'name'), 4096);
  assert.equal(columnWidth(resizeColumn(state, 'added', 10), 'added'), 112);
  assert.equal(columnWidth(resizeColumn(state, 'added', 2000), 'added'), 1024);
  state = resizeColumn(resizeColumn(state, 'name', 249.7), 'labels', 200);
  assert.deepEqual(state.widths, { name: 250, labels: 200 });
  for (const width of [undefined, null, NaN, Infinity, '300', '100px']) {
    assert.deepEqual(resizeColumn(state, 'name', width), state);
  }
  assert.deepEqual(resizeColumn(state, '__proto__', 300), state);
  state = resetColumnWidth(state, 'name');
  assert.equal(columnWidth(state, 'name'), null);
  assert.equal(columnWidth(state, 'labels'), 200);
  state = resetColumnWidth(state, 'labels');
  assert.equal(columnWidth(state, 'labels'), 140);
  assert.deepEqual(state, defaultColumns());
});

test('template tracks use fixed Name, visible widths and catalogue defaults for invalid widths', () => {
  const state = toggleColumn(resizeColumn(defaultColumns(), 'name', 300), 'added');
  state.widths.labels = 'minmax(0px, 1fr)';
  assert.deepEqual(columnTemplate(state), {
    template: '300px 140px 88px 132px 144px 96px 96px 68px 76px',
    minWidth: 1024 + 8 - 192 + 300,
  });
});

test('phone columns are independent of desktop visibility and ordering', () => {
  const columns = moveColumn(toggleColumn(defaultColumns(), 'state'), 'up', -1);
  assert.ok(!isVisible(columns, 'state'));
  assert.notDeepEqual(visibleKeys(columns), PHONE_COLUMN_KEYS);
  assert.deepEqual(PHONE_COLUMN_KEYS, ['name', 'state', 'progress', 'down', 'up']);
});

test('state changes and serialization do not mutate or alias frozen input fields', () => {
  const state = defaultColumns();
  Object.freeze(state.order);
  Object.freeze(state.hidden);
  Object.freeze(state.widths);
  Object.freeze(state);
  const serialized = serializeColumns(state);
  assert.deepEqual(serialized, { version: 1, ...state });
  for (const result of [
    defaultColumns(), normalizeColumns(Object.freeze({ version: 1, ...state })), serialized,
    toggleColumn(state, 'labels'), toggleColumn(state, 'name'), moveColumn(state, 'labels', 1),
    moveColumnBefore(state, 'added', 'labels'), resizeColumn(state, 'name', 300),
    resetColumnWidth(state, 'name'),
  ]) {
    assert.notEqual(result, state);
    for (const key of Object.keys(state)) assert.notEqual(result[key], state[key]);
  }
  assert.deepEqual(state, defaultColumns());
});
