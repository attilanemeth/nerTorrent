import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DEFAULT_SORT, defaultColumns, moveColumn, resizeColumn, toggleColumn } from '../torrent-columns.js';
import {
  COLUMNS_STORAGE_KEY, SORT_STORAGE_KEY, clearColumns, loadColumns, loadSort, saveColumns, saveSort,
} from '../torrent-list-prefs.js';

function memoryStorage(entries = []) {
  const data = new Map(entries);
  const writes = [];
  return {
    data,
    writes,
    getItem: (key) => data.get(key) ?? null,
    setItem(key, value) {
      writes.push(['set', key]);
      data.set(key, String(value));
    },
    removeItem(key) {
      writes.push(['remove', key]);
      data.delete(key);
    },
  };
}

test('columns and sort save versioned records under separate storage keys and round-trip', () => {
  const storage = memoryStorage();
  const state = resizeColumn(toggleColumn(moveColumn(defaultColumns(), 'state', -1), 'labels'), 'name', 300);
  const sort = { key: 'added', dir: -1 };
  assert.equal(COLUMNS_STORAGE_KEY, 'nertorrent.torrentList.columns.v1');
  assert.equal(SORT_STORAGE_KEY, 'nertorrent.torrentList.sort.v1');
  assert.equal(saveColumns(state, storage), true);
  assert.equal(saveSort(sort, storage), true);
  assert.deepEqual(JSON.parse(storage.data.get(COLUMNS_STORAGE_KEY)), { version: 1, ...state });
  assert.deepEqual(JSON.parse(storage.data.get(SORT_STORAGE_KEY)), { version: 1, ...sort });
  assert.deepEqual(loadColumns(storage), state);
  assert.deepEqual(loadSort(storage), sort);
  assert.deepEqual(storage.writes, [['set', COLUMNS_STORAGE_KEY], ['set', SORT_STORAGE_KEY]]);
});

test('clearing columns restores default layout and keeps the saved sort', () => {
  const storage = memoryStorage();
  const sort = { key: 'queue', dir: -1 };
  assert.ok(saveColumns(resizeColumn(defaultColumns(), 'name', 350), storage));
  assert.ok(saveSort(sort, storage));
  assert.equal(clearColumns(storage), true);
  assert.equal(storage.data.has(COLUMNS_STORAGE_KEY), false);
  assert.deepEqual(loadColumns(storage), defaultColumns());
  assert.deepEqual(loadSort(storage), sort);
  assert.deepEqual(storage.writes.at(-1), ['remove', COLUMNS_STORAGE_KEY]);
});

test('bad JSON and unknown or missing versions fall back without writing', () => {
  for (const [columns, sort] of [
    ['broken JSON', 'broken JSON'],
    ['{"version":2,"order":["queue","name"]}', '{"version":2,"key":"eta","dir":-1}'],
    ['{"order":["queue","name"]}', '{"key":"eta","dir":-1}'],
    ['null', '[]'],
  ]) {
    const storage = memoryStorage([[COLUMNS_STORAGE_KEY, columns], [SORT_STORAGE_KEY, sort]]);
    assert.deepEqual(loadColumns(storage), defaultColumns());
    assert.deepEqual(loadSort(storage), DEFAULT_SORT);
    assert.deepEqual(storage.writes, []);
  }
});

test('loading repairs older layouts in memory and leaves the persisted values untouched', () => {
  const storage = memoryStorage([
    [COLUMNS_STORAGE_KEY, '{"version":1,"order":["name","eta"],"widths":{"eta":"300px"}}'],
    [SORT_STORAGE_KEY, '{"version":1,"key":"removed","dir":-1}'],
  ]);
  const before = [...storage.data];
  const columns = loadColumns(storage);
  assert.deepEqual(columns.order.slice(0, 3), ['name', 'eta', 'labels']);
  assert.deepEqual(columns.hidden, defaultColumns().hidden);
  assert.deepEqual(columns.widths, {});
  assert.deepEqual(loadSort(storage), DEFAULT_SORT);
  assert.deepEqual(storage.writes, []);
  assert.deepEqual([...storage.data], before);
});

test('a corrupt columns value and a corrupt sort value are handled independently', () => {
  const storage = memoryStorage([[COLUMNS_STORAGE_KEY, '{']]);
  const sort = { key: 'completed', dir: -1 };
  assert.ok(saveSort(sort, storage));
  assert.deepEqual(loadColumns(storage), defaultColumns());
  assert.deepEqual(loadSort(storage), sort);

  const state = toggleColumn(defaultColumns(), 'ratio');
  assert.ok(saveColumns(state, storage));
  storage.data.set(SORT_STORAGE_KEY, '{');
  assert.deepEqual(loadColumns(storage), state);
  assert.deepEqual(loadSort(storage), DEFAULT_SORT);
});

function mockGlobalStorage(t, descriptor) {
  const original = Object.getOwnPropertyDescriptor(globalThis, 'localStorage');
  Object.defineProperty(globalThis, 'localStorage', { ...descriptor, configurable: true });
  t.after(() => {
    if (original) Object.defineProperty(globalThis, 'localStorage', original);
    else delete globalThis.localStorage;
  });
}

const denied = () => { throw new DOMException('Storage blocked', 'SecurityError'); };

test('omitted storage uses the global storage', (t) => {
  const storage = memoryStorage();
  mockGlobalStorage(t, { value: storage });
  const state = resizeColumn(defaultColumns(), 'name', 350);
  const sort = { key: 'seeds', dir: -1 };
  assert.equal(saveColumns(state), true);
  assert.equal(saveSort(sort), true);
  assert.deepEqual(loadColumns(), state);
  assert.deepEqual(loadSort(), sort);
  assert.equal(clearColumns(), true);
  assert.deepEqual(loadColumns(), defaultColumns());
});

test('a throwing global localStorage getter is caught for every operation', (t) => {
  mockGlobalStorage(t, { get: denied });
  assert.deepEqual(loadColumns(), defaultColumns());
  assert.deepEqual(loadSort(), DEFAULT_SORT);
  assert.equal(saveColumns(defaultColumns()), false);
  assert.equal(saveSort(DEFAULT_SORT), false);
  assert.equal(clearColumns(), false);
  assert.equal(saveSort(DEFAULT_SORT, memoryStorage()), true);
});

test('throwing storage getItem, setItem and removeItem are caught', () => {
  const storage = { getItem: denied, setItem: denied, removeItem: denied };
  assert.deepEqual(loadColumns(storage), defaultColumns());
  assert.deepEqual(loadSort(storage), DEFAULT_SORT);
  assert.equal(saveColumns(defaultColumns(), storage), false);
  assert.equal(saveSort(DEFAULT_SORT, storage), false);
  assert.equal(clearColumns(storage), false);
});

test('a quota error reports failure and preserves the existing preferences', () => {
  const storage = memoryStorage();
  const state = resizeColumn(defaultColumns(), 'name', 400);
  const sort = { key: 'size', dir: -1 };
  assert.ok(saveColumns(state, storage));
  assert.ok(saveSort(sort, storage));
  storage.setItem = () => { throw new DOMException('Storage full', 'QuotaExceededError'); };
  assert.equal(saveColumns(defaultColumns(), storage), false);
  assert.equal(saveSort(DEFAULT_SORT, storage), false);
  assert.deepEqual(loadColumns(storage), state);
  assert.deepEqual(loadSort(storage), sort);
});
