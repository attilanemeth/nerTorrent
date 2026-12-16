import assert from 'node:assert/strict';
import { test } from 'node:test';
import { compareRows, labelsSortKey } from '../filter.js';
import {
  DEFAULT_SORT, defaultColumns, isVisible, nextSort, normalizeSort, serializeSort, sortGetter, toggleColumn,
} from '../torrent-columns.js';

function sortedIds(rows, { key, dir }) {
  const get = sortGetter(key);
  return [...rows].sort((a, b) => compareRows(a, b, get, dir)).map(({ id }) => id);
}

test('default sort is natural Name ascending and unknown keys fall back to Name ascending', () => {
  const rows = [{ id: 'ten', name: 'torrent 10' }, { id: 'two', name: 'Torrent 2' }];
  assert.deepEqual(DEFAULT_SORT, { key: 'name', dir: 1 });
  assert.deepEqual(sortedIds(rows, DEFAULT_SORT), ['two', 'ten']);
  for (const value of [undefined, null, [], 'added', { key: 'removed', dir: -1 }, { key: 'constructor', dir: -1 }]) {
    assert.deepEqual(normalizeSort(value), DEFAULT_SORT);
  }
  assert.equal(sortGetter('removed'), sortGetter('name'));
  assert.equal(sortGetter('labels'), labelsSortKey);
});

test('selecting a new key starts ascending and repeated selection flips the direction', () => {
  const sort = Object.freeze({ key: 'added', dir: -1 });
  assert.deepEqual(nextSort(sort, 'added'), { key: 'added', dir: 1 });
  assert.deepEqual(nextSort(sort, 'completed'), { key: 'completed', dir: 1 });
  assert.deepEqual(nextSort(DEFAULT_SORT, 'name'), { key: 'name', dir: -1 });
  assert.deepEqual(serializeSort(sort), { version: 1, key: 'added', dir: -1 });
  assert.deepEqual(normalizeSort(sort), sort);
  assert.notEqual(normalizeSort(sort), sort);
  for (const dir of [undefined, null, 0, 2, '-1', NaN]) {
    assert.deepEqual(normalizeSort({ key: 'added', dir }), { key: 'added', dir: 1 });
  }
});

test('Size sorts by content bytes with a legacy fallback and unknown sizes last', () => {
  const rows = [
    { id: 'legacy', name: 'Alpha', total_bytes: 4620000 },
    { id: 'padded', name: 'Bravo', total_bytes: 4653056, content_size: 4608003 },
    { id: 'unknown', name: 'Charlie', total_bytes: 0 },
    { id: 'empty', name: 'Delta', total_bytes: 0, content_size: 0 },
  ];
  assert.deepEqual(sortedIds(rows, { key: 'size', dir: 1 }), ['empty', 'padded', 'legacy', 'unknown']);
  assert.deepEqual(sortedIds(rows, { key: 'size', dir: -1 }), ['legacy', 'padded', 'empty', 'unknown']);
});

for (const [key, field] of [['added', 'added_at'], ['completed', 'completed_at']]) {
  test(`${key} sorts numeric dates including epoch zero and keeps missing dates last`, () => {
    const rows = [
      { id: 'late', name: 'A', [field]: 10 },
      { id: 'nan', name: 'C', [field]: NaN },
      { id: 'epoch', name: 'Z', [field]: 0 },
      { id: 'missing', name: 'B' },
      { id: 'null', name: 'A', [field]: null },
      { id: 'early', name: 'M', [field]: 2 },
      { id: 'infinite', name: 'D', [field]: Infinity },
      { id: 'string', name: 'E', [field]: '10' },
    ];
    const missingIds = ['null', 'missing', 'nan', 'infinite', 'string'];
    assert.equal(sortGetter(key)(rows[0]), 10);
    assert.equal(sortGetter(key)(rows[2]), 0);
    assert.deepEqual(sortedIds(rows, { key, dir: 1 }), ['epoch', 'early', 'late', ...missingIds]);
    assert.deepEqual(sortedIds(rows, { key, dir: -1 }), ['late', 'early', 'epoch', ...missingIds]);
  });

  test(`${key} date ties use ascending name and preserve input order for equal names`, () => {
    const rows = [
      { id: 'later-name', name: 'Bravo', [field]: 10 },
      { id: 'first', name: 'Alpha', [field]: 10 },
      { id: 'second', name: 'Alpha', [field]: 10 },
    ];
    for (const dir of [1, -1]) {
      assert.deepEqual(sortedIds(rows, { key, dir }), ['first', 'second', 'later-name']);
    }
  });
}

for (const [key, field] of [['ratio', 'ratio_milli'], ['seeds', 'seeds'], ['queue', 'queue_position']]) {
  test(`${key} distinguishes zero from a missing value`, () => {
    const rows = [
      { id: 'missing', name: 'Alpha', [field]: null },
      { id: 'positive', name: 'Bravo', [field]: 2 },
      { id: 'zero', name: 'Charlie', [field]: 0 },
    ];
    assert.equal(sortGetter(key)(rows[2]), 0);
    assert.deepEqual(sortedIds(rows, { key, dir: 1 }), ['zero', 'positive', 'missing']);
    assert.deepEqual(sortedIds(rows, { key, dir: -1 }), ['positive', 'zero', 'missing']);
  });
}

test('a hidden column remains a valid sort key', () => {
  const columns = toggleColumn(defaultColumns(), 'added');
  const sort = normalizeSort({ key: 'added', dir: -1 });
  const rows = [{ id: 'old', name: 'A', added_at: 20 }, { id: 'new', name: 'Z', added_at: 30 }];
  assert.ok(!isVisible(columns, sort.key));
  assert.deepEqual(sortedIds(rows, sort), ['new', 'old']);
});
