import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  NO_FILTER, addLabels, allLabels, applyFilter, compareRows, filterBarState, labelUnion, labelsSortKey, labelsText,
  stateCounts, visibleSelection,
} from '../filter.js';
import { listViewMenuItems } from '../layout.js';

const row = (id, name, state, labels = []) => ({ id, name, state, labels });
const rows = [
  row('1', 'Debian ISO', 'downloading', ['linux', 'ISO']),
  row('2', 'Ubuntu', 'seeding', ['Linux']),
  row('3', 'Holiday video', 'paused'),
  row('4', 'Broken', 'error', ['iso']),
  row('5', 'Meta', 'fetching_metadata'),
  row('6', 'Verify', 'checking', ['zeta']),
];
const ids = (list) => list.map((r) => r.id);

test('state filters group engine states; All keeps every row', () => {
  assert.deepEqual(ids(applyFilter(rows, NO_FILTER)), ['1', '2', '3', '4', '5', '6']);
  assert.deepEqual(ids(applyFilter(rows, { ...NO_FILTER, state: 'downloading' })), ['1', '5']);
  assert.deepEqual(ids(applyFilter(rows, { ...NO_FILTER, state: 'seeding' })), ['2']);
  assert.deepEqual(ids(applyFilter(rows, { ...NO_FILTER, state: 'checking' })), ['6']);
  assert.deepEqual(ids(applyFilter(rows, { ...NO_FILTER, state: 'paused' })), ['3']);
  assert.deepEqual(ids(applyFilter(rows, { ...NO_FILTER, state: 'error' })), ['4']);
});

test('label filter ignores case; name search is a trimmed case-insensitive substring', () => {
  assert.deepEqual(ids(applyFilter(rows, { ...NO_FILTER, label: 'LINUX' })), ['1', '2']);
  assert.deepEqual(ids(applyFilter(rows, { ...NO_FILTER, query: '  ISO ' })), ['1']);
  assert.deepEqual(ids(applyFilter(rows, { state: 'downloading', label: 'iso', query: 'deb' })), ['1']);
  assert.deepEqual(ids(applyFilter(rows, { ...NO_FILTER, query: 'nothing' })), []);
});

test('counts follow the label and name filters but not the state filter', () => {
  assert.deepEqual(stateCounts(rows, NO_FILTER), { all: 6, downloading: 2, seeding: 1, checking: 1, paused: 1, error: 1 });
  assert.deepEqual(stateCounts(rows, { state: 'paused', label: 'linux', query: '' }),
    { all: 2, downloading: 1, seeding: 1, checking: 0, paused: 0, error: 0 });
});

test('allLabels is unique ignoring case (first spelling) and sorted ignoring case', () => {
  assert.deepEqual(allLabels(rows), ['ISO', 'linux', 'zeta']);
  assert.deepEqual(allLabels([row('1', 'a', 'paused', ['b', 'A', 'a', 'C'])]), ['A', 'b', 'C']);
  assert.deepEqual(allLabels([]), []);
});

function pickLabelAfterSnapshot(nextRows) {
  let currentRows = [
    row('1', 'Debian ISO', 'downloading', ['Linux']),
    row('2', 'Ubuntu ISO', 'downloading'),
    row('3', 'Fedora', 'downloading'),
    row('4', 'Arch ISO', 'paused'),
  ];
  const filter = { state: 'downloading', label: '', query: 'iso' };
  let firstRender;
  const [, labelMenu] = listViewMenuItems({
    columns: [], ...filterBarState(currentRows, filter), setLabelFilter: (value) => {
      filter.label = value;
      const { label, counts } = filterBarState(currentRows, filter);
      filter.label = label;
      firstRender = { filter, counts, visible: ids(applyFilter(currentRows, filter)) };
    },
  });
  const pickLinux = labelMenu.sub.find((item) => item.label === 'Linux').run;
  currentRows = nextRows(currentRows);
  pickLinux();
  return firstRender;
}

test('an open menu choice resolves to the current spelling after a snapshot changes case', () => {
  const render = pickLabelAfterSnapshot(([debian, ...rest]) => [{ ...debian, labels: ['LINUX'] }, ...rest]);
  assert.deepEqual(render, {
    filter: { state: 'downloading', label: 'LINUX', query: 'iso' },
    counts: { all: 1, downloading: 1, seeding: 0, checking: 0, paused: 0, error: 0 },
    visible: ['1'],
  });
});

test('a vanished menu choice restores rows and state counts on the first render', () => {
  const render = pickLabelAfterSnapshot(([, ...rest]) => [
    { id: '1', name: 'Debian ISO', state: 'downloading' }, ...rest,
  ]);
  assert.deepEqual(render, {
    filter: { state: 'downloading', label: '', query: 'iso' },
    counts: { all: 3, downloading: 2, seeding: 0, checking: 0, paused: 1, error: 0 },
    visible: ['1', '2'],
  });
});

test('labelUnion keeps first-seen order and drops case-insensitive duplicates', () => {
  assert.deepEqual(labelUnion(rows.slice(0, 2)), ['linux', 'ISO']);
  assert.deepEqual(labelUnion([rows[1], rows[0], rows[3]]), ['Linux', 'ISO']);
  assert.deepEqual(labelUnion([rows[2]]), []);
});

test('addLabels splits on commas, trims, and skips blanks and duplicates', () => {
  assert.deepEqual(addLabels(['a'], ' b , A,, c '), ['a', 'b', 'c']);
  assert.deepEqual(addLabels([], '   '), []);
});

test('labels column text and sort key', () => {
  assert.equal(labelsText(rows[0]), 'linux, ISO');
  assert.equal(labelsText(rows[2]), null);
  assert.equal(labelsSortKey(rows[0]), 'linux, iso');
  assert.equal(labelsSortKey({ name: 'x' }), null);
});

test('sorting by labels puts unlabelled rows last in both directions', () => {
  const get = labelsSortKey;
  const sorted = (dir) => ids([...rows].sort((a, b) => compareRows(a, b, get, dir)));
  const asc = sorted(1), desc = sorted(-1);
  assert.deepEqual(asc.slice(-2), ['3', '5'], 'unknowns last, ordered by name');
  assert.deepEqual(desc.slice(-2), ['3', '5']);
  assert.deepEqual(asc.slice(0, 4), ['4', '2', '1', '6']);
  assert.deepEqual(desc.slice(0, 4), ['6', '1', '2', '4']);
});

test('only visible selected ids are acted on', () => {
  const selected = new Set(['1', '3', '9']);
  assert.deepEqual(visibleSelection(selected, ['3', '2', '1']), ['3', '1']);
  assert.deepEqual(visibleSelection(selected, []), []);
});
