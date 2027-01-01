import assert from 'node:assert/strict';
import { test } from 'node:test';
import { COLUMNS, PHONE_COLUMN_KEYS, defaultColumns, moveColumnBefore, resizeColumn, toggleColumn, visibleColumns } from '../torrent-columns.js';
import { createRow, updateRow } from '../torrent-row.js';
import { installSheetDom } from './fixtures/sheet-dom.js';
import { canPause, canResume, presentationState } from '../util.js';
import { NO_FILTER, applyFilter, stateCounts } from '../filter.js';
import { applyChanges } from '../diff.js';

installSheetDom();

const sample = {
  id: 7, name: 'Example', labels: ['Linux', 'Video'], total_bytes: 2048,
  progress: 275000, state: 'downloading', download_rate: 1024, upload_rate: 512,
  peers: 8, eta_secs: 30, added_at: 0, completed_at: null,
  ratio_milli: 0, seeds: 0, queue_position: 0,
};
const keys = (row) => row.children.map((el) => el.dataset.key);
const cell = (row, key) => row.children.find((el) => el.dataset.key === key);
const classes = (el) => el.className.split(' ');

test('cells follow the visible column order and retain matching nodes when the layout changes', () => {
  const row = createRow(sample.id);
  const initial = defaultColumns();
  const columns = visibleColumns(initial);
  updateRow(row, sample, columns, false);
  assert.deepEqual(keys(row), columns.map(({ key }) => key));
  assert.ok(row.children.every((el) => el.role === 'gridcell'));
  const original = new Map(row.children.map((el) => [el.dataset.key, el]));

  const changed = moveColumnBefore(toggleColumn(toggleColumn(initial, 'labels'), 'queue'), 'queue', 'size');
  const next = visibleColumns(changed);
  updateRow(row, sample, next, false);
  assert.deepEqual(keys(row), ['name', 'queue', 'size', 'progress', 'state', 'down', 'up', 'peers', 'eta', 'added']);
  for (const [key, el] of original) {
    if (key !== 'labels') assert.equal(cell(row, key), el);
  }
});

test('Size shows content bytes and falls back to piece bytes for older hosts', () => {
  const row = createRow(sample.id);
  const padded = { ...sample, total_bytes: 4653056 };
  for (const [torrent, expected] of [
    [{ ...padded, content_size: 4608003 }, '4.39 MiB'],
    [padded, '4.44 MiB'],
    [{ ...padded, content_size: 0 }, '0 B'],
    [{ ...sample, total_bytes: 0 }, '—'],
  ]) {
    updateRow(row, torrent, COLUMNS, false);
    const size = cell(row, 'size');
    assert.equal(size.textContent, expected);
    assert.equal(classes(size).includes('na'), expected === '—');
  }
});

test('new columns format local dates and distinguish zero from missing values', () => {
  const row = createRow(sample.id);
  updateRow(row, sample, COLUMNS, false);
  const epoch = new Date(0);
  const [year, month, day, hour, minute] = [
    epoch.getFullYear(), epoch.getMonth() + 1, epoch.getDate(), epoch.getHours(), epoch.getMinutes(),
  ].map((value) => String(value).padStart(2, '0'));
  assert.equal(cell(row, 'added').textContent, `${year}-${month}-${day} ${hour}:${minute}`);
  assert.equal(cell(row, 'added').title, epoch.toLocaleString(undefined, { dateStyle: 'full', timeStyle: 'long' }));
  assert.equal(cell(row, 'completed').title, undefined);
  assert.equal(cell(row, 'ratio').textContent, '0.00');
  assert.equal(cell(row, 'seeds').textContent, '0');
  assert.equal(cell(row, 'queue').textContent, '#1');
  for (const key of ['added', 'ratio', 'seeds', 'queue']) assert.ok(!classes(cell(row, key)).includes('na'));
  for (const key of ['ratio', 'seeds', 'queue']) assert.ok(classes(cell(row, key)).includes('r'));

  updateRow(row, { ...sample, added_at: null, completed_at: 0, ratio_milli: 1250, seeds: 12, queue_position: 3 }, COLUMNS, false);
  assert.equal(cell(row, 'added').title, undefined);
  assert.equal(cell(row, 'completed').textContent, `${year}-${month}-${day} ${hour}:${minute}`);
  assert.equal(cell(row, 'ratio').textContent, '1.25');
  assert.equal(cell(row, 'seeds').textContent, '12');
  assert.equal(cell(row, 'queue').textContent, '#4');

  updateRow(row, { ...sample, added_at: Infinity, completed_at: Number.MAX_VALUE, ratio_milli: null, seeds: null, queue_position: null }, COLUMNS, false);
  for (const key of ['added', 'completed', 'ratio', 'seeds', 'queue']) {
    assert.equal(cell(row, key).textContent, '—');
    assert.ok(classes(cell(row, key)).includes('na'));
  }
  assert.equal(cell(row, 'completed').title, undefined);
});

test('phone rows ignore desktop visibility and order and restore the desktop layout when widened', () => {
  const row = createRow(sample.id);
  const desktop = visibleColumns(toggleColumn(toggleColumn(defaultColumns(), 'state'), 'down'));
  updateRow(row, sample, desktop, false);
  const name = cell(row, 'name');
  updateRow(row, sample, desktop, true);
  assert.deepEqual(keys(row), PHONE_COLUMN_KEYS);
  assert.equal(cell(row, 'state').textContent, 'Downloading');
  assert.equal(cell(row, 'down').textContent, '1.00 KiB/s');
  assert.equal(cell(row, 'name'), name);
  updateRow(row, sample, desktop, false);
  assert.deepEqual(keys(row), desktop.map(({ key }) => key));
  assert.equal(cell(row, 'name'), name);
});

test('snapshots and width changes keep row and cell identity without moving cells', () => {
  const row = createRow(sample.id);
  const parent = document.createElement('div');
  parent.append(row);
  row.setAttribute('aria-selected', 'true');
  const initial = defaultColumns();
  const columns = visibleColumns(initial);
  updateRow(row, sample, columns, false);
  const children = [...row.children];
  row.insertBefore = () => assert.fail('moved a cell with the same column order');
  row.replaceChildren = () => assert.fail('replaced cells with the same column order');
  updateRow(row, { ...sample, progress: 995000, download_rate: 0 }, columns, false);
  updateRow(row, { ...sample, progress: 1000000, download_rate: 2048 }, visibleColumns(resizeColumn(initial, 'down', 108)), false);
  assert.equal(parent.firstChild, row);
  assert.equal(row.id, 'row-7');
  assert.equal(row.dataset.id, sample.id);
  assert.equal(row['aria-selected'], 'true');
  row.children.forEach((el, index) => assert.equal(el, children[index]));
  assert.equal(cell(row, 'progress').querySelector('.pct').textContent, '100%');
  assert.equal(cell(row, 'down').textContent, '2.00 KiB/s');
});

test('warning and move note stay in the name cell across column and snapshot changes', () => {
  const row = createRow(sample.id);
  const state = defaultColumns();
  const pending = { ...sample, content_risk: 'danger', complete_path: '/finished' };
  updateRow(row, pending, visibleColumns(state), false);
  const name = cell(row, 'name');
  const warning = name.querySelector('.content-glyph');
  const note = name.querySelector('.move-note');
  assert.equal(warning.hidden, false);
  assert.equal(warning.dataset.risk, 'danger');
  assert.equal(note.hidden, false);
  assert.equal(note.textContent, 'Moves to /finished when complete');
  assert.ok(classes(row).includes('has-move-note'));

  const columns = visibleColumns(moveColumnBefore(state, 'added', 'labels'));
  updateRow(row, { ...pending, move_error: 'Disk full' }, columns, false);
  assert.equal(cell(row, 'name'), name);
  assert.equal(name.querySelector('.content-glyph'), warning);
  assert.equal(name.querySelector('.move-note'), note);
  assert.equal(note.textContent, 'Move failed: Disk full');
  assert.ok(classes(note).includes('err'));
  assert.equal(row['aria-description'], 'Move failed: Disk full\nMoves to /finished when complete');

  updateRow(row, sample, columns, true);
  assert.equal(warning.hidden, true);
  assert.equal(note.hidden, true);
  assert.ok(!classes(row).includes('has-move-note'));
  assert.equal(row['aria-description'], undefined);
});

test('verification patches update table status without changing paused action intent', () => {
  const el = createRow(sample.id);
  let snapshot = { version: '1', torrents: { 7: { row: { ...sample, state: 'paused', progress: 0 } } } };
  const patch = (version, row) => {
    snapshot = applyChanges(snapshot, { base_version: snapshot.version, version,
      torrents: { 7: { changed: { row } } } });
    const current = snapshot.torrents[7].row;
    updateRow(el, current, COLUMNS, false);
    return current;
  };
  for (const [version, verification, label] of [
    ['2', 'queued', 'Queued for verification'], ['3', 'checking', 'Checking'], ['4', 'idle', 'Paused'],
  ]) {
    const row = patch(version, { verification });
    assert.equal(cell(el, 'state').textContent, label);
    assert.equal(canPause(row), false, 'checking must not turn a paused torrent into a Pause action');
    assert.equal(canResume(row), true, 'Resume remains an explicit transfer opt-in');
    assert.equal(row.state, 'paused');
    if (verification !== 'idle') {
      assert.equal(cell(el, 'eta').textContent, '—');
      assert.equal(applyFilter([row], { ...NO_FILTER, state: 'checking' }).length, 1);
      assert.equal(stateCounts([row], NO_FILTER).paused, 0);
    } else {
      assert.equal(applyFilter([row], { ...NO_FILTER, state: 'paused' }).length, 1);
    }
  }
  const failed = patch('5', { verification: 'checking', state: 'error', error: 'Disk unavailable' });
  assert.equal(cell(el, 'state').textContent, 'Error');
  assert.equal(stateCounts([failed], NO_FILTER).checking, 0);
  const moved = patch('6', { state: 'moving', error: null });
  assert.equal(cell(el, 'state').textContent, 'Moving');
  assert.equal(presentationState(moved), 'moving');
});

test('verification queue and active check are distinct at zero progress and fallback stays compatible', () => {
  const el = createRow(sample.id);
  const stateColumn = COLUMNS.find(({ key }) => key === 'state');
  const queued = { ...sample, state: 'queued', verification: 'queued', progress: 0 };
  const checking = { ...queued, verification: 'checking' };
  for (const [row, label] of [
    [queued, 'Queued for verification'], [checking, 'Checking'],
    [{ ...sample, state: 'checking', progress: 0 }, 'Checking'],
    [{ ...sample, state: 'queued', progress: 0 }, 'Queued'],
    [{ ...sample, state: 'paused', progress: 0 }, 'Paused'],
  ]) {
    updateRow(el, row, COLUMNS, true);
    assert.equal(cell(el, 'state').textContent, label);
  }
  assert.notEqual(stateColumn.get(queued), stateColumn.get(checking));
  assert.equal(canPause(checking), true);
  assert.equal(canResume(checking), false);
  assert.equal(canResume({ ...checking, state: 'paused', awaiting_file_selection: true }), false);
});
