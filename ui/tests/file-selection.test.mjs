import assert from 'node:assert/strict';
import { test } from 'node:test';
import { batchFileSelection, batchFileSelectionSubmission, fileSelection, pagedFileSelection } from '../file-selection.js';

const files = [
  { index: '0', path: ['Pack', 'a.iso'], size: 10 },
  { index: '2', path: ['Pack', 'Extras', 'b.iso'], size: 20 },
  { index: '3', path: ['Pack', 'Extras', 'c.txt'], size: 30 },
];

test('batch warning visibility and the whole-torrent Danger default are independent', () => {
  const warning = {
    risk: 'danger', flagged_indices: [[0, 'danger']], flagged_files: 121, danger_files: 121,
    indices_truncated: true, reasons: ['double_extension'], samples: [],
  };
  const hidden = batchFileSelection('verified', warning, { warn_suspicious_files: false });
  assert.equal(hidden.warning, undefined);
  assert.deepEqual(batchFileSelectionSubmission(hidden).submission(), {
    files: [], selectionRules: {
      infoHash: 'verified', defaultWanted: true, edits: [], dangerSelection: { afterEdits: 0, wanted: false },
    },
  });
  const seen = batchFileSelection('verified', warning, { skip_suspicious_files: false });
  assert.equal(seen.warning.flagged_indices, undefined);
  assert.equal(seen.warning.index_count, 1);
  assert.equal(seen.warning.danger_files, 121);
  assert.equal(batchFileSelectionSubmission(seen), undefined);
});

test('preserves metainfo indices and collapses directories independently of selection', () => {
  const tree = fileSelection(files);
  const [pack] = tree.roots;
  const [a, extras] = pack.children;
  assert.equal(pack.size, 60);
  assert.equal(extras.size, 50);
  assert.deepEqual(tree.visible(new Set([pack])), [pack, a, extras]);
  assert.deepEqual(tree.visible(new Set([pack, extras])).map((node) => node.index), [undefined, '0', undefined, '2', '3']);
});

test('folder checkboxes aggregate descendants and setting a folder priority applies to all of them', () => {
  const tree = fileSelection(files);
  const [pack] = tree.roots;
  const [, extras] = pack.children;
  tree.setPriority(extras.children[0], 'high');
  tree.setChecked(extras.children[1], false);
  assert.deepEqual(tree.state(pack), { count: 3, checked: 'mixed', priority: 'mixed' });
  assert.deepEqual(tree.payload(), [['2', 'high'], ['3', 'skip']]);
  tree.setChecked(extras, false);
  assert.deepEqual(tree.state(extras), { count: 2, checked: false, priority: 'skip' });
  tree.setChecked(extras, true);
  assert.deepEqual(tree.state(extras), { count: 2, checked: true, priority: 'mixed' });
  assert.deepEqual(tree.payload(), [['2', 'high']]);
  tree.setChecked(extras.children[1], false);
  tree.setPriority(extras, 'low');
  assert.deepEqual(tree.state(extras), { count: 2, checked: true, priority: 'low' });
  assert.deepEqual(tree.payload(), [['2', 'low'], ['3', 'low']]);
});

test('case-insensitive substring filtering expands only matching paths and preserves hidden selection', () => {
  const tree = fileSelection(files);
  const [pack] = tree.roots;
  const [, extras] = pack.children;
  const [b, c] = extras.children;
  assert.deepEqual(tree.visible(new Set(), 'XTRAS/B'), [pack, extras, b]);
  assert.deepEqual(tree.visible(new Set(), 'xtras', new Set([extras])), [pack, extras]);
  assert.deepEqual(tree.visible(new Set(), 'xtras'), [pack, extras, b, c]);
  assert.deepEqual(tree.visible(new Set(), 'missing'), []);
  tree.setChecked(extras, false);
  assert.deepEqual(tree.summary, { selected: 1, count: 3, size: 10, total: 60 });
});

test('Add requires a file selection, including for zero-byte content', () => {
  const tree = fileSelection([...files, { index: '7', path: ['empty'], size: 0 }]);
  tree.setAll(false);
  assert.equal(tree.canAdd, false);
  assert.deepEqual(tree.payload(), [['0', 'skip'], ['2', 'skip'], ['3', 'skip'], ['7', 'skip']]);
  tree.setChecked(tree.roots[1], true);
  assert.equal(tree.canAdd, true);
  assert.deepEqual(tree.summary, { selected: 1, count: 4, size: 0, total: 60 });
  tree.setAll(true);
  assert.deepEqual(tree.payload(), []);
  assert.equal(fileSelection([]).canAdd, false);
});

test('a confirmation sends priorities relative to normal', () => {
  const tree = fileSelection([
    { ...files[0], priority: 'skip' }, { ...files[1], priority: 'high' }, files[2],
  ]);
  assert.deepEqual(tree.payload(), [['0', 'skip'], ['2', 'high']]);
  tree.setAll(true);
  assert.deepEqual(tree.payload(), [['2', 'high']]);
});

test('paged counts and bytes include unseen files and preserve preferred priorities', () => {
  const selection = pagedFileSelection({ files_total: 10_000, total_size: 60_000, info_hash: 'hash' });
  const first = { index: '1', size: 10 };
  const later = { index: '751', size: 0 };
  selection.setPriority(first, 'high');
  selection.setPriority(later, 'low');
  selection.setChecked(first, false);
  assert.deepEqual(selection.summary, { selected: 9999, count: 10_000, size: 59_990, total: 60_000 });
  assert.deepEqual(selection.submission(), { files: [['1', 'skip'], ['751', 'low']] });
  selection.setAll(false);
  assert.equal(selection.canAdd, false);
  selection.setChecked(later, true);
  assert.equal(selection.canAdd, true);
  assert.deepEqual(selection.summary, { selected: 1, count: 10_000, size: 0, total: 60_000 });
  assert.deepEqual(selection.submission(), {
    files: [], skipDefault: { infoHash: 'hash', exceptions: [['751', 'low']] },
  });
  selection.setAll(true);
  assert.deepEqual(selection.submission(), { files: [['1', 'high'], ['751', 'low']] });
});

test('paged folder choices match components and remember file and folder priorities', () => {
  const selection = pagedFileSelection({ files_total: 121, total_size: 1000, info_hash: 'hash' });
  const first = { index: '0', path: ['pack', 'first'], size: 2 };
  const later = { index: '121', path: ['pack', 'sub', 'later'], size: 5 };
  const sibling = { index: '122', path: ['pack-other', 'sibling'], size: 3 };
  const folder = { ...first, folderDepth: 1 };
  selection.setPriority(folder, 'high');
  selection.setPriority(later, 'low');
  assert.deepEqual(selection.folderState(folder), { checked: true, priority: 'mixed' });
  selection.setChecked(folder, false);
  assert.equal(selection.priorityOf(first), 'skip');
  assert.equal(selection.priorityOf(later), 'skip');
  assert.equal(selection.priorityOf(sibling), 'normal');
  selection.setChecked(later, true);
  assert.equal(selection.folderState(folder).checked, null);
  selection.applySummary({ selected: 120, size: 998, folder: { selected: 1, count: 2 } }, folder);
  assert.deepEqual(selection.folderState(folder), { checked: 'mixed', priority: 'mixed' });
  assert.equal(selection.priorityOf(later), 'low');
  selection.setAll(true);
  assert.equal(selection.priorityOf(first), 'high');
  assert.equal(selection.priorityOf(later), 'low');
  assert.deepEqual(selection.summary, { selected: 121, count: 121, size: 1000, total: 1000 });
  selection.setPriority({ ...first, folderDepth: 0 }, 'low');
  assert.equal(selection.priorityOf(first), 'low');
  assert.equal(selection.priorityOf(sibling), 'low');
});
