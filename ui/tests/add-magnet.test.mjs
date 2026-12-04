import assert from 'node:assert/strict';
import { test } from 'node:test';
import { magnetAdd } from '../add-magnet.js';
import { fileSelection } from '../file-selection.js';

const uri = 'magnet:?xt=urn:btih:0000000000000000000000000000000000000001';
const file = { index: '2', path: 'Folder/a.txt', size: 2, priority: 'normal' };
const detail = (peers, ready = false) => ({
  detail: { name: 'Folder', awaiting_file_selection: true, has_metadata: ready, stats: { peers } },
});

function fake({ existingId, files = [], overrides = {} } = {}) {
  const calls = [];
  const defaults = {
    add_magnet_for_selection: () => ({ id: '7' }),
    get_magnet_files: () => files,
    get_detail: () => detail(0),
  };
  const flow = magnetAdd(async (cmd, args) => {
    calls.push({ cmd, args });
    return (overrides[cmd] ?? defaults[cmd])?.(args);
  }, existingId);
  return { flow, calls };
}

test('polls an uncached magnet until its verified file list becomes available', async () => {
  const updates = [detail(0), detail(3), detail(2, true)];
  const { flow, calls } = fake({ files: [file], overrides: { get_detail: () => updates.shift() } });
  await flow.start(uri, '/downloads', true);
  assert.equal(flow.phase, 'fetching');
  assert.deepEqual(await flow.poll(), { peers: 0 });
  assert.deepEqual(await flow.poll(), { peers: 3 });
  assert.deepEqual(await flow.poll(), { peers: 2, name: 'Folder', files: [{ ...file, path: ['Folder', 'a.txt'] }] });
  assert.equal(flow.phase, 'ready');
  assert.equal(await flow.poll(), undefined);
  assert.deepEqual(calls.map(({ cmd }) => cmd), [
    'add_magnet_for_selection', 'get_detail', 'get_detail', 'get_detail', 'get_magnet_files',
  ]);
  assert.deepEqual(calls[0].args, { uri, savePath: '/downloads', paused: true });
});

test('Add without choosing confirms all files before metadata arrives', async () => {
  const { flow, calls } = fake();
  await flow.start(uri, '/downloads', false);
  assert.equal(await flow.confirm({ paused: false }), true);
  assert.deepEqual(calls.at(-1), { cmd: 'confirm_file_selection', args: { id: '7', files: [], paused: false } });
  assert.equal(flow.phase, 'closed');
});

test('a reopened selection submits even 9999 skipped files in one batch, with no recheck or resume', async () => {
  const files = Array.from({ length: 10_000 }, (_, i) => ({ ...file, index: String(i * 2), path: `Folder/${i}.txt` }));
  const { flow, calls } = fake({ existingId: '7', files, overrides: { get_detail: () => detail(1, true) } });
  const result = await flow.poll();
  const selection = fileSelection(result.files);
  selection.setAll(false);
  assert.equal(await flow.confirm({ paused: true, selection }), false);
  selection.setChecked(selection.roots[0].children[1], true);
  selection.setPriority(selection.roots[0].children[1], 'high');
  assert.equal(await flow.confirm({ paused: true, selection }), true);
  assert.deepEqual(calls.map(({ cmd }) => cmd), ['get_detail', 'get_magnet_files', 'confirm_file_selection']);
  assert.deepEqual(calls[2].args, {
    id: '7', paused: true, files: files.map(({ index }) => [index, index === '2' ? 'high' : 'skip']),
  });
});

test('Cancel removes the hold even while polling and ignores the stale result', async () => {
  const reply = Promise.withResolvers();
  const { flow, calls } = fake({ existingId: '7', overrides: { get_detail: () => reply.promise } });
  const poll = flow.poll();
  assert.equal(await flow.poll(), undefined);
  assert.equal(await flow.cancel(), true);
  reply.resolve(detail(1, true));
  assert.equal(await poll, undefined);
  assert.deepEqual(calls.at(-1), { cmd: 'cancel_file_selection', args: { id: '7' } });
  assert.equal(flow.phase, 'closed');
});

test('a failed file-list read can be retried without adding a duplicate', async () => {
  let attempts = 0;
  const { flow, calls } = fake({ overrides: {
    get_detail: () => detail(1, true),
    get_magnet_files: () => {
      if (++attempts === 1) throw new Error('disconnected');
      return [file];
    },
  } });
  await flow.start(uri, '/downloads', false);
  await assert.rejects(flow.poll(), /disconnected/);
  assert.equal(flow.phase, 'retry');
  flow.retry();
  assert.equal((await flow.poll()).files.length, 1);
  assert.equal(flow.phase, 'ready');
  assert.equal(calls.filter(({ cmd }) => cmd === 'add_magnet_for_selection').length, 1);
});

test('a failed confirmation retains the selection and allows another batch', async () => {
  let attempts = 0;
  const { flow, calls } = fake({ existingId: '7', files: [file], overrides: {
    get_detail: () => detail(1, true),
    confirm_file_selection: () => {
      if (++attempts === 1) throw new Error('disconnected');
    },
  } });
  const selection = fileSelection((await flow.poll()).files);
  selection.setPriority(selection.roots[0].children[0], 'high');
  await assert.rejects(flow.confirm({ paused: false, selection }), /disconnected/);
  assert.equal(flow.phase, 'ready');
  selection.setPriority(selection.roots[0].children[0], 'normal');
  assert.equal(await flow.confirm({ paused: false, selection }), true);
  assert.deepEqual(calls.filter(({ cmd }) => cmd === 'confirm_file_selection').map(({ args }) => args.files), [
    [['2', 'high']], [],
  ]);
});

test('a lost confirmation response is reconciled against the persisted state', async () => {
  const { flow } = fake({ existingId: '7', overrides: {
    get_detail: () => ({ detail: { awaiting_file_selection: false } }),
    confirm_file_selection: () => { throw new Error('disconnected'); },
  } });
  assert.equal(await flow.confirm({ paused: false }), true);
  assert.equal(flow.phase, 'closed');
});

test('a lost cancellation response is reconciled when the entry is gone', async () => {
  const { flow } = fake({ existingId: '7', overrides: {
    get_detail: () => ({ detail: null }),
    cancel_file_selection: () => { throw new Error('disconnected'); },
  } });
  assert.equal(await flow.cancel(), true);
  assert.equal(flow.phase, 'closed');
});

test('confirmation reports the failure when another client removed the hold', async () => {
  const { flow } = fake({ existingId: '7', overrides: {
    get_detail: () => ({ detail: null }),
    confirm_file_selection: () => { throw new Error('torrent not found'); },
  } });
  await assert.rejects(flow.confirm({ paused: false }), /torrent not found/);
  assert.equal(flow.phase, 'resolved');
});

test('cancellation reports the failure when another client released the hold', async () => {
  const { flow } = fake({ existingId: '7', overrides: {
    get_detail: () => ({ detail: { awaiting_file_selection: false } }),
    cancel_file_selection: () => { throw new Error('not awaiting file selection'); },
  } });
  await assert.rejects(flow.cancel(), /not awaiting file selection/);
  assert.equal(flow.phase, 'resolved');
});
