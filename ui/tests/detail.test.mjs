import assert from 'node:assert/strict';
import { test } from 'node:test';

globalThis.document = { getElementById() {}, addEventListener() {} };
globalThis.window = { addEventListener() {} };
const calls = [];
const file = { index: '0', path: 'test' };
globalThis.__TAURI__ = { core: { invoke: async (cmd, args) => {
  calls.push([cmd, args]);
  return args.parts.files ? { parts: { files: [file] }, files_total: 100_000 } : {};
} } };
const { DetailPane } = await import('../detail.js');
const { ready } = await import('../api.js');
await ready;

test('the detail pane asks only for the visible tab and retains the file total', async () => {
  const pane = { id: '7', open: true, data: {}, render() {} };
  for (const tab of ['general', 'files', 'trackers', 'peers']) {
    pane.tab = tab;
    await DetailPane.prototype.poll.call(pane);
  }
  assert.deepEqual(calls, [
    ['get_detail', { id: '7', general: true, parts: {} }],
    ['get_detail', { id: '7', general: false, parts: { files: true } }],
    ['get_detail', { id: '7', general: true, parts: { trackers: true } }],
    ['get_detail', { id: '7', general: true, parts: { peers: true } }],
  ]);
  assert.deepEqual(pane.data.files, [file]);
  assert.equal(pane.data.filesTotal, 100_000);
});
