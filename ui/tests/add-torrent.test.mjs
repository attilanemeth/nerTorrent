import assert from 'node:assert/strict';
import { test } from 'node:test';
import { installSheetDom } from './fixtures/sheet-dom.js';

test('the add button is disabled until metainfo is available and after Select none', async () => {
  const root = installSheetDom();
  const calls = [];
  const preview = Promise.withResolvers();
  globalThis.__TAURI__ = { core: { invoke: (cmd, args) => {
    calls.push({ cmd, args });
    if (cmd === 'preview_torrent') return preview.promise;
    return Promise.resolve(null);
  } } };
  const { ctx, ready } = await import('../api.js');
  const { addFilesSheet } = await import('../sheets.js');
  await ready;
  ctx.settings = { download_dir: '/downloads', start_paused: true };
  addFilesSheet(['/tmp/example.torrent']);
  const button = (label) => root.find((el) => el.tag === 'button' && el.textContent === label);
  assert.equal(button('Add').disabled, true);
  const files = Array.from({ length: 10_000 }, (_, i) => ({ index: String(i), path: ['Folder', `test-${i}`], size: 1 }));
  preview.resolve({ total_size: files.length, files, info_hash: 'test-hash' });
  await new Promise(setImmediate);
  assert.equal(button('Add').disabled, false);
  const rows = root.find((el) => el.className === 'add-tree-rows');
  assert.ok(rows.children.length < 200);
  button('Show more').click();
  assert.ok(rows.children.length < 200);
  assert.equal(rows.children[0]['aria-label'], 'test-119');
  assert.equal(rows.children[0]['aria-level'], 2);
  assert.equal(rows.children[0]['aria-posinset'], 120);
  assert.equal(rows.children[0]['aria-setsize'], 10_000);
  button('Select none').click();
  assert.equal(button('Add').disabled, true);
  button('Add').click();
  assert.equal(calls.some(({ cmd }) => cmd === 'add_torrent_file'), false);
  button('Select all').click();
  assert.equal(button('Add').disabled, false);
  button('Add').click();
  await new Promise(setImmediate);
  assert.deepEqual(calls.at(-1), {
    cmd: 'add_torrent_file',
    args: { path: '/tmp/example.torrent', savePath: '/downloads', paused: true, filePriorities: [], previewInfoHash: 'test-hash' },
  });
  assert.equal(root.children.length, 0);
});
