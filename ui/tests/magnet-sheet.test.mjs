import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import { installSheetDom } from './fixtures/sheet-dom.js';

test('the primary magnet Add stays disabled until the file tree appears', { timeout: 5000 }, async () => {
  const root = installSheetDom();
  const calls = [];
  const detail = Promise.withResolvers();
  const requestedFiles = Promise.withResolvers();
  const files = Promise.withResolvers();
  globalThis.__TAURI__ = { core: { invoke: (cmd, args) => {
    calls.push({ cmd, args });
    if (cmd === 'add_magnet_for_selection') return Promise.resolve({ id: '1' });
    if (cmd === 'get_detail') return detail.promise;
    if (cmd === 'get_magnet_files') {
      requestedFiles.resolve();
      return files.promise;
    }
    return Promise.resolve(null);
  } } };
  const { ctx, ready } = await import('../api.js');
  const { addMagnetSheet } = await import('../sheets.js');
  await ready;
  ctx.settings = { download_dir: '/downloads', start_paused: true };
  const button = (label) => root.find((el) => el.tag === 'button' && el.textContent === label);
  addMagnetSheet(`magnet:?xt=urn:btih:${'1'.repeat(40)}`);
  assert.equal(button('Add').disabled, false);
  button('Add').click();
  await new Promise(setImmediate);
  assert.equal(button('Add').disabled, true);
  assert.equal(button('Add without choosing').disabled, false);
  button('Add').click();
  assert.equal(calls.some(({ cmd }) => cmd === 'confirm_file_selection'), false);

  detail.resolve({ detail: { name: 'Example', awaiting_file_selection: true, has_metadata: true } });
  await requestedFiles.promise;
  assert.equal(button('Add').disabled, true);
  files.resolve([{ index: '0', path: 'example', size: 1024 }]);
  await new Promise(setImmediate);
  assert.ok(root.find((el) => el.role === 'tree'));
  assert.equal(button('Add').disabled, false);
  assert.equal(button('Add without choosing'), null);
  button('Add').click();
  await new Promise(setImmediate);
  assert.deepEqual(calls.at(-1), {
    cmd: 'confirm_file_selection',
    args: { id: '1', files: [], paused: true },
  });
  assert.equal(root.children.length, 0);
});

test('primary button accent styling applies only while enabled', async () => {
  const css = await readFile(new URL('../style.css', import.meta.url), 'utf8');
  const enabledAccent = /^\.btn\.primary:not\(:disabled\)\s*\{[^}]*background:\s*var\(--accent\)/m;
  const unconditionalAccent = /^\.btn\.primary\s*\{[^}]*background:\s*var\(--accent\)/m;
  assert.ok(enabledAccent.test(css) && !unconditionalAccent.test(css));
});
