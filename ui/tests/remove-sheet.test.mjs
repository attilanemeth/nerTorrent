import assert from 'node:assert/strict';
import { test } from 'node:test';
import { installSheetDom } from './fixtures/sheet-dom.js';

test('removal releases the app while the request is pending', { timeout: 5000 }, async (t) => {
  const root = installSheetDom();
  const app = document.getElementById('app');
  const toasts = document.getElementById('toasts');
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const calls = [];
  let pending;
  globalThis.__TAURI__ = { core: { invoke: (cmd, args) => {
    calls.push({ cmd, args });
    return pending.promise;
  } } };
  const { ready } = await import('../api.js');
  const { removeSheet, sheetOpen } = await import('../sheets.js');
  await ready;

  for (const deleteFiles of [false, true]) {
    const rows = deleteFiles
      ? [{ id: '1', name: 'First' }, { id: '2', name: 'Second' }]
      : [{ id: '3', name: 'Example' }];
    calls.length = 0;
    toasts.replaceChildren();
    pending = Promise.withResolvers();
    const done = Promise.withResolvers();
    let refreshes = 0;
    removeSheet(rows, () => { refreshes++; done.resolve(); });
    assert.equal(app.inert, true);
    root.find((el) => el.tag === 'input').checked = deleteFiles;
    const confirm = root.find((el) => el.tag === 'button' && el.textContent === 'Remove');
    confirm.click();
    confirm.click();

    assert.equal(app.inert, false);
    assert.equal(sheetOpen(), false);
    assert.equal(root.children.length, 0);
    assert.equal(document.activeElement, document.getElementById('viewport'));
    assert.equal(refreshes, 0);
    assert.deepEqual(calls, [{ cmd: 'remove', args: { ids: rows.map((row) => row.id), deleteFiles } }]);
    assert.match(toasts.textContent, /^Removing /);
    t.mock.timers.tick(15000);
    assert.match(toasts.textContent, /^Removing /);

    if (deleteFiles) pending.reject(new Error('Could not remove the second torrent'));
    else pending.resolve();
    await done.promise;
    assert.equal(refreshes, 1);
    assert.equal(calls.length, 1);
    assert.doesNotMatch(toasts.textContent, /Removing /);
    const error = toasts.find((el) => el.className === 'toast error');
    assert.equal(error?.textContent, deleteFiles ? 'Could not remove the second torrent' : undefined);
  }
});
