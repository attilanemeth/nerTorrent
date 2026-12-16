import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import { installSheetDom, useHttpSheetTransport } from './fixtures/sheet-dom.js';

const page = (files, next_cursor = null) => ({
  name: 'Example', files, files_total: next_cursor ? 121 : files.length,
  total_size: next_cursor ? 2048 : 1024, info_hash: 'magnet-hash', single_file: false, next_cursor,
});
const root = installSheetDom();
let send;
globalThis.__TAURI__ = { core: { invoke: (cmd, args) => send(cmd, args) } };

test('the primary magnet Add stays disabled until the file tree appears', { timeout: 5000 }, async () => {
  const calls = [];
  const detail = Promise.withResolvers();
  const requestedFiles = Promise.withResolvers();
  const files = Promise.withResolvers();
  send = (cmd, args) => {
    calls.push({ cmd, args });
    if (cmd === 'add_magnet_for_selection') return Promise.resolve({ id: '1' });
    if (cmd === 'get_detail') return detail.promise;
    if (cmd === 'get_magnet_files') {
      requestedFiles.resolve();
      return files.promise;
    }
    return Promise.resolve(null);
  };
  const { ctx, ready } = await import('../api.js');
  const { addLinkSheet } = await import('../sheets.js');
  await ready;
  ctx.settings = { download_dir: '/downloads', start_paused: true };
  const button = (label) => root.find((el) => el.tag === 'button' && el.textContent === label);
  addLinkSheet(`magnet:?xt=urn:btih:${'1'.repeat(40)}`);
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
  files.resolve(page([{ index: '0', path: ['example'], size: 1024 }]));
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

for (const mutation of ['Add', 'Cancel']) {
  test(`an in-flight magnet page cannot reopen the sheet after ${mutation}`, { timeout: 5000 }, async () => {
    const calls = [];
    const firstLoaded = Promise.withResolvers();
    const late = Promise.withResolvers();
    send = async (cmd, args) => {
      calls.push({ cmd, args });
      if (cmd === 'get_detail') return { detail: { awaiting_file_selection: true, has_metadata: true } };
      if (cmd === 'get_magnet_files') {
        if (args.page.cursor) return late.promise;
        firstLoaded.resolve();
        return page([{ index: '1', path: ['first'], size: 1024 }], '121');
      }
    };
    const { ctx, ready } = await import('../api.js');
    const { addLinkSheet } = await import('../sheets.js');
    await ready;
    ctx.settings = { download_dir: '/downloads', start_paused: true };
    const button = (label) => root.find((el) => el.tag === 'button' && el.textContent === label);
    addLinkSheet('', undefined, { id: '2', save_path: '/downloads', name: 'Example' });
    await firstLoaded.promise;
    await new Promise(setImmediate);
    assert.equal(calls.filter(({ cmd }) => cmd === 'get_magnet_files').length, 1);
    button('Show more').click();
    const detachedRows = root.find((el) => el.role === 'rowgroup');
    assert.deepEqual(calls.at(-1).args.page, { cursor: '121', infoHash: 'magnet-hash', filter: '' });
    button(mutation).click();
    await new Promise(setImmediate);
    assert.equal(root.children.length, 0);
    const [originalRow] = detachedRows.children;
    assert.ok(originalRow);
    late.resolve(page([{ index: '121', path: ['late'], size: 1024 }]));
    await new Promise(setImmediate);
    assert.equal(root.children.length, 0);
    assert.equal(button('Add'), null);
    assert.equal(detachedRows.children.length, 1);
    assert.equal(detachedRows.children[0] === originalRow, true);
    assert.match(detachedRows.textContent, /first/);
    assert.equal(calls.at(-1).cmd, mutation === 'Add' ? 'confirm_file_selection' : 'cancel_file_selection');
  });
}

test('a paged magnet cannot be added while its only folder is deselected', { timeout: 5000 }, async () => {
  const firstLoaded = Promise.withResolvers();
  const stats = Promise.withResolvers();
  const calls = [];
  send = async (cmd, args) => {
    calls.push({ cmd, args });
    if (cmd === 'get_detail') return { detail: { awaiting_file_selection: true, has_metadata: true } };
    if (cmd === 'get_magnet_files') {
      firstLoaded.resolve();
      return page(Array.from({ length: 120 }, (_, i) => ({
        index: String(i), path: ['only-folder', `file-${i}`], size: 1,
      })), '120');
    }
    if (cmd === 'magnet_selection_summary') return stats.promise;
  };
  const { ctx, ready } = await import('../api.js');
  const { addLinkSheet } = await import('../sheets.js');
  await ready;
  ctx.settings = { download_dir: '/downloads', start_paused: true };
  const button = (label) => root.find((el) => el.tag === 'button' && el.textContent === label);
  addLinkSheet('', undefined, { id: '3', save_path: '/downloads', name: 'Example' });
  await firstLoaded.promise;
  await new Promise(setImmediate);
  assert.equal(button('Add').disabled, false);

  const folder = root.find((el) => el['aria-label'] === 'Select folder only-folder');
  folder.checked = false;
  folder.dispatchEvent(new Event('change'));
  assert.equal(button('Add').disabled, true, 'Add must wait for the full selection count');
  assert.deepEqual(calls.at(-1), {
    cmd: 'magnet_selection_summary',
    args: { id: '3', rules: {
      infoHash: 'magnet-hash', defaultWanted: true,
      edits: [{ index: '0', folderDepth: 1, wanted: false }],
    } },
  });
  stats.resolve({ selected: 0, size: 0 });
  await new Promise(setImmediate);
  assert.equal(button('Add').disabled, true);
  assert.match(root.textContent, /0 of 121 files/);
  button('Add').click();
  assert.equal(calls.some(({ cmd }) => cmd === 'confirm_file_selection'), false);

  button('Cancel').click();
  await new Promise(setImmediate);
  assert.equal(root.children.length, 0);
});

test('a new browser magnet refreshes Start paused and a held magnet uses its saved state', async (t) => {
  const refresh = Promise.withResolvers();
  const calls = [];
  let settingsReads = 0;
  await useHttpSheetTransport(t, (url, init) => {
    const cmd = url.split('/').at(-1);
    calls.push({ cmd, args: JSON.parse(init.body) });
    if (cmd === 'get_session_settings') {
      settingsReads += 1;
      return settingsReads === 1 ? Response.json({ download_dir: '/downloads', start_paused: false }) : refresh.promise;
    }
    if (cmd === 'add_magnet_for_selection') return Response.json({ id: '2' });
    if (cmd === 'get_detail') return Response.json({ detail: { awaiting_file_selection: true, has_metadata: false } });
    return Response.json(null);
  });
  const { ctx, invoke } = await import('../api.js');
  const { addLinkSheet } = await import('../sheets.js');
  const { loadWebSettings } = await import('../webprefs.js');
  const uri = `magnet:?xt=urn:btih:${'1'.repeat(40)}`;
  const button = (label) => root.find((el) => el.tag === 'button' && el.textContent === label);
  const checkbox = () => root.find((el) => el.type === 'checkbox');

  await loadWebSettings(invoke, ctx);
  assert.equal(ctx.settings.start_paused, false);
  addLinkSheet(uri);
  assert.equal(root.children.length, 0);
  assert.equal(settingsReads, 2);
  refresh.resolve(Response.json({ download_dir: '/downloads', start_paused: true }));
  await new Promise(setImmediate);
  assert.equal(checkbox().checked, true);
  checkbox().checked = false;
  button('Add').click();
  await new Promise(setImmediate);
  assert.deepEqual(calls.find(({ cmd }) => cmd === 'add_magnet_for_selection'), {
    cmd: 'add_magnet_for_selection', args: { uri, paused: false },
  });
  button('Cancel').click();
  await new Promise(setImmediate);
  assert.equal(root.children.length, 0);

  addLinkSheet('', undefined, { id: '2', name: 'Pending magnet', save_path: '/downloads', state: 'fetching_metadata' });
  assert.equal(checkbox().checked, false);
  assert.equal(settingsReads, 2);
  button('Add without choosing').click();
  await new Promise(setImmediate);
  assert.deepEqual(calls.at(-1), {
    cmd: 'confirm_file_selection', args: { id: '2', files: [], paused: false },
  });
  assert.equal(root.children.length, 0);
});

test('primary button accent styling applies only while enabled', async () => {
  const css = await readFile(new URL('../style.css', import.meta.url), 'utf8');
  const enabledAccent = /^\.btn\.primary:not\(:disabled\)\s*\{[^}]*background:\s*var\(--accent\)/m;
  const unconditionalAccent = /^\.btn\.primary\s*\{[^}]*background:\s*var\(--accent\)/m;
  assert.ok(enabledAccent.test(css) && !unconditionalAccent.test(css));
});

test('held-magnet metadata displays a warning and carries the initial skip into confirmation', async () => {
  const metadataRequested = Promise.withResolvers();
  send = async (cmd, args) => {
    if (cmd === 'get_detail') return { detail: { awaiting_file_selection: true, has_metadata: true } };
    if (cmd === 'get_magnet_files') {
      metadataRequested.resolve();
      return {
      ...page([
        { index: '0', path: ['movie.mkv'], size: 1023 },
        { index: '1', path: ['open.lnk'], size: 1, flag: 'shortcut', risk: 'danger' },
      ]),
      content_warning: {
        risk: 'danger', media: true, flagged_files: 1, reasons: ['shortcut'], samples: [
          { index: '1', path: 'open.lnk', reason: 'shortcut', risk: 'danger' },
        ], flagged_indices: [[1, 'danger']], danger_files: 1, danger_size: 1,
      },
      };
    }
    if (cmd === 'confirm_file_selection') assert.deepEqual(args.files, [['1', 'skip']]);
  };
  const { ctx } = await import('../api.js');
  const { addLinkSheet } = await import('../sheets.js');
  ctx.settings = { download_dir: '/downloads' };
  const button = (label) => root.find((el) => el.tag === 'button' && el.textContent === label);
  addLinkSheet('', undefined, { id: '4', save_path: '/downloads' });
  assert.equal(root.find((el) => el.className === 'content-warning'), null);
  await metadataRequested.promise;
  await new Promise(setImmediate);
  assert.match(root.find((el) => el.className === 'content-warning').textContent, /Windows shortcut \(\.lnk\)/);
  button('Add').click();
  await new Promise(setImmediate);
  assert.equal(root.children.length, 0);
});
