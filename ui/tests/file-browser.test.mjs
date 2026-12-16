import assert from 'node:assert/strict';
import { test } from 'node:test';

import { installSheetDom } from './fixtures/sheet-dom.js';

installSheetDom(['toasts', 'menu-root']);
globalThis.window = { addEventListener() {}, innerWidth: 1000, innerHeight: 800 };

const TOTAL = 50_000;
const calls = [];
let hash = 'aa';
let failNext = null;
// A 50,000-file torrent: the root holds the folder "season" (every file but one) and a loose file.
function server(cmd, args) {
  calls.push([cmd, args]);
  if (failNext) { const e = failNext; failNext = null; throw e; }
  if (cmd === 'get_file_children') {
    if (args.infoHash && args.infoHash !== hash) throw new Error('stale: the torrent changed');
    if (!args.folder) {
      return { infoHash: hash, totalFiles: TOTAL, path: [], nextCursor: null, entries: [
        { kind: 'folder', name: 'season', index: '0', folderDepth: 1, files: TOTAL - 1, size: (TOTAL - 1) * 10 },
        { kind: 'file', index: String(TOTAL - 1), name: 'readme.txt', size: 5 },
      ] };
    }
    const start = args.cursor ?? 0;
    const entries = [];
    for (let i = start; i < Math.min(start + 100, TOTAL - 1); i += 1) entries.push({ kind: 'file', index: String(i), name: `e${i}.mkv`, size: 10 });
    return { infoHash: hash, totalFiles: TOTAL, path: ['season'], entries, nextCursor: start + 100 < TOTAL - 1 ? start + 100 : null };
  }
  if (cmd === 'get_file_status') {
    return { files: args.indices.map((index) => ({ index, downloaded: 10, progress: 1_000_000, priority: 'normal' })) };
  }
  return null;
}
globalThis.__TAURI__ = { core: { invoke: async (cmd, args) => server(cmd, args) } };

const { ready } = await import('../api.js');
await ready;
const { createFileBrowser } = await import('../file-browser.js');
const { FilesView } = await import('../detail-files.js');

const settle = () => new Promise((resolve) => setTimeout(resolve, 0));
const kinds = (name) => calls.filter(([cmd]) => cmd === name);
const reset = () => { calls.length = 0; hash = 'aa'; failNext = null; };
const deferred = () => { let resolve, reject; const promise = new Promise((a, b) => { resolve = a; reject = b; }); return { promise, resolve, reject }; };
const key = (extra = {}) => ({ key: 'Enter', shiftKey: false, target: { closest: () => null }, preventDefault() {}, ...extra });
function mount() {
  const view = new FilesView({ id: '7' });
  view.update({}, { id: '7', name: 'Show', pieces_total: 10 });
  return view;
}

test('bounds_rendered_rows_for_50000_files', async () => {
  reset();
  const view = mount();
  await settle();
  assert.equal(view.grid.body.children.length, 2);
  view.open('d:0:1');
  await settle();
  assert.equal(view.grid.body.children.length, 100);
  for (let page = 0; page < 20; page += 1) {
    view.page(1);
    await settle();
    assert.ok(view.grid.body.children.length <= 100);
  }
  // Nothing but children pages and status samples was requested; never a full file table.
  assert.ok(calls.every(([cmd]) => ['get_file_children', 'get_file_status'].includes(cmd)));
  assert.ok(kinds('get_file_status').every(([, { indices }]) => indices.length <= 100));
  view.destroy();
});

test('polls_only_visible_indices', async () => {
  reset();
  const browser = createFileBrowser({ invoke: async (cmd, args) => server(cmd, args), id: '7', onChange() {} });
  browser.start();
  await settle();
  browser.open({ index: '0', folderDepth: 1, name: 'season' });
  await settle();
  browser.next();
  await settle();
  calls.length = 0;
  browser.tick();
  await settle();
  const [[, args]] = kinds('get_file_status');
  assert.equal(args.infoHash, 'aa');
  assert.deepEqual(args.indices, Array.from({ length: 100 }, (_, i) => String(100 + i)));
  browser.stop();
});

test('keeps at most one request in flight per kind', async () => {
  reset();
  const gate = deferred();
  let status = 0;
  const invoke = async (cmd, args) => {
    if (cmd === 'get_file_status') { status += 1; await gate.promise; }
    return server(cmd, args);
  };
  const browser = createFileBrowser({ invoke, id: '7', onChange() {} });
  browser.start();
  await settle();
  browser.tick();
  browser.tick();
  browser.tick();
  await settle();
  assert.equal(status, 1);
  gate.resolve();
  await settle();
  browser.tick();
  await settle();
  assert.equal(status, 2);
  browser.stop();
});

test('ignores_stale_page_after_switch', async () => {
  reset();
  const gate = deferred();
  const changes = [];
  const browser = createFileBrowser({
    invoke: async (cmd, args) => { await gate.promise; return server(cmd, args); },
    id: '7',
    onChange: () => changes.push(1),
  });
  browser.start();
  browser.stop(); // the pane switched to another torrent
  const seen = changes.length;
  gate.resolve();
  await settle();
  assert.equal(browser.state.page, null);
  assert.equal(changes.length, seen);
  assert.deepEqual(kinds('get_file_status'), []);
});

test('a status reply for a page that was left is dropped', async () => {
  reset();
  const gate = deferred();
  let first = true;
  const invoke = async (cmd, args) => {
    if (cmd === 'get_file_status' && first) { first = false; await gate.promise; }
    return server(cmd, args);
  };
  const browser = createFileBrowser({ invoke, id: '7', onChange() {} });
  browser.start();
  await settle();
  browser.open({ index: '0', folderDepth: 1, name: 'season' });
  await settle();
  gate.resolve();
  await settle();
  const sampled = [...browser.state.statuses.keys()];
  assert.ok(!sampled.includes(String(TOTAL - 1)), 'the root page sample must not leak into the folder');
  assert.deepEqual(sampled.slice(0, 2), ['0', '1']);
  browser.stop();
});

test('a changed info-hash or a stale error reloads from the root', async () => {
  reset();
  const browser = createFileBrowser({ invoke: async (cmd, args) => server(cmd, args), id: '7', onChange() {} });
  browser.start();
  await settle();
  browser.open({ index: '0', folderDepth: 1, name: 'season' });
  await settle();
  hash = 'bb'; // the engine now serves another torrent under this id
  calls.length = 0;
  browser.next();
  await settle();
  const loads = kinds('get_file_children').map(([, args]) => args);
  assert.equal(loads[0].infoHash, 'aa');
  assert.deepEqual(loads.at(-1), { id: '7' });
  assert.equal(browser.state.infoHash, 'bb');
  assert.deepEqual(browser.state.crumbs, [null]);
  browser.stop();
});

test('folder navigation, breadcrumb and going back restore the page', async () => {
  reset();
  const browser = createFileBrowser({ invoke: async (cmd, args) => server(cmd, args), id: '7', onChange() {} });
  browser.start();
  await settle();
  const season = browser.state.page.entries[0];
  browser.open(season);
  await settle();
  assert.deepEqual(browser.state.crumbs, [null, 'season']);
  assert.deepEqual(kinds('get_file_children').at(-1)[1], { id: '7', infoHash: 'aa', folder: { index: '0', folderDepth: 1 } });
  browser.next();
  await settle();
  browser.next();
  await settle();
  assert.equal(browser.state.pageNumber, 2);
  assert.equal(kinds('get_file_children').at(-1)[1].cursor, 200);
  browser.previous();
  await settle();
  assert.equal(kinds('get_file_children').at(-1)[1].cursor, 100);
  assert.equal(browser.state.page.entries[0].index, '100');
  browser.goTo(0);
  await settle();
  assert.deepEqual(browser.state.crumbs, [null]);
  assert.equal(browser.state.focusKey, 'd:0:1'); // focus returns to the folder we left
  browser.stop();
});

test('folder priority sends set_folder_priority with the right folder id', async () => {
  reset();
  const view = mount();
  await settle();
  view.grid.only('d:0:1');
  await view.apply('d:0:1', 'skip');
  assert.deepEqual(kinds('set_folder_priority'), [['set_folder_priority',
    { id: '7', infoHash: 'aa', folder: { index: '0', folderDepth: 1 }, priority: 'skip' }]]);
  assert.deepEqual(kinds('set_file_priorities'), []);
  view.destroy();
});

test('file priorities on the visible page use one set_file_priorities call with original indices', async () => {
  reset();
  const view = mount();
  await settle();
  view.open('d:0:1');
  await settle();
  view.grid.selected.add('f:3');
  view.grid.selected.add('f:7');
  await view.apply('f:3', 'high');
  assert.deepEqual(kinds('set_file_priorities'), [['set_file_priorities', { id: '7', files: [['3', 'high'], ['7', 'high']] }]]);
  view.destroy();
});

test('keyboard: Enter opens a folder, Backspace goes up, arrows move the focus', async () => {
  reset();
  const view = mount();
  await settle();
  view.grid.key(key({ key: 'ArrowDown' }));
  assert.equal(view.grid.focused, 'd:0:1');
  view.grid.key(key({ key: 'ArrowDown' }));
  assert.equal(view.grid.focused, `f:${TOTAL - 1}`);
  view.grid.key(key({ key: 'ArrowUp' }));
  view.grid.key(key());
  await settle();
  assert.deepEqual(view.browser.state.crumbs, [null, 'season']);
  assert.match(view.crumbs.textContent, /season/);
  view.grid.key(key({ key: 'Backspace' }));
  await settle();
  assert.deepEqual(view.browser.state.crumbs, [null]);
  assert.equal(view.grid.focused, 'd:0:1');
  view.destroy();
});

test('errors show a retry and the last load can be repeated; the poll retries a failed first load', async () => {
  reset();
  failNext = new Error('metadata pending');
  const view = mount();
  await settle();
  assert.match(view.msg.textContent, /Could not load the files: metadata pending/);
  assert.equal(view.retryButton.hidden, false);
  view.poll();
  await settle();
  assert.equal(view.msg.hidden, true);
  assert.equal(view.grid.body.children.length, 2);
  view.destroy();
});

test('folders show a file count and size but no progress; waiting for metadata makes no request', async () => {
  reset();
  const view = mount();
  await settle();
  const folder = view.grid.rows.get('d:0:1').el;
  assert.match(folder.textContent, /season/);
  assert.match(folder.textContent, /49,999 files/);
  const waiting = new FilesView({ id: '8' });
  calls.length = 0;
  waiting.update({}, { id: '8', pieces_total: 0 });
  waiting.poll();
  await settle();
  assert.deepEqual(calls, []);
  assert.match(waiting.msg.textContent, /Waiting for metadata/);
  view.destroy();
  waiting.destroy();
});
