import assert from 'node:assert/strict';
import { afterEach, test } from 'node:test';

import { installSheetDom } from './fixtures/sheet-dom.js';

const root = installSheetDom();

const pending = [];
const added = [];
let notify;
let waitForReply;
let download;
let takeCalls = 0;
globalThis.__TAURI__ = {
  core: { invoke: async (cmd, args) => {
    if (cmd === 'take_pending') {
      takeCalls += 1;
      const batch = pending.splice(0);
      const reply = waitForReply;
      waitForReply = undefined;
      await reply;
      return batch;
    }
    if (cmd === 'add_magnet_for_selection') {
      added.push(args.uri);
      return { id: '1' };
    }
    if (cmd === 'fetch_torrent_url') return download.promise;
    if (cmd === 'preview_torrent_bytes') return { name: 'Downloaded', single_file: true, files_total: 1, files: [{ index: '0', path: [], size: 1024 }], total_size: 1024 };
    if (cmd === 'get_detail') return { detail: { awaiting_file_selection: true, has_metadata: false } };
    if (cmd === 'confirm_file_selection' || cmd === 'cancel_file_selection') return;
    if (cmd === 'preview_torrent') return { name: args.path.split('/').at(-1), single_file: true, files_total: 1, next_cursor: null, files: [{ index: '0', path: [], size: 1024 }], total_size: 1024 };
    if (cmd === 'download_disk_space') return null;
    assert.fail(`unexpected command ${cmd}`);
  } },
  event: { listen: async (name, handler) => { assert.equal(name, 'open-request'); notify = handler; } },
};

const { ctx, ready } = await import('../api.js');
const { addLinkSheet, openSheet, setupOpenRequests } = await import('../sheets.js');
await ready;
ctx.settings = { download_dir: '/downloads', start_paused: false };
await setupOpenRequests();

const magnet = (digit) => ({ kind: 'magnet', value: `magnet:?xt=urn:btih:${digit.repeat(40)}` });
const file = { kind: 'file', value: '/downloads/example.torrent' };
const activeSheet = () => root.children.at(-1);
const shownMagnet = () => activeSheet()?.find((el) => el.id === 'link-input')?.value;
const button = (label) => activeSheet()?.find((el) => el.tag === 'button' && el.textContent === label);

const showFile = () => activeSheet()?.find((el) => el.className === 'sub')?.textContent?.split(' · ')[0];

afterEach(async () => {
  while (button('Cancel')) {
    button('Cancel').click();
    await new Promise(setImmediate);
  }
  pending.length = 0;
});

test('OS requests received during Add are shown one at a time in arrival order', async () => {
  const first = magnet('1');
  const second = magnet('2');
  addLinkSheet();
  const original = activeSheet();
  pending.push(first, file, second);
  await notify();
  assert.deepEqual(root.children, [original]);

  button('Cancel').click();
  assert.equal(shownMagnet(), first.value);
  button('Add').click();
  await new Promise(setImmediate);
  assert.deepEqual(added, [first.value]);
  button('Add without choosing').click();
  await new Promise(setImmediate);
  assert.equal(showFile(), 'example.torrent');
  button('Cancel').click();
  assert.equal(shownMagnet(), second.value);
  button('Cancel').click();
  assert.equal(root.children.length, 0);
});

test('a batch survives when sheets become unavailable before the IPC reply', async () => {
  const request = magnet('3');
  const reply = Promise.withResolvers();
  waitForReply = reply.promise;
  pending.push(request);
  const draining = notify();
  const settings = openSheet({ title: 'Settings', buttons: [] });
  const nested = openSheet({ title: 'Confirm', buttons: [] });

  try {
    reply.resolve();
    await draining;
    assert.equal(root.children.length, 2);
    nested.close();
    assert.equal(root.children.length, 1);
    assert.equal(shownMagnet(), undefined);
    settings.close();
    assert.equal(shownMagnet(), request.value);
  } finally {
    nested.close();
    settings.close();
  }
});

test('a downloaded torrent opens before a waiting OS open request', async () => {
  download = Promise.withResolvers();
  addLinkSheet('https://example.test/torrent');
  const request = magnet('5');
  pending.push(request);
  await notify();
  download.resolve({ kind: 'torrent', name: 'Downloaded', metainfo: 'YWJj' });
  await new Promise(setImmediate);
  assert.equal(root.children.length, 1);
  assert.equal(showFile(), 'Downloaded');
  button('Cancel').click();
  assert.equal(shownMagnet(), request.value);
});

test('an OS notification during a fetch is drained after the first reply', async () => {
  const reply = Promise.withResolvers();
  waitForReply = reply.promise;
  pending.push(file);
  const callsBefore = takeCalls;
  const draining = notify();
  const request = magnet('4');
  pending.push(request);
  void notify();
  const callsInFlight = takeCalls;
  reply.resolve();
  await draining;

  assert.equal(callsInFlight, callsBefore + 1);
  assert.equal(takeCalls, callsBefore + 2);
  assert.equal(showFile(), 'example.torrent');
  button('Cancel').click();
  assert.equal(shownMagnet(), request.value);
});

test('Choose Files reopens an existing magnet and shows the peer count before metadata', async () => {
  const started = added.length;
  addLinkSheet('', undefined, { id: '9', name: 'Pending magnet', save_path: '/previous', state: 'paused' });
  assert.match(activeSheet().textContent, /Choose Files/);
  assert.match(activeSheet().textContent, /Fetching file list from peers… 0 peers/);
  assert.equal(added.length, started);
  assert.equal(activeSheet().find((el) => el['aria-label'] === 'Save to').value, '/previous');
  assert.equal(activeSheet().find((el) => el.type === 'checkbox').checked, true);
  assert.equal(button('Add').disabled, true);
});
