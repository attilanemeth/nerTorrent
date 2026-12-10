import assert from 'node:assert/strict';
import { afterEach, test } from 'node:test';
import { installSheetDom } from './fixtures/sheet-dom.js';

const root = installSheetDom();
const url = 'http://example.test/torrent?token=one%2Btwo';
const uri = `magnet:?xt=urn:btih:${'1'.repeat(40)}`;
const metainfo = 'AP8=';
let send;
globalThis.__TAURI__ = { core: { invoke: (cmd, args) => send(cmd, args) } };

const { ctx, ready } = await import('../api.js');
const { addLinkSheet } = await import('../sheets.js');
await ready;
ctx.settings = { download_dir: '/downloads', start_paused: false };

const flush = () => new Promise(setImmediate);
const button = (label) => root.find((el) => el.tag === 'button' && el.textContent === label);
const input = () => root.find((el) => el.id === 'link-input');

afterEach(async () => {
  button('Cancel')?.click();
  await flush();
});

test('submitting a URL uses the native bytes commands for preview, selection, and add', async () => {
  const calls = [];
  send = async (cmd, args) => {
    calls.push({ cmd, args });
    if (cmd === 'fetch_torrent_url') return { kind: 'torrent', name: 'Pack', metainfo };
    if (cmd === 'preview_torrent_bytes') return {
      name: 'Pack', files_total: 121, total_size: 121, info_hash: 'test-hash', single_file: false,
      files: [{ index: '0', path: ['sub', 'example'], size: 1 }], next_cursor: '120',
    };
    if (cmd === 'torrent_selection_summary_bytes') return { selected: 121, size: 121 };
    if (cmd === 'add_torrent_bytes' || cmd === 'download_disk_space') return;
    assert.fail(`unexpected command ${cmd}`);
  };

  addLinkSheet();
  input().value = ` ${url} `;
  root.find((el) => el.type === 'checkbox').checked = true;
  button('Add').click();
  await flush();
  assert.deepEqual(calls.slice(0, 2), [
    { cmd: 'fetch_torrent_url', args: { url } },
    { cmd: 'preview_torrent_bytes', args: { metainfo, page: {} } },
  ]);
  assert.equal(root.children.length, 1);
  assert.match(root.textContent, /Add Torrent/);
  const priority = root.find((el) => el['aria-label'] === 'Priority for folder sub');
  priority.value = 'high';
  priority.dispatchEvent(new Event('change'));
  assert.equal(button('Add').disabled, true);
  await flush();
  const rules = {
    infoHash: 'test-hash', defaultWanted: true,
    edits: [{ index: '0', folderDepth: 1, wanted: true, priority: 'high' }],
  };
  assert.deepEqual(calls.at(-1), { cmd: 'torrent_selection_summary_bytes', args: { metainfo, rules } });
  button('Add').click();
  await flush();
  assert.deepEqual(calls.at(-1), { cmd: 'add_torrent_bytes', args: {
    metainfo, savePath: '/downloads', paused: true, filePriorities: [], skipDefault: undefined,
    selectionRules: rules, previewInfoHash: 'test-hash',
  } });
  assert.equal(root.children.length, 0);
});

test('a URL redirect continues the magnet flow with the returned URI', async () => {
  const calls = [];
  send = async (cmd, args) => {
    calls.push({ cmd, args });
    if (cmd === 'fetch_torrent_url') return { kind: 'magnet', uri };
    if (cmd === 'add_magnet_for_selection') return { id: '1' };
    if (cmd === 'get_detail') return { detail: { awaiting_file_selection: true, has_metadata: false } };
    if (cmd === 'cancel_file_selection') return;
    assert.fail(`unexpected command ${cmd}`);
  };
  addLinkSheet(url);
  await flush();
  assert.deepEqual(calls.slice(0, 2), [
    { cmd: 'fetch_torrent_url', args: { url } },
    { cmd: 'add_magnet_for_selection', args: { uri, savePath: '/downloads', paused: false } },
  ]);
  assert.equal(input().value, uri);
  assert.match(root.textContent, /Fetching file list from peers/);
});

for (const result of [{ kind: 'torrent', name: 'Late', metainfo }, { kind: 'magnet', uri }]) {
  test(`closing Add Link ignores a late ${result.kind} reply from native IPC`, async () => {
    const pending = Promise.withResolvers();
    const calls = [];
    send = (cmd) => {
      calls.push(cmd);
      return pending.promise;
    };
    addLinkSheet(url);
    assert.equal(button('Cancel').disabled, false);
    button('Cancel').click();
    assert.equal(root.children.length, 0);
    addLinkSheet();
    const next = root.children[0];
    pending.resolve(result);
    await flush();
    assert.deepEqual(calls, ['fetch_torrent_url']);
    assert.deepEqual(root.children, [next]);
    assert.equal(input().value, '');
  });
}
