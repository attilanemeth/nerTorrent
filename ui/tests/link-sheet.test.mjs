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
    metainfo, paused: true, filePriorities: [], skipDefault: undefined,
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
    { cmd: 'add_magnet_for_selection', args: { uri, paused: false } },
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

test('labels pick the folder until a manual choice, and automatic adds omit the save path', async () => {
  const calls = [];
  send = async (cmd, args) => {
    calls.push({ cmd, args });
    if (cmd === 'add_magnet_for_selection') return { id: '1' };
    if (cmd === 'get_detail') return { detail: { awaiting_file_selection: true, has_metadata: false } };
    if (cmd === 'cancel_file_selection') return;
    assert.fail(`unexpected command ${cmd}`);
  };
  const previous = ctx.settings;
  ctx.settings = { ...previous, label_definitions: [
    { name: 'TV', download_dir: '/data/tv' }, { name: 'Movies', download_dir: '/data/movies' },
  ] };
  try {
    const field = (name) => root.find((el) => el['aria-label'] === name);
    const addLabel = (text) => { field('Add label').value = text; field('Add label').dispatchEvent(new Event('change')); };
    const resetButton = () => button('Use label default');

    addLinkSheet();
    assert.equal(field('Save to').value, '/downloads');
    addLabel('Movies, TV');
    assert.equal(field('Save to').value, '/data/movies');
    field('Remove Movies').click();
    assert.equal(field('Save to').value, '/data/tv');
    assert.equal(resetButton().hidden, true);

    input().value = uri;
    button('Add').click();
    await flush();
    assert.deepEqual(calls[0].args, { uri, labels: ['TV'], paused: false });
    assert.equal('savePath' in calls[0].args, false);
    button('Cancel').click();
    await flush();

    addLinkSheet();
    addLabel('TV');
    field('Save to').value = '/mnt/custom';
    field('Save to').dispatchEvent(new Event('change'));
    assert.equal(resetButton().hidden, false);
    addLabel('Movies');
    assert.equal(field('Save to').value, '/mnt/custom');
    resetButton().click();
    assert.equal(field('Save to').value, '/data/tv');
    field('Save to').value = '/mnt/custom';
    field('Save to').dispatchEvent(new Event('change'));
    input().value = uri;
    button('Add').click();
    await flush();
    assert.deepEqual(calls.findLast((c) => c.cmd === 'add_magnet_for_selection').args, { uri, labels: ['TV', 'Movies'], savePath: '/mnt/custom', paused: false });
  } finally {
    ctx.settings = previous;
  }
});

test('a downloaded torrent keeps the labels and a manual folder in the add sheet', async () => {
  const calls = [];
  send = async (cmd, args) => {
    calls.push({ cmd, args });
    if (cmd === 'fetch_torrent_url') return { kind: 'torrent', name: 'Pack', metainfo };
    if (cmd === 'preview_torrent_bytes') return {
      name: 'Pack', files_total: 1, total_size: 1, info_hash: 'test-hash', single_file: true,
      files: [{ index: '0', path: ['a'], size: 1 }], next_cursor: null,
    };
    if (cmd === 'add_torrent_bytes' || cmd === 'download_disk_space') return;
    assert.fail(`unexpected command ${cmd}`);
  };
  const previous = ctx.settings;
  ctx.settings = { ...previous, label_definitions: [{ name: 'TV', download_dir: '/data/tv' }] };
  try {
    const field = (name) => root.find((el) => el['aria-label'] === name);
    addLinkSheet();
    field('Add label').value = 'TV';
    field('Add label').dispatchEvent(new Event('change'));
    input().value = url;
    button('Add').click();
    await flush();
    assert.match(root.textContent, /Add Torrent/);
    assert.equal(field('Save to').value, '/data/tv');
    button('Add').click();
    await flush();
    const add = calls.find((c) => c.cmd === 'add_torrent_bytes').args;
    assert.deepEqual(add.labels, ['TV']);
    assert.equal('savePath' in add, false);
  } finally {
    ctx.settings = previous;
  }
});

test('one magnet in the multiline entry still opens the ordinary manual file-selection flow', async () => {
  const calls = [];
  send = async (cmd, args) => {
    calls.push([cmd, args]);
    if (cmd === 'add_magnet_for_selection') return { id: '1' };
    if (cmd === 'get_detail') return { detail: { awaiting_file_selection: true, has_metadata: false } };
    if (cmd === 'cancel_file_selection') return;
    assert.fail(`unexpected command ${cmd}`);
  };
  addLinkSheet();
  input().value = `# one magnet\n\n${uri}\n`;
  input().dispatchEvent(new Event('input'));
  button('Add').click();
  await flush();
  assert.deepEqual(calls[0], ['add_magnet_for_selection', { uri, paused: false }]);
  assert.match(root.textContent, /Fetching file list from peers/);
  assert.doesNotMatch(root.textContent, /Start magnets when their file list arrives/);
});
