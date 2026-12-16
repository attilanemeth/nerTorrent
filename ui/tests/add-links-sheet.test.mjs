import assert from 'node:assert/strict';
import { afterEach, test } from 'node:test';
import { installSheetDom, useHttpSheetTransport } from './fixtures/sheet-dom.js';

const root = installSheetDom();
const flush = () => new Promise(setImmediate);
const uri = (i) => `magnet:?xt=urn:btih:${String(i).padStart(40, '0')}`;
const button = (label) => root.find((el) => el.tag === 'button' && el.textContent === label);
const field = (label) => root.find((el) => el['aria-label'] === label);
const checkbox = (label) => root.find((el) => el.tag === 'label' && el.textContent === label).firstChild;
const live = () => root.find((el) => el['aria-live'] === 'polite');
const keyboard = (node, key) => {
  const event = new Event('keydown', { cancelable: true });
  Object.defineProperty(event, 'key', { value: key });
  node.dispatchEvent(event);
  return event.defaultPrevented;
};
let send;
globalThis.__TAURI__ = { core: { invoke: (cmd, args) => send(cmd, args) } };
// Native transport encodes the reviewed File only for the duration of each operation.
globalThis.FileReader = class {
  async readAsDataURL(file) {
    this.result = 'data:application/x-bittorrent;base64,' + Buffer.from(await file.arrayBuffer()).toString('base64');
    this.onload();
  }
};
const { ctx, ready } = await import('../api.js');
const { addLinkSheet } = await import('../sheets.js');
await ready;

afterEach(async () => {
  (button('Close') ?? button('Cancel') ?? button('Stop'))?.click();
  await flush();
  send = undefined;
});

test('the batch sheet edits by keyboard, removes rows and preserves shared options', async () => {
  ctx.settings = { download_dir: '/downloads', label_definitions: [{ name: 'TV', download_dir: '/tv' }] };
  const pending = Promise.withResolvers();
  const calls = [];
  send = (cmd, args) => {
    assert.equal(cmd, 'add_magnet_for_selection');
    calls.push(args);
    return pending.promise;
  };

  addLinkSheet();
  const entry = root.find((el) => el.id === 'link-input');
  assert.equal(entry.tag, 'textarea');
  entry.value = `${uri(1)}\n<invalid>\n${uri(1)}`;
  entry.dispatchEvent(new Event('input'));
  button('Continue').click();
  assert.equal(live().textContent, '3 links · 1 ready · 1 duplicate · 1 invalid');
  assert.equal(document.activeElement, live());
  assert.equal(button('Review links'), null);

  button('Edit list').click();
  assert.equal(document.activeElement, field('One link per line'));
  assert.equal(field('One link per line').value, entry.value);
  button('Use list').click();

  field('Edit, line 2').click();
  let inline = field('Link on line 2');
  assert.equal(document.activeElement, inline);
  inline.value = uri(2);
  assert.equal(keyboard(inline, 'Escape'), true);
  assert.equal(live().textContent, '3 links · 1 ready · 1 duplicate · 1 invalid');
  field('Edit, line 2').click();
  inline = field('Link on line 2');
  inline.value = uri(2);
  assert.equal(keyboard(inline, 'Enter'), true);
  assert.equal(live().textContent, '3 links · 2 ready · 1 duplicate');
  field('Remove, line 3').click();
  assert.equal(live().textContent, '2 links · 2 ready');

  const addLabel = field('Add label');
  addLabel.value = 'TV';
  addLabel.dispatchEvent(new Event('change'));
  assert.equal(field('Save to').value, '/tv');
  field('Save to').value = '/custom';
  field('Save to').dispatchEvent(new Event('change'));
  checkbox('Start paused').checked = true;
  button('Add 2').click();
  await flush();
  assert.match(root.textContent, /Adding links…/);
  assert.equal(addLabel.disabled, true);
  assert.equal(field('Save to').disabled, true);
  assert.equal(checkbox('Start paused').disabled, true);
  assert.equal(calls.length, 1);
  pending.resolve({ id: '1' });
  await flush();
  assert.deepEqual(calls, [uri(1), uri(2)].map((uri) => ({
    uri, labels: ['TV'], savePath: '/custom', paused: true, autoConfirm: true,
  })));
  assert.equal(live().textContent, '2 links · 2 added');
  assert.ok(button('Close'));
});

test('magnet-only batches default to auto-confirm and can leave every magnet held for choosing later', async () => {
  ctx.settings = { download_dir: '/downloads' };
  const calls = [], shown = [];
  send = async (cmd, args) => {
    assert.equal(cmd, 'add_magnet_for_selection');
    calls.push(args);
    return { id: String(calls.length) };
  };
  addLinkSheet(`${uri(1)}\n${uri(2)}`, undefined, undefined, (id, choose) => shown.push({ id, choose }));
  const start = checkbox('Start magnets when their file list arrives');
  assert.equal(start.checked, true);
  assert.equal(button('Review links'), null);
  start.checked = false;
  button('Add 2').click();
  await flush();
  assert.deepEqual(calls, [uri(1), uri(2)].map((uri) => ({ uri, paused: false })));
  assert.match(root.textContent, /Added · Choose files/);
  button('Choose files').click();
  await flush();
  assert.deepEqual(shown, [{ id: '1', choose: true }]);
  assert.equal(root.children.length, 0);
});

test('reviewing a mixed batch reveals warnings and uses the held magnet command for redirects', async () => {
  ctx.settings = { download_dir: '/downloads', skip_suspicious_files: true };
  const fetch = Promise.withResolvers();
  const calls = [];
  const redirected = uri(2);
  const warning = {
    risk: 'danger', flagged_files: 121, danger_files: 121, flagged_indices: [[0, 'danger']],
    indices_truncated: true, reasons: ['double_extension'],
    samples: [{ index: '0', path: 'example\u202e.mkv.exe', reason: 'double_extension' }],
  };
  send = async (cmd, args) => {
    calls.push([cmd, args]);
    if (cmd === 'fetch_torrent_url') return args.url.includes('/redirect') ? { kind: 'magnet', uri: redirected } : fetch.promise;
    if (cmd === 'preview_torrent_bytes') return { name: '<unsafe>', info_hash: 'verified', content_warning: warning };
    if (cmd === 'add_torrent_bytes') return { id: '2' };
    if (cmd === 'add_magnet_for_selection') return { id: '3' };
    assert.fail(`unexpected command ${cmd}`);
  };
  addLinkSheet('https://example.test/torrent\nhttps://example.test/redirect');
  button('Review links').click();
  await flush();
  assert.match(root.textContent, /Reviewing links…/);
  assert.equal(button('Add 2'), null);
  fetch.resolve({ kind: 'torrent', name: 'example.torrent', metainfo: 'AA==' });
  await flush();
  assert.match(root.textContent, /<unsafe>/);
  assert.match(root.textContent, /example⟨U\+202E⟩\.mkv\.exe/);
  assert.match(root.textContent, /121 skipped/);
  assert.match(root.textContent, /121 flagged files · 1 in the preview index/);
  button('Add 2').click();
  await flush();
  assert.deepEqual(calls.slice(-2), [
    ['add_torrent_bytes', { metainfo: 'AA==', paused: false, filePriorities: [], skipDefault: undefined,
      previewInfoHash: 'verified', selectionRules: {
        infoHash: 'verified', defaultWanted: true, edits: [], dangerSelection: { afterEdits: 0, wanted: false },
      } }],
    ['add_magnet_for_selection', { uri: redirected, paused: false, autoConfirm: true }],
  ]);
  assert.equal(live().textContent, '2 links · 2 added');
});

test('the HTTP sheet keeps paused state and exposes typed duplicate and retry actions', async (t) => {
  let tried = 0;
  const calls = [], shown = [];
  await useHttpSheetTransport(t, (url, init) => {
    if (url === '/api/v1/cmd/get_session_settings') return Response.json({ download_dir: '/downloads', start_paused: true });
    assert.equal(url, '/api/v1/cmd/add_magnet_for_selection');
    const args = JSON.parse(init.body);
    calls.push(args);
    if (args.uri === uri(1)) return Response.json({
      error: 'Torrent already added', code: 'duplicate', existing_id: '9007199254740993',
    }, { status: 422 });
    if (++tried === 1) return Response.json({ error: 'Output path is already claimed', code: 'invalid_state' }, { status: 422 });
    return Response.json({ id: '2' });
  });
  await addLinkSheet(`${uri(1)}\n${uri(2)}`, undefined, undefined, (id, choose) => shown.push({ id, choose }));
  button('Add 2').click();
  await flush();
  assert.match(root.textContent, /Already in library.*Failed.*Output path is already claimed/);
  button('Retry failed (1)').click();
  await flush();
  assert.equal(live().textContent, '2 links · 1 added · 1 duplicate');
  assert.deepEqual(calls, [uri(1), uri(2), uri(2)].map((uri) => ({ uri, paused: true, autoConfirm: true })));
  button('Show existing').click();
  await flush();
  assert.deepEqual(shown, [{ id: '9007199254740993', choose: undefined }]);
});
