import assert from 'node:assert/strict';
import { afterEach, test } from 'node:test';
import { installSheetDom } from './fixtures/sheet-dom.js';

const root = installSheetDom([
  'tbody', 'thead', 'main', 'tabs', 'tabpanel', 'menu-root', 'toolbar', 'filterbar',
  'detail-head', 'selbar', 'splitter', 'dropzone', 'release-notice', 'empty', 'empty-text',
  'empty-add', 'status-count', 'network-outage', 'statusbar', 'status-items', 'alt-speed', 'alt-speed-label',
]);
const zone = document.getElementById('dropzone');
zone.hidden = true;
document.getElementById('release-notice').append(document.createElement('button'));
globalThis.window = new EventTarget();
globalThis.HTMLInputElement = class extends Node {};
globalThis.HTMLTextAreaElement = class extends Node {};
let events;
globalThis.EventSource = class extends EventTarget {
  constructor() { super(); events = this; }
};

const requests = [];
let send;
globalThis.fetch = async (url, init) => {
  requests.push(url);
  if (url === '/api/v1/info') return Response.json({});
  if (url === '/api/v1/cmd/get_session_settings') return Response.json({ download_dir: '/downloads' });
  if (url === '/api/v1/cmd/get_snapshot') return Response.json({ snapshot: { version: '0', session: {}, torrents: {} }, status: {} });
  if (send) return send(url, init);
  assert.fail(`unexpected request ${url}`);
};
await import('../main.js');
await new Promise(setImmediate);

function transferEvent(name, text, files = [], target) {
  const transfer = {
    types: [...Object.keys(text), ...(files.length ? ['Files'] : [])],
    getData: (type) => text[type] ?? '',
    files,
  };
  const event = new Event(name, { cancelable: true });
  event[name === 'paste' ? 'clipboardData' : 'dataTransfer'] = transfer;
  if (target) Object.defineProperty(event, 'target', { value: target });
  document.dispatchEvent(event);
  return event.defaultPrevented;
}

const magnet = 'MAGNET:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567';
const torrentUrl = 'https://example.test/download?name=a%26b';
const linkInput = () => root.find((el) => el.id === 'link-input');
const button = (label) => root.find((el) => el.tag === 'button' && el.textContent === label);

afterEach(() => {
  button('Cancel')?.click();
  send = undefined;
});

test('a browser URI-list drop opens the prefilled magnet sheet without adding it', async () => {
  const data = { 'text/uri-list': `# Dragged link\r\n${magnet}\r\n`, 'text/plain': 'Link title' };
  const before = requests.length;
  assert.equal(transferEvent('dragenter', data), true);
  assert.equal(zone.hidden, false);
  assert.equal(transferEvent('dragover', data), true);
  assert.equal(transferEvent('drop', data), true);
  assert.equal(zone.hidden, true);
  await new Promise(setImmediate);
  assert.equal(linkInput()?.value, magnet);
  assert.deepEqual(requests.slice(before), ['/api/v1/cmd/get_session_settings']);
});

test('a plain-text drop falls back when the URI list has no link', async () => {
  assert.equal(transferEvent('drop', { 'text/uri-list': '# Empty list', 'text/plain': magnet }), true);
  await new Promise(setImmediate);
  assert.equal(linkInput()?.value, magnet);
});

test('dropping a web URL downloads a named File and uses the existing preview and add endpoints', async () => {
  const pending = Promise.withResolvers();
  const calls = [];
  const metainfo = 'AP8=';
  send = (url, init) => {
    calls.push({ url, init });
    if (url === '/api/v1/cmd/fetch_torrent_url') return pending.promise;
    if (url === '/api/v1/torrents/preview?paged=1') return Response.json({
      name: 'Example', files_total: 1, total_size: 10, single_file: true,
      files: [{ index: '0', path: [], size: 10 }], info_hash: 'test-hash',
    });
    if (url === '/api/v1/torrents') return Response.json({ id: '1' });
    assert.fail(`unexpected request ${url}`);
  };

  assert.equal(transferEvent('drop', { 'text/uri-list': `# Torrent URL\r\n${torrentUrl}\r\n` }), true);
  await new Promise(setImmediate);
  assert.equal(linkInput().value, torrentUrl);
  assert.match(root.textContent, /Add Link.*Magnet link or torrent URL/);
  assert.equal(root.find((el) => el.role === 'status').textContent, 'Downloading torrent…');
  assert.equal(button('Add').disabled, true);
  assert.equal(button('Cancel').disabled, false);
  assert.equal(calls.length, 1);
  assert.deepEqual(calls[0], {
    url: '/api/v1/cmd/fetch_torrent_url',
    init: { credentials: 'same-origin', method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-NT-Request': '1' },
      body: JSON.stringify({ url: torrentUrl }), signal: calls[0].init.signal },
  });

  pending.resolve(Response.json({ kind: 'torrent', name: 'a.torrent', metainfo }));
  await new Promise(setImmediate);
  assert.equal(root.children.length, 1);
  assert.match(root.textContent, /Add Torrent/);
  const { body } = calls[1].init;
  assert.ok(body instanceof File);
  assert.equal(body.name, 'a.torrent');
  assert.deepEqual(new Uint8Array(await body.arrayBuffer()), Uint8Array.of(0, 255));
  assert.equal(button('Add').disabled, false);
  button('Add').click();
  await new Promise(setImmediate);
  assert.equal(calls[2].url, '/api/v1/torrents');
  assert.deepEqual(JSON.parse(calls[2].init.body), {
    metainfo, paused: false, filePriorities: [], previewInfoHash: 'test-hash',
  });
  assert.equal(root.children.length, 0);
});

test('pasting a web URL downloads it outside text fields and shows the network error', async () => {
  const message = 'Could not download the torrent: The remote server did not respond.';
  const data = { 'text/plain': torrentUrl };
  let fetches = 0;
  send = (url, init) => {
    assert.equal(url, '/api/v1/cmd/fetch_torrent_url');
    assert.deepEqual(JSON.parse(init.body), { url: torrentUrl });
    fetches += 1;
    return Response.json({ error: message }, { status: 422 });
  };

  assert.equal(transferEvent('paste', data, [], new HTMLInputElement('input')), false);
  assert.equal(transferEvent('paste', data), true);
  await new Promise(setImmediate);
  assert.equal(fetches, 1);
  assert.equal(root.find((el) => el.role === 'alert').textContent, message);
  assert.equal(linkInput()['aria-invalid'], 'true');
  assert.equal(button('Add').disabled, false);
  button('Add').click();
  await new Promise(setImmediate);
  assert.equal(fetches, 2);
});

test('cancelling a browser download aborts the request and ignores a late reply', async () => {
  const pending = Promise.withResolvers();
  let signal;
  send = (url, init) => {
    assert.equal(url, '/api/v1/cmd/fetch_torrent_url');
    signal = init.signal;
    return pending.promise;
  };
  transferEvent('paste', { 'text/plain': torrentUrl });
  await new Promise(setImmediate);
  assert.equal(signal.aborted, false);
  button('Cancel').click();
  assert.equal(signal.aborted, true);
  pending.resolve(Response.json({ kind: 'torrent', name: 'Late', metainfo: 'AP8=' }));
  await new Promise(setImmediate);
  assert.equal(root.children.length, 0);
});

test('a file drop still opens the torrent sheet even when text is also present', async () => {
  const files = [new File([], 'a.torrent'), new File([], 'b.TORRENT'), new File([], 'other.txt')];
  assert.equal(transferEvent('drop', { 'text/plain': magnet }, files), true);
  await new Promise(setImmediate);
  assert.match(root.textContent, /Add 2 Torrents/);
  assert.equal(linkInput(), null);
});

test('a magnet pasted outside a text field opens the prefilled sheet', async () => {
  const data = { 'text/plain': `# Copied link\n${magnet}` };
  assert.equal(transferEvent('paste', data, [], new HTMLInputElement('input')), false);
  assert.equal(transferEvent('paste', data), true);
  await new Promise(setImmediate);
  assert.equal(linkInput()?.value, magnet);
});

test('torrent name cells show and update the suspicious-file glyph', () => {
  const tbody = document.getElementById('tbody');
  const row = { id: '7', name: 'Example', state: 'paused', content_risk: 'caution', total_bytes: 20,
    progress: 0, peers: 0, download_rate: 0, upload_rate: 0 };
  const emit = (event, data) => events.dispatchEvent(new MessageEvent(event, { data: JSON.stringify(data) }));
  emit('snapshot', { snapshot: { version: '1', session: {}, torrents: { 7: { row } } }, status: {} });
  const glyph = tbody.find((el) => el.className === 'content-glyph');
  assert.equal(glyph?.title, 'Contains suspicious files');
  assert.equal(glyph.hidden, false);
  assert.equal(glyph.dataset.risk, 'caution');
  emit('changes', { changes: { base_version: '1', version: '2', torrents: { 7: {
    changed: { row: { content_risk: 'danger' } },
  } } }, status: {} });
  assert.equal(glyph.dataset.risk, 'danger');
  emit('changes', { changes: { base_version: '2', version: '3', torrents: { 7: {
    changed: { row: { content_risk: 'none' } },
  } } }, status: {} });
  assert.equal(glyph.hidden, true);
});

test('a torrent URL uses the same warning and file selection as a local preview', async () => {
  let upload;
  const file = { index: '0', path: [], size: 10, flag: 'double_extension', risk: 'danger' };
  send = (url, init) => {
    if (url === '/api/v1/cmd/fetch_torrent_url') {
      return Response.json({ kind: 'torrent', name: 'movie.torrent', metainfo: 'AP8=' });
    }
    if (url === '/api/v1/torrents/preview?paged=1') return Response.json({
      name: 'movie.mkv.exe', files_total: 1, total_size: 10, single_file: true, files: [file],
      info_hash: 'test-hash', content_warning: {
        risk: 'danger', media: false, flagged_files: 1, reasons: ['double_extension'],
        samples: [{ index: '0', path: 'movie.mkv.exe', reason: file.flag }],
        flagged_indices: [[0, 'danger']], danger_files: 1, danger_size: 10,
      },
    });
    if (url === '/api/v1/torrents') {
      upload = JSON.parse(init.body);
      return Response.json({ id: '1' });
    }
    assert.fail(`unexpected request ${url}`);
  };
  transferEvent('drop', { 'text/uri-list': torrentUrl });
  await new Promise(setImmediate);
  assert.match(root.textContent, /Real extension hidden \(\.mkv\.exe\)/);
  assert.equal(button('Add').disabled, false);
  button('Add').click();
  await new Promise(setImmediate);
  assert.deepEqual(upload.filePriorities, [['0', 'skip']]);
});

test('paste and drop pass entire batches, preferring URI lists and preserving editable fields', async () => {
  const list = `# list\r${torrentUrl}\rmalformed\r${magnet}`;
  const data = { 'text/uri-list': list, 'text/plain': 'https://ignored.test/' };
  const expected = /3 links.*1 ready.*1 invalid/;
  for (const event of ['paste', 'drop']) {
    assert.equal(transferEvent(event, data, [], { isContentEditable: true }), false);
    assert.equal(transferEvent(event, data, [], new HTMLTextAreaElement('textarea')), false);
    const before = requests.length;
    assert.equal(transferEvent(event, data), true);
    await new Promise(setImmediate);
    assert.match(root.textContent, expected);
    assert.match(root.textContent, /example.test\/download/);
    assert.doesNotMatch(root.textContent, /ignored.test|name=a%26b/);
    assert.deepEqual(requests.slice(before), ['/api/v1/cmd/get_session_settings']);
    button('Cancel').click();
    await new Promise(setImmediate);
  }
  assert.equal(transferEvent('paste', { 'text/plain': `See ${magnet}` }), false);
});

test('oversized clipboard batches open for correction without fetching a prefix', async () => {
  const before = requests.length;
  const text = `${torrentUrl}\n${magnet}\n` + 'é'.repeat(32 * 1024);
  assert.equal(transferEvent('paste', { 'text/plain': text }), true);
  await new Promise(setImmediate);
  assert.equal(linkInput().value, text);
  assert.match(root.textContent, /64 KiB.*Split it into smaller batches/);
  assert.deepEqual(requests.slice(before), ['/api/v1/cmd/get_session_settings']);
});
