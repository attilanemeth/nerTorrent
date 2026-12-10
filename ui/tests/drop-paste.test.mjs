import assert from 'node:assert/strict';
import { afterEach, test } from 'node:test';
import { installSheetDom } from './fixtures/sheet-dom.js';

const root = installSheetDom([
  'tbody', 'thead', 'main', 'tabs', 'tabpanel', 'menu-root', 'toolbar', 'filterbar',
  'detail-head', 'selbar', 'splitter', 'dropzone', 'release-notice', 'empty', 'empty-text',
  'empty-add', 'status-count', 'network-outage', 'statusbar', 'status-items',
]);
const zone = document.getElementById('dropzone');
zone.hidden = true;
document.getElementById('release-notice').append(document.createElement('button'));
globalThis.window = new EventTarget();
globalThis.HTMLInputElement = class extends Node {};
globalThis.HTMLTextAreaElement = class extends Node {};
globalThis.EventSource = EventTarget;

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
    metainfo, savePath: '/downloads', paused: false, filePriorities: [], previewInfoHash: 'test-hash',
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
