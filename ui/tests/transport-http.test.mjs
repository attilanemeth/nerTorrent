import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createSnapshotOrder } from '../diff.js';
import { BACKOFF_SECS, createHttpTransport } from '../transport-http.js';

const json = (body, status = 200) => new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
const INFO = { version: '1', platform: 'linux', caps: { nativeDialogs: false }, auth_required: true, logged_in: true };

class FakeES {
  static all = [];
  constructor(url) { this.url = url; this.closed = false; this.l = {}; FakeES.all.push(this); }
  addEventListener(n, f) { (this.l[n] ??= []).push(f); }
  close() { this.closed = true; }
  fire(n, data) { for (const f of this.l[n] ?? []) f({ data: data === undefined ? undefined : JSON.stringify(data) }); }
}

function env(handler) {
  FakeES.all = [];
  const calls = [];
  const timers = [];
  const loc = { pathname: '/', redirects: [], replace(u) { this.redirects.push(u); } };
  return {
    calls, timers, loc,
    deps: {
      fetch: async (url, init = {}) => { calls.push({ url, init }); return handler(url, init, calls); },
      EventSource: FakeES, location: loc,
      setTimeout: (fn, ms) => { timers.push({ fn, ms }); return timers.length; },
      clearTimeout: (id) => { if (timers[id - 1]) timers[id - 1].dead = true; },
    },
  };
}
const ok = (url) => (url === '/api/v1/info' ? json(INFO) : json(null));
const snap = (version, rows = {}) => ({ version, session: { download_rate: 0 }, torrents: rows });
const row = (name) => ({ row: { id: 'a', name }, peers: {}, files: {} });

test('caps come from /api/v1/info on top of the browser defaults', async () => {
  const e = env(ok);
  const t = await createHttpTransport(e.deps);
  assert.equal(t.name, 'http');
  assert.equal(t.caps.nativeDialogs, false);
  assert.equal(t.caps.upload, true);
  assert.equal(t.caps.logout, true);
  assert.equal(e.calls[0].url, '/api/v1/info');
});

test('release metadata is available at startup and over the live stream', async () => {
  const update = { version: '0.1.0', url: 'https://github.com/owner/project/releases/tag/v0.1.0' };
  const e = env(() => json({ ...INFO, update }));
  const t = await createHttpTransport(e.deps);
  assert.deepEqual(t.info.update, update);
  const seen = [];
  await t.listen('release-update', ({ payload }) => seen.push(payload));
  await t.listen('snapshot', () => {});
  FakeES.all[0].fire('release-update', update);
  FakeES.all[0].fire('release-update', null);
  assert.deepEqual(seen, [update, null]);
});

test('invoke posts JSON with the CSRF header and same-origin credentials', async () => {
  const e = env((url) => (url === '/api/v1/info' ? json(INFO) : json({ ok: 1 })));
  const t = await createHttpTransport(e.deps);
  assert.deepEqual(await t.invoke('pause', { ids: ['a'] }), { ok: 1 });
  const c = e.calls[1];
  assert.equal(c.url, '/api/v1/cmd/pause');
  assert.equal(c.init.method, 'POST');
  assert.equal(c.init.credentials, 'same-origin');
  assert.equal(c.init.headers['Content-Type'], 'application/json');
  assert.equal(c.init.headers['X-NT-Request'], '1');
  assert.equal(c.init.body, '{"ids":["a"]}');
  await t.invoke('get_snapshot');
  assert.equal(e.calls[2].init.body, '{}');
});

test('preview uploads the original blob and sends folder summaries and priorities in JSON', async () => {
  const info = { name: 'Pack', files_total: 121, info_hash: 'hash', single_file: false, next_cursor: '121', total_size: 1, files: [{ index: '2', path: ['text'], size: 1 }] };
  const summary = { selected: 0, size: 0, folder: { selected: 0, count: 1 } };
  const e = env((url) => {
    if (url === '/api/v1/info') return json(INFO);
    if (url.includes('/preview?')) return json(info);
    if (url.endsWith('/preview/selection')) return json(summary);
    return json({ id: '3' });
  });
  const transport = await createHttpTransport(e.deps);
  const file = new Blob(['abc']);
  const signal = new AbortController().signal;
  assert.deepEqual(await transport.previewTorrent(file, { cursor: '121', infoHash: 'hash', filter: 'sub/a b' }, signal), info);
  assert.deepEqual(e.calls[1], {
    url: '/api/v1/torrents/preview?paged=1&cursor=121&info_hash=hash&filter=sub%2Fa+b',
    init: { credentials: 'same-origin', method: 'POST',
      headers: { 'Content-Type': 'application/x-bittorrent', 'X-NT-Request': '1' }, body: file, signal },
  });
  globalThis.FileReader = class {
    async readAsDataURL(blob) {
      this.result = `data:application/octet-stream;base64,${Buffer.from(await blob.arrayBuffer()).toString('base64')}`;
      this.onload();
    }
  };
  try {
    assert.deepEqual(await transport.uploadTorrent(file, { savePath: '/downloads', paused: true, filePriorities: [['2', 'skip']] }), { id: '3' });
    assert.equal(e.calls[2].url, '/api/v1/torrents');
    assert.equal(e.calls[2].init.headers['Content-Type'], 'application/json');
    assert.deepEqual(JSON.parse(e.calls[2].init.body), {
      metainfo: 'YWJj', savePath: '/downloads', paused: true, filePriorities: [['2', 'skip']],
    });
    await transport.uploadTorrent(file, { savePath: '/downloads', filePriorities: [['2', 'skip']] });
    assert.deepEqual(JSON.parse(e.calls.at(-1).init.body), {
      metainfo: 'YWJj', savePath: '/downloads', filePriorities: [['2', 'skip']],
    });
    const skipDefault = { infoHash: 'hash', exceptions: [['121', 'normal']] };
    await transport.uploadTorrent(file, { savePath: '/downloads', skipDefault });
    assert.deepEqual(JSON.parse(e.calls.at(-1).init.body), {
      metainfo: 'YWJj', savePath: '/downloads', skipDefault,
    });
    await transport.invoke('get_magnet_files', { id: '3', page: {} }, signal);
    assert.equal(e.calls.at(-1).init.signal, signal);
    const rules = { infoHash: 'hash', defaultWanted: true, edits: [{ index: '2', folderDepth: 1, wanted: false }] };
    const folder = { index: '2', folderDepth: 1 };
    assert.deepEqual(await transport.torrentSelectionSummary(file, { rules, folder }, signal), summary);
    assert.deepEqual(e.calls.at(-1), {
      url: '/api/v1/torrents/preview/selection',
      init: { credentials: 'same-origin', method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-NT-Request': '1' },
        body: JSON.stringify({ metainfo: 'YWJj', rules, folder }), signal },
    });
  } finally { delete globalThis.FileReader; }
});

test('Add sends the preview hash for an upload with no priority overrides', async () => {
  const changed = 'The torrent metadata changed. Reopen it to review the file list.';
  const e = env((url, init) => {
    if (url === '/api/v1/info') return json(INFO);
    if (init.headers['Content-Type'] !== 'application/json') return json({ id: '3' });
    const upload = JSON.parse(init.body);
    assert.equal(upload.previewInfoHash, 'hash-of-preview');
    assert.deepEqual(upload.filePriorities, []);
    assert.equal(upload.metainfo, 'bmV3');
    return json({ error: changed }, 422);
  });
  const transport = await createHttpTransport(e.deps);
  globalThis.FileReader = class {
    async readAsDataURL(blob) {
      this.result = `data:application/octet-stream;base64,${Buffer.from(await blob.arrayBuffer()).toString('base64')}`;
      this.onload();
    }
  };
  try {
    await assert.rejects(transport.uploadTorrent(new Blob(['new']), {
      savePath: '/downloads', filePriorities: [], previewInfoHash: 'hash-of-preview',
    }), { message: changed });
  } finally { delete globalThis.FileReader; }
});

test('an empty reply body is null', async () => {
  const e = env((url) => (url === '/api/v1/info' ? json(INFO) : new Response(null, { status: 204 })));
  const t = await createHttpTransport(e.deps);
  assert.equal(await t.invoke('x', {}), null);
});

test('non-2xx replies throw the error field, else the status', async () => {
  const e = env((url, _i, calls) => {
    if (url === '/api/v1/info') return json(INFO);
    return calls.length === 2 ? json({ error: 'Path not allowed.' }, 403) : new Response('oops', { status: 500, statusText: 'Boom' });
  });
  const t = await createHttpTransport(e.deps);
  await assert.rejects(t.invoke('move_storage', {}), { message: 'Path not allowed.' });
  await assert.rejects(t.invoke('pause', {}), { message: 'oops' });
});

test('401 from a command redirects to /login', async () => {
  const e = env((url) => (url === '/api/v1/info' ? json(INFO) : json({ error: 'Authentication required.' }, 401)));
  const t = await createHttpTransport(e.deps);
  await assert.rejects(t.invoke('pause', {}), /Authentication/);
  assert.deepEqual(e.loc.redirects, ['/login']);
});

test('401 from info, or a logged-out info, redirects to /login', async () => {
  let e = env(() => json({ error: 'no' }, 401));
  await assert.rejects(createHttpTransport(e.deps));
  assert.deepEqual(e.loc.redirects, ['/login']);
  e = env(() => json({ ...INFO, logged_in: false }));
  await assert.rejects(createHttpTransport(e.deps));
  assert.deepEqual(e.loc.redirects, ['/login']);
});

test('the event stream starts on the first snapshot listener and emits the push shape', async () => {
  const e = env(ok);
  const t = await createHttpTransport(e.deps);
  assert.equal(FakeES.all.length, 0);
  const got = [];
  await t.listen('snapshot', (ev) => got.push(ev.payload));
  assert.equal(FakeES.all.length, 1);
  assert.equal(FakeES.all[0].url, '/api/v1/events');
  FakeES.all[0].fire('snapshot', { snapshot: snap(1, { a: row('one') }), status: { listen_port: 1 } });
  assert.deepEqual(got[0], { snapshot: snap(1, { a: row('one') }), status: { listen_port: 1 } });
});

test('changes are applied onto the last snapshot', async () => {
  const e = env(ok);
  const t = await createHttpTransport(e.deps);
  const got = [];
  await t.listen('snapshot', (ev) => got.push(ev.payload));
  const es = FakeES.all[0];
  es.fire('snapshot', { snapshot: snap(1, { a: row('one') }), status: {} });
  es.fire('changes', { changes: { base_version: 1, version: 2, session: { download_rate: 5 }, torrents: { a: { changed: { row: { name: 'two' } } } } }, status: { dht_nodes: 3 } });
  es.fire('changes', { changes: { base_version: 2, version: 3, torrents: { b: { added: row('b') } } }, status: {} });
  assert.equal(got.length, 3);
  assert.equal(got[1].snapshot.version, 2);
  assert.equal(got[1].snapshot.session.download_rate, 5);
  assert.equal(got[1].snapshot.torrents.a.row.name, 'two');
  assert.deepEqual(got[1].status, { dht_nodes: 3 });
  assert.deepEqual(Object.keys(got[2].snapshot.torrents), ['a', 'b']);
  assert.equal(es.closed, false);
});

test('a base mismatch closes the stream and reconnects after the backoff', async () => {
  const e = env(ok);
  const t = await createHttpTransport(e.deps);
  const got = [];
  await t.listen('snapshot', (ev) => got.push(ev.payload));
  const es = FakeES.all[0];
  es.fire('snapshot', { snapshot: snap(1), status: {} });
  es.fire('changes', { changes: { base_version: 7, version: 8 }, status: {} });
  assert.equal(es.closed, true);
  assert.equal(t.connection, 'reconnecting');
  assert.equal(got.length, 1);
  assert.equal(e.timers.length, 1);
  assert.equal(e.timers[0].ms, 1000);
  e.timers[0].fn();
  assert.equal(FakeES.all.length, 2);
  FakeES.all[1].fire('open');
  assert.equal(t.connection, 'reconnecting');
  FakeES.all[1].fire('snapshot', { snapshot: snap(9), status: {} });
  assert.equal(t.connection, 'connected');
  assert.equal(got.at(-1).snapshot.version, 9);
});

test('changes before any snapshot force a reconnect', async () => {
  const e = env(ok);
  const t = await createHttpTransport(e.deps);
  await t.listen('snapshot', () => {});
  FakeES.all[0].fire('changes', { changes: { base_version: 1, version: 2 }, status: {} });
  assert.equal(FakeES.all[0].closed, true);
});

test('a restarted HTTP server sends a fresh diff base with a lower version', async () => {
  const e = env(ok);
  const t = await createHttpTransport(e.deps);
  const order = createSnapshotOrder();
  const versions = [];
  await t.listen('snapshot', ({ payload }) => {
    if (order.accept(payload)) versions.push(payload.snapshot.version);
  });
  await t.listen('connection', ({ payload }) => {
    if (payload === 'connected') order.reset();
  });
  const first = FakeES.all[0];
  first.fire('snapshot', { snapshot: snap('100'), status: {} });
  first.fire('error');
  await new Promise((resolve) => setImmediate(resolve));
  e.timers[0].fn();
  const restarted = FakeES.all[1];
  restarted.fire('snapshot', { snapshot: snap('1'), status: {} });
  restarted.fire('changes', { changes: { base_version: '1', version: '2' }, status: {} });
  assert.deepEqual(versions, ['100', '1', '2']);
});

test('errors reconnect with backoff 1, 2, 4 … capped at 30 s and report the state', async () => {
  const e = env(ok);
  const t = await createHttpTransport(e.deps);
  const states = [];
  await t.listen('connection', (ev) => states.push(ev.payload));
  await t.listen('snapshot', () => {});
  assert.equal(t.connection, 'connecting');
  FakeES.all[0].fire('open');
  assert.equal(t.connection, 'connected');
  const delays = [];
  for (let i = 0; i < 7; i++) {
    FakeES.all.at(-1).fire('error');
    await new Promise((r) => setImmediate(r)); // let the session check settle
    assert.equal(t.connection, 'reconnecting');
    assert.equal(FakeES.all.at(-1).closed, true);
    const timer = e.timers.at(-1);
    delays.push(timer.ms / 1000);
    timer.fn();
  }
  assert.deepEqual(delays, [1, 2, 4, 8, 16, 30, 30]);
  assert.deepEqual(BACKOFF_SECS, [1, 2, 4, 8, 16, 30]);
  FakeES.all.at(-1).fire('snapshot', { snapshot: snap(1), status: {} });
  assert.equal(t.connection, 'connected');
  assert.deepEqual(states, ['connected', 'reconnecting', 'connected']);
  FakeES.all.at(-1).fire('error');
  await new Promise((r) => setImmediate(r));
  assert.equal(e.timers.at(-1).ms, 1000); // a good snapshot resets the backoff
});

test('a stream error with an expired session redirects to /login instead of retrying', async () => {
  let loggedIn = true;
  const e = env((url) => (url === '/api/v1/info' ? json({ ...INFO, logged_in: loggedIn }) : json(null)));
  const t = await createHttpTransport(e.deps);
  await t.listen('snapshot', () => {});
  loggedIn = false;
  FakeES.all[0].fire('error');
  await new Promise((r) => setImmediate(r));
  assert.deepEqual(e.loc.redirects, ['/login']);
  assert.equal(e.timers.length, 0);
});

test('a 401 from the session check redirects too', async () => {
  let down = false;
  const e = env((url) => (down ? json({}, 401) : url === '/api/v1/info' ? json(INFO) : json(null)));
  const t = await createHttpTransport(e.deps);
  await t.listen('snapshot', () => {});
  down = true;
  FakeES.all[0].fire('error');
  await new Promise((r) => setImmediate(r));
  assert.deepEqual(e.loc.redirects, ['/login']);
});

test('toasts map to toast-error, and non-errors to toast', async () => {
  const e = env(ok);
  const t = await createHttpTransport(e.deps);
  const errors = [], infos = [];
  await t.listen('toast-error', (ev) => errors.push(ev.payload));
  await t.listen('toast', (ev) => infos.push(ev.payload));
  await t.listen('snapshot', () => {});
  const es = FakeES.all[0];
  es.fire('toast', { message: 'Tracker said no', error: true });
  es.fire('toast', { message: 'Done', error: false });
  es.fire('toast', { nope: 1 });
  assert.deepEqual(errors, ['Tracker said no']);
  assert.deepEqual(infos, ['Done']);
});

test('unlistening the last snapshot listener closes the stream', async () => {
  const e = env(ok);
  const t = await createHttpTransport(e.deps);
  const off = await t.listen('snapshot', () => {});
  off();
  assert.equal(FakeES.all[0].closed, true);
});

test('uploadTorrent posts the bytes with the query and headers', async () => {
  const e = env((url) => (url === '/api/v1/info' ? json(INFO) : json({ id: 'x' })));
  const t = await createHttpTransport(e.deps);
  const blob = new Blob(['d4:infod]e']);
  assert.deepEqual(await t.uploadTorrent(blob, { savePath: '/data/a b', paused: true }), { id: 'x' });
  const c = e.calls[1];
  assert.equal(c.url, '/api/v1/torrents?save_path=%2Fdata%2Fa+b&paused=true');
  assert.equal(c.init.method, 'POST');
  assert.equal(c.init.headers['Content-Type'], 'application/x-bittorrent');
  assert.equal(c.init.headers['X-NT-Request'], '1');
  assert.equal(c.init.body, blob);
  assert.equal(t.torrentUrl('7'), '/api/v1/torrents/7/torrent');
  await t.uploadTorrent(blob, { savePath: '/data/a b' });
  assert.equal(e.calls[2].url, '/api/v1/torrents?save_path=%2Fdata%2Fa+b');
});

test('logout posts and goes to /login', async () => {
  const e = env((url) => (url === '/api/v1/info' ? json(INFO) : new Response(null, { status: 204 })));
  const t = await createHttpTransport(e.deps);
  await t.logout();
  assert.equal(e.calls[1].url, '/api/v1/logout');
  assert.equal(e.calls[1].init.headers['X-NT-Request'], '1');
  assert.deepEqual(e.loc.redirects, ['/login']);
});
