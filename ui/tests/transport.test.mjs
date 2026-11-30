import assert from 'node:assert/strict';
import { test } from 'node:test';

const CAPS = ['nativeDialogs', 'reveal', 'createTorrent', 'appSettings', 'localPaths'];
const WEB_CAPS = ['upload', 'download', 'webSettings', 'logout'];
const calls = [];
globalThis.__TAURI__ = {
  core: {
    invoke: async (cmd, args) => { calls.push(['invoke', cmd, args]); return 42; },
    Channel: class { constructor(onmessage) { this.onmessage = onmessage; } },
  },
  event: { listen: async (name) => { calls.push(['listen', name]); return () => {}; } },
  dialog: { open: async (o) => { calls.push(['open', o]); return '/x'; }, save: async (o) => { calls.push(['save', o]); return '/y'; } },
};
const api = await import('../api.js');

await api.ready;

test('window.__TAURI__ selects the tauri transport', () => {
  assert.equal(api.transport.name, 'tauri');
});

test('the tauri transport enables every desktop capability and none of the web ones', () => {
  assert.deepEqual(Object.keys(api.TAURI_CAPS).sort(), [...CAPS, ...WEB_CAPS].sort());
  for (const k of CAPS) assert.equal(api.ctx.caps[k], true, k);
  for (const k of WEB_CAPS) assert.equal(api.ctx.caps[k], false, k);
});

test('ctx.caps is the active transport capability set', () => {
  assert.equal(api.ctx.caps, api.transport.caps);
});

test('invoke, listen and dialog go through the transport', async () => {
  assert.equal(await api.invoke('get_snapshot', { a: 1 }), 42);
  await api.listen('snapshot', () => {});
  assert.equal(await api.dialog.open({ directory: true }), '/x');
  assert.equal(await api.dialog.save({ title: 't' }), '/y');
  assert.deepEqual(calls, [
    ['invoke', 'get_snapshot', { a: 1 }],
    ['listen', 'snapshot'],
    ['open', { directory: true }],
    ['save', { title: 't' }],
  ]);
});

test('the desktop transport carries a progress callback over a Tauri channel', () => {
  const delivered = [];
  const channel = api.transport.channel((message) => delivered.push(message));
  channel.onmessage({ received: 24 });
  assert.deepEqual(delivered, [{ received: 24 }]);
});

test('selectTransport fails clearly without a backend', async () => {
  await assert.rejects(api.selectTransport({}), /no transport/);
});

test('selectTransport picks http without __TAURI__ and reads the caps from /api/v1/info', async () => {
  const urls = [];
  const env = {
    fetch: async (url) => { urls.push(url); return new Response(JSON.stringify({ platform: 'linux', caps: { reveal: false }, auth_required: false, logged_in: true })); },
    EventSource: class {}, location: { pathname: '/', replace() {} },
    setTimeout, clearTimeout,
  };
  const t = await api.selectTransport(env);
  assert.equal(t.name, 'http');
  assert.deepEqual(urls, ['/api/v1/info']);
  assert.equal(t.caps.upload, true);
  assert.equal(t.caps.nativeDialogs, false);
  assert.equal(t.caps.logout, false);
});

test('errText formats strings and errors', () => {
  assert.equal(api.errText('x'), 'x');
  assert.equal(api.errText(new Error('boom')), 'boom');
});
