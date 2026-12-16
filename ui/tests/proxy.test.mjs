import assert from 'node:assert/strict';
import { test } from 'node:test';

import { proxyDraft, proxyHostError, proxyUpdate, validateProxy, wipeProxyPassword } from '../proxy.js';

const view = {
  kind: 'socks5', host: 'proxy.example', port: 1080, username: 'alice', password_set: true,
  peers: true, trackers: false, web_seeds: true, force_proxy: false,
};
const pair = (overrides = {}) => {
  const baseline = proxyDraft(view);
  return [{ ...baseline, ...overrides }, baseline];
};

test('blank password keeps saved credentials', () => {
  const [draft, baseline] = pair();
  assert.equal(proxyUpdate(draft, baseline), undefined);
  const [moreTrackers] = pair({ trackers: true });
  const [, same] = pair();
  assert.deepEqual(proxyUpdate(moreTrackers, same), { trackers: true });
  const [retyped] = pair({ password: 'new secret ' });
  assert.deepEqual(proxyUpdate(retyped, same), { password: 'new secret ' });
  assert.equal(proxyDraft(view).password, '');
  assert.equal(proxyDraft(view).passwordSet, true);
  wipeProxyPassword(retyped);
  assert.equal(retyped.password, '');
});

test('explicit clear removes credentials', () => {
  const [draft, baseline] = pair({ clearPassword: true, username: '', password: 'typed' });
  assert.deepEqual(proxyUpdate(draft, baseline), { clear_password: true });
  assert.deepEqual(validateProxy(draft, baseline), {});
  const [other] = pair({ clearPassword: true, username: '', host: 'other.example' });
  assert.deepEqual(proxyUpdate(other, baseline), { host: 'other.example', clear_password: true });
  assert.deepEqual(validateProxy(other, baseline), {});
});

test('a saved password cannot follow a changed server unless retyped', () => {
  for (const change of [{ host: 'other.example' }, { port: '1081' }, { kind: 'http' }]) {
    const [draft, baseline] = pair(change);
    assert.match(validateProxy(draft, baseline).password, /again or clear/);
    const [retyped] = pair({ ...change, password: 'fresh' });
    assert.deepEqual(validateProxy(retyped, baseline), {});
  }
  const [off, baseline] = pair({ kind: 'none' });
  assert.deepEqual(validateProxy(off, baseline), {});
  assert.deepEqual(proxyUpdate(off, baseline), { kind: 'none' });
});

test('force preserves traffic preferences', () => {
  const [draft, baseline] = pair({ force: true });
  // The user's own switches are untouched; only force_proxy is sent.
  assert.deepEqual(proxyUpdate(draft, baseline), { force_proxy: true });
  assert.equal(draft.trackers, false);
  const [forcedOff, forcedBaseline] = pair({ kind: 'none', force: true });
  assert.deepEqual(proxyUpdate(forcedOff, forcedBaseline), { kind: 'none' });
});

test('invalid host and port block save', () => {
  const [, baseline] = pair();
  for (const host of ['', 'http://proxy.example', 'proxy.example:1080', 'user@proxy.example', 'proxy.example/x', '[::1', 'bad host', '-a.example']) {
    assert.ok(validateProxy(...pair({ host, password: 'x' }).slice(0, 1), baseline).host, host);
  }
  for (const host of ['proxy.example', '10.0.0.1', '::1', '[2001:db8::1]', 'a_b.example.']) {
    assert.equal(proxyHostError(host), '', host);
  }
  for (const port of ['', '0', '65536', 'abc', '1e3', '-1']) {
    assert.ok(validateProxy(...pair({ port }).slice(0, 1), baseline).port, port);
  }
  assert.deepEqual(validateProxy({ ...baseline, kind: 'none', host: '', port: '' }, baseline), {});
});

test('credentials follow the backend rules', () => {
  const none = proxyDraft({ kind: 'http', host: 'p.example', port: 8080 });
  const check = (overrides) => validateProxy({ ...none, ...overrides }, none);
  assert.deepEqual(check({ username: 'a', password: 'b' }), {});
  assert.ok(check({ username: 'a' }).password);
  assert.ok(check({ password: 'b' }).username);
  assert.ok(check({ username: 'a:b', password: 'p' }).username);
  assert.ok(check({ username: 'a', password: 'p\n' }).password);
  assert.ok(check({ username: 'u'.repeat(256), password: 'p' }).username);
  assert.ok(check({ username: 'u', password: 'é'.repeat(128) }).password);
  assert.deepEqual(check({ username: 'u', password: 'é'.repeat(127) }), {});
});

test('a proxy and a selected network interface cannot be combined', () => {
  const [draft, baseline] = pair();
  assert.deepEqual(Object.keys(validateProxy(draft, baseline, true)), ['binding']);
  assert.deepEqual(validateProxy({ ...draft, kind: 'none' }, baseline, true), {});
});
