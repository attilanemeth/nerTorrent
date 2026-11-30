import assert from 'node:assert/strict';
import { test } from 'node:test';
import * as r from '../remote.js';

const state = (o = {}) => ({ enabled: false, port: 9092, allowLan: false, username: 'admin', passwordSet: false, allowedDirs: [], running: false, urls: [], error: null, ...o });

test('draft mirrors the state; password starts empty', () => {
  const d = r.draftFromState(state({ passwordSet: true, allowedDirs: ['/a'] }));
  assert.deepEqual(d, { enabled: false, port: '9092', allowLan: false, username: 'admin', password: '', passwordSet: true, allowedDirs: ['/a'] });
  assert.equal(r.draftFromState(null).port, '9092');
});

test('enabling needs a saved or typed password', () => {
  const d = r.draftFromState(state());
  assert.equal(r.canEnable(d), false);
  assert.match(r.enableHint(d), /password/);
  d.password = 'x';
  assert.equal(r.canEnable(d), true);
  assert.equal(r.enableHint(d), null);
  assert.equal(r.canEnable(r.draftFromState(state({ passwordSet: true }))), true);
});

test('port parsing', () => {
  assert.equal(r.parsePort('9092'), 9092);
  assert.equal(r.parsePort(' 1 '), 1);
  assert.equal(r.parsePort('65535'), 65535);
  for (const bad of ['', '0', '65536', '-1', '1.5', 'abc', '999999']) assert.equal(r.parsePort(bad), null, bad);
});

test('validation', () => {
  const d = r.draftFromState(state());
  assert.deepEqual(r.validate(d), {});
  d.port = '0';
  assert.ok(r.validate(d).port);
  d.port = '80'; d.enabled = true;
  assert.ok(r.validate(d).password);
  d.password = 'pw'; d.username = '  ';
  assert.deepEqual(Object.keys(r.validate(d)), ['username']);
});

test('payload keeps the saved password with null', () => {
  const d = r.draftFromState(state({ passwordSet: true, enabled: true }));
  d.username = ' bob '; d.allowLan = true;
  assert.deepEqual(r.buildPayload(d), { enabled: true, port: 9092, allowLan: true, username: 'bob', password: null, allowedDirs: [] });
  d.password = 'secret';
  assert.equal(r.buildPayload(d).password, 'secret');
});

test('folder list edits', () => {
  let l = r.addDir([], '/a');
  l = r.addDir(l, '/a'); l = r.addDir(l, ' '); l = r.addDir(l, '/b');
  assert.deepEqual(l, ['/a', '/b']);
  assert.deepEqual(r.removeDir(l, '/a'), ['/b']);
});

test('dirty check', () => {
  const s = state({ passwordSet: true, allowedDirs: ['/a'] });
  const d = r.draftFromState(s);
  assert.equal(r.isDirty(d, s), false);
  assert.equal(r.isDirty(d, null), false);
  d.password = 'n'; assert.equal(r.isDirty(d, s), true);
  d.password = ''; d.allowedDirs = ['/a', '/b']; assert.equal(r.isDirty(d, s), true);
  d.allowedDirs = ['/a']; d.port = '9093'; assert.equal(r.isDirty(d, s), true);
});

test('status text', () => {
  assert.deepEqual(r.statusOf(null), { kind: 'off', text: '', urls: [] });
  assert.deepEqual(r.statusOf(state()), { kind: 'off', text: 'Off', urls: [] });
  assert.equal(r.statusOf(state({ enabled: true })).text, 'Starting…');
  const run = r.statusOf(state({ enabled: true, running: true, urls: ['http://127.0.0.1:9092/', 'http://192.168.1.5:9092/'] }));
  assert.equal(run.kind, 'running'); assert.equal(run.urls.length, 2); assert.equal(run.text, 'Running at');
  const err = r.statusOf(state({ enabled: true, error: 'port 9092 is in use', running: false }));
  assert.deepEqual(err, { kind: 'error', text: 'port 9092 is in use', urls: [] });
});
