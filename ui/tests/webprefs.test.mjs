import assert from 'node:assert/strict';
import { test } from 'node:test';

const store = new Map();
globalThis.localStorage = { getItem: (k) => store.get(k) ?? null, setItem: (k, v) => store.set(k, String(v)), removeItem: (k) => store.delete(k) };
const w = await import('../webprefs.js');

test('goals convert between the session settings and the sheet fields', () => {
  assert.deepEqual(w.goalsFromSession({ seed_ratio_limited: true, seed_ratio_limit: 2.5, idle_seeding_limit_enabled: true, idle_seeding_limit: 30 }), { ratio_milli: 2500, seed_time_secs: 1800 });
  assert.deepEqual(w.goalsFromSession({ seed_ratio_limited: false, seed_ratio_limit: 2, idle_seeding_limit_enabled: false, idle_seeding_limit: 30 }), { ratio_milli: null, seed_time_secs: null });
  assert.deepEqual(w.goalsToSession({ ratio_milli: 1500, seed_time_secs: 3600 }), { seed_ratio_limited: true, seed_ratio_limit: 1.5, idle_seeding_limit_enabled: true, idle_seeding_limit: 60 });
  assert.deepEqual(w.goalsToSession({ ratio_milli: null, seed_time_secs: null }), { seed_ratio_limited: false, idle_seeding_limit_enabled: false });
});

test('appearance and recent paths live in localStorage', () => {
  assert.equal(w.readAppearance(), 'system');
  w.saveAppearance('dark');
  assert.equal(w.readAppearance(), 'dark');
  w.saveAppearance('system');
  assert.equal(w.readAppearance(), 'system');
  w.rememberPath('/a'); w.rememberPath('/b'); w.rememberPath('/a');
  assert.deepEqual(w.recentPaths(), ['/a', '/b']);
  assert.deepEqual(w.pathChoices({ download_dir: '/d' }, ['/b', '/c']), ['/d', '/a', '/b', '/c']);
  assert.deepEqual(w.pathChoices({ download_dir: '/d', allowed_dirs: ['/d', '/z', '/a'] }, ['/c']), ['/d', '/z', '/a', '/b', '/c']);
});

test('blocked storage never throws', () => {
  const saved = globalThis.localStorage;
  globalThis.localStorage = { getItem() { throw new Error('blocked'); }, setItem() { throw new Error('blocked'); }, removeItem() { throw new Error('blocked'); } };
  assert.equal(w.readAppearance(), 'system');
  w.saveAppearance('dark'); w.rememberPath('/x');
  assert.deepEqual(w.recentPaths(), []);
  globalThis.localStorage = saved;
});

test('loadWebSettings fills ctx.settings from get_session_settings', async () => {
  const ctx = {};
  const calls = [];
  await w.loadWebSettings(async (cmd, args) => { calls.push([cmd, args]); return { download_dir: '/dl', seed_ratio_limited: true, seed_ratio_limit: 2, idle_seeding_limit_enabled: false }; }, ctx);
  assert.deepEqual(calls, [['get_session_settings', {}]]);
  assert.equal(ctx.settings.download_dir, '/dl');
  assert.equal(ctx.settings.start_paused, false);
  assert.equal(ctx.settings.engine, null);
  assert.deepEqual(ctx.settings.seeding, { ratio_milli: 2000, seed_time_secs: null });
});

test('loadWebSettings uses the host Start paused default', async () => {
  const ctx = {};
  await w.loadWebSettings(async () => ({ start_paused: true }), ctx);
  assert.equal(ctx.settings.start_paused, true);
});

test('the configured incomplete folder is suggested even when disabled', async () => {
  const ctx = {};
  await w.loadWebSettings(async () => ({
    download_dir: '/d', incomplete_dir: '/d/partial', incomplete_dir_enabled: false,
  }), ctx);
  assert.equal(ctx.settings.incomplete_dir, '/d/partial');
  assert.equal(ctx.settings.incomplete_dir_enabled, false);
  assert.deepEqual(w.pathChoices(ctx.settings).slice(0, 2), ['/d', '/d/partial']);
});
