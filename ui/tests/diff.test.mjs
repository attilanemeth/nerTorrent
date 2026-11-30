import assert from 'node:assert/strict';
import { readFileSync, readdirSync } from 'node:fs';
import { test } from 'node:test';

import { applyChanges } from '../diff.js';

const fixturesDir = new URL('./fixtures/', import.meta.url);
const fixtures = readdirSync(fixturesDir).filter(name => /^diff-.*\.json$/.test(name)).sort();
assert.ok(fixtures.length > 0, 'Rust diff fixtures are present');

function freeze(value) {
  if (value !== null && typeof value === 'object') {
    for (const child of Object.values(value)) freeze(child);
    Object.freeze(value);
  }
  return value;
}

for (const name of fixtures) {
  test(name, () => {
    const { prev, changes, next } = freeze(JSON.parse(readFileSync(new URL(name, fixturesDir), 'utf8')));
    assert.deepEqual(applyChanges(prev, changes), next);
    assert.throws(() => applyChanges(next, changes), /require base version/);
  });
}

test('rejects row operations that do not match the base', () => {
  const { prev } = JSON.parse(readFileSync(new URL(fixtures[0], fixturesDir), 'utf8'));
  const base = { ...prev, torrents: {} };
  const bump = torrents => ({ base_version: base.version, version: `${base.version}1`, torrents });
  assert.throws(() => applyChanges(base, bump({ 7: 'removed' })), /missing/);
  assert.throws(() => applyChanges(base, bump({ 7: { changed: {} } })), /missing/);
  const full = { ...base, torrents: { 7: { row: {}, peers: {}, files: {} } } };
  assert.throws(() => applyChanges(full, bump({ 7: { added: {} } })), /existing/);
});
