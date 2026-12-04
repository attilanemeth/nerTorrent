import assert from 'node:assert/strict';
import { test } from 'node:test';
import { formatTrackerTiers, parseTrackerTiers, trackerDraft } from '../tracker-editor.js';
import { installSheetDom } from './fixtures/sheet-dom.js';

const first = 'https://tracker.example/announce';
const backup = 'http://backup.example/announce';
const udp = 'udp://udp.example:1337/announce';
const revision = '18446744073709551615';

test('tracker tier text round trips and ignores surrounding whitespace and empty tiers', () => {
  const tiers = [[first, backup], [udp]];
  assert.equal(formatTrackerTiers(tiers), `${first}\n${backup}\n\n${udp}`);
  const result = parseTrackerTiers(`\r\n ${first}\r\n${backup}\r\n   \r\n\r\n${udp}\r\n`);
  assert.deepEqual(result, { tiers, errors: [], summary: '3 trackers in 2 tiers' });
  assert.equal(trackerDraft('1', tiers, revision, formatTrackerTiers(tiers) + '\n ').payload, null);
  assert.deepEqual(trackerDraft('1', tiers, revision, '').payload, { id: '1', tiers: [], ifCurrent: revision });
});

test('tracker validation reports physical lines and enforces URL byte and count limits', () => {
  const result = parseTrackerTiers(`${first}\n\nhtp:/broken-url\nudp://example.org/announce\nhttps://tracker.example:443/announce`);
  assert.deepEqual(result.errors, [
    'Line 3: not a valid http(s) or udp tracker URL',
    'Line 4: not a valid http(s) or udp tracker URL',
    'Line 5: duplicate tracker URL',
  ]);
  assert.equal(result.summary, '4 trackers in 2 tiers');
  assert.match(parseTrackerTiers(first + '?p=' + 'é'.repeat(2100)).errors[0], /^Line 1:/);
  assert.match(parseTrackerTiers('https:tracker.example/announce?next=http://example.org').errors[0], /^Line 1:/);
  const tooMany = Array.from({ length: 33 }, (_, i) => `https://tracker${i}.example/announce`).join('\n');
  assert.deepEqual(parseTrackerTiers(tooMany).errors, ['At most 32 trackers are allowed']);
});

test('the private tracker sheet validates edits and sends the revision and new tiers on Save', async () => {
  const root = installSheetDom();
  const calls = [];
  globalThis.__TAURI__ = { core: { invoke: async (cmd, args) => { calls.push({ cmd, args }); } } };
  const { ready } = await import('../api.js');
  const { editTrackersSheet } = await import('../sheets.js');
  await ready;
  let saved = false;
  editTrackersSheet({ id: '7', name: 'Example torrent', private: true, trackers: [[first]], tracker_revision: revision }, () => { saved = true; });
  const button = root.find((el) => el.tag === 'button' && el.textContent === 'Save');
  const input = root.find((el) => el.tag === 'textarea');
  assert.equal(root.find((el) => el.tag === 'label').for, input.id);
  assert.ok(root.find((el) => el.className === 'tracker-warning'));
  assert.equal(input.value, first);
  assert.equal(button.disabled, true);
  input.value = `${first}\n\ninvalid`;
  input.dispatchEvent(new Event('input'));
  assert.equal(button.disabled, true);
  assert.match(root.find((el) => el.id === 'tracker-editor-errors').textContent, /Line 3:/);
  input.value = `${first}\n\n${udp}`;
  input.dispatchEvent(new Event('input'));
  assert.equal(button.disabled, false);
  assert.equal(root.find((el) => el.id === 'tracker-editor-summary').textContent, '2 trackers in 2 tiers');
  button.click();
  await new Promise(setImmediate);
  assert.deepEqual(calls, [{ cmd: 'replace_trackers', args: { id: '7', tiers: [[first], [udp]], ifCurrent: revision } }]);
  assert.equal(saved, true);
  assert.equal(root.children.length, 0);
});

test('clearing an imported list larger than the web command limit sends a compact request', () => {
  const commandLimit = 1024 * 1024;
  const original = [Array.from({ length: 300 }, (_, i) => `${first}?i=${i}&text=${'x'.repeat(4000)}`)];
  assert.ok(JSON.stringify(original).length > commandLimit);
  const { payload } = trackerDraft('7', original, revision, '');
  assert.ok(JSON.stringify(payload).length < 100);
  assert.deepEqual(payload, { id: '7', tiers: [], ifCurrent: revision });
});
