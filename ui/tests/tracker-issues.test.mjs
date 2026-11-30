import assert from 'node:assert/strict';
import { test } from 'node:test';
import { trackerIssueMessages } from '../util.js';

test('shows each issue once per torrent until it changes or clears', () => {
  const tracker = { key: '1', origin: 'https://example.test:443', reason: 'passkey invalid' };
  const other = { ...tracker, key: '2' };
  const first = { name: 'Debian', tracker_issues: [tracker] };
  assert.deepEqual(trackerIssueMessages(first), ['Debian — https://example.test:443: passkey invalid']);
  assert.deepEqual(trackerIssueMessages(first, first), []);
  const changed = { ...first, tracker_issues: [tracker, other] };
  assert.equal(trackerIssueMessages(changed, first).length, 1);
  assert.deepEqual(trackerIssueMessages({ name: 'Debian' }, changed), []);
  assert.equal(trackerIssueMessages(first, { name: 'Debian' }).length, 1);
  assert.equal(trackerIssueMessages({ ...first, name: 'Ubuntu' }).length, 1);
});
