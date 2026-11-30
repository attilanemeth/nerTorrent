import assert from 'node:assert/strict';
import { test } from 'node:test';
import { initialUpdateNotice, updateNotice, visibleUpdate } from '../update-state.js';

const offer = { version: '0.2.0', can_install: true };
const show = (state, update = offer, manual = false) => updateNotice(state, { type: 'offer', offer: update, manual });

test('Later dismisses this version until a manual check or a different version', () => {
  const state = show(initialUpdateNotice);
  assert.equal(visibleUpdate(state), offer);
  const dismissed = updateNotice(state, { type: 'later' });
  assert.equal(visibleUpdate(show(dismissed)), null);
  assert.equal(visibleUpdate(show(dismissed, null)), null);
  assert.equal(visibleUpdate(show(show(dismissed, null))), null);
  const manual = show(dismissed, offer, true);
  assert.equal(visibleUpdate(manual), offer);
  assert.equal(manual.manual, true);
  const next = { version: '0.3.0', can_install: false };
  assert.equal(visibleUpdate(show(dismissed, next)), next);
});

test('download progress ends at a confirmation or retry and ignores late progress', () => {
  const started = updateNotice(show(initialUpdateNotice), { type: 'install' });
  const event = { type: 'progress', progress: { phase: 'downloading', received: 24, total: null } };
  assert.equal(updateNotice(started, event).progress, event.progress);
  const confirm = updateNotice(started, { type: 'confirm' });
  assert.equal(confirm.phase, 'confirm');
  assert.equal(show(confirm), confirm);
  assert.equal(updateNotice(confirm, event), confirm);
  const applying = updateNotice(confirm, { type: 'install' });
  const failed = updateNotice(applying, { type: 'retry' });
  assert.equal(failed.phase, 'available');
  assert.equal(failed.progress, null);
  assert.equal(visibleUpdate(failed), offer);
});
