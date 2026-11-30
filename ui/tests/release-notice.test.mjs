import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createReleaseNotice } from '../release-notice.js';

test('release notice appears, can be dismissed, and reappears for a newer version', () => {
  const message = { textContent: '' };
  const link = {};
  const button = { addEventListener(name, handler) { this[name] = handler; } };
  const elements = { '[role="status"]': message, a: link, button };
  const notice = { hidden: true, querySelector: (selector) => elements[selector] };
  const show = createReleaseNotice(notice);
  const url = 'https://github.com/owner/project/releases/tag/v0.1.0';
  const release = { version: '0.1.0', url };

  show(release);
  assert.equal(notice.hidden, false);
  assert.equal(message.textContent, 'nerTorrent v0.1.0 is available');
  assert.equal(link.href, url);
  button.click();
  show(release);
  assert.equal(notice.hidden, true);
  show({ ...release, version: '0.1.1', url: url.replace('0.1.0', '0.1.1') });
  assert.equal(notice.hidden, false);
  show(null);
  assert.equal(notice.hidden, true);
  show({ ...release, version: '0.2.0', url: 'https://example.com/' });
  assert.equal(notice.hidden, true);
});
