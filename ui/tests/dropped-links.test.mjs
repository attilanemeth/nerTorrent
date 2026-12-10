import assert from 'node:assert/strict';
import { test } from 'node:test';
import { parseDroppedLinks } from '../util.js';

const magnet = 'magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567';

test('URI lists skip comments and prefer the first magnet link', () => {
  const text = `# ${magnet}&dn=comment\r\nhttps://example.test/a.torrent\r\n\r\n  ${magnet}  \r\n${magnet}&dn=second`;
  assert.deepEqual(parseDroppedLinks(text), { kind: 'magnet', value: magnet });
});

test('plain magnet text is trimmed and the scheme is case-insensitive', () => {
  assert.deepEqual(parseDroppedLinks(`  ${magnet}\n`), { kind: 'magnet', value: magnet });
  const uppercase = magnet.replace('magnet:', 'MAGNET:');
  assert.deepEqual(parseDroppedLinks(uppercase), { kind: 'magnet', value: uppercase });
});

test('HTTP(S) URLs are returned as url when there is no magnet', () => {
  const http = 'http://example.test/a.torrent';
  const https = 'HTTPS://example.test/b.torrent';
  assert.deepEqual(parseDroppedLinks(`# A list\nfile:///tmp/a.torrent\n${http}\n${https}`), { kind: 'url', value: http });
  assert.deepEqual(parseDroppedLinks(https), { kind: 'url', value: https });
});

test('unsupported schemes, malformed web URLs and unrelated text are ignored', () => {
  for (const text of ['javascript:alert(1)', 'file:///tmp/a.torrent', 'data:text/plain,torrent',
    'https://', `Link: ${magnet}`, `# ${magnet}`, '', undefined]) {
    assert.equal(parseDroppedLinks(text), null);
  }
});

test('oversized input is rejected before a leading magnet can be accepted', () => {
  const maxLength = 64 * 1024;
  assert.deepEqual(parseDroppedLinks(magnet.padEnd(maxLength)), { kind: 'magnet', value: magnet });
  assert.equal(parseDroppedLinks(magnet.padEnd(maxLength + 1)), null);
});
