import assert from 'node:assert/strict';
import { test } from 'node:test';
import { parseLinkBatch } from '../util.js';

const magnet = 'MAGNET:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567';

test('batch parser preserves mixed schemes, physical lines and query encoding', () => {
  const url = 'HTTPS://example.test/download?token=a%2Bb%26c';
  const text = `# A URI list\r\n ${url}  \r\n\r ${magnet}\nfile:///tmp/x.torrent\rhttp://example.test/`;
  assert.deepEqual(parseLinkBatch(text), { hasLinks: true, rows: [
    { line: 2, kind: 'url', value: url },
    { line: 4, kind: 'magnet', value: magnet },
    { line: 5, kind: 'invalid', value: 'file:///tmp/x.torrent', error: 'Enter a magnet link or an HTTP(S) torrent URL.' },
    { line: 6, kind: 'url', value: 'http://example.test/' },
  ] });
});

test('batch parser retains malformed rows and rejects URL credentials, whitespace and controls', () => {
  const values = ['https://', 'https://user:pass@example.test', 'https://@example.test',
    'https://example.test/path x', 'https://example.test/a\tb', 'https://example.test/\u007f',
    'https://example.test/a https://example.test/b', 'ftp://example.test', 'javascript:alert(1)'];
  const parsed = parseLinkBatch(values.join('\n'));
  assert.equal(parsed.hasLinks, false);
  assert.deepEqual(parsed.rows.map(({ line, kind, value }) => [line, kind, value]),
    values.map((value, i) => [i + 1, 'invalid', value]));
  for (const text of [`See ${magnet}`, `# ${magnet}`, '', undefined, null]) {
    assert.equal(parseLinkBatch(text).hasLinks, false);
  }
  assert.equal(parseLinkBatch('magnet:?xt=unvalidated').rows[0].kind, 'magnet');
});

test('batch parser enforces UTF-8 input, magnet and URL byte boundaries without truncating', () => {
  const max = 64 * 1024;
  const exact = 'magnet:?'.padEnd(max, 'a');
  assert.equal(parseLinkBatch(exact).rows[0].value, exact);
  const unicodeMagnet = 'magnet:?dn=' + 'é'.repeat((max - 12) / 2) + 'a';
  assert.equal(new TextEncoder().encode(unicodeMagnet).length, max);
  assert.equal(parseLinkBatch(unicodeMagnet).rows.length, 1);
  assert.deepEqual(parseLinkBatch(unicodeMagnet + 'a').rows, []);
  assert.match(parseLinkBatch(unicodeMagnet + 'a').error, /Split it into smaller batches/);

  const url = 'https://x/' + 'é'.repeat((8 * 1024 - 10) / 2);
  assert.equal(parseLinkBatch(url).rows[0].value, url);
  const oversized = parseLinkBatch(`${magnet}\n${url}a`);
  assert.equal(oversized.hasLinks, true);
  assert.deepEqual(oversized.rows, []);
  assert.match(oversized.error, /line 2 exceeds 8 KiB/);
});

test('batch parser rejects the 101st entry, counting malformed lines but ignoring comments and blanks', () => {
  const text = `# ignored\n\n${magnet}\n` + 'malformed\n'.repeat(99);
  assert.equal(parseLinkBatch(text).rows.length, 100);
  assert.deepEqual(parseLinkBatch(text + 'malformed').rows, []);
  assert.match(parseLinkBatch(text + 'malformed').error, /up to 100 links/);
});
