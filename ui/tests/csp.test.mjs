// Keeps the UI compatible with CSP `script-src 'self'; style-src 'self'` (docs/WEBUI.md §5).
import assert from 'node:assert/strict';
import { readdirSync, readFileSync } from 'node:fs';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('..', import.meta.url));
const files = (ext) => readdirSync(root).filter((f) => f.endsWith(ext)).map((f) => [f, readFileSync(root + f, 'utf8')]);
const sources = [...files('.js'), ...files('.html')];

const RULES = [
  [/\bstyle\s*:/, "`style:` key passed to h() (use a CSS class or element.style.prop = …)"],
  [/\bstyle\s*=/, 'style="…" attribute (use a CSS class or element.style.prop = …)'],
  [/setAttribute\(\s*['"`]style['"`]/, "setAttribute('style', …)"],
  [/\.style\s*=(?!=)/, 'assignment to element.style (assign element.style.<prop> instead)'],
  [/cssText/, 'style.cssText'],
  [/<style[\s>]/i, 'inline <style> element'],
  [/<script(?![^>]*\bsrc=)[^>]*>/i, 'inline <script>'],
  [/\son[a-z]+\s*=\s*["']/i, 'inline event handler attribute'],
  [/javascript:/i, 'javascript: URL'],
];

test('there are UI sources to check', () => {
  assert.ok(sources.length >= 8);
  assert.ok(sources.some(([f]) => f === 'index.html'));
});

for (const [re, what] of RULES) {
  test(`no ${what}`, () => {
    const hits = [];
    for (const [file, text] of sources) {
      text.split('\n').forEach((line, i) => { if (re.test(line)) hits.push(`${file}:${i + 1}: ${line.trim()}`); });
    }
    assert.deepEqual(hits, []);
  });
}
