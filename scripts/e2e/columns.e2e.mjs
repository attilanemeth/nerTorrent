// Torrent list columns: Added visible by default, resize, reorder, chooser, sort; all kept after
// a page reload and a daemon restart (the layout lives in localStorage).
import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { open, shot, TORRENTS, login, dropRestartNoise, restartDaemon } from './lib.mjs';

let s;
before(async () => { s = await open(); });
after(async () => {
  await s.browser.close();
  console.log('# errors', s.errors);
  assert.deepEqual(s.errors, []);
});

const headers = () => s.page.locator('#thead .th').evaluateAll((els) => els.map((e) => e.dataset.key));
const width = (key) => s.page.locator(`#thead .th[data-key="${key}"]`).evaluate((e) => Math.round(e.getBoundingClientRect().width));
const sortOf = () => s.page.locator('#thead .th[aria-sort]').evaluate((e) => `${e.dataset.key}:${e.getAttribute('aria-sort')}`);

async function ensureRows() {
  if (await s.page.locator('#tbody .row-name').count() >= 2) return;
  const [fc] = await Promise.all([s.page.waitForEvent('filechooser'), s.page.click('#btn-add-file')]);
  await fc.setFiles([`${TORRENTS}/Large Dataset Archive.tar.torrent`, `${TORRENTS}/Ubuntu Test ISO Pack.torrent`]);
  await s.page.locator('#sheet-root .sheet-foot .btn.primary').click();
  await s.page.locator('#tbody .row-name').nth(1).waitFor();
}

test('Added column is visible by default, Added values present', async () => {
  await s.page.evaluate(() => { localStorage.clear(); });
  await s.page.reload(); await s.page.waitForSelector('#thead .th');
  await ensureRows();
  const keys = await headers();
  console.log('# default columns', keys.join(','));
  assert.ok(keys.includes('added'), 'Added visible');
  const added = await s.page.locator('#tbody').evaluate((tb) => tb.innerText);
  // The date fits its default width: no cell of the column is cut off.
  const cut = await s.page.evaluate(() => {
    const th = document.querySelector('#thead .th[data-key="added"]');
    const col = [...th.parentNode.children].indexOf(th);
    return [...document.querySelectorAll('#tbody .row-name')].map((n) => n.closest('.row'))
      .map((row) => row.children[col]).filter((cell) => cell && [cell, ...cell.querySelectorAll('*')]
        .some((el) => el.scrollWidth > el.clientWidth + 0.5)).map((cell) => cell.textContent);
  });
  assert.deepEqual(cut, [], 'Added dates are not cut off');
  assert.match(added, /\d{4}-\d{2}-\d{2} \d{2}:\d{2}/);
});

test('column chooser hides and shows a column', async () => {
  const { page } = s;
  await page.locator('#thead .th[data-key="peers"] .th-sort').click({ button: 'right' });
  await page.locator('#menu-root').getByText('Columns', { exact: true }).hover();
  await page.waitForTimeout(300);
  await shot(page, 'columns-chooser');
  const sub = await page.locator('#menu-root').innerText();
  console.log('# chooser', sub.replace(/\n/g, ' | '));
  await page.locator('#menu-root [role=menuitemcheckbox]', { hasText: 'Peers' }).click();
  await page.waitForTimeout(200);
  assert.ok(!(await headers()).includes('peers'), 'Peers hidden');
  await page.keyboard.press('Escape');
});

test('resize a column by dragging its edge', async () => {
  const { page } = s;
  const before = await width('size');
  const box = await page.locator('#thead .th[data-key="size"] .col-resizer').boundingBox();
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
  await page.mouse.down();
  await page.mouse.move(box.x + 60, box.y + box.height / 2, { steps: 6 });
  await page.mouse.up();
  const afterW = await width('size');
  console.log('# size width', before, '->', afterW);
  assert.ok(afterW > before + 30, `wider: ${before} -> ${afterW}`);
});

test('reorder columns by dragging a header', async () => {
  const { page } = s;
  const order = await headers();
  const src = await page.locator('#thead .th[data-key="state"] .th-sort').boundingBox();
  const dst = await page.locator('#thead .th[data-key="size"] .th-sort').boundingBox();
  await page.mouse.move(src.x + 10, src.y + src.height / 2);
  await page.mouse.down();
  await page.mouse.move(src.x - 20, src.y + src.height / 2, { steps: 4 });
  await page.mouse.move(dst.x + 4, dst.y + dst.height / 2, { steps: 8 });
  await shot(page, 'columns-dragging');
  await page.mouse.up();
  const next = await headers();
  console.log('# order', order.join(','), '->', next.join(','));
  assert.ok(next.indexOf('state') < next.indexOf('size'), 'State moved before Size');
});

test('reorder with the menu (Move left)', async () => {
  const { page } = s;
  const order = await headers();
  await page.locator('#thead .th[data-key="added"] .th-sort').click({ button: 'right' });
  await page.locator('#menu-root').getByText('Move left', { exact: true }).click();
  const next = await headers();
  assert.equal(next.indexOf('added'), order.indexOf('added') - 1);
});

test('sort by clicking a header, both directions', async () => {
  const { page } = s;
  await page.locator('#thead .th[data-key="size"] .th-sort').click();
  const first = await sortOf();
  await page.locator('#thead .th[data-key="size"] .th-sort').click();
  const second = await sortOf();
  console.log('# sort', first, second);
  assert.match(first, /^size:/); assert.match(second, /^size:/); assert.notEqual(first, second);
  const names = await page.locator('#tbody .row-name').allInnerTexts();
  console.log('# rows', names.join(' / '));
  await shot(page, 'columns-customized');
});

test('layout and sort survive a reload and a daemon restart', async () => {
  const { page } = s;
  const want = { keys: await headers(), size: await width('size'), sort: await sortOf() };
  await page.reload(); await page.waitForSelector('#thead .th');
  assert.deepEqual({ keys: await headers(), size: await width('size'), sort: await sortOf() }, want, 'after reload');
  restartDaemon();
  // Web sessions end on restart by design (docs/WEBUI.md), so log in again.
  await login(page);
  dropRestartNoise(s.errors);
  await page.waitForSelector('#thead .th');
  await page.locator('#tbody .row-name').first().waitFor();
  assert.deepEqual({ keys: await headers(), size: await width('size'), sort: await sortOf() }, want, 'after ntd restart');
});

test('Reset columns restores the defaults', async () => {
  const { page } = s;
  await page.locator('#thead .th[data-key="name"] .th-sort').click({ button: 'right' });
  await page.locator('#menu-root').getByText('Reset columns', { exact: true }).click();
  const keys = await headers();
  assert.ok(keys.includes('peers') && keys.includes('added'));
});
