// Layout: toolbar and bars at narrow window widths, phone layout, dark mode.
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { open, shot } from './lib.mjs';

const errors = [];
after(() => { console.log('# errors', errors); assert.deepEqual(errors, []); });

async function overflowReport(page) {
  return page.evaluate(() => {
    const vw = document.documentElement.clientWidth;
    const out = [];
    for (const sel of ['#toolbar', '#filterbar', '#statusbar']) {
      const bar = document.querySelector(sel);
      if (!bar || !bar.offsetParent) continue;
      if (bar.scrollWidth > bar.clientWidth + 1) out.push(`${sel} scrolls (${bar.scrollWidth} > ${bar.clientWidth})`);
      for (const el of bar.querySelectorAll('button, select, input, .item')) {
        if (!el.offsetParent) continue;
        const r = el.getBoundingClientRect();
        if (r.right > vw + 0.5 || r.left < -0.5) out.push(`${sel} ${el.id || el.className || el.tagName} off-screen (${Math.round(r.left)}..${Math.round(r.right)} of ${vw})`);
      }
    }
    if (document.documentElement.scrollWidth > vw + 1) out.push(`page scrolls sideways (${document.documentElement.scrollWidth} > ${vw})`);
    return out;
  });
}

for (const width of [1000, 720, 600, 480]) {
  test(`desktop layout at ${width}px: bars fit`, async () => {
    const s = await open({ width, height: 700 });
    await s.page.locator('#tbody .row-name').first().click();
    await s.page.waitForTimeout(500);
    const issues = await overflowReport(s.page);
    await shot(s.page, `width-${width}`);
    errors.push(...s.errors); await s.browser.close();
    console.log(`# ${width}px`, issues);
    assert.deepEqual(issues, []);
  });
}

test('phone layout: list, detail page, add menu, settings', async () => {
  const s = await open({ width: 390, height: 844, mobile: true, scale: 2 });
  const { page } = s;
  await page.waitForTimeout(500);
  await shot(page, 'phone-list');
  const issues = await overflowReport(page);
  console.log('# phone', issues);
  assert.ok(await page.locator('#btn-add').isVisible(), 'phone Add button visible');
  assert.ok(!(await page.locator('#btn-settings').isVisible()), 'desktop Settings button hidden on phone');
  await page.locator('#tbody .row-name').first().tap();
  await page.waitForTimeout(600);
  await shot(page, 'phone-detail');
  const back = page.locator('#detail-back');
  assert.ok(await back.isVisible(), 'detail page has a Back button');
  await back.tap();
  await page.waitForTimeout(300);
  await page.locator('#btn-add').tap();
  await page.waitForTimeout(300);
  const addMenu = await page.locator('#menu-root').innerText();
  await shot(page, 'phone-add-menu');
  assert.match(addMenu, /Links/);
  await page.keyboard.press('Escape');
  await page.locator('#btn-more').tap();
  await page.waitForTimeout(300);
  const more = await page.locator('#menu-root').innerText();
  console.log('# phone more menu:', more.replace(/\n/g, ' | '));
  await shot(page, 'phone-more-menu');
  const settings = page.locator('#menu-root').getByText('Settings…', { exact: true });
  assert.ok(await settings.count(), 'Settings reachable from More');
  await settings.tap();
  await page.waitForTimeout(600);
  await shot(page, 'phone-settings');
  const sheetBox = await page.locator('#sheet-root .sheet').boundingBox();
  assert.ok(sheetBox.width <= 390.5, `settings sheet fits (${sheetBox.width})`);
  errors.push(...s.errors); await s.browser.close();
  assert.deepEqual(issues, []);
});

test('dark mode screenshots: list, detail, files, settings', async () => {
  const s = await open({ scheme: 'dark', scale: 2 });
  const { page } = s;
  await page.locator('#tbody .row-name').first().click();
  await page.waitForTimeout(800);
  await shot(page, 'dark-main');
  await page.locator('#tabs').getByText('Files', { exact: true }).click();
  await page.waitForTimeout(500);
  await shot(page, 'dark-files');
  await page.click('#btn-settings'); await page.waitForTimeout(500);
  await shot(page, 'dark-settings');
  errors.push(...s.errors); await s.browser.close();
});

test('light mode hi-dpi screenshots', async () => {
  const s = await open({ scheme: 'light', scale: 2 });
  const { page } = s;
  await page.locator('#tbody .row-name').nth(1).click();
  await page.waitForTimeout(800);
  await shot(page, 'light-main');
  await page.locator('#tabs').getByText('Speed', { exact: true }).click();
  await page.waitForTimeout(500);
  await shot(page, 'light-speed');
  errors.push(...s.errors); await s.browser.close();
});
