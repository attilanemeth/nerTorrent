// Settings sheet: speed limits (and no "null" text), alternative speed + schedule, queue,
// seeding goals, label folders, proxy, appearance. Values are checked after reopening
// the sheet, after a page reload, and through Transmission RPC where it exposes them.
import { test, before, after, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import { open, shot, tested, TORRENTS, DOWNLOADS } from './lib.mjs';

const MOVIES = path.join(DOWNLOADS, 'movies');

let s;
before(async () => { s = await open(); });
after(async () => {
  await s.browser.close();
  console.log('# errors', s.errors);
  assert.deepEqual(s.errors, []);
});

afterEach(async () => {
  for (let i = 0; i < 3 && await s.page.locator('#sheet-root .sheet').count(); i++) {
    await s.page.keyboard.press('Escape');
    await s.page.waitForTimeout(300);
  }
});
const sheet = () => s.page.locator('#sheet-root .sheet').last();
async function openSettings() {
  await s.page.click('#btn-settings');
  await sheet().getByText('Speed limits', { exact: true }).waitFor();
  await s.page.waitForTimeout(300);
  return sheet();
}
async function save() {
  await sheet().locator('.sheet-foot').getByRole('button', { name: 'Save' }).click();
  await s.page.locator('#sheet-root .sheet').waitFor({ state: 'detached', timeout: 10000 });
}
const session = async () => (await tested({ method: 'session-get', arguments: {} })).arguments;
// The two "No limit" boxes and two "Download limit" fields share labels, so pick by order.
const speed = (sh) => ({
  down: sh.getByLabel('Download limit', { exact: true }).first(),
  up: sh.getByLabel('Upload limit', { exact: true }).first(),
  downNoLimit: sh.getByLabel('No limit', { exact: true }).nth(0),
  upNoLimit: sh.getByLabel('No limit', { exact: true }).nth(1),
});

test('settings sheet text has no null/undefined/NaN', async () => {
  const sh = await openSettings();
  const text = await sh.innerText();
  await shot(s.page, 'settings-top');
  assert.doesNotMatch(text, /\bnull\b|\bundefined\b|\bNaN\b|\[object/);
  await sh.locator('.sheet-foot').getByRole('button', { name: 'Cancel' }).click();
});

test('global speed limits save and apply', async () => {
  const sh = await openSettings();
  const f = speed(sh);
  await f.downNoLimit.uncheck();
  await f.down.fill('2048');
  await f.upNoLimit.uncheck();
  await f.up.fill('512');
  await save();
  const rpc = await session();
  console.log('# rpc limits', rpc['speed-limit-down'], rpc['speed-limit-down-enabled'], rpc['speed-limit-up'], rpc['speed-limit-up-enabled']);
  assert.equal(rpc['speed-limit-down-enabled'], true);
  assert.equal(rpc['speed-limit-down'], 2048);
  assert.equal(rpc['speed-limit-up'], 512);
  await s.page.reload(); await s.page.waitForSelector('#btn-settings');
  const again = speed(await openSettings());
  assert.equal(await again.down.inputValue(), '2048');
  assert.equal(await again.downNoLimit.isChecked(), false);
  // back to unlimited
  await again.downNoLimit.check(); await again.upNoLimit.check();
  await save();
  assert.equal((await session())['speed-limit-down-enabled'], false);
});

test('alternative speed toggle in the status bar', async () => {
  const { page } = s;
  const btn = page.locator('#alt-speed');
  assert.equal(await btn.getAttribute('aria-pressed'), 'false');
  await btn.click();
  await page.waitForFunction(() => document.querySelector('#alt-speed').getAttribute('aria-pressed') === 'true');
  assert.match(await page.locator('#alt-speed-label').innerText(), /on/i);
  assert.equal((await session())['alt-speed-enabled'], true);
  await shot(page, 'alt-speed-on');
  await btn.click();
  await page.waitForFunction(() => document.querySelector('#alt-speed').getAttribute('aria-pressed') === 'false');
  assert.equal((await session())['alt-speed-enabled'], false);
});

test('alternative speed schedule saves', async () => {
  const sh = await openSettings();
  await sh.getByLabel('Alternative download limit').fill('100');
  await sh.getByLabel('Alternative upload limit').fill('20');
  await sh.getByLabel('Schedule alternative speed limits').check();
  await sh.getByLabel('From', { exact: true }).fill('22:30');
  await sh.getByLabel('To', { exact: true }).fill('06:15');
  await sh.getByLabel('Saturday').uncheck();
  await sh.getByLabel('Sunday').uncheck();
  await sh.getByLabel('From', { exact: true }).scrollIntoViewIfNeeded();
  await shot(s.page, 'alt-speed-schedule');
  await save();
  const rpc = await session();
  console.log('# rpc alt', rpc['alt-speed-down'], rpc['alt-speed-up'], rpc['alt-speed-time-enabled'], rpc['alt-speed-time-begin'], rpc['alt-speed-time-end'], rpc['alt-speed-time-day']);
  const sh2 = await openSettings();
  assert.equal(await sh2.getByLabel('Schedule alternative speed limits').isChecked(), true);
  assert.equal(await sh2.getByLabel('From', { exact: true }).inputValue(), '22:30');
  assert.equal(await sh2.getByLabel('To', { exact: true }).inputValue(), '06:15');
  assert.equal(await sh2.getByLabel('Saturday').isChecked(), false);
  assert.equal(await sh2.getByLabel('Monday').isChecked(), true);
  assert.equal(await sh2.getByLabel('Alternative download limit').inputValue(), '100');
  // The status bar tells the schedule is on.
  const title = await s.page.locator('#alt-speed').getAttribute('title');
  console.log('# alt-speed title with schedule:', title);
  await sh2.getByLabel('Schedule alternative speed limits').uncheck();
  await save();
});

test('queue limits and default seeding goals save', async () => {
  const sh = await openSettings();
  await sh.getByRole('spinbutton', { name: 'Active downloads' }).fill('2');
  await sh.getByLabel('Stop at ratio').check();
  await sh.getByRole('spinbutton', { name: 'Ratio' }).fill('2.5');
  await save();
  const rpc = await session();
  console.log('# rpc queue/ratio', rpc['download-queue-size'], rpc['seedRatioLimited'], rpc['seedRatioLimit']);
  const sh2 = await openSettings();
  assert.equal(await sh2.getByRole('spinbutton', { name: 'Active downloads' }).inputValue(), '2');
  assert.equal(await sh2.getByLabel('Stop at ratio').isChecked(), true);
  assert.equal(Number(await sh2.getByRole('spinbutton', { name: 'Ratio' }).inputValue()), 2.5);
  await sh2.getByRole('spinbutton', { name: 'Active downloads' }).fill('3');
  await sh2.getByLabel('Stop at ratio').uncheck();
  await save();
});

test('label with a folder: rejects a folder outside allowed dirs, accepts one inside', async () => {
  const sh = await openSettings();
  await sh.getByLabel('New label name').fill('Movies');
  await sh.getByLabel('Folder for the new label').fill('/etc');
  await sh.getByRole('button', { name: 'Add', exact: true }).click();
  await s.page.waitForTimeout(300);
  const before = s.errors.length;
  await sheet().locator('.sheet-foot').getByRole('button', { name: 'Save' }).click();
  await s.page.waitForTimeout(1000);
  // The refusal is an expected 403; any other new console error still fails the run.
  const refused = s.errors.splice(before).filter((e) => !/status of 403/.test(e));
  s.errors.push(...refused);
  let stillOpen = await s.page.locator('#sheet-root .sheet').count();
  const msg = stillOpen ? await sheet().innerText() : '';
  console.log('# outside folder -> sheet open:', !!stillOpen, (msg.match(/.*allowed.*/i) ?? [''])[0]);
  assert.ok(stillOpen, 'saving a label folder outside allowed_dirs is refused');
  const alert = sheet().locator('[role="alert"]:visible').filter({ hasText: /allowed/i });
  assert.ok(await alert.count(), 'the refusal is shown in the sheet, not only in a toast');
  assert.ok(await sheet().locator('[aria-invalid="true"]').count(), 'the rejected folder field is marked');
  await shot(s.page, 'label-folder-refused');
  await sheet().locator('.sheet-foot').getByRole('button', { name: 'Cancel' }).click();

  const sh2 = await openSettings();
  await sh2.getByLabel('New label name').fill('Movies');
  await sh2.getByLabel('Folder for the new label').fill(MOVIES);
  await sh2.getByRole('button', { name: 'Add', exact: true }).click();
  await s.page.waitForTimeout(300);
  await sh2.getByText('Movies', { exact: true }).first().scrollIntoViewIfNeeded();
  await shot(s.page, 'label-folder-row');
  await save();
  const sh3 = await openSettings();
  const t = await sh3.innerText();
  assert.match(t, /Movies/);
  await sh3.locator('.sheet-foot').getByRole('button', { name: 'Cancel' }).click();
});

test('adding with a folder label picks the label folder', async () => {
  const { page } = s;
  const existing = (await tested({ method: 'torrent-get', arguments: { fields: ['id', 'name'] } })).arguments.torrents
    .filter((t) => t.name === 'Music Album FLAC');
  if (existing.length) await tested({ method: 'torrent-remove', arguments: { ids: existing.map((t) => t.id), 'delete-local-data': true } });
  await page.waitForTimeout(1500);
  const [fc] = await Promise.all([page.waitForEvent('filechooser'), page.click('#btn-add-file')]);
  await fc.setFiles([`${TORRENTS}/Music Album FLAC.torrent`]);
  const sh = sheet();
  await sh.getByLabel('Add label').fill('Movies');
  await sh.getByLabel('Add label').press('Enter');
  await page.waitForTimeout(400);
  const dest = await sh.getByLabel('Save to', { exact: true }).inputValue();
  await shot(page, 'add-with-label-folder');
  console.log('# save to with label:', dest);
  assert.equal(dest, MOVIES);
  await sh.locator('.sheet-foot .btn.primary').click();
  await page.locator('#tbody').getByText('Music Album FLAC', { exact: true }).waitFor();
  const t = (await tested({ method: 'torrent-get', arguments: { fields: ['name', 'downloadDir', 'labels'] } })).arguments.torrents
    .find((x) => x.name === 'Music Album FLAC');
  console.log('# rpc', JSON.stringify(t));
  assert.equal(t.downloadDir, MOVIES);
  assert.deepEqual(t.labels, ['Movies']);
});

test('label filter shows only labelled torrents', async () => {
  const { page } = s;
  const sel = page.locator('#filterbar select').filter({ has: page.locator('option', { hasText: 'All labels' }) });
  await sel.selectOption({ label: 'Movies' });
  const names = await page.locator('#tbody .row-name').allInnerTexts();
  assert.deepEqual(names, ['Music Album FLAC']);
  await shot(page, 'label-filter');
  await sel.selectOption({ index: 0 });
});

test('proxy settings save and come back; Off clears them', async () => {
  const sh = await openSettings();
  await sh.getByLabel('Proxy type').selectOption('socks5');
  await sh.getByLabel('Host', { exact: true }).fill('127.0.0.1');
  await sh.getByLabel('Port', { exact: true }).fill('1080');
  await sh.getByLabel('Username', { exact: true }).fill('proxyuser');
  await sh.getByLabel('Password', { exact: true }).fill('proxypass');
  await sh.getByLabel('Force proxy').check();
  await sh.getByLabel('Proxy type').scrollIntoViewIfNeeded();
  await shot(s.page, 'proxy-socks5');
  await save();
  await s.page.reload(); await s.page.waitForSelector('#btn-settings');
  const sh2 = await openSettings();
  assert.equal(await sh2.getByLabel('Proxy type').inputValue(), 'socks5');
  assert.equal(await sh2.getByLabel('Host', { exact: true }).inputValue(), '127.0.0.1');
  assert.equal(await sh2.getByLabel('Port', { exact: true }).inputValue(), '1080');
  assert.equal(await sh2.getByLabel('Username', { exact: true }).inputValue(), 'proxyuser');
  const pw = await sh2.getByLabel('Password', { exact: true }).inputValue();
  console.log('# password field after reload:', pw ? '(filled)' : '(empty)', 'placeholder:', await sh2.getByLabel('Password', { exact: true }).getAttribute('placeholder'));
  assert.equal(await sh2.getByLabel('Force proxy').isChecked(), true);
  await sh2.getByLabel('Proxy type').selectOption('none');
  await save();
  const sh3 = await openSettings();
  assert.equal(await sh3.getByLabel('Proxy type').inputValue(), 'none');
  await sh3.locator('.sheet-foot').getByRole('button', { name: 'Cancel' }).click();
});

test('proxy: invalid port and half credentials block Save', async () => {
  const sh = await openSettings();
  const saveBtn = sh.locator('.sheet-foot').getByRole('button', { name: 'Save' });
  await sh.getByLabel('Proxy type').selectOption('http');
  // The select is wide enough for its longest option.
  const fits = await sh.getByLabel('Proxy type').evaluate((el) => {
    const cs = getComputedStyle(el);
    const ctx = document.createElement('canvas').getContext('2d');
    ctx.font = `${cs.fontSize} ${cs.fontFamily}`;
    const text = Math.max(...[...el.options].map((o) => ctx.measureText(o.text).width));
    return { text: Math.ceil(text), width: Math.floor(el.getBoundingClientRect().width) };
  });
  assert.ok(fits.width >= fits.text + 24, `Proxy type select ${fits.width}px holds ${fits.text}px text`);
  await sh.getByLabel('Host', { exact: true }).fill('proxy.example');
  await sh.getByLabel('Port', { exact: true }).fill('70000');
  await s.page.waitForTimeout(300);
  const portBlocked = await saveBtn.isDisabled();
  const portMsg = (await sh.innerText()).split('\n').filter((l) => /port|between|65535/i.test(l));
  await sh.getByLabel('Port', { exact: true }).fill('8080');
  await sh.getByLabel('Username', { exact: true }).fill('onlyuser');
  await s.page.waitForTimeout(300);
  const credsBlocked = await saveBtn.isDisabled();
  const credMsg = (await sh.innerText()).split('\n').filter((l) => /password|username|both/i.test(l));
  await sh.getByLabel('Port', { exact: true }).scrollIntoViewIfNeeded();
  await shot(s.page, 'proxy-invalid');
  console.log('# port 70000 blocks Save:', portBlocked, portMsg, '| user without password blocks Save:', credsBlocked, credMsg);
  await sh.locator('.sheet-foot').getByRole('button', { name: 'Cancel' }).click();
  assert.ok(portBlocked, 'port 70000 refused');
  assert.ok(credsBlocked, 'username without password refused');
});

test('appearance: dark and light', async () => {
  const sh = await openSettings();
  await sh.getByLabel('Appearance').selectOption('dark');
  await save();
  await s.page.locator('#tbody .row-name').first().click();
  await s.page.waitForTimeout(500);
  await shot(s.page, 'main-dark');
  const bg = await s.page.evaluate(() => getComputedStyle(document.body).backgroundColor);
  console.log('# dark body bg', bg);
  const sh2 = await openSettings();
  await shot(s.page, 'settings-dark');
  await sh2.getByLabel('Appearance').selectOption('light');
  await save();
  await shot(s.page, 'main-light');
  const bg2 = await s.page.evaluate(() => getComputedStyle(document.body).backgroundColor);
  assert.notEqual(bg, bg2);
  const sh3 = await openSettings();
  await sh3.getByLabel('Appearance').selectOption('system');
  await save();
});
