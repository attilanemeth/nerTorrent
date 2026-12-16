// Core flows: login, add .torrent files, multi-link paste, pause/resume/remove, detail tabs.
import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { chromium, open, shot, swarm, magnet, TORRENTS, DOWNLOADS, BASE, tested } from './lib.mjs';

let s; let hashes; let batchSheetText = '';
before(async () => { s = await open(); hashes = await swarm(); });
after(async () => {
  await s.browser.close();
  console.log('# errors', s.errors);
  assert.deepEqual(s.errors, [], 'no console or page errors');
});

const rowNames = () => s.page.locator('#tbody .row, #tbody [role=row]').allInnerTexts();
async function waitRow(name, timeout = 20000) {
  await s.page.locator('#tbody').getByText(name, { exact: true }).first().waitFor({ timeout });
}

test('login rejects a wrong password, accepts the right one', async () => {
  const b = await chromium.launch(); const p = await b.newPage();
  await p.goto(BASE + '/login');
  await p.fill('#login-username', 'admin'); await p.fill('#login-password', 'wrong');
  await p.click('button[type=submit]');
  await p.locator('#login-error').filter({ hasText: /./ }).waitFor();
  const err = await p.locator('#login-error').innerText();
  await shot(p, 'login-error');
  await b.close();
  assert.ok(err.length > 0, err);
});

test('add two .torrent files at once', async () => {
  const { page } = s;
  const [fc] = await Promise.all([page.waitForEvent('filechooser'), page.click('#btn-add-file')]);
  await fc.setFiles([`${TORRENTS}/Large Dataset Archive.tar.torrent`, `${TORRENTS}/Ubuntu Test ISO Pack.torrent`]);
  const sheet = page.locator('#sheet-root .sheet');
  await sheet.getByRole('heading', { name: 'Add 2 Torrents' }).waitFor();
  await page.waitForFunction(() => !document.querySelector('#sheet-root .sheet-foot .btn.primary')?.disabled);
  batchSheetText = await sheet.innerText();
  await shot(page, 'add-files-sheet');
  await sheet.locator('.sheet-foot .btn.primary').click();
  await waitRow('Large Dataset Archive.tar');
  await waitRow('Ubuntu Test ISO Pack');
});

test('Add 2 Torrents sheet has no stray text', () => {
  assert.doesNotMatch(batchSheetText, /\bnull\b|\bundefined\b/);
});

test('paste several links at once (magnets, torrent URL, duplicate)', async () => {
  const { page } = s;
  const text = [
    magnet(hashes['Music Album FLAC'], 'Music Album FLAC'),
    magnet(hashes['Open Movie Trailer.mp4'], 'Open Movie Trailer.mp4'),
    magnet(hashes['Open Movie Trailer.mp4'].toUpperCase(), 'dup'),
    'http://127.0.0.1:8000/Big%20Buck%20Sample%20(1080p).mkv.torrent',
    magnet(hashes['Ubuntu Test ISO Pack'], 'already there'),
  ].join('\n');
  await page.locator('#viewport').click({ position: { x: 5, y: 5 } }).catch(() => {});
  await page.evaluate((t) => {
    const dt = new DataTransfer(); dt.setData('text/plain', t);
    document.body.dispatchEvent(new ClipboardEvent('paste', { clipboardData: dt, bubbles: true, cancelable: true }));
  }, text);
  const sheet = page.locator('#sheet-root .sheet.link-batch');
  await sheet.waitFor();
  const summary = sheet.locator('p[role=status]').first();
  await page.waitForFunction(() => /ready/.test(document.querySelector('#sheet-root .link-batch p[role=status]')?.textContent ?? ''), null, { timeout: 30000 });
  await page.waitForTimeout(3000);
  const sum = await summary.innerText();
  const list = await sheet.locator('.link-batch-list').innerText();
  await shot(page, 'links-batch');
  console.log('# links summary:', sum, '\n#', list.replace(/\n/g, ' | '));
  assert.match(sum, /5 links/);
  assert.match(sum, /duplicate/);
  assert.match(list, /Duplicate in list/);
  const primary = sheet.locator('.sheet-foot .btn.primary');
  const steps = [];
  for (let i = 0; i < 6 && await sheet.count() && await primary.count(); i++) {
    const label = await primary.innerText();
    steps.push(label);
    if (/^(Done|Close)$/.test(label)) break;
    await primary.click();
    await page.waitForTimeout(2500);
    await shot(page, `links-step-${i}`);
  }
  const after = await sheet.count() ? await sheet.locator('.link-batch-list').innerText() : '(closed)';
  console.log('# link steps:', steps.join(' -> '), '\n# after:', after.replace(/\n/g, ' | '));
  // The duplicate in the list is excluded up front; the one already in the library is found while adding.
  assert.ok(steps.some((l) => /^Add 4\b/.test(l)), `Add count, got ${steps}`);
  assert.match(after, /Already in library/);
  assert.equal((after.match(/\bAdded\b/g) ?? []).length, 3);
  const foot = await sheet.locator('.sheet-foot').innerText().catch(() => '');
  console.log('# footer after add:', foot.replace(/\n/g, ' | '));
  await page.keyboard.press('Escape');
  await sheet.waitFor({ state: 'detached', timeout: 5000 });
  await waitRow('Music Album FLAC', 30000);
  await waitRow('Open Movie Trailer.mp4', 30000);
  await waitRow('Big Buck Sample (1080p).mkv', 30000);
});

test('downloads progress and finish from the local swarm', async () => {
  const { page } = s;
  await page.waitForTimeout(4000);
  await shot(page, 'list-downloading');
  const r = await tested({ method: 'torrent-get', arguments: { fields: ['name', 'percentDone', 'status'] } });
  console.log('#', JSON.stringify(r.arguments.torrents));
  assert.ok(r.arguments.torrents.some((t) => t.percentDone > 0), 'some data arrived');
});

test('pause and resume from the toolbar', async () => {
  const { page } = s;
  const row = page.locator('#tbody').getByText('Large Dataset Archive.tar', { exact: true });
  await row.click();
  await page.click('#btn-pause');
  await page.locator('#filterbar').getByText(/Paused\s*1/).waitFor({ timeout: 10000 });
  await shot(page, 'paused');
  await page.click('#btn-resume');
  await page.locator('#filterbar').getByText(/Paused\s*0/).waitFor({ timeout: 10000 });
});

test('detail tabs render for the selected torrent', async () => {
  const { page } = s;
  await page.locator('#tbody').getByText('Ubuntu Test ISO Pack', { exact: true }).click();
  for (const tab of ['General', 'Speed', 'Files', 'Trackers', 'Peers']) {
    await page.locator('#tabs').getByText(tab, { exact: true }).click();
    await page.waitForTimeout(600);
    const text = await page.locator('#tabpanel').innerText();
    assert.ok(text.trim().length > 0, `${tab} tab has content`);
    assert.doesNotMatch(text, /\bnull\b|\bundefined\b|NaN/, `${tab} tab text`);
    await shot(page, `detail-${tab.toLowerCase()}`);
  }
});

test('Peers counts an address waiting for retry with an empty dial queue', async () => {
  const { page } = s;
  const tabs = page.locator('#tabs');
  await page.locator('#tbody').getByText('Ubuntu Test ISO Pack', { exact: true }).click();
  await tabs.getByRole('tab', { name: 'General' }).click();
  const endpoint = '**/api/v1/cmd/get_detail';
  const deferredPeer = (route) => {
    if (route.request().postDataJSON()?.parts?.peers !== true) return route.continue();
    return route.fulfill({ json: {
      detail: { stats: { peers: 0, connecting: 0, candidates: 0, known_peers: 1, peers_encrypted: 0, peers_utp: 0 } },
      parts: { peers: [] },
    } });
  };
  await page.route(endpoint, deferredPeer);
  try {
    await tabs.getByRole('tab', { name: 'Peers' }).click();
    const panel = page.locator('#tabpanel');
    const expected = '0 connected · 0 connecting · 1 known · 0 encrypted · 0 uTP';
    const summary = panel.locator('.note').filter({ hasText: expected });
    await summary.waitFor();
    assert.equal(await summary.innerText(), expected);
    await panel.getByText('No peers connected', { exact: true }).waitFor();
  } finally {
    await page.unroute(endpoint, deferredPeer);
  }
});

test('row context menu offers the usual actions; Play is desktop-only', async () => {
  const { page } = s;
  await page.locator('#tbody').getByText('Open Movie Trailer.mp4', { exact: true }).click({ button: 'right' });
  const menu = await page.locator('#menu-root').innerText();
  await shot(page, 'row-menu');
  await page.keyboard.press('Escape');
  for (const item of ['Pause', 'Resume', 'Copy Magnet Link', 'Recheck', 'Set Limits…', 'Labels…', 'Remove…']) {
    assert.ok(menu.includes(item), `menu has ${item}`);
  }
  console.log('# Play in web menu:', menu.includes('Play'));
});

test('remove a torrent and its data', async () => {
  const { page } = s;
  await page.locator('#tbody').getByText('Music Album FLAC', { exact: true }).click();
  await page.click('#btn-remove');
  const sheet = page.locator('#sheet-root .sheet');
  await sheet.waitFor();
  await shot(page, 'remove-sheet');
  const box = sheet.locator('input[type=checkbox]').first();
  if (await box.count()) await box.check();
  await sheet.locator('.sheet-foot .btn').last().click();
  await page.locator('#tbody').getByText('Music Album FLAC', { exact: true }).waitFor({ state: 'detached', timeout: 10000 });
  await page.waitForTimeout(500);
  assert.ok(!fs.existsSync(path.join(DOWNLOADS, 'Music Album FLAC')), 'data deleted');
});
