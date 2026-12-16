// Shared helpers for the web UI e2e run (see README.md). Environment comes from run.sh.
import fs from 'node:fs';
import path from 'node:path';
import { createRequire } from 'node:module';
import { execFileSync } from 'node:child_process';

/** Playwright from a local node_modules, PLAYWRIGHT_MODULE, or the global npm root. */
function loadPlaywright() {
  const require = createRequire(import.meta.url);
  const candidates = [process.env.PLAYWRIGHT_MODULE, 'playwright'];
  try { candidates.push(path.join(execFileSync('npm', ['root', '-g'], { encoding: 'utf8' }).trim(), 'playwright')); } catch { /* no npm */ }
  for (const c of candidates.filter(Boolean)) {
    try { return require(c); } catch { /* next */ }
  }
  throw new Error('Playwright not found: npm i -g playwright, or set PLAYWRIGHT_MODULE');
}
export const { chromium } = loadPlaywright();

export const WORK = process.env.E2E_WORK ?? (() => { throw new Error('run through scripts/e2e/run.sh'); })();
export const OUT = process.env.E2E_SHOTS ?? path.join(WORK, 'shots');
export const TORRENTS = path.join(WORK, 'torrents');
export const DOWNLOADS = path.join(WORK, 'downloads');
export const BASE = 'http://127.0.0.1:9091';
const HERE = path.dirname(new URL(import.meta.url).pathname);
fs.mkdirSync(OUT, { recursive: true });

/** The browser logs expected HTTP rejections (422 for a torrent already in the library). */
const expectedConsole = (text) => /status of 422/.test(text);

export async function login(page) {
  await page.goto(BASE + '/login');
  await page.fill('#login-username', 'admin');
  await page.fill('#login-password', 'testpw');
  await page.click('button[type=submit]');
  await page.waitForSelector('#btn-pause', { state: 'attached' });
}

/** A logged-in page. `errors` collects page errors and unexpected console errors. */
export async function open({ width = 1280, height = 800, scheme = 'light', scale = 1, mobile = false } = {}) {
  const browser = await chromium.launch();
  const ctx = await browser.newContext({
    viewport: { width, height }, colorScheme: scheme, deviceScaleFactor: scale, isMobile: mobile, hasTouch: mobile,
  });
  const page = await ctx.newPage();
  const errors = [];
  page.on('pageerror', (e) => errors.push(`pageerror: ${e.message}`));
  page.on('console', (m) => { if (m.type() === 'error' && !expectedConsole(m.text())) errors.push(`console: ${m.text()}`); });
  await login(page);
  return { browser, ctx, page, errors };
}

export const shot = (page, name) => page.screenshot({ path: path.join(OUT, `${name}.png`) });

/** Restart the ntd under test; web sessions end on restart by design (docs/WEBUI.md). */
export const restartDaemon = () => execFileSync(path.join(HERE, 'restart.sh'), { stdio: 'inherit' });

/** Drop the connection errors a daemon restart causes on purpose. */
export const dropRestartNoise = (errors) => errors.splice(0, errors.length,
  ...errors.filter((e) => !/ERR_CONNECTION_REFUSED|ERR_INCOMPLETE_CHUNKED_ENCODING|ERR_EMPTY_RESPONSE/.test(e)));

export async function rpc(port, user, pass, body) {
  const auth = `Basic ${Buffer.from(`${user}:${pass}`).toString('base64')}`;
  const url = `http://127.0.0.1:${port}/transmission/rpc`;
  let r = await fetch(url, { method: 'POST', headers: { authorization: auth }, body: JSON.stringify(body) });
  const sid = r.headers.get('x-transmission-session-id');
  r = await fetch(url, { method: 'POST', headers: { authorization: auth, 'x-transmission-session-id': sid }, body: JSON.stringify(body) });
  return r.json();
}
export const seeder = (body) => rpc(9191, 'admin', 'seedpw', body);
export const tested = (body) => rpc(9091, 'admin', 'testpw', body);

/** name -> v1 info hash of every torrent the seeder serves. */
export async function swarm() {
  const r = await seeder({ method: 'torrent-get', arguments: { fields: ['name', 'hashString'] } });
  return Object.fromEntries(r.arguments.torrents.map((t) => [t.name, t.hashString]));
}
export const magnet = (hash, name) =>
  `magnet:?xt=urn:btih:${hash}&dn=${encodeURIComponent(name)}&tr=${encodeURIComponent('http://127.0.0.1:6969/announce')}`;
