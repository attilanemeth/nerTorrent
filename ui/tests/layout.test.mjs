import assert from 'node:assert/strict';
import { test } from 'node:test';
import { PHONE_QUERY, emptyText, isPhoneWidth, tidyMenu, watchPhone } from '../layout.js';

test('phone mode is up to 640 px wide', () => {
  assert.equal(isPhoneWidth(390), true);
  assert.equal(isPhoneWidth(640), true);
  assert.equal(isPhoneWidth(641), false);
  assert.equal(isPhoneWidth(1280), false);
  assert.equal(PHONE_QUERY, '(max-width: 640px)');
});

function fakeWin(matches) {
  const listeners = new Set();
  const mq = {
    matches,
    addEventListener: (_, fn) => listeners.add(fn),
    removeEventListener: (_, fn) => listeners.delete(fn),
  };
  return {
    queries: [],
    matchMedia(q) { this.queries.push(q); return mq; },
    set(v) { mq.matches = v; for (const fn of [...listeners]) fn({ matches: v }); },
    listeners,
  };
}

test('watchPhone reports the mode and its changes through the CSS media query', () => {
  const win = fakeWin(true);
  const seen = [];
  const w = watchPhone(win, (p) => seen.push(p));
  assert.deepEqual(win.queries, [PHONE_QUERY]);
  assert.equal(w.phone, true);
  win.set(false);
  win.set(false);
  win.set(true);
  assert.deepEqual(seen, [false, true]);
  assert.equal(w.phone, true);
  w.dispose();
  assert.equal(win.listeners.size, 0);
});

test('watchPhone without matchMedia is the desktop layout', () => {
  assert.equal(watchPhone({}, () => assert.fail()).phone, false);
  assert.equal(watchPhone(undefined, () => {}).phone, false);
});

test('tidyMenu drops leading, doubled and trailing separators', () => {
  const a = { label: 'a' }, b = { label: 'b' };
  assert.deepEqual(tidyMenu(['hr', a, 'hr', 'hr', b, 'hr']), [a, 'hr', b]);
  assert.deepEqual(tidyMenu(['hr', 'hr']), []);
  assert.deepEqual(tidyMenu([]), []);
  const input = ['hr', a];
  tidyMenu(input);
  assert.equal(input.length, 2);
});

test('empty text differs by layout', () => {
  assert.equal(emptyText(false, false), 'Drop a .torrent file or magnet link here');
  assert.match(emptyText(true, false), /^Add a \.torrent/);
  assert.equal(emptyText(true, true), 'No matching torrents');
});
