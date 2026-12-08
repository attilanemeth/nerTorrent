import assert from 'node:assert/strict';
import { test } from 'node:test';
import { filterBarState, NO_FILTER } from '../filter.js';
import { PHONE_QUERY, dispatchToolbarShortcut, emptyText, isPhoneWidth, listViewMenuItems, tidyMenu, watchPhone } from '../layout.js';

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

const columns = [
  { key: 'name', label: 'Name' }, { key: 'labels', label: 'Labels' }, { key: 'size', label: 'Size' },
  { key: 'progress', label: 'Progress' }, { key: 'state', label: 'State' }, { key: 'down', label: 'Down' },
  { key: 'up', label: 'Up' }, { key: 'peers', label: 'Peers' }, { key: 'eta', label: 'ETA' },
];

test('phone sort offers every column and routes picks, including the active column', () => {
  const picked = [];
  const sortMenu = (sortKey, sortDir) => listViewMenuItems({
    columns, labels: [], sortKey, sortDir, label: '', sortBy: (key) => picked.push(key),
  })[0];
  const initial = sortMenu('name', 1);
  assert.equal(initial.label, 'Sort by');
  assert.equal(initial.on, true);
  assert.deepEqual(initial.sub.map((item) => item.label), ['Name (ascending)', ...columns.slice(1).map((c) => c.label)]);
  assert.ok(initial.sub.every((item) => item.on));
  assert.deepEqual(initial.sub.filter((item) => item.check), [initial.sub[0]]);
  initial.sub.forEach((item) => item.run());
  assert.deepEqual(picked, columns.map((c) => c.key));

  const size = sortMenu('size', 1).sub.find((item) => item.check);
  assert.equal(size.label, 'Size (ascending)');
  size.run();
  assert.equal(picked.at(-1), 'size');
  assert.deepEqual(sortMenu('size', -1).sub.filter((item) => item.check).map((item) => item.label), ['Size (descending)']);
});

test('phone label filter offers All labels and one checked choice for case-equivalent labels', () => {
  const picked = [];
  const rows = [{ labels: ['Linux'] }, { labels: ['LINUX', 'Video'] }, {}];
  const labelMenu = (label) => listViewMenuItems({
    columns, ...filterBarState(rows, { ...NO_FILTER, label }), setLabelFilter: (value) => picked.push(value),
  })[1];
  const active = labelMenu('linux');
  assert.equal(active.label, 'Filter by label');
  assert.equal(active.on, true);
  assert.ok(active.sub.every((item) => item.on));
  assert.deepEqual(active.sub.map(({ label, check }) => [label, check]),
    [['All labels', false], ['Linux', true], ['Video', false]]);
  active.sub[2].run();
  active.sub[0].run();
  assert.deepEqual(picked, ['Video', '']);
  assert.deepEqual(labelMenu('').sub.filter((item) => item.check).map((item) => item.label), ['All labels']);
});

test('empty text differs by layout', () => {
  assert.equal(emptyText(false, false), 'Drop a .torrent file or magnet link here');
  assert.match(emptyText(true, false), /^Add a \.torrent/);
  assert.equal(emptyText(true, true), 'No matching torrents');
});

function shortcut(buttons, isMac, key, { shiftKey = false, platformMod = true } = {}) {
  const event = Object.assign(new Event('keydown', { cancelable: true }), {
    key, shiftKey, metaKey: isMac === platformMod, ctrlKey: isMac !== platformMod,
  });
  dispatchToolbarShortcut(event, buttons, isMac);
  return event.defaultPrevented;
}

for (const [platform, isMac] of [['macOS', true], ['other platforms', false]]) {
  test(`New Window passes through in the web toolbar on ${platform}`, () => {
    const clicks = [];
    const buttons = {
      'add-file': { click: () => clicks.push('open') },
      'add-magnet': { click: () => clicks.push('magnet') },
      settings: { click: () => clicks.push('settings') },
    };
    assert.equal(shortcut(buttons, isMac, 'n'), false);
    assert.deepEqual(clicks, []);

    buttons.create = { click: () => clicks.push('create') };
    assert.equal(shortcut(buttons, isMac, 'n', { platformMod: false }), false);
    assert.equal(shortcut(buttons, isMac, 'n'), true);
    assert.deepEqual(clicks, ['create']);
  });

  test(`Open and Settings shortcuts use only enabled actions on ${platform}`, () => {
    const clicks = [];
    const buttons = {
      'add-magnet': { click: () => clicks.push('magnet') },
    };
    assert.equal(shortcut(buttons, isMac, 'o'), false);
    assert.equal(shortcut(buttons, isMac, ','), false);
    assert.deepEqual(clicks, []);
    assert.equal(shortcut(buttons, isMac, 'O', { shiftKey: true }), true);
    assert.equal(shortcut(buttons, isMac, 'u'), true);
    assert.deepEqual(clicks, ['magnet', 'magnet']);

    buttons['add-file'] = { click: () => clicks.push('open') };
    buttons.settings = { disabled: true, click: () => clicks.push('settings') };
    assert.equal(shortcut(buttons, isMac, 'o'), true);
    assert.equal(shortcut(buttons, isMac, ','), false);
    buttons.settings.disabled = false;
    assert.equal(shortcut(buttons, isMac, ','), true);
    assert.deepEqual(clicks, ['magnet', 'magnet', 'open', 'settings']);
  });
}
