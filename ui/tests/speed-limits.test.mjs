import assert from 'node:assert/strict';
import { test } from 'node:test';

import { installSheetDom } from './fixtures/sheet-dom.js';

const root = installSheetDom();
globalThis.window = new EventTarget();

import {
  ALL_DAYS, DAYS, altFromDesktop, altFromSession, altSessionPatch, altToDesktop, createSpeedToggle, crossesMidnight,
  daysFromMask, dayMaskSet, maskFromDays, minutesToTime, normalizeStatus, timeToMinutes, validateAlt, validateSchedule,
} from '../speed-limits.js';

test('minutes and HH:MM convert both ways, including the edges of the day', () => {
  assert.equal(minutesToTime(0), '00:00');
  assert.equal(minutesToTime(540), '09:00');
  assert.equal(minutesToTime(1439), '23:59');
  assert.equal(minutesToTime(1440), '');
  assert.equal(minutesToTime(-1), '');
  assert.equal(minutesToTime(null), '');
  for (let m = 0; m < 1440; m += 7) assert.equal(timeToMinutes(minutesToTime(m)), m);
  assert.equal(timeToMinutes('24:00'), null);
  assert.equal(timeToMinutes('12:60'), null);
  assert.equal(timeToMinutes(''), null);
  assert.equal(timeToMinutes('9:00'), null);
  assert.equal(timeToMinutes('10:15:30'), 615);
});

test('windows that cross midnight or have equal ends are detected', () => {
  assert.equal(crossesMidnight(1320, 360), true); // 22:00-06:00
  assert.equal(crossesMidnight(540, 1020), false);
  assert.equal(crossesMidnight(600, 600), true); // 24 hours from the start day
  assert.equal(validateSchedule({ enabled: true, begin: 1320, end: 360, days: 32 }), null);
  assert.equal(validateSchedule({ enabled: true, begin: 600, end: 600, days: 1 }), null);
});

test('the day mask uses Sunday = 1 through Saturday = 64 and displays Monday first', () => {
  assert.deepEqual(DAYS.map((d) => d.label), ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun']);
  assert.equal(DAYS.find((d) => d.label === 'Sun').bit, 1);
  assert.equal(DAYS.find((d) => d.label === 'Sat').bit, 64);
  assert.equal(maskFromDays(DAYS.map((d) => d.bit)), ALL_DAYS);
  assert.deepEqual(daysFromMask(1 | 64), [64, 1]); // Sat, Sun
  for (let mask = 0; mask <= ALL_DAYS; mask++) assert.equal(maskFromDays(daysFromMask(mask)), mask);
  assert.equal(dayMaskSet(ALL_DAYS, 2, false), ALL_DAYS - 2);
  assert.equal(dayMaskSet(0, 4, true), 4);
});

test('an enabled schedule needs valid times and at least one day; a disabled one is stored as is', () => {
  const ok = { enabled: true, begin: 540, end: 1020, days: 62 };
  assert.equal(validateSchedule(ok), null);
  assert.match(validateSchedule({ ...ok, days: 0 }), /at least one day/);
  assert.match(validateSchedule({ ...ok, begin: null }), /valid start and end time/);
  assert.match(validateSchedule({ ...ok, end: 1440 }), /valid start and end time/);
  assert.equal(validateSchedule({ enabled: false, begin: null, end: null, days: 0 }), null);
  assert.match(validateAlt({ ...ok, down: -1, up: 5 }), /0 or more/);
  assert.match(validateAlt({ ...ok, down: 5, up: null }), /0 or more/);
  assert.equal(validateAlt({ ...ok, down: 0, up: 0 }), null);
});

test('session and desktop shapes map onto one model and back', () => {
  const session = { alt_speed_down: 50, alt_speed_up: 20, alt_speed_time_enabled: true, alt_speed_time_begin: 60, alt_speed_time_end: 120, alt_speed_time_day: 65 };
  assert.deepEqual(altFromSession(session), { down: 50, up: 20, enabled: true, begin: 60, end: 120, days: 65 });
  const desktop = {
    manual_alt_enabled: true,
    alternative_limits: { download_kib: 49, upload_kib: 0 },
    speed_schedule: { enabled: true, begin_minute: 1320, end_minute: 360, days: 126 },
  };
  const model = altFromDesktop(desktop);
  assert.deepEqual(model, { down: 49, up: 0, enabled: true, begin: 1320, end: 360, days: 126 });
  const draft = structuredClone(desktop);
  altToDesktop(draft, { ...model, down: 100, days: 2 });
  assert.deepEqual(draft.alternative_limits, { download_kib: 100, upload_kib: 0 });
  assert.equal(draft.speed_schedule.days, 2);
  assert.equal(draft.manual_alt_enabled, true, 'the mode is never edited by the sheet');
  // A cleared time with the schedule off must not write null into the host's integer fields.
  altToDesktop(draft, { ...model, enabled: false, begin: null, end: null });
  assert.equal(draft.speed_schedule.begin_minute, 1320);
  assert.equal(draft.speed_schedule.end_minute, 360);
});

test('a partial save sends only the changed fields and never the mode', () => {
  const opened = altFromSession({ alt_speed_down: 50, alt_speed_up: 50, alt_speed_time_enabled: false, alt_speed_time_begin: 540, alt_speed_time_end: 1020, alt_speed_time_day: 127 });
  assert.deepEqual(altSessionPatch(opened, { ...opened }), {});
  assert.deepEqual(altSessionPatch(opened, { ...opened, up: 10 }), { alt_speed_up: 10 });
  const edited = { ...opened, enabled: true, end: 1080, days: 62 };
  const patch = altSessionPatch(opened, edited);
  assert.deepEqual(patch, { alt_speed_time_enabled: true, alt_speed_time_end: 1080, alt_speed_time_day: 62 });
  assert.ok(!('alt_speed_enabled' in patch));
});

function fakeButton() {
  const b = { hidden: true, disabled: false, attrs: {}, label: '', active: null,
    setAttribute(k, v) { this.attrs[k] = v; }, setLabel(t) { this.label = t; }, setActive(on) { this.active = on; } };
  return b;
}

test('the status event updates the toggle: pressed state, text and visibility', () => {
  const button = fakeButton();
  const toggle = createSpeedToggle({ button, request: async () => null });
  assert.equal(button.hidden, true, 'hidden until the host reports a mode');
  toggle.setStatus({ enabled: false, scheduled: false, overridden: false });
  assert.equal(button.hidden, false);
  assert.equal(button.attrs['aria-pressed'], 'false');
  assert.equal(button.label, 'Alt speed off');
  toggle.setStatus({ enabled: true, scheduled: true, overridden: true });
  assert.equal(button.attrs['aria-pressed'], 'true');
  assert.equal(button.label, 'Alt speed on');
  assert.equal(button.active, true);
  assert.match(button.attrs.title, /overridden/);
  assert.match(button.attrs['aria-label'], /^Alt speed on/);
  assert.deepEqual(normalizeStatus(undefined), { enabled: false, scheduled: false, overridden: false });
});

test('toggling disables the button while saving and confirms the host reply', async () => {
  const button = fakeButton();
  let release;
  const calls = [];
  const toggle = createSpeedToggle({
    button,
    request: (enabled) => { calls.push(enabled); return new Promise((r) => { release = r; }); },
  });
  toggle.setStatus({ enabled: false, scheduled: true, overridden: false });
  const pending = toggle.toggle();
  assert.equal(button.disabled, true);
  assert.equal(button.attrs['aria-pressed'], 'true', 'shows the requested state while saving');
  await toggle.toggle(); // ignored while saving
  assert.deepEqual(calls, [true]);
  release({ enabled: true, scheduled: true, overridden: true });
  await pending;
  assert.equal(button.disabled, false);
  assert.equal(button.attrs['aria-pressed'], 'true');
  assert.deepEqual(toggle.status, { enabled: true, scheduled: true, overridden: true });
});

test('a failed toggle goes back to the confirmed state and reports the error', async () => {
  const button = fakeButton();
  const errors = [];
  const toggle = createSpeedToggle({ button, request: async () => { throw new Error('nope'); }, onError: (e) => errors.push(e.message) });
  toggle.setStatus({ enabled: true, scheduled: false, overridden: false });
  await toggle.toggle();
  assert.deepEqual(errors, ['nope']);
  assert.equal(button.attrs['aria-pressed'], 'true');
  assert.equal(button.label, 'Alt speed on');
  assert.equal(button.disabled, false);
});

test('a status event that arrives while saving is kept when the request fails', async () => {
  const button = fakeButton();
  let fail;
  const toggle = createSpeedToggle({ button, request: () => new Promise((_, rej) => { fail = rej; }), onError: () => {} });
  toggle.setStatus({ enabled: false, scheduled: false, overridden: false });
  const pending = toggle.toggle();
  toggle.setStatus({ enabled: true, scheduled: false, overridden: false }); // the tray switched meanwhile
  fail(new Error('x'));
  await pending;
  assert.equal(button.attrs['aria-pressed'], 'true');
});

test('the toggle is a keyboard-operable button in the page and outside status-items', async () => {
  const { readFile } = await import('node:fs/promises');
  const html = await readFile(new URL('../index.html', import.meta.url), 'utf8');
  assert.match(html, /<button class="alt-speed" id="alt-speed" type="button" aria-pressed="false"/);
  assert.ok(html.indexOf('id="alt-speed"') < html.indexOf('id="status-items"'));
  assert.doesNotMatch(html.slice(html.indexOf('id="status-items"')).split('</div>')[0], /alt-speed/);
});
