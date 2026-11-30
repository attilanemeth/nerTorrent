import assert from 'node:assert/strict';
import { test } from 'node:test';
import { LONG_PRESS_MS, createLongPress } from '../longpress.js';

/** A manual clock: timers run when `tick` passes their deadline. */
function clock() {
  let now = 0, next = 1;
  const timers = new Map();
  return {
    setTimer(fn, ms) { const id = next++; timers.set(id, { fn, at: now + ms }); return id; },
    clearTimer(id) { timers.delete(id); },
    tick(ms) {
      now += ms;
      for (const [id, t] of [...timers]) if (t.at <= now) { timers.delete(id); t.fn(); }
    },
    get count() { return timers.size; },
  };
}

function make() {
  const c = clock();
  const hits = [];
  const lp = createLongPress({ onLongPress: (d) => hits.push(d), setTimer: c.setTimer, clearTimer: c.clearTimer });
  return { c, hits, lp };
}

test('fires once after 500 ms and swallows the tap on lift', () => {
  const { c, hits, lp } = make();
  assert.equal(LONG_PRESS_MS, 500);
  lp.start(10, 10, 'row-1');
  c.tick(499);
  assert.deepEqual(hits, []);
  c.tick(1);
  assert.deepEqual(hits, ['row-1']);
  assert.equal(lp.fired, true);
  assert.equal(lp.end(), true);
  assert.equal(lp.end(), false);
  c.tick(2000);
  assert.deepEqual(hits, ['row-1']);
});

test('a short tap does not fire and is not swallowed', () => {
  const { c, hits, lp } = make();
  lp.start(0, 0, 'a');
  c.tick(200);
  assert.equal(lp.end(), false);
  c.tick(1000);
  assert.deepEqual(hits, []);
  assert.equal(c.count, 0);
});

test('moving more than the slop cancels the press', () => {
  const { c, hits, lp } = make();
  lp.start(100, 100, 'a');
  assert.equal(lp.move(104, 103), false);
  assert.equal(lp.pending, true);
  assert.equal(lp.move(100, 112), true);
  assert.equal(lp.pending, false);
  c.tick(1000);
  assert.deepEqual(hits, []);
  assert.equal(lp.end(), false);
});

test('a small wobble inside the slop still fires', () => {
  const { c, hits, lp } = make();
  lp.start(0, 0, 'a');
  lp.move(5, 5);
  lp.move(-3, 4);
  c.tick(500);
  assert.deepEqual(hits, ['a']);
});

test('cancel (the browser started scrolling) stops the press and forgets a fired one', () => {
  const { c, hits, lp } = make();
  lp.start(0, 0, 'a');
  lp.cancel();
  c.tick(1000);
  assert.deepEqual(hits, []);
  lp.start(0, 0, 'b');
  c.tick(500);
  lp.cancel();
  assert.equal(lp.end(), false);
});

test('a new press replaces a pending one', () => {
  const { c, hits, lp } = make();
  lp.start(0, 0, 'a');
  c.tick(300);
  lp.start(50, 50, 'b');
  c.tick(300);
  assert.deepEqual(hits, []);
  c.tick(200);
  assert.deepEqual(hits, ['b']);
  assert.equal(c.count, 0);
});
