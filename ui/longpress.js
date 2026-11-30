// Long-press detector for the phone list. Pure logic: timers are injected so tests can drive it.
//
// A press starts a timer. Moving further than `slop` CSS pixels (the finger is scrolling),
// lifting early or a cancel (the browser took over the gesture) stops it. When it fires,
// `onLongPress(info)` runs once and the following lift reports `end() === true`, so the caller
// can swallow the tap that would otherwise open the row.

export const LONG_PRESS_MS = 500;
export const LONG_PRESS_SLOP = 10;

export function createLongPress({
  onLongPress,
  delay = LONG_PRESS_MS,
  slop = LONG_PRESS_SLOP,
  setTimer = (fn, ms) => setTimeout(fn, ms),
  clearTimer = (t) => clearTimeout(t),
} = {}) {
  let timer = null;
  let origin = null;
  let info = null;
  let fired = false;

  const stop = () => {
    if (timer != null) { clearTimer(timer); timer = null; }
  };

  return {
    /** A finger went down at (x, y); `data` is handed to `onLongPress` (e.g. the row id). */
    start(x, y, data) {
      stop();
      fired = false;
      origin = { x, y };
      info = data;
      timer = setTimer(() => {
        timer = null;
        fired = true;
        onLongPress?.(info);
      }, delay);
    },
    /** The finger moved; returns true when this cancelled a pending press. */
    move(x, y) {
      if (timer == null || !origin) return false;
      if (Math.hypot(x - origin.x, y - origin.y) > slop) { stop(); return true; }
      return false;
    },
    /** The finger lifted; true when a long press fired during this touch (swallow the tap). */
    end() {
      stop();
      const was = fired;
      fired = false;
      origin = null;
      return was;
    },
    /** The browser cancelled the touch (scroll took over, palm rejection, …). */
    cancel() {
      stop();
      fired = false;
      origin = null;
    },
    get pending() { return timer != null; },
    get fired() { return fired; },
  };
}
