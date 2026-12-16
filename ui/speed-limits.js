// Alternative speed limits: the schedule model shared by both Settings views, and the status-bar
// toggle. Pure logic only (no DOM construction), so node:test can exercise it.
// Hosts: desktop `get_settings` / `set_alt_speed_enabled` / Tauri `speed-mode`, and the web
// `get_session_settings` / `set_session_settings` alt_speed_* fields / SSE `speed-mode`
// (docs/WEBUI.md, apps/nertorrent-desktop/DESIGN.md).

/** Day bits as Transmission and the hosts use them: Sunday = 1 … Saturday = 64. Shown Monday first. */
export const DAYS = Object.freeze([
  { bit: 2, label: 'Mon', name: 'Monday' },
  { bit: 4, label: 'Tue', name: 'Tuesday' },
  { bit: 8, label: 'Wed', name: 'Wednesday' },
  { bit: 16, label: 'Thu', name: 'Thursday' },
  { bit: 32, label: 'Fri', name: 'Friday' },
  { bit: 64, label: 'Sat', name: 'Saturday' },
  { bit: 1, label: 'Sun', name: 'Sunday' },
]);
export const ALL_DAYS = 127;
export const DEFAULT_BEGIN = 540;
export const DEFAULT_END = 1020;
const MAX_KIB = 100_000_000;

/** Minutes since local midnight (0–1439) as "HH:MM". Anything else gives "". */
export function minutesToTime(minutes) {
  if (!Number.isInteger(minutes) || minutes < 0 || minutes > 1439) return '';
  return `${String(Math.floor(minutes / 60)).padStart(2, '0')}:${String(minutes % 60).padStart(2, '0')}`;
}

/** "HH:MM" (an <input type=time> value, seconds tolerated) as minutes since midnight, or null. */
export function timeToMinutes(text) {
  const m = /^(\d{2}):(\d{2})(?::\d{2}(?:\.\d+)?)?$/.exec(String(text ?? ''));
  if (!m) return null;
  const hours = Number(m[1]), mins = Number(m[2]);
  return hours > 23 || mins > 59 ? null : hours * 60 + mins;
}

/** True when the window runs past midnight (it belongs to its start day). Equal ends cover 24 h. */
export const crossesMidnight = (begin, end) => end <= begin;

export const dayMaskHas = (mask, bit) => (mask & bit) !== 0;
export const dayMaskSet = (mask, bit, on) => (on ? mask | bit : mask & ~bit) & ALL_DAYS;
/** The bits of a mask in display order (Mon … Sun). */
export const daysFromMask = (mask) => DAYS.filter((d) => dayMaskHas(mask, d.bit)).map((d) => d.bit);
export const maskFromDays = (bits) => bits.reduce((m, b) => m | b, 0) & ALL_DAYS;

/**
 * An error text for a schedule `{ enabled, begin, end, days }`, or null. Times are minutes or
 * null (not a valid time). A disabled schedule is always accepted: it is stored as it is.
 */
export function validateSchedule(s) {
  if (!s.enabled) return null;
  const ok = (m) => Number.isInteger(m) && m >= 0 && m <= 1439;
  if (!ok(s.begin) || !ok(s.end)) return 'Enter a valid start and end time for the alternative speed schedule.';
  if (!Number.isInteger(s.days) || s.days < 1 || s.days > ALL_DAYS) return 'Choose at least one day for the alternative speed schedule.';
  return null;
}

const validLimit = (v) => Number.isInteger(v) && v >= 0 && v <= MAX_KIB;

/** An error text for the whole alternative model `{ down, up, enabled, begin, end, days }`, or null. */
export function validateAlt(m) {
  if (!validLimit(m.down) || !validLimit(m.up)) return 'Enter alternative speed limits of 0 or more.';
  return validateSchedule(m);
}

// ---- Adapters between the hosts' shapes and one model ----
// model = { down, up, enabled, begin, end, days }; limits in the host's unit (kB/s web, KiB/s desktop).

const num = (v, d) => (Number.isInteger(v) ? v : d);

export function altFromSession(s) {
  return {
    down: num(s.alt_speed_down, 50), up: num(s.alt_speed_up, 50),
    enabled: s.alt_speed_time_enabled === true,
    begin: num(s.alt_speed_time_begin, DEFAULT_BEGIN), end: num(s.alt_speed_time_end, DEFAULT_END),
    days: num(s.alt_speed_time_day, ALL_DAYS),
  };
}

/** The session fields of a model. */
export function altToSession(m) {
  return {
    alt_speed_down: m.down, alt_speed_up: m.up, alt_speed_time_enabled: m.enabled,
    alt_speed_time_begin: m.begin, alt_speed_time_end: m.end, alt_speed_time_day: m.days,
  };
}

/**
 * The partial `set_session_settings` patch: only the alt fields that differ between what the sheet
 * opened with and what it holds now. It never contains `alt_speed_enabled` (the mode): a sheet left
 * open must not write back an old mode after the tray or RPC changed it.
 */
export function altSessionPatch(opened, next) {
  const before = altToSession(opened), after = altToSession(next);
  const patch = {};
  for (const k of Object.keys(after)) if (after[k] !== before[k]) patch[k] = after[k];
  return patch;
}

export function altFromDesktop(s) {
  const l = s.alternative_limits ?? {}, sch = s.speed_schedule ?? {};
  return {
    down: num(l.download_kib, 49), up: num(l.upload_kib, 49),
    enabled: sch.enabled === true,
    begin: num(sch.begin_minute, DEFAULT_BEGIN), end: num(sch.end_minute, DEFAULT_END),
    days: num(sch.days, ALL_DAYS),
  };
}

/**
 * Writes a model into a desktop settings draft. `manual_alt_enabled` is left as the baseline had it.
 * A time the user cleared (null) while the schedule is off keeps its previous value: the host's
 * fields are integers, and `validateAlt` accepts an invalid time only for a disabled schedule.
 */
export function altToDesktop(draft, m) {
  const sch = draft.speed_schedule ?? {};
  draft.alternative_limits = { ...draft.alternative_limits, download_kib: m.down, upload_kib: m.up };
  draft.speed_schedule = { ...sch, enabled: m.enabled, begin_minute: m.begin ?? sch.begin_minute, end_minute: m.end ?? sch.end_minute, days: m.days };
  return draft;
}

// ---- Status-bar toggle ----

export const normalizeStatus = (p) => ({
  enabled: p?.enabled === true, scheduled: p?.scheduled === true, overridden: p?.overridden === true,
});

/** Label and tooltip of the toggle for a status. */
export function toggleText(status, saving = false) {
  const text = status.enabled ? 'Alt speed on' : 'Alt speed off';
  let title = status.enabled ? 'Alternative speed limits are on. Click to use the normal limits.'
    : 'Normal speed limits are on. Click to use the alternative limits.';
  if (status.scheduled) title += status.overridden ? ' The schedule is overridden until its next change.' : ' A schedule is active.';
  return { text: saving ? `${text}…` : text, title };
}

/**
 * The status-bar toggle. `button` is the element (needs `setAttribute`, `disabled`, `hidden`, and
 * `.label` text node holder via `setLabel`); `request(enabled)` performs the change and resolves to
 * the confirmed status (or null when the host only reports it later). State is always the last
 * confirmed one; while saving, the requested state is only shown. On error it goes back.
 */
export function createSpeedToggle({ button, request, onError = () => {} }) {
  let confirmed = null; // null until the host reported a mode
  let shown = null;
  let saving = false;
  const render = () => {
    button.hidden = confirmed == null;
    if (!shown) return;
    const { text, title } = toggleText(shown, saving);
    button.setAttribute('aria-pressed', String(shown.enabled));
    button.setAttribute('title', title);
    button.setAttribute('aria-label', `${text}. ${title}`);
    button.disabled = saving;
    button.setLabel(text);
    button.setActive?.(shown.enabled);
  };
  return {
    get status() { return confirmed; },
    get saving() { return saving; },
    /** A host report (initial state, Tauri or SSE `speed-mode`, reconnect). */
    setStatus(payload) {
      confirmed = normalizeStatus(payload);
      if (!saving) shown = confirmed;
      render();
    },
    async toggle() {
      if (saving || !confirmed) return;
      const want = !confirmed.enabled;
      saving = true;
      shown = { ...confirmed, enabled: want };
      render();
      try {
        const reply = await request(want);
        if (reply) confirmed = normalizeStatus(reply);
        else confirmed = { ...confirmed, enabled: want };
      } catch (e) {
        onError(e);
      } finally {
        saving = false;
        shown = confirmed;
        render();
      }
    },
  };
}
