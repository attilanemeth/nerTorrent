// Web-only preferences and helpers that need no DOM: appearance and recent folders live in
// localStorage (every access is wrapped: storage can be blocked), the rest comes from the
// server's `get_session_settings` / `set_session_settings` (docs/WEBUI.md §3).

const APPEARANCE_KEY = 'appearance';
const RECENT_KEY = 'recentPaths';
const MAX_RECENT = 8;

export function readAppearance() {
  try {
    const v = localStorage.getItem(APPEARANCE_KEY);
    return v === 'light' || v === 'dark' ? v : 'system';
  } catch { return 'system'; }
}

export function saveAppearance(value) {
  try {
    if (value === 'light' || value === 'dark') localStorage.setItem(APPEARANCE_KEY, value);
    else localStorage.removeItem(APPEARANCE_KEY);
  } catch { /* no storage */ }
}

const CONTENT_PREFS = ['warn_suspicious_files', 'skip_suspicious_files'];

export function readContentPreferences() {
  const values = {};
  for (const key of CONTENT_PREFS) {
    try { values[key] = localStorage.getItem(key) !== 'false'; }
    catch { values[key] = true; }
  }
  return values;
}

export function saveContentPreferences(values) {
  for (const key of CONTENT_PREFS) {
    try {
      if (values[key] === false) localStorage.setItem(key, 'false');
      else localStorage.removeItem(key);
    } catch { /* no storage */ }
  }
}

export function recentPaths() {
  try {
    const list = JSON.parse(localStorage.getItem(RECENT_KEY) ?? '[]');
    return Array.isArray(list) ? list.filter((p) => typeof p === 'string') : [];
  } catch { return []; }
}

/** Remembers a save path the server accepted, most recent first. */
export function rememberPath(path) {
  if (typeof path !== 'string' || !path) return;
  try {
    const next = [path, ...recentPaths().filter((p) => p !== path)].slice(0, MAX_RECENT);
    localStorage.setItem(RECENT_KEY, JSON.stringify(next));
  } catch { /* no storage */ }
}

/** Suggestions for a folder field from server settings, recent paths and torrent save paths. */
export function pathChoices(settings, rowPaths = []) {
  return [...new Set([...(settings?.allowed_dirs ?? []), settings?.download_dir,
    settings?.incomplete_dir, ...recentPaths(), ...rowPaths].filter((p) => typeof p === 'string' && p))];
}

/** Default seeding goals from the session settings (ratio as a float, time in minutes). */
export function goalsFromSession(s) {
  return {
    ratio_milli: s.seed_ratio_limited && s.seed_ratio_limit != null ? Math.round(s.seed_ratio_limit * 1000) : null,
    seed_time_secs: s.idle_seeding_limit_enabled && s.idle_seeding_limit != null ? s.idle_seeding_limit * 60 : null,
  };
}

/** The inverse of `goalsFromSession`; a disabled goal keeps its stored value (the field is omitted). */
export function goalsToSession(goals) {
  const out = {};
  if (goals.ratio_milli != null) { out.seed_ratio_limited = true; out.seed_ratio_limit = goals.ratio_milli / 1000; }
  else out.seed_ratio_limited = false;
  if (goals.seed_time_secs != null) { out.idle_seeding_limit_enabled = true; out.idle_seeding_limit = Math.round(goals.seed_time_secs / 60); }
  else out.idle_seeding_limit_enabled = false;
  return out;
}

/**
 * Fills `ctx.settings` from the server so the desktop-shaped UI code (default folder, default
 * goals, appearance) works unchanged. There are no engine settings in the browser: `engine` is null.
 */
export async function loadWebSettings(invoke, ctx) {
  const session = await invoke('get_session_settings', {});
  ctx.session = session;
  ctx.settings = {
    download_dir: session.download_dir ?? '',
    incomplete_dir: session.incomplete_dir ?? null,
    incomplete_dir_enabled: session.incomplete_dir_enabled ?? false,
    allowed_dirs: session.allowed_dirs ?? [],
    label_definitions: session.label_definitions ?? [],
    label_definitions_editable: session.label_definitions_editable === true,
    start_paused: session.start_paused ?? false,
    appearance: readAppearance(),
    ...readContentPreferences(),
    seeding: goalsFromSession(session),
    engine: null,
  };
  return ctx.settings;
}
