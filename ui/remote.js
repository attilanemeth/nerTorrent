// Pure form logic for the desktop "Remote access" settings section (no DOM, no transport).
//
// The backend contract (Tauri commands `get_remote_access` / `set_remote_access`):
//   state   = {enabled, port, allowLan, username, passwordSet, allowedDirs, running, urls, error}
//   payload = {enabled, port, allowLan, username, password, allowedDirs}
// The password is never returned; `password: null` keeps the saved one.

export const DEFAULT_PORT = 9092;

/** Form draft for a state from the backend. `password` holds only what the user typed. */
export function draftFromState(state) {
  return {
    enabled: !!state?.enabled,
    port: String(state?.port ?? DEFAULT_PORT),
    allowLan: !!state?.allowLan,
    username: state?.username ?? 'admin',
    password: '',
    passwordSet: !!state?.passwordSet,
    allowedDirs: [...(state?.allowedDirs ?? [])],
  };
}

/** The enable switch needs a password: a saved one or one typed in the field. */
export function canEnable(draft) {
  return draft.passwordSet || draft.password !== '';
}

/** Inline message under a disabled switch, or null. */
export function enableHint(draft) {
  return canEnable(draft) ? null : 'Set a password to enable remote access.';
}

/** Parses the port field; null when it is not a whole number in 1..65535. */
export function parsePort(text) {
  const s = String(text).trim();
  if (!/^\d{1,5}$/.test(s)) return null;
  const n = Number(s);
  return n >= 1 && n <= 65535 ? n : null;
}

/** Validation errors by field; empty when the draft can be saved. */
export function validate(draft) {
  const errors = {};
  if (parsePort(draft.port) === null) errors.port = 'Port must be 1–65535.';
  if (draft.enabled) {
    if (draft.username.trim() === '') errors.username = 'Username is required.';
    if (!canEnable(draft)) errors.password = 'Set a password to enable remote access.';
  }
  return errors;
}

/** Adds a folder unless it is empty or already listed; returns the new list. */
export function addDir(dirs, path) {
  const p = String(path ?? '').trim();
  return p === '' || dirs.includes(p) ? dirs : [...dirs, p];
}

export function removeDir(dirs, path) {
  return dirs.filter((d) => d !== path);
}

/** The `set_remote_access` argument. An empty password field sends null (keep the saved one). */
export function buildPayload(draft) {
  return {
    enabled: draft.enabled,
    port: parsePort(draft.port) ?? DEFAULT_PORT,
    allowLan: draft.allowLan,
    username: draft.username.trim(),
    password: draft.password === '' ? null : draft.password,
    allowedDirs: [...draft.allowedDirs],
  };
}

/** True when saving would change something compared with the backend `state`. */
export function isDirty(draft, state) {
  if (!state) return false;
  const p = buildPayload(draft);
  return p.enabled !== !!state.enabled || p.port !== state.port || p.allowLan !== !!state.allowLan
    || p.username !== state.username || p.password !== null
    || p.allowedDirs.length !== state.allowedDirs.length || p.allowedDirs.some((d, i) => d !== state.allowedDirs[i]);
}

/** What the status line shows for a backend state: {kind: 'error'|'running'|'off', text, urls}. */
export function statusOf(state) {
  if (!state) return { kind: 'off', text: '', urls: [] };
  if (state.error) return { kind: 'error', text: state.error, urls: [] };
  if (state.running && state.urls?.length) return { kind: 'running', text: 'Running at', urls: [...state.urls] };
  if (state.running) return { kind: 'running', text: 'Running', urls: [] };
  return { kind: 'off', text: state.enabled ? 'Starting…' : 'Off', urls: [] };
}

export const NO_TLS_HINT = 'No TLS: use it on a trusted LAN, over a VPN, or behind an HTTPS proxy.';
