// Formatting, file and small DOM helpers.

const UNITS = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB'];
const MAX_LINK_TEXT_LENGTH = 64 * 1024;
const MAX_TORRENT_BYTES = 32 * 1024 * 1024;
const fetchedMetainfo = new WeakMap();

export function torrentFile(metainfo, name) {
  if (typeof metainfo !== 'string' || typeof name !== 'string') throw new Error('Invalid torrent download response.');
  if (metainfo.length > Math.ceil(MAX_TORRENT_BYTES / 3) * 4) throw new Error('Torrent body exceeds 32 MiB.');
  const binary = atob(metainfo);
  if (binary.length > MAX_TORRENT_BYTES) throw new Error('Torrent body exceeds 32 MiB.');
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < bytes.length; i += 1) bytes[i] = binary.charCodeAt(i);
  const file = new File([bytes], name, { type: 'application/x-bittorrent' });
  // Preview and selection can revisit the same file without encoding it again.
  fetchedMetainfo.set(file, metainfo);
  return file;
}

export async function base64Torrent(file) {
  if (file.size > MAX_TORRENT_BYTES) throw new Error('Torrent body exceeds 32 MiB.');
  if (fetchedMetainfo.has(file)) return fetchedMetainfo.get(file);
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(reader.result.slice(reader.result.indexOf(',') + 1));
    reader.onerror = () => reject(reader.error);
    reader.readAsDataURL(file);
  });
}

/** Reads plain text or text/uri-list, preferring the first magnet over any HTTP(S) URLs. */
export function parseDroppedLinks(text) {
  if (typeof text !== 'string' || text.length > MAX_LINK_TEXT_LENGTH) return null;
  let url = null;
  for (const line of text.split(/\r?\n/)) {
    const value = line.trim();
    if (!value || value.startsWith('#')) continue;
    if (/^magnet:\S+$/i.test(value)) return { kind: 'magnet', value };
    if (!url && /^https?:\/\/\S+$/i.test(value)) {
      try {
        new URL(value);
        url = { kind: 'url', value };
      } catch { /* malformed URL */ }
    }
  }
  return url;
}

export function trackerIssueMessages(row, previous) {
  if (!row.tracker_issues?.length) return [];
  const shown = new Set(previous?.tracker_issues?.map(({ key }) => key));
  return row.tracker_issues.filter(({ key }) => !shown.has(key))
    .map(({ origin, reason }) => `${row.name} — ${origin}: ${reason}`);
}

function formatBytes(n, unitFrom = n) {
  let v = Number(n), basis = Number(unitFrom);
  let u = 0;
  while (basis >= 1024 && u < UNITS.length - 1) { basis /= 1024; v /= 1024; u++; }
  if (u === 0) return `${v} B`;
  return `${v === 0 ? 0 : v < 10 ? v.toFixed(2) : v < 100 ? v.toFixed(1) : Math.round(v)} ${UNITS[u]}`;
}

export function fmtBytes(n) {
  return n == null ? '—' : formatBytes(n);
}

/** Bytes per second. A reference rate shares its unit with the whole chart axis, including zero. */
export function fmtRate(n, unitFrom) {
  return n > 0 || unitFrom != null ? `${formatBytes(n, unitFrom)}/s` : null;
}

export function fmtEta(s) {
  if (s == null) return null;
  s = Number(s);
  if (s >= 100 * 86400) return '∞';
  const p2 = (x) => String(x).padStart(2, '0');
  if (s < 60) return `${s}s`;
  if (s < 3600) return `${Math.floor(s / 60)}m ${p2(s % 60)}s`;
  if (s < 86400) return `${Math.floor(s / 3600)}h ${p2(Math.floor((s % 3600) / 60))}m`;
  return `${Math.floor(s / 86400)}d ${Math.floor((s % 86400) / 3600)}h`;
}

export function fmtDate(secs) {
  if (secs == null) return null;
  return new Date(Number(secs) * 1000).toLocaleString(undefined, { dateStyle: 'medium', timeStyle: 'short' });
}

export function fmtInt(n) {
  return n == null ? '—' : Number(n).toLocaleString();
}

const GOAL_UNITS = [['minutes', 'minute', 60], ['hours', 'hour', 3600], ['days', 'day', 86400]];

/** A seeding time in the largest unit that divides it evenly: [count, plural, singular, seconds]. */
export function seedTimeParts(secs) {
  if (secs === 0) return [0, 'minutes', 'minute', 60];
  // Not a whole number of minutes: show the minutes rounded up (the exact value stays unless edited).
  if (secs % 60 !== 0) return [Math.ceil(secs / 60), 'minutes', 'minute', 60];
  const [plural, singular, m] = [...GOAL_UNITS].reverse().find(([, , m2]) => secs % m2 === 0) ?? GOAL_UNITS[0];
  return [secs / m, plural, singular, m];
}

/** Seeding goals as text: "Ratio 2.00 · 7 days", or null when neither goal is set. */
export function fmtGoals(g) {
  const parts = [];
  if (g.ratio_milli != null) parts.push(`Ratio ${(g.ratio_milli / 1000).toFixed(2)}`);
  if (g.seed_time_secs != null) {
    const [n, plural, singular] = seedTimeParts(g.seed_time_secs);
    parts.push(`${n} ${n === 1 ? singular : plural}`);
  }
  return parts.length ? parts.join(' · ') : null;
}

/** Text describing the destination of a pending completion move. */
export function completionMoveText(row) {
  return row?.complete_path ? `Moves to ${row.complete_path} when complete` : null;
}

export const STATES = {
  downloading: { label: 'Downloading', color: 'var(--downloading)', order: 0 },
  seeding: { label: 'Seeding', color: 'var(--seeding)', order: 1 },
  paused: { label: 'Paused', color: 'var(--paused)', order: 2 },
  checking: { label: 'Checking', color: 'var(--checking)', order: 3 },
  queued: { label: 'Queued', color: 'var(--paused)', order: 4 },
  error: { label: 'Error', color: 'var(--error)', order: 5 },
  fetching_metadata: { label: 'Fetching metadata', color: 'var(--metadata)', order: 6 },
  moving: { label: 'Moving', color: 'var(--checking)', order: 7 },
};

export function basename(p) {
  return p.split(/[\\/]/).filter(Boolean).pop() ?? p;
}

export function dirname(p) {
  const i = Math.max(p.lastIndexOf('/'), p.lastIndexOf('\\'));
  return i > 0 ? p.slice(0, i) : p.slice(0, i + 1) || '.';
}

/** Tiny element builder: h('div', {class: 'x', onclick}, child, ...). */
export function h(tag, attrs = {}, ...children) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs ?? {})) {
    if (v == null || v === false) continue;
    if (k.startsWith('on')) el.addEventListener(k.slice(2), v);
    else if (k === 'class') el.className = v;
    else if (k === 'html') el.innerHTML = v;
    else if (k in el && k !== 'list') { try { el[k] = v; } catch { el.setAttribute(k, v); } }
    else el.setAttribute(k, v === true ? '' : v);
  }
  for (const c of children.flat()) {
    if (c == null || c === false) continue;
    el.append(c instanceof Node ? c : document.createTextNode(String(c)));
  }
  return el;
}

/** Sets textContent only when it changed, so text selection survives updates. */
export function setText(el, text) {
  const t = text ?? '';
  if (el._t !== t) { el._t = t; el.textContent = t; }
}

export function toast(message, error = false, { persistent = false } = {}) {
  const root = document.getElementById('toasts');
  const el = h('div', { class: `toast${error ? ' error' : ''}` }, message);
  root.append(el);
  const dismiss = () => el.remove();
  if (!persistent) setTimeout(dismiss, error ? 6000 : 3500);
  return dismiss;
}
