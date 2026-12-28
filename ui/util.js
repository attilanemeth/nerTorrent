// Formatting, file and small DOM helpers.

const UNITS = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB'];
const MAX_LINK_TEXT_BYTES = 64 * 1024;
const MAX_URL_BYTES = 8 * 1024;
const MAX_LINKS = 100;
export const MAX_TORRENT_BYTES = 32 * 1024 * 1024;
const linkPrefix = /^(magnet:\?|https?:\/\/)/i;
const utf8 = new TextEncoder();
const fetchedMetainfo = new WeakMap();

export function torrentFile(metainfo, name, { retainMetainfo = true } = {}) {
  if (typeof metainfo !== 'string' || typeof name !== 'string') throw new Error('Invalid torrent download response.');
  if (metainfo.length > Math.ceil(MAX_TORRENT_BYTES / 3) * 4) throw new Error('Torrent body exceeds 32 MiB.');
  const binary = atob(metainfo);
  if (binary.length > MAX_TORRENT_BYTES) throw new Error('Torrent body exceeds 32 MiB.');
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < bytes.length; i += 1) bytes[i] = binary.charCodeAt(i);
  const file = new File([bytes], name, { type: 'application/x-bittorrent' });
  // Preview and selection can revisit the same file without encoding it again.
  if (retainMetainfo) fetchedMetainfo.set(file, metainfo);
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

/** Reads plain text or text/uri-list. Values retain their original encoding and order. */
export function parseLinkBatch(text = '') {
  const rows = [];
  if (typeof text !== 'string') return { rows, hasLinks: false };
  const reject = (error) => ({ rows: [], error, hasLinks: /^[^\S\r\n\u2028\u2029]*(magnet:\?|https?:\/\/)/im.test(text) });
  if (text.length > MAX_LINK_TEXT_BYTES || utf8.encode(text).length > MAX_LINK_TEXT_BYTES) {
    return reject('Link input exceeds 64 KiB. Split it into smaller batches.');
  }
  const lines = text.split(/\r\n|\r|\n/);
  for (const [index, raw] of lines.entries()) {
    const value = raw.trim();
    if (!value || value.startsWith('#')) continue;
    if (rows.length === MAX_LINKS) return reject('A batch accepts up to 100 links. Split the list into smaller batches.');
    const line = index + 1;
    const prefix = linkPrefix.exec(value)?.[0];
    if (prefix?.toLowerCase() === 'magnet:?') {
      // The total input limit also bounds each magnet. The host validates its query.
      rows.push({ line, kind: 'magnet', value });
    } else if (prefix) {
      if (utf8.encode(value).length > MAX_URL_BYTES) {
        return reject(`The URL on line ${line} exceeds 8 KiB. Shorten or remove it and try again.`);
      }
      const authority = value.slice(prefix.length).split(/[/?#]/, 1)[0];
      let url;
      try { url = new URL(value); } catch { /* invalid syntax */ }
      if (url && authority && !authority.includes('@') && !url.username && !url.password &&
          !/[\s\p{Cc}\\]/u.test(value)) {
        rows.push({ line, kind: 'url', value });
      } else {
        rows.push({ line, kind: 'invalid', value, error: 'Enter an HTTP(S) URL without credentials or unescaped spaces.' });
      }
    } else {
      rows.push({ line, kind: 'invalid', value, error: 'Enter a magnet link or an HTTP(S) torrent URL.' });
    }
  }
  return { rows, hasLinks: rows.some(({ kind }) => kind !== 'invalid') };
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
  queued_verification: { label: 'Queued for verification', color: 'var(--checking)', order: 3.5 },
  queued: { label: 'Queued', color: 'var(--paused)', order: 4 },
  error: { label: 'Error', color: 'var(--error)', order: 5 },
  fetching_metadata: { label: 'Fetching metadata', color: 'var(--metadata)', order: 6 },
  moving: { label: 'Moving', color: 'var(--checking)', order: 7 },
};

/** Verification is presentation state; pause/resume intent remains in the operational state. */
export function presentationState(row) {
  if (row.state === 'error' || row.state === 'moving') return row.state;
  if (row.verification === 'queued') return 'queued_verification';
  if (row.verification === 'checking') return 'checking';
  return row.state;
}

export function isVerifying(row) {
  return ['checking', 'queued_verification'].includes(presentationState(row));
}

export const canPause = (row) => !row.awaiting_file_selection && row.state !== 'paused' && row.state !== 'error';
export const canResume = (row) => !row.awaiting_file_selection && (row.state === 'paused' || row.state === 'error');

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

export function visibleFilePath(path) {
  return path.replace(/[\u061c\u200b-\u200f\u202a-\u202e\u2066-\u2069\ufeff]/g,
    (char) => `⟨U+${char.charCodeAt(0).toString(16).toUpperCase().padStart(4, '0')}⟩`);
}
