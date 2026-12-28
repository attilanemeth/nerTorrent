// HTTP transport for the browser: fetch for commands, one EventSource for live updates
// (docs/WEBUI.md §3, §4). It mirrors the Tauri transport: `invoke(cmd, args)`, `listen(name, fn)`
// with `{payload}` events. It also exposes `torrentUrl` for browser downloads.
import { applyChanges } from './diff.js';
import { base64Torrent } from './util.js';

/** What a browser can do. The server's `info.caps` is merged over this. */
export const HTTP_CAPS = Object.freeze({
  nativeDialogs: false,
  reveal: false,
  openFile: false,
  createTorrent: false,
  appSettings: false,
  localPaths: false,
  upload: true, // add .torrent files by uploading them
  download: true, // save a .torrent through the browser
  webSettings: true, // the web Settings sheet
  playback: false, // desktop only: the stream server and the player live in the desktop app
});

export const API = '/api/v1';
const JSON_HEADERS = { 'Content-Type': 'application/json', 'X-NT-Request': '1' };
const TORRENT_HEADERS = { 'Content-Type': 'application/x-bittorrent', 'X-NT-Request': '1' };
/** Reconnect delays in seconds: 1, 2, 4, … capped at 30. */
export const BACKOFF_SECS = [1, 2, 4, 8, 16, 30];

/** Reads the message and optional engine or field details of a failed reply. */
export async function replyError(reply) {
  let message = '';
  let details;
  try {
    const text = await reply.text();
    try {
      details = JSON.parse(text);
      message = details?.error ?? '';
    } catch { message = text.trim().slice(0, 200); }
  } catch { /* unreadable body */ }
  const error = new Error(typeof message === 'string' && message ? message : `${reply.status} ${reply.statusText ?? ''}`.trim());
  if (typeof details?.code === 'string') error.code = details.code;
  if (typeof details?.existing_id === 'string') error.existing_id = details.existing_id;
  if (typeof details?.field === 'string') error.field = details.field;
  if (typeof details?.label === 'string') error.label = details.label;
  return error;
}

/**
 * Builds the transport. Fetches `/api/v1/info` first (the caps come from there), so it is async;
 * a 401, or a reply that says login is needed, redirects to `/login`.
 * `deps` are injectable for tests: fetch, EventSource, location, setTimeout, clearTimeout.
 */
export async function createHttpTransport(deps = {}) {
  const fetchFn = deps.fetch ?? globalThis.fetch.bind(globalThis);
  const EventSourceCtor = deps.EventSource ?? globalThis.EventSource;
  const loc = deps.location ?? globalThis.location;
  const setTimer = deps.setTimeout ?? globalThis.setTimeout.bind(globalThis);
  const clearTimer = deps.clearTimeout ?? globalThis.clearTimeout.bind(globalThis);

  const toLogin = () => {
    if (loc && !String(loc.pathname ?? '').startsWith('/login')) loc.replace('/login');
    return new Error('Authentication required.');
  };

  const request = async (url, init) => {
    const reply = await fetchFn(url, { credentials: 'same-origin', ...init });
    if (reply.status === 401) throw toLogin();
    if (!reply.ok) throw await replyError(reply);
    return reply;
  };

  const infoReply = await request(`${API}/info`, { headers: { Accept: 'application/json' } });
  const info = await infoReply.json();
  if (info.auth_required && info.logged_in === false) throw toLogin();

  // ---- Events ----
  const handlers = new Map(); // event name -> Set<fn>
  let source = null;
  let last = null; // the last snapshot, the base for `changes`
  let attempts = 0;
  let timer = null;
  let state = 'connecting'; // connecting | connected | reconnecting

  const emit = (name, payload) => {
    for (const fn of [...(handlers.get(name) ?? [])]) {
      try { fn({ payload }); } catch (e) { console.error(e); }
    }
  };
  const setState = (next) => {
    if (state === next) return;
    state = next;
    emit('connection', next);
  };

  const closeSource = () => {
    if (!source) return;
    source.close();
    source = null;
  };

  const wanted = () => (handlers.get('snapshot')?.size ?? 0) > 0;

  // After a failed stream: is the session gone (log in again) or is the server just away?
  const checkSession = async () => {
    try {
      const reply = await fetchFn(`${API}/info`, { credentials: 'same-origin', headers: { Accept: 'application/json' } });
      if (reply.status === 401) { toLogin(); return false; }
      if (reply.ok) {
        const body = await reply.json();
        if (body.auth_required && body.logged_in === false) { toLogin(); return false; }
      }
    } catch { /* unreachable: keep retrying */ }
    return true;
  };

  const retry = () => {
    closeSource();
    last = null;
    setState('reconnecting');
    if (timer != null || !wanted()) return;
    const delay = BACKOFF_SECS[Math.min(attempts, BACKOFF_SECS.length - 1)] * 1000;
    attempts += 1;
    timer = setTimer(() => { timer = null; connect(); }, delay);
  };

  const onFailure = async () => {
    closeSource();
    setState('reconnecting');
    if (await checkSession()) retry();
  };

  const parse = (event) => {
    try { return JSON.parse(event.data); } catch { return null; }
  };

  function connect() {
    if (source || !wanted()) return;
    const es = new EventSourceCtor(`${API}/events`);
    source = es;
    const current = () => source === es;
    es.addEventListener('open', () => {
      // On reconnect, the new snapshot establishes a usable base for changes.
      if (current() && state === 'connecting') setState('connected');
    });
    es.addEventListener('snapshot', (event) => {
      if (!current()) return;
      const data = parse(event);
      if (!data?.snapshot) { retry(); return; }
      attempts = 0;
      last = data.snapshot;
      setState('connected');
      emit('snapshot', { snapshot: data.snapshot, status: data.status });
    });
    es.addEventListener('changes', (event) => {
      if (!current()) return;
      const data = parse(event);
      let next;
      try {
        if (!last || !data?.changes) throw new Error('Changes without a snapshot.');
        next = applyChanges(last, data.changes);
      } catch {
        retry(); // base mismatch: reconnecting gets a full snapshot
        return;
      }
      last = next;
      emit('snapshot', { snapshot: next, status: data.status });
    });
    es.addEventListener('toast', (event) => {
      if (!current()) return;
      const data = parse(event);
      if (typeof data?.message !== 'string') return;
      if (data.error === false) emit('toast', data.message);
      else emit('toast-error', data.message);
    });
    es.addEventListener('release-update', (event) => {
      if (!current()) return;
      try { emit('release-update', JSON.parse(event.data)); } catch { /* invalid notice */ }
    });
    es.addEventListener('speed-mode', (event) => {
      if (!current()) return;
      const data = parse(event);
      if (data && typeof data.enabled === 'boolean') emit('speed-mode', data);
    });
    es.addEventListener('error', () => { if (current()) onFailure(); });
  }

  return {
    name: 'http',
    caps: { ...HTTP_CAPS, ...(info.caps ?? {}), playback: false, logout: !!info.auth_required },
    info,
    get connection() { return state; },

    async invoke(cmd, args, signal) {
      const reply = await request(`${API}/cmd/${encodeURIComponent(cmd)}`, {
        method: 'POST',
        headers: JSON_HEADERS,
        body: JSON.stringify(args ?? {}), signal,
      });
      const text = await reply.text();
      return text.trim() === '' ? null : JSON.parse(text);
    },

    /** Same contract as Tauri's `listen`: resolves to an unlisten function. */
    async listen(name, fn) {
      let set = handlers.get(name);
      if (!set) handlers.set(name, (set = new Set()));
      set.add(fn);
      if (name === 'snapshot') connect();
      return () => {
        set.delete(fn);
        if (name === 'snapshot' && !wanted()) {
          closeSource();
          clearTimer(timer);
          timer = null;
          last = null;
        }
      };
    },

    async previewTorrent(file, page, signal) {
      const query = new URLSearchParams({ paged: '1' });
      if (page.cursor != null) query.set('cursor', page.cursor);
      if (page.infoHash != null) query.set('info_hash', page.infoHash);
      if (page.filter) query.set('filter', page.filter);
      const reply = await request(`${API}/torrents/preview?${query}`, {
        method: 'POST', headers: TORRENT_HEADERS, body: file, signal,
      });
      return reply.json();
    },

    async torrentSelectionSummary(file, selection, signal) {
      const reply = await request(`${API}/torrents/preview/selection`, {
        method: 'POST', headers: JSON_HEADERS,
        body: JSON.stringify({ metainfo: await base64Torrent(file), ...selection }), signal,
      });
      return reply.json();
    },

    /** Uploads one .torrent (a File or Blob) to be added. Resolves to `{id}`. */
    async uploadTorrent(file, { savePath, rootName, seedOnly, paused, labels, filePriorities, previewInfoHash, skipDefault, selectionRules } = {}) {
      if (filePriorities?.length || previewInfoHash != null || skipDefault || selectionRules) {
        const reply = await request(`${API}/torrents`, {
          method: 'POST',
          headers: JSON_HEADERS,
          body: JSON.stringify({ metainfo: await base64Torrent(file), savePath, rootName, seedOnly, paused, labels, filePriorities, previewInfoHash, skipDefault, selectionRules }),
        });
        return reply.json();
      }
      const query = new URLSearchParams();
      if (seedOnly !== undefined) query.set('seed_only', String(!!seedOnly));
      if (savePath !== undefined && savePath !== null) query.set('save_path', savePath);
      if (rootName !== undefined && rootName !== null) query.set('root_name', rootName);
      if (paused !== undefined) query.set('paused', String(!!paused));
      if (labels?.length) query.set('labels', labels.join(','));
      const reply = await request(query.size ? `${API}/torrents?${query}` : `${API}/torrents`, {
        method: 'POST',
        headers: TORRENT_HEADERS,
        body: file,
      });
      return reply.json();
    },

    torrentUrl: (id) => `${API}/torrents/${encodeURIComponent(id)}/torrent`,

    async logout() {
      await request(`${API}/logout`, { method: 'POST', headers: { 'X-NT-Request': '1' } });
      loc.replace('/login');
    },

    dialog: { open: async () => null, save: async () => null },
  };
}
