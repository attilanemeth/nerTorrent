// Transport layer plus state shared between modules.
//
// The UI never touches `window.__TAURI__` directly: it calls `invoke`, `listen` and `dialog`,
// which delegate to the transport chosen at startup: `tauri` inside the desktop app, `http` in a browser.
// `ctx.caps` says which features the chosen transport supports; the UI hides or disables
// whatever a capability rules out.
import { createHttpTransport } from './transport-http.js';
import { base64Torrent, torrentFile } from './util.js';

/** What the Tauri (desktop) transport can do. */
export const TAURI_CAPS = Object.freeze({
  nativeDialogs: true, // native file/folder pickers
  reveal: true, // show a path in the OS file manager
  openFile: true, // open a downloaded file with the system's default app
  createTorrent: true, // build a .torrent from local files
  appSettings: true, // edit the engine settings sheet
  localPaths: true, // paths on this machine are meaningful (drops, open requests)
  playback: true, // play media files while they download, in an external player
  upload: false, // add .torrent files by uploading them (browser)
  download: false, // save a .torrent through the browser
  webSettings: false, // the web Settings sheet
  logout: false, // end the browser session
});

/** Builds the Tauri backend over the `window.__TAURI__` global `T`. */
export function createTauriTransport(T) {
  async function invokeAdd(cmd, args) {
    try {
      return await T.core.invoke(cmd, args);
    } catch (failure) {
      if (failure instanceof Error) throw failure;
      const error = new Error(errText(failure));
      if (typeof failure?.code === 'string') error.code = failure.code;
      if (typeof failure?.existing_id === 'string') error.existing_id = failure.existing_id;
      throw error;
    }
  }

  return {
    name: 'tauri',
    caps: { ...TAURI_CAPS },
    invoke: (cmd, args) => cmd === 'add_torrent_bytes' || cmd === 'add_magnet_for_selection'
      ? invokeAdd(cmd, args)
      : T.core.invoke(cmd, args),
    async previewTorrent(file, page) {
      return T.core.invoke('preview_torrent_bytes', { metainfo: await base64Torrent(file), page });
    },
    async torrentSelectionSummary(file, selection) {
      return T.core.invoke('torrent_selection_summary_bytes', { metainfo: await base64Torrent(file), ...selection });
    },
    async uploadTorrent(file, opts) {
      return invokeAdd('add_torrent_bytes', { metainfo: await base64Torrent(file), ...opts });
    },
    listen: (name, fn) => T.event.listen(name, fn),
    channel: (onmessage) => new T.core.Channel(onmessage),
    dialog: {
      open: (opts) => T.dialog.open(opts),
      save: (opts) => T.dialog.save(opts),
    },
  };
}

/**
 * Picks the transport for `env` (the global object): Tauri when `__TAURI__` exists, else HTTP
 * (the browser talking to `ntd`). Async because the HTTP caps come from `/api/v1/info`.
 */
export async function selectTransport(env) {
  const T = env?.__TAURI__;
  if (T) return createTauriTransport(T);
  if (typeof env?.fetch !== 'function') throw new Error('no transport available: no window.__TAURI__ and no fetch');
  return createHttpTransport({
    fetch: env.fetch.bind(env),
    EventSource: env.EventSource,
    location: env.location,
    setTimeout: env.setTimeout.bind(env),
    clearTimeout: env.clearTimeout.bind(env),
  });
}

/** The active transport; set once `ready` resolves. */
export let transport = null;

/** Resolves when the transport is chosen (and, for HTTP, `info` has been read). Await it before any call. */
export const ready = selectTransport(globalThis).then((t) => {
  transport = t;
  ctx.caps = t.caps;
  return t;
});
ready.catch(() => {}); // main.js reports the failure; this keeps it from being "unhandled"

export const invoke = (cmd, args, signal) => transport.invoke(cmd, args, signal);
export const listen = (name, fn) => transport.listen(name, fn);
export const dialog = {
  open: (opts) => transport.dialog.open(opts),
  save: (opts) => transport.dialog.save(opts),
};
export const addTorrent = (file, opts) => typeof file === 'string'
  ? invoke('add_torrent_file', { path: file, ...opts })
  : transport.uploadTorrent(file, opts);
export const previewTorrent = (file, page, signal) => typeof file === 'string'
  ? invoke('preview_torrent', { path: file, page }, signal)
  : transport.previewTorrent(file, page, signal);
export const torrentSelectionSummary = (file, selection, signal) => typeof file === 'string'
  ? invoke('torrent_selection_summary', { path: file, ...selection }, signal)
  : transport.torrentSelectionSummary(file, selection, signal);

export async function fetchTorrentUrl(args, signal, fileOptions) {
  const result = await invoke('fetch_torrent_url', args, signal);
  signal?.throwIfAborted();
  if (result?.kind === 'torrent') return { kind: 'torrent', file: torrentFile(result.metainfo, result.name, fileOptions) };
  if (result?.kind === 'magnet' && typeof result.uri === 'string') return result;
  throw new Error('Invalid torrent download response.');
}

export const ctx = {
  settings: null,
  info: { platform: 'macos', state_dir: '', error: null },
  status: {},
  isMac: false,
  caps: TAURI_CAPS,
  session: null, // web: the last get_session_settings reply
  updates: null, // desktop updater when configured for this build
  knownLabels: [], // labels in use on current torrents, for label suggestions
  rowPaths: new Set(), // web: save paths of the current torrents, for folder suggestions
  connection: 'connected', // 'reconnecting' while the HTTP event stream is down
};

export function applyTheme(appearance) {
  const root = document.documentElement;
  if (appearance === 'light' || appearance === 'dark') root.dataset.theme = appearance;
  else delete root.dataset.theme;
}

export const errText = (e) => (typeof e === 'string' ? e : e?.message ?? String(e));
