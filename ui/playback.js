// Play while downloading (desktop only, capability `playback`).
//
// The backend owns the stream URL and the player command; this module only asks it to prepare a
// file, shows the confirmations it needs, starts the stream and mirrors the `playback-status`
// events in a compact status strip. The web UI never mounts any of this: `caps.playback` is false.
import { ctx, errText, invoke, listen } from './api.js';
import { contentReason } from './suspicious-files.js';
import { h, toast } from './util.js';

/** Example players for the choose dialog: IINA exists only on macOS. */
export const playerExamples = (isMac = ctx.isMac) => (isMac ? 'VLC, IINA or mpv' : 'VLC or mpv');

const TEXT = {
  starting_player: 'Starting player…',
  buffering: 'Buffering…',
  waiting_for_download_slot: 'Waiting for download slot…',
  streaming: 'Streaming',
};
const RECHECK = new Set(['content_confirmation_required', 'unskip_confirmation_required', 'resume_confirmation_required']);
const PICK_PLAYER = new Set(['player_required', 'invalid_player']);
const MAX_TOMBSTONES = 64;
// Errors that follow a deliberate action (a Pause, or a replaced stream) are not failures to alarm about.
const CALM = new Set(['paused', 'superseded', 'canceled', 'stopped']);
const CALM_TEXT = 'Playback stopped. Press Play to continue.';

/** The text the status strip shows for a `PlaybackStatus`. */
export function statusText(status) {
  if (status.status === 'error') {
    if (CALM.has(status.error?.code)) return CALM_TEXT;
    const message = status.error?.message;
    return message ? `Playback failed: ${message}` : 'Playback failed';
  }
  return TEXT[status.status] ?? '';
}

/** True for a name whose last extension is one the backend can play (the backend checks again). */
export function isMediaName(name, extensions) {
  const dot = typeof name === 'string' ? name.lastIndexOf('.') : -1;
  if (dot <= 0 || dot === name.length - 1) return false;
  return (extensions ?? []).includes(name.slice(dot + 1).toLowerCase());
}

/**
 * Builds the playback controller. Everything it touches comes in through `deps` so tests can fake
 * the IPC, the events and the confirmation sheets; the defaults are the real ones.
 * `confirm({ title, message, detail?, confirmLabel }) -> Promise<boolean>` and `showFiles(id)` are
 * wired by main.js (`configure`).
 */
export function createPlayback(deps = {}) {
  const d = {
    invoke, listen, toast,
    enabled: () => !!ctx.caps.playback,
    extensions: () => ctx.info?.media_extensions ?? [],
    confirm: null,
    showFiles: null,
    ...deps,
  };
  const streams = new Map(); // streamId -> latest PlaybackStatus
  const seen = new Map(); // streamId -> highest revision applied (kept after a stop, to drop late events)
  let generation = 0;
  let attempt = 0; // a newer Play (or a stale one) cancels the flow still waiting for an answer
  let strip = null;
  let started = false;

  const remember = (streamId, revision) => {
    seen.set(streamId, revision);
    if (seen.size > MAX_TOMBSTONES) seen.delete(seen.keys().next().value);
  };

  // ---- Status events ----
  function apply(status) {
    if (!status || typeof status.streamId !== 'string' || typeof status.revision !== 'number') return false;
    if (status.generation < generation) return false; // from an engine that has been replaced
    if ((seen.get(status.streamId) ?? -1) >= status.revision) return false; // stale or duplicate
    remember(status.streamId, status.revision);
    if (status.status === 'stopped') streams.delete(status.streamId);
    else {
      // One stream per torrent: a newer one replaces an older one (for example a failed one kept for Retry).
      for (const [id, other] of streams) {
        if (id !== status.streamId && other.generation === status.generation && other.id === status.id) streams.delete(id);
      }
      streams.set(status.streamId, status);
    }
    render();
    return true;
  }

  /** The engine generation of the latest desktop snapshot; a new one drops the streams of the old. */
  function setGeneration(next) {
    if (!Number.isFinite(next) || next === generation) return;
    const advanced = next > generation;
    generation = next;
    if (!advanced) return;
    for (const [id, status] of streams) if (status.generation < generation) streams.delete(id);
    render();
  }

  /**
   * Subscribes first, then reads the active streams, so no event falls between the two. Events that
   * arrive while the snapshot is loading are replayed after it, when newer than the snapshot.
   */
  async function start(element) {
    if (!d.enabled() || started) return;
    started = true;
    strip = element ? mountStrip(element) : null;
    let buffer = [];
    let live = false;
    await d.listen('playback-status', (event) => {
      if (live) apply(event.payload); else buffer.push(event.payload);
    });
    try {
      const snapshot = await d.invoke('get_playbacks', {});
      for (const status of snapshot?.playbacks ?? []) apply(status);
      const floor = Number(snapshot?.revision ?? 0);
      buffer = buffer.filter((status) => status?.revision > floor);
    } catch (e) {
      d.toast(errText(e), true);
    }
    live = true;
    for (const status of buffer) apply(status);
    render();
  }

  // ---- Strip ----
  function mountStrip(el) {
    const text = h('span', { class: 'playback-text' });
    const retry = h('button', { class: 'btn', type: 'button', hidden: true, onclick: () => retryCurrent() }, 'Retry');
    const stop = h('button', { class: 'btn', type: 'button', onclick: () => stopCurrent() }, 'Stop');
    el.replaceChildren(text, retry, stop);
    return { el, text, retry, stop };
  }

  /** The stream the strip shows: the one with the highest revision. */
  function current() {
    let best = null;
    for (const status of streams.values()) if (!best || status.revision > best.revision) best = status;
    return best;
  }

  function render() {
    if (!strip) return;
    const status = current();
    strip.el.hidden = !status;
    if (!status) return;
    const failed = status.status === 'error' && !CALM.has(status.error?.code);
    const message = statusText(status);
    if (strip.text.textContent !== message) strip.text.textContent = message;
    strip.el.dataset.state = failed ? 'error' : 'ok';
    strip.retry.hidden = status.status !== 'error';
  }

  async function stop(status) {
    if (!status) return;
    try {
      await d.invoke('stop_playback', { streamId: status.streamId });
      // The `stopped` event normally follows; do not wait for it to clear the strip.
      remember(status.streamId, Math.max(seen.get(status.streamId) ?? -1, status.revision));
      streams.delete(status.streamId);
      render();
    } catch (e) { d.toast(errText(e), true); }
  }

  const stopCurrent = () => stop(current());

  function retryCurrent() {
    const status = current();
    if (!status) return Promise.resolve();
    return playFile({ id: status.id, infoHash: status.infoHash, index: status.index });
  }

  // ---- Play flow ----
  async function ensurePlayer(run) {
    const ok = await d.confirm({
      title: 'Choose a Media Player',
      message: `Pick the app that plays the stream, for example ${playerExamples()}. You can change it later in Settings.`,
      confirmLabel: 'Choose…',
    });
    if (!ok || run !== attempt) return false;
    const picked = await choosePlayer();
    return !!picked && run === attempt;
  }

  /** Asks for every confirmation the prepared file needs; resolves to the flags, or null on cancel. */
  async function confirmations(prep, run) {
    const file = prep.candidate;
    const flags = { confirmed: false, unskip: false, resumeConfirmed: false };
    if (file.skipped) {
      if (!await d.confirm({
        title: 'Download and Play?',
        message: 'This file is set to Skip. Download it so it can play?',
        detail: file.visibleFilePath,
        confirmLabel: 'Download and play',
      }) || run !== attempt) return null;
      flags.unskip = true;
    }
    if (file.contentReason) {
      const reason = contentReason(file.contentReason, file.visibleFilePath) || file.contentReason;
      if (!await d.confirm({
        title: 'Play Suspicious File',
        message: `This file was flagged as suspicious (${reason}). Play it anyway?`,
        detail: file.visibleFilePath,
        confirmLabel: 'Play',
      }) || run !== attempt) return null;
      flags.confirmed = true;
    }
    if (prep.resumeRequired) {
      if (!await d.confirm({
        title: 'Resume and Play?',
        message: 'This torrent is paused. Resume it so the file can play?',
        confirmLabel: 'Resume and play',
      }) || run !== attempt) return null;
      flags.resumeConfirmed = true;
    }
    return flags;
  }

  async function prepare(id, infoHash, index) {
    return d.invoke('prepare_playback', { generation, id, infoHash: infoHash ?? null, index: index ?? null });
  }

  /**
   * Plays one file. `infoHash` and `index` come from the Files tab (or from a status for Retry).
   * Resolves to the initial status, or null when nothing started (cancelled, failed, superseded).
   */
  async function playFile({ id, infoHash, index }) {
    if (!d.enabled()) return null;
    const run = ++attempt;
    try {
      let player = false;
      for (let round = 0; round < 4; round += 1) {
        const prep = await prepare(id, infoHash, index);
        if (run !== attempt) return null;
        if (!prep?.candidate) { d.toast('This file can’t be played.', true); return null; }
        if (!prep.playerConfigured && !player) {
          if (!await ensurePlayer(run)) return null;
          player = true;
        }
        const flags = await confirmations(prep, run);
        if (!flags) return null;
        try {
          const status = await d.invoke('play_file', {
            generation: prep.generation ?? generation, id: prep.id ?? id, infoHash: prep.infoHash,
            index: prep.candidate.index, ...flags,
          });
          if (run !== attempt) return null;
          apply(status);
          return status;
        } catch (e) {
          if (RECHECK.has(e?.code)) continue; // the file changed since it was prepared: ask again
          if (PICK_PLAYER.has(e?.code) && !player) {
            if (!await ensurePlayer(run)) return null;
            player = true;
            continue;
          }
          throw e;
        }
      }
      d.toast('The file changed while starting. Try Play again.', true);
    } catch (e) {
      if (run === attempt) d.toast(errText(e), true);
    }
    return null;
  }

  /**
   * Torrent menu Play: one media file plays directly, several open the Files tab to choose (nothing
   * autoplays), none tells the user.
   */
  async function playTorrent({ id, name }) {
    if (!d.enabled()) return null;
    const run = ++attempt;
    try {
      const prep = await prepare(id, null, null);
      if (run !== attempt) return null;
      if (!prep || prep.count === 0) {
        d.toast(`No audio or video files to play in ${name ? `“${name}”` : 'this torrent'}.`);
        return null;
      }
      if (prep.count > 1 || !prep.candidate) {
        d.showFiles?.(id);
        d.toast('Choose a file to play in the Files tab.');
        return null;
      }
      return await playFile({ id, infoHash: prep.infoHash, index: prep.candidate.index });
    } catch (e) {
      if (run === attempt) d.toast(errText(e), true);
      return null;
    }
  }

  // ---- Player setting ----
  /** Native picker, then the one-time save. Resolves to the saved path, null on cancel. */
  async function choosePlayer() {
    const draft = await d.invoke('choose_player', {});
    if (!draft?.selectionId) return null;
    const saved = await d.invoke('choose_player', { selectionId: draft.selectionId });
    if (ctx.settings) ctx.settings.player_path = saved?.playerPath ?? null;
    return saved?.playerPath ?? null;
  }

  async function resetPlayer() {
    await d.invoke('choose_player', { reset: true });
    if (ctx.settings) ctx.settings.player_path = null;
  }

  return {
    configure(next) { Object.assign(d, next); },
    start, apply, setGeneration, playFile, playTorrent, stop, stopCurrent, retryCurrent,
    choosePlayer, resetPlayer,
    isMedia: (name) => d.enabled() && isMediaName(name, d.extensions()),
    get streams() { return streams; },
    get current() { return current(); },
  };
}

/** The app-wide controller. main.js wires its confirmation sheet and Files tab. */
export const playback = createPlayback();
