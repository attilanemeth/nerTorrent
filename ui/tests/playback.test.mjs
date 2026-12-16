import assert from 'node:assert/strict';
import { test } from 'node:test';

import { installSheetDom } from './fixtures/sheet-dom.js';

const root = installSheetDom(['toasts', 'menu-root', 'playback-strip']);
globalThis.window = { addEventListener() {}, innerWidth: 1000, innerHeight: 800 };

const calls = [];
let reply = () => null;
globalThis.__TAURI__ = { core: { invoke: async (cmd, args) => { calls.push([cmd, args]); return reply(cmd, args); } } };

const api = await import('../api.js');
await api.ready;
const { createPlayback, isMediaName, statusText } = await import('../playback.js');
const { createHttpTransport } = await import('../transport-http.js');
const { FilesView } = await import('../detail-files.js');
const { confirmSheet } = await import('../sheets.js');

const settle = () => new Promise((resolve) => setTimeout(resolve, 0));
const toasts = () => document.getElementById('toasts').textContent;
const clearToasts = () => document.getElementById('toasts').replaceChildren();
const button = (label) => root.find((el) => el.tag === 'button' && el.textContent === label);

const CANDIDATE = { index: '3', length: '100', extension: 'mkv', visibleFilePath: 'Show/e1.mkv', contentReason: null, skipped: false };
const prep = (over = {}, candidate = {}) => ({
  generation: 5, id: '7', infoHash: 'aa', count: 1, resumeRequired: false, playerConfigured: true,
  candidate: { ...CANDIDATE, ...candidate }, ...over,
});
const status = (over = {}) => ({
  generation: 5, id: '7', infoHash: 'aa', index: '3', streamId: '1', revision: 1, active: true, status: 'starting_player', ...over,
});

/** A controller over a fake backend: `answers` are the confirmation results, in order. */
function harness({ answers = [], enabled = true, handlers = {} } = {}) {
  const log = [];
  const asked = [];
  const listeners = [];
  const element = document.createElement('div');
  const backend = {
    prepare: () => prep(),
    play: () => status(),
    ...handlers,
  };
  const p = createPlayback({
    enabled: () => enabled,
    extensions: () => ['mkv', 'mp3'],
    toast: (message, error) => log.push(['toast', message, !!error]),
    invoke: async (cmd, args) => {
      log.push([cmd, args]);
      switch (cmd) {
        case 'prepare_playback': return backend.prepare(args);
        case 'play_file': return backend.play(args);
        case 'get_playbacks': return backend.list?.() ?? { revision: 0, playbacks: [] };
        case 'choose_player': return backend.choose?.(args) ?? null;
        default: return null;
      }
    },
    listen: async (name, fn) => { listeners.push([name, fn]); return () => {}; },
    confirm: async (options) => { asked.push(options); return answers.length ? answers.shift() : true; },
    showFiles: (id) => log.push(['showFiles', id]),
  });
  p.setGeneration(5);
  const sent = (cmd) => log.filter(([name]) => name === cmd);
  const emit = (payload) => listeners.filter(([name]) => name === 'playback-status').forEach(([, fn]) => fn({ payload }));
  return { p, log, asked, sent, emit, element, backend };
}

test('Play exists only with the desktop capability; the browser transport never has it', async () => {
  assert.equal(api.ctx.caps.playback, true);
  assert.equal(api.TAURI_CAPS.playback, true);
  const info = { caps: { playback: true }, auth_required: false };
  const web = await createHttpTransport({
    fetch: async (url) => (url === '/api/v1/info' ? Response.json(info) : Response.json(null)),
    EventSource: class {}, location: { pathname: '/', replace() {} }, setTimeout, clearTimeout,
  });
  assert.equal(web.caps.playback, false);
  const off = harness({ enabled: false });
  assert.equal(off.p.isMedia('movie.mkv'), false);
  assert.equal(await off.p.playFile({ id: '7', infoHash: 'aa', index: '3' }), null);
  assert.equal(await off.p.playTorrent({ id: '7', name: 'Show' }), null);
  await off.p.start(off.element);
  assert.deepEqual(off.log, []);
  assert.equal(off.element.hidden, undefined);
});

test('media names follow the backend extension list on the real last extension', () => {
  const ext = ['mkv', 'mp3'];
  assert.equal(isMediaName('a.MKV', ext), true);
  assert.equal(isMediaName('a.mkv.exe', ext), false);
  assert.equal(isMediaName('mkv', ext), false);
  assert.equal(isMediaName('.mkv', ext), false);
  assert.equal(isMediaName('a.', ext), false);
  assert.equal(isMediaName('a.mkv', undefined), false);
});

test('a plain Play sends the prepared identity and no confirmation flags', async () => {
  const t = harness();
  const result = await t.p.playFile({ id: '7', infoHash: 'aa', index: '3' });
  assert.deepEqual(t.sent('prepare_playback'), [['prepare_playback', { generation: 5, id: '7', infoHash: 'aa', index: '3' }]]);
  assert.deepEqual(t.sent('play_file'), [['play_file', {
    generation: 5, id: '7', infoHash: 'aa', index: '3', confirmed: false, unskip: false, resumeConfirmed: false,
  }]]);
  assert.equal(t.asked.length, 0);
  assert.equal(result.streamId, '1');
  assert.equal(t.p.current.status, 'starting_player');
});

test('a skipped file asks "Download and play?", unskips on yes and does nothing on cancel', async () => {
  const yes = harness({ handlers: { prepare: () => prep({}, { skipped: true }) } });
  await yes.p.playFile({ id: '7', infoHash: 'aa', index: '3' });
  assert.equal(yes.asked[0].title, 'Download and Play?');
  assert.deepEqual(yes.sent('play_file')[0][1], {
    generation: 5, id: '7', infoHash: 'aa', index: '3', confirmed: false, unskip: true, resumeConfirmed: false,
  });
  const no = harness({ answers: [false], handlers: { prepare: () => prep({}, { skipped: true }) } });
  assert.equal(await no.p.playFile({ id: '7', infoHash: 'aa', index: '3' }), null);
  assert.equal(no.sent('play_file').length, 0);
  assert.equal(no.p.current, null);
});

test('a suspicious file shows the finding and visible path; cancel does not play', async () => {
  const flagged = () => prep({}, { contentReason: 'double_extension', visibleFilePath: 'Show/e1.mkv.exe' });
  const yes = harness({ handlers: { prepare: flagged } });
  await yes.p.playFile({ id: '7', infoHash: 'aa', index: '3' });
  assert.equal(yes.asked[0].title, 'Play Suspicious File');
  assert.match(yes.asked[0].message, /flagged as suspicious \(Real extension hidden/);
  assert.equal(yes.asked[0].detail, 'Show/e1.mkv.exe');
  assert.equal(yes.sent('play_file')[0][1].confirmed, true);
  const no = harness({ answers: [false], handlers: { prepare: flagged } });
  assert.equal(await no.p.playFile({ id: '7', infoHash: 'aa', index: '3' }), null);
  assert.equal(no.sent('play_file').length, 0);
});

test('a paused torrent asks "Resume and play?" and sends the single-use consent', async () => {
  const paused = () => prep({ resumeRequired: true });
  const yes = harness({ handlers: { prepare: paused } });
  await yes.p.playFile({ id: '7', infoHash: 'aa', index: '3' });
  assert.equal(yes.asked[0].title, 'Resume and Play?');
  assert.equal(yes.sent('play_file')[0][1].resumeConfirmed, true);
  const no = harness({ answers: [false], handlers: { prepare: paused } });
  assert.equal(await no.p.playFile({ id: '7', infoHash: 'aa', index: '3' }), null);
  assert.equal(no.sent('play_file').length, 0);
});

test('skipped, suspicious and paused ask in turn and each cancel stops the flow', async () => {
  const all = () => prep({ resumeRequired: true }, { skipped: true, contentReason: 'shortcut' });
  const t = harness({ handlers: { prepare: all } });
  await t.p.playFile({ id: '7', infoHash: 'aa', index: '3' });
  assert.deepEqual(t.asked.map((a) => a.title), ['Download and Play?', 'Play Suspicious File', 'Resume and Play?']);
  assert.deepEqual(t.sent('play_file')[0][1], {
    generation: 5, id: '7', infoHash: 'aa', index: '3', confirmed: true, unskip: true, resumeConfirmed: true,
  });
  const second = harness({ answers: [true, false], handlers: { prepare: all } });
  await second.p.playFile({ id: '7', infoHash: 'aa', index: '3' });
  assert.equal(second.asked.length, 2);
  assert.equal(second.sent('play_file').length, 0);
});

test('the first Play asks for a player, saves the pick once and then plays', async () => {
  const t = harness({ handlers: {
    prepare: () => prep({ playerConfigured: false }),
    choose: (args) => (args.selectionId ? { selectionId: null, playerPath: '/Apps/VLC.app' } : { selectionId: 'pick', playerPath: '/Apps/VLC.app' }),
  } });
  await t.p.playFile({ id: '7', infoHash: 'aa', index: '3' });
  assert.equal(t.asked[0].title, 'Choose a Media Player');
  assert.deepEqual(t.sent('choose_player').map(([, a]) => a), [{}, { selectionId: 'pick' }]);
  assert.equal(t.sent('play_file').length, 1);
  // Cancelling either the sheet or the native picker plays nothing.
  const sheetNo = harness({ answers: [false], handlers: { prepare: () => prep({ playerConfigured: false }) } });
  assert.equal(await sheetNo.p.playFile({ id: '7', infoHash: 'aa', index: '3' }), null);
  assert.equal(sheetNo.sent('choose_player').length, 0);
  const pickerNo = harness({ handlers: { prepare: () => prep({ playerConfigured: false }), choose: () => ({ selectionId: null, playerPath: null }) } });
  assert.equal(await pickerNo.p.playFile({ id: '7', infoHash: 'aa', index: '3' }), null);
  assert.equal(pickerNo.sent('play_file').length, 0);
});

test('a confirmation error from the backend prepares again and asks for what changed', async () => {
  let first = true;
  const t = harness({ handlers: {
    prepare: () => prep({ resumeRequired: !first }),
    play: () => {
      if (first) { first = false; throw { code: 'resume_confirmation_required', message: 'paused' }; }
      return status();
    },
  } });
  await t.p.playFile({ id: '7', infoHash: 'aa', index: '3' });
  assert.equal(t.sent('prepare_playback').length, 2);
  assert.deepEqual(t.asked.map((a) => a.title), ['Resume and Play?']);
  assert.equal(t.sent('play_file').length, 2);
});

test('a failed Play reports the backend message', async () => {
  const t = harness({ handlers: { play: () => { throw { code: 'stream_limit', message: 'Too many streams (4).' }; } } });
  assert.equal(await t.p.playFile({ id: '7', infoHash: 'aa', index: '3' }), null);
  assert.deepEqual(t.log.at(-1), ['toast', 'Too many streams (4).', true]);
});

test('a torrent Play with one media file plays it, with none it explains, with several it opens Files', async () => {
  const one = harness();
  await one.p.playTorrent({ id: '7', name: 'Show' });
  assert.deepEqual(one.sent('prepare_playback')[0][1], { generation: 5, id: '7', infoHash: null, index: null });
  assert.equal(one.sent('play_file').length, 1);

  const none = harness({ handlers: { prepare: () => prep({ count: 0, candidate: null }) } });
  await none.p.playTorrent({ id: '7', name: 'Show' });
  assert.equal(none.sent('play_file').length, 0);
  assert.match(none.log.at(-1)[1], /No audio or video files to play in “Show”/);

  const many = harness({ handlers: { prepare: () => prep({ count: 3, candidate: null }) } });
  await many.p.playTorrent({ id: '7', name: 'Show' });
  assert.deepEqual(many.sent('showFiles'), [['showFiles', '7']]);
  assert.equal(many.sent('play_file').length, 0, 'nothing autoplays');
});

test('status events map to the strip text and only newer revisions apply', async () => {
  const t = harness();
  await t.p.start(t.element);
  assert.equal(t.element.hidden, true);
  t.emit(status({ revision: 2, status: 'buffering' }));
  assert.equal(t.element.hidden, false);
  assert.equal(t.element.children[0].textContent, 'Buffering…');
  t.emit(status({ revision: 4, status: 'streaming' }));
  t.emit(status({ revision: 3, status: 'waiting_for_download_slot' })); // late
  t.emit(status({ revision: 4, status: 'buffering' })); // duplicate
  assert.equal(t.element.children[0].textContent, 'Streaming');
  assert.equal(statusText(status({ status: 'waiting_for_download_slot' })), 'Waiting for download slot…');
  assert.equal(statusText(status({ status: 'starting_player' })), 'Starting player…');
});

test('stale events are dropped: old generation, late after stop, and replayed before the snapshot', async () => {
  const t = harness({ handlers: { list: () => ({ revision: 10, playbacks: [status({ revision: 10, status: 'streaming' })] }) } });
  t.emit(status({ streamId: '9', revision: 6 })); // before subscribing: nobody listens yet
  const started = t.p.start(t.element);
  await started;
  assert.equal(t.p.current.streamId, '1');
  t.emit(status({ revision: 11, status: 'stopped', active: false }));
  assert.equal(t.p.current, null);
  assert.equal(t.element.hidden, true);
  t.emit(status({ revision: 9, status: 'streaming' })); // late event must not resurrect it
  assert.equal(t.p.current, null);
  t.p.setGeneration(6);
  t.emit(status({ streamId: '2', generation: 5, revision: 12 })); // from the replaced engine
  assert.equal(t.p.current, null);
  t.emit(status({ streamId: '2', generation: 6, revision: 13 }));
  assert.equal(t.p.current.streamId, '2');
  t.p.setGeneration(7); // an engine restart drops the streams of the old generation
  assert.equal(t.p.current, null);
});

test('events that arrive while the snapshot loads are replayed only when newer than it', async () => {
  let release;
  const t = harness({ handlers: { list: () => new Promise((resolve) => { release = resolve; }) } });
  const started = t.p.start(t.element);
  await settle();
  t.emit(status({ revision: 4, status: 'buffering' })); // older than the snapshot
  t.emit(status({ revision: 8, status: 'streaming' })); // newer
  release({ revision: 6, playbacks: [status({ revision: 6, status: 'starting_player' })] });
  await started;
  assert.equal(t.p.current.status, 'streaming');
  assert.equal(t.element.children[0].textContent, 'Streaming');
});

test('a reload restores the strip from get_playbacks', async () => {
  const t = harness({ handlers: { list: () => ({ revision: 3, playbacks: [status({ revision: 3, status: 'buffering' })] }) } });
  await t.p.start(t.element);
  assert.equal(t.element.hidden, false);
  assert.equal(t.element.children[0].textContent, 'Buffering…');
});

test('an event can arrive before the Play command returns', async () => {
  const t = harness({ handlers: { play: () => { t.emit(status({ revision: 5, status: 'streaming' })); return status({ revision: 4 }); } } });
  await t.p.start(t.element);
  await t.p.playFile({ id: '7', infoHash: 'aa', index: '3' });
  assert.equal(t.p.current.status, 'streaming');
});

test('an error shows its message with Retry and Stop; Retry plays again and Stop revokes', async () => {
  const t = harness();
  await t.p.start(t.element);
  t.emit(status({ revision: 2, status: 'error', error: { code: 'piece_timeout', message: 'Timed out waiting for the download.' } }));
  const [text, retry, stop] = t.element.children;
  assert.equal(text.textContent, 'Playback failed: Timed out waiting for the download.');
  assert.ok(!retry.hidden);
  assert.equal(stop.textContent, 'Stop');
  retry.click();
  await settle();
  assert.deepEqual(t.sent('prepare_playback').at(-1)[1], { generation: 5, id: '7', infoHash: 'aa', index: '3' });
  assert.equal(t.sent('play_file').length, 1);
  // A failed launch is inactive but stays visible so it can be retried or dismissed.
  t.emit(status({ revision: 6, status: 'error', active: false, error: { code: 'player_launch', message: 'The player did not start.' } }));
  assert.equal(t.p.current.active, false);
  stop.click();
  await settle();
  assert.deepEqual(t.sent('stop_playback'), [['stop_playback', { streamId: '1' }]]);
  assert.equal(t.element.hidden, true);
  assert.equal(t.p.current, null);
});

test('Retry is hidden while streaming and Stop is always offered', async () => {
  const t = harness();
  await t.p.start(t.element);
  t.emit(status({ revision: 2, status: 'streaming' }));
  const [, retry, stop] = t.element.children;
  assert.equal(retry.hidden, true);
  assert.ok(!stop.hidden);
});

test('a newer Play supersedes a flow still waiting for an answer', async () => {
  let release;
  const slow = harness();
  slow.p.configure({ confirm: () => new Promise((resolve) => { release = resolve; }) });
  slow.backend.prepare = () => prep({ resumeRequired: true });
  const first = slow.p.playFile({ id: '7', infoHash: 'aa', index: '3' });
  await settle();
  slow.backend.prepare = () => prep();
  await slow.p.playFile({ id: '7', infoHash: 'aa', index: '4' });
  release(true);
  assert.equal(await first, null);
  assert.equal(slow.sent('play_file').length, 1, 'only the newer Play starts a stream');
});

test('confirmSheet answers true on the confirm button and false on Cancel', async () => {
  const yes = confirmSheet({ title: 'Resume and Play?', message: 'Paused.', confirmLabel: 'Resume and play' });
  assert.ok(root.find((el) => el.tag === 'h2' && el.textContent === 'Resume and Play?'));
  button('Resume and play').click();
  assert.equal(await yes, true);
  const no = confirmSheet({ title: 'Download and Play?', message: 'Skipped.', detail: 'a.mkv', confirmLabel: 'Download and play' });
  assert.ok(root.find((el) => el.tag === 'bdi' && el.textContent === 'a.mkv'));
  button('Cancel').click();
  assert.equal(await no, false);
});

// ---- Files tab ----
const files = new Map([
  ['d1', { index: '1', name: 'done.mkv', size: 10, downloaded: 10 }],
  ['p2', { index: '2', name: 'partial.mp3', size: 10, downloaded: 4 }],
  ['t3', { index: '3', name: 'notes.txt', size: 10, downloaded: 10 }],
  ['x4', { index: '4', name: 'clip.mkv.exe', size: 10, downloaded: 10 }],
]);

async function mountFiles() {
  calls.length = 0;
  reply = (cmd, args) => {
    if (cmd === 'get_file_children') {
      return { infoHash: 'aa', totalFiles: 4, path: [], nextCursor: null,
        entries: [...files.values()].map(({ index, name, size }) => ({ kind: 'file', index, name, size })) };
    }
    if (cmd === 'get_file_status') {
      return { files: args.indices.map((index) => {
        const f = [...files.values()].find((x) => x.index === index);
        return { index, downloaded: f.downloaded, progress: (f.downloaded / f.size) * 1_000_000, priority: 'normal' };
      }) };
    }
    if (cmd === 'prepare_playback') return prep({}, { index: args.index });
    if (cmd === 'play_file') return status();
    return null;
  };
  api.ctx.info = { platform: 'macos', media_extensions: ['mkv', 'mp3'] };
  const view = new FilesView({ id: '7' });
  view.update({}, { id: '7', name: 'Show', pieces_total: 10 });
  await settle();
  return view;
}

const menuLabels = () => document.getElementById('menu-root').children[0]?.children
  .filter((el) => el.tag === 'button').map((el) => el.textContent.trim()) ?? [];
const closeMenus = async () => { document.getElementById('menu-root').replaceChildren(); };

test('the Files menu offers Play on a single media file, also while partial, and Open stays gated', async () => {
  const { playback } = await import('../playback.js');
  const view = await mountFiles();
  playback.configure({ confirm: async () => true });
  try {
    view.menu(['f:1'], 0, 0);
    assert.deepEqual(menuLabels().slice(0, 2), ['Play', 'Open']);
    await closeMenus();

    view.menu(['f:2'], 0, 0); // partial
    assert.equal(menuLabels()[0], 'Play');
    const open = document.getElementById('menu-root').children[0].children.find((el) => el.textContent.trim() === 'Open');
    assert.equal(open.disabled, true, 'Open still needs a finished file');
    await closeMenus();

    for (const key of ['f:3', 'f:4']) { // not media, or a double extension
      view.menu([key], 0, 0);
      assert.ok(!menuLabels().includes('Play'), key);
      await closeMenus();
    }
    view.menu(['f:1', 'f:2'], 0, 0);
    assert.ok(!menuLabels().includes('Play'), 'several files');
    await closeMenus();

    calls.length = 0;
    view.play('f:2');
    await settle();
    assert.deepEqual(calls.filter(([cmd]) => cmd === 'prepare_playback'),
      [['prepare_playback', { generation: 0, id: '7', infoHash: 'aa', index: '2' }]]);
    assert.equal(calls.filter(([cmd]) => cmd === 'play_file').length, 1);
  } finally {
    view.destroy();
  }
});

test('Open, Enter and double-click do not start playback and keep their old checks', async () => {
  const view = await mountFiles();
  try {
    clearToasts();
    calls.length = 0;
    view.open('f:1'); // finished: opens with the default app, as before
    view.open('f:2'); // partial: refused, no playback
    await settle();
    assert.deepEqual(calls.filter(([cmd]) => cmd === 'open_file'), [['open_file', { id: '7', index: '1', confirmed: false }]]);
    assert.ok(!calls.some(([cmd]) => ['prepare_playback', 'play_file'].includes(cmd)));
    assert.match(toasts(), /not fully downloaded/);
  } finally {
    view.destroy();
  }
});

test('without the playback capability the Files menu has no Play and plays nothing', async () => {
  const caps = api.ctx.caps;
  api.ctx.caps = { ...caps, playback: false, openFile: true };
  const view = await mountFiles();
  try {
    view.menu(['f:1'], 0, 0);
    assert.deepEqual(menuLabels().slice(0, 1), ['Open']);
    assert.ok(!menuLabels().includes('Play'));
    await closeMenus();
    calls.length = 0;
    view.play('f:1');
    await settle();
    assert.deepEqual(calls.filter(([cmd]) => ['prepare_playback', 'play_file'].includes(cmd)), []);
  } finally {
    api.ctx.caps = caps;
    view.destroy();
  }
});

test('an error caused by a Pause is calm, and a newer stream replaces a failed one', async () => {
  const t = harness();
  await t.p.start(t.element);
  t.emit(status({ revision: 2, status: 'error', error: { code: 'paused', message: 'The torrent is paused.' } }));
  const [text, retry] = t.element.children;
  assert.equal(text.textContent, 'Playback stopped. Press Play to continue.');
  assert.equal(t.element.dataset.state, 'ok');
  assert.ok(!retry.hidden);
  t.emit(status({ streamId: '2', revision: 3, status: 'error', error: { code: 'piece_timeout', message: 'Timed out.' } }));
  t.emit(status({ streamId: '3', revision: 4, status: 'buffering' }));
  assert.equal(t.p.streams.size, 1);
  t.emit(status({ streamId: '3', revision: 5, status: 'stopped', active: false }));
  assert.equal(t.p.current, null);
});

test('the status strip lives inside the main column, not as a grid row of #app', async () => {
  const { readFile } = await import('node:fs/promises');
  const html = await readFile(new URL('../index.html', import.meta.url), 'utf8');
  const main = html.indexOf('<main class="main" id="main">');
  const strip = html.indexOf('id="playback-strip"');
  assert.ok(main >= 0 && strip > main && strip < html.indexOf('</main>'));
});

test('the choose-player examples name IINA only on macOS', async () => {
  const { playerExamples } = await import('../playback.js');
  assert.equal(playerExamples(true), 'VLC, IINA or mpv');
  assert.equal(playerExamples(false), 'VLC or mpv');
});
