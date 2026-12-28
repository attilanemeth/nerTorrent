import assert from 'node:assert/strict';
import { test } from 'node:test';

import { installSheetDom, useHttpSheetTransport } from './fixtures/sheet-dom.js';
import { applyChanges } from '../diff.js';

globalThis.document = { getElementById() {}, addEventListener() {} };
globalThis.window = { addEventListener() {} };
const calls = [];
const pieces = { piece_count: 4, packed: '5A==' };
const initialHistory = { sampled_through: 1, one_second: [{ download: 1024, upload: 0 }], ten_seconds: [] };
let rateHistory = initialHistory;
let children = { infoHash: 'aa', totalFiles: 0, path: [], entries: [], nextCursor: null };
let statusFiles = [];
let peerDetail;
globalThis.__TAURI__ = { core: { invoke: async (cmd, args) => {
  calls.push([cmd, args]);
  if (cmd === 'get_file_children') return children;
  if (cmd === 'get_file_status') return { files: statusFiles };
  if (cmd === 'open_file') return null;
  if (args.parts.files) return { parts: { files: [] } };
  if (args.parts.pieces) return { parts: { pieces } };
  if (args.parts.rateHistory) return { parts: { rate_history: rateHistory } };
  if (args.parts.peers && peerDetail) return peerDetail;
  return { parts: {} };
} } };
const { DetailPane } = await import('../detail.js');
const { DEFAULT_SPEED_RANGE } = await import('../detail-speed.js');
const { ready } = await import('../api.js');
await ready;

const settle = () => new Promise((resolve) => setTimeout(resolve, 0));

function makePane() {
  const pane = Object.assign(Object.create(DetailPane.prototype), {
    id: '7', tab: 'general', open: true, data: {},
    piecesRequestedAt: -Infinity, speedRange: DEFAULT_SPEED_RANGE,
    render() {}, markTabs() {}, schedule() {},
  });
  pane.resetSpeed();
  calls.length = 0;
  rateHistory = initialHistory;
  return pane;
}

test('General reflects completion moves, errors and the new save path from row patches', () => {
  const saved = [document, globalThis.ResizeObserver, globalThis.MutationObserver, globalThis.matchMedia];
  installSheetDom(['tabs', 'panel']);
  globalThis.ResizeObserver = globalThis.MutationObserver = class { observe() {} disconnect() {} };
  globalThis.matchMedia = () => new EventTarget();
  const panel = document.getElementById('panel');
  const pane = new DetailPane({ tabs: document.getElementById('tabs'), panel });
  try {
    const row = { id: '7', state: 'moving', save_path: '/partial', complete_path: '/done' };
    let snapshot = { version: '1', torrents: { 7: { row } } };
    const patch = (version, row) => {
      snapshot = applyChanges(snapshot, { base_version: snapshot.version, version,
        torrents: { 7: { changed: { row } } } });
      pane.setRow(snapshot.torrents[7].row);
    };
    const value = (label) => panel.find((el) => el.tag === 'dt' && el.textContent === label)
      ?.parent.find((el) => el.tag === 'dd').textContent;
    pane.id = '7';
    pane.data.detail = { name: 'Example', save_path: '/partial', has_metadata: false };
    pane.setRow(row);
    assert.equal(value('Status'), 'Moving');
    assert.equal(value('Save path'), '/partial');
    assert.equal(value('Completion move'), 'Moves to /done when complete');

    patch('2', { state: 'seeding', move_error: 'Volume unavailable' });
    assert.equal(value('Status'), 'Seeding');
    assert.equal(value('Move error'), 'Volume unavailable');
    patch('3', { save_path: '/done', complete_path: null, move_error: null });
    assert.equal(value('Save path'), '/done');
    assert.equal(value('Completion move'), undefined);
    assert.equal(value('Move error'), undefined);
    patch('4', { state: 'paused', verification: 'queued' });
    assert.equal(value('Status'), 'Queued for verification');
    patch('5', { verification: 'checking' });
    assert.equal(value('Status'), 'Checking');
    patch('6', { verification: 'idle' });
    assert.equal(value('Status'), 'Paused');
    patch('7', { state: 'error', error: 'Disk unavailable' });
    assert.equal(value('Status'), 'Error');
  } finally {
    pane.view?.destroy?.();
    [globalThis.document, globalThis.ResizeObserver, globalThis.MutationObserver, globalThis.matchMedia] = saved;
  }
});

test('General shows the warning above the detail fields and Files marks flagged names', async () => {
  const saved = [document, globalThis.ResizeObserver, globalThis.MutationObserver, globalThis.matchMedia];
  installSheetDom(['tabs', 'panel']);
  globalThis.ResizeObserver = globalThis.MutationObserver = class { observe() {} disconnect() {} };
  globalThis.matchMedia = () => new EventTarget();
  const panel = document.getElementById('panel');
  const pane = new DetailPane({ tabs: document.getElementById('tabs'), panel });
  try {
    pane.id = '7';
    const row = { id: '7', state: 'paused', save_path: '/downloads' };
    // The server sends content_warning with the detail parts, not inside `detail`.
    pane.data.detail = { name: 'Example', has_metadata: true };
    pane.data.api = {
      limits: { download: null, upload: null },
      seeding_goals: { source: 'session', ratio_milli: null, seed_time_secs: null, action_on_reach: 'pause' },
      content_warning: {
        risk: 'danger', media: true, flagged_files: 1, reasons: ['spoofed_name'],
        samples: [{ index: '9', path: 'media⟨U+202E⟩.exe', reason: 'spoofed_name' }],
      },
    };
    pane.setRow(row);
    const banner = panel.find((el) => el.className === 'content-warning');
    assert.equal(banner.dataset.risk, 'danger');
    assert.match(banner.textContent, /media⟨U\+202E⟩\.exe.*Name contains reversed-text characters/);
    assert.equal(panel.firstElementChild.firstElementChild.firstElementChild, banner);

    pane.tab = 'files';
    children = { infoHash: 'aa', totalFiles: 1, path: ['Example'], nextCursor: null,
      entries: [{ kind: 'file', index: '9', name: 'media\u202e.exe', size: 1, flag: 'spoofed_name' }] };
    pane.setRow(row);
    await settle();
    const glyph = panel.find((el) => el.className === 'content-glyph');
    assert.equal(glyph?.title, 'Name contains reversed-text characters');
    assert.equal(glyph.dataset['risk'] ?? glyph['data-risk'], 'danger');
    assert.equal(glyph['aria-label'], glyph.title);
    assert.match(panel.textContent, /media⟨U\+202E⟩\.exe/);
  } finally {
    pane.view?.destroy?.();
    [globalThis.document, globalThis.ResizeObserver, globalThis.MutationObserver, globalThis.matchMedia] = saved;
  }
});

test('Files opens a finished file on double-click or Enter and refuses unfinished ones', async () => {
  const saved = [document, globalThis.ResizeObserver, globalThis.MutationObserver, globalThis.matchMedia];
  installSheetDom(['tabs', 'panel', 'toasts']);
  globalThis.ResizeObserver = globalThis.MutationObserver = class { observe() {} disconnect() {} };
  globalThis.matchMedia = () => new EventTarget();
  const panel = document.getElementById('panel');
  const pane = new DetailPane({ tabs: document.getElementById('tabs'), panel });
  try {
    pane.id = '7';
    pane.tab = 'files';
    children = { infoHash: 'aa', totalFiles: 2_500, path: ['Show'], nextCursor: null, entries: [
      { kind: 'file', index: '2400', name: 'episode.mkv', size: 10 },
      { kind: 'file', index: '2401', name: 'next.mkv', size: 10 },
    ] };
    statusFiles = [
      { index: '2400', downloaded: 10, progress: 1_000_000, priority: 'normal' },
      { index: '2401', downloaded: 4, progress: 400_000, priority: 'normal' },
    ];
    pane.setRow({ id: '7', state: 'seeding', save_path: '/downloads' });
    await settle();
    calls.length = 0;
    pane.view.open('f:2400');
    pane.view.open('f:2401');
    await settle();
    assert.deepEqual(calls.filter(([cmd]) => cmd === 'open_file'),
      [['open_file', { id: '7', index: '2400', confirmed: false }]]);
    assert.match(document.getElementById('toasts').textContent, /not fully downloaded/);
  } finally {
    pane.view?.destroy?.();
    [globalThis.document, globalThis.ResizeObserver, globalThis.MutationObserver, globalThis.matchMedia] = saved;
  }
});

test('the detail pane asks only for the visible tab and leaves Files to its own requests', async () => {
  const pane = makePane();
  for (const tab of ['general', 'files', 'trackers', 'peers']) {
    pane.tab = tab;
    await pane.poll();
  }
  assert.deepEqual(calls, [
    ['get_detail', { id: '7', general: true, parts: {} }],
    ['get_detail', { id: '7', general: true, parts: { trackers: true } }],
    ['get_detail', { id: '7', general: true, parts: { peers: true } }],
  ]);
  assert.equal(pane.data.files, undefined);
});

const emptyPeerStats = { peers: 0, connecting: 0, candidates: 0, known_peers: 0, peers_encrypted: 0, peers_utp: 0 };
const peerCases = [
  ['empty', emptyPeerStats, '0 connected · 0 connecting · 0 known · 0 encrypted · 0 uTP'],
  ['queued', { ...emptyPeerStats, candidates: 1, known_peers: 1 }, '0 connected · 0 connecting · 1 known · 0 encrypted · 0 uTP'],
  ['deferred', { ...emptyPeerStats, known_peers: 1 }, '0 connected · 0 connecting · 1 known · 0 encrypted · 0 uTP'],
  ['connecting', { ...emptyPeerStats, connecting: 1, known_peers: 1 }, '0 connected · 1 connecting · 1 known · 0 encrypted · 0 uTP'],
  ['connected', { ...emptyPeerStats, peers: 1, known_peers: 1, peers_encrypted: 1, peers_utp: 1 }, '1 connected · 0 connecting · 1 known · 1 encrypted · 1 uTP'],
  ['older backend', { peers: 0, connecting: 0, candidates: 7, peers_encrypted: 0, peers_utp: 0 }, '0 connected · 0 connecting · — known · 0 encrypted · 0 uTP'],
  ['null count', { ...emptyPeerStats, candidates: 7, known_peers: null }, '0 connected · 0 connecting · — known · 0 encrypted · 0 uTP'],
  ['missing stats', undefined, '— connected · — connecting · — known · — encrypted · — uTP'],
  ['null stats', null, '— connected · — connecting · — known · — encrypted · — uTP'],
];

for (const adapter of ['Tauri', 'HTTP']) {
  test(`Peers shows independent counters through ${adapter}`, async (t) => {
    const saved = [document, globalThis.Node];
    installSheetDom(['tabs', 'panel']);
    t.after(() => {
      [globalThis.document, globalThis.Node] = saved;
      peerDetail = undefined;
    });
    if (adapter === 'HTTP') {
      await useHttpSheetTransport(t, (url, init) => {
        assert.equal(url, '/api/v1/cmd/get_detail');
        assert.deepEqual(JSON.parse(init.body), { id: '7', general: true, parts: { peers: true } });
        return Response.json(peerDetail);
      });
    }
    const panel = document.getElementById('panel');
    const pane = new DetailPane({ tabs: document.getElementById('tabs'), panel });
    pane.select('peers');
    pane.id = '7';
    for (const [label, stats, expected] of peerCases) {
      const peers = stats?.peers ? [{
        addr: '127.0.0.1:6881', progress: 0, source: 'tracker', flags: {}, encrypted: true, transport: 'utp',
      }] : [];
      peerDetail = { detail: { stats }, parts: { peers } };
      await pane.poll();
      const summary = panel.querySelector('.note');
      assert.equal(summary.textContent, expected, label);
      assert.match(summary.title, /addresses waiting for retry/);
      const empty = panel.querySelector('.quiet');
      assert.equal(empty.textContent, 'No peers connected');
      assert.equal(empty.hidden, peers.length > 0, label);
    }
  });
}

test('pieces are polled at most every two seconds and only in visible General after metadata', async () => {
  const pane = makePane();
  pane.row = { id: '7', pieces_total: 0 };
  await pane.poll(0);
  pane.setRow({ id: '7', pieces_total: 4 });
  await pane.poll(1000);
  await pane.poll(2999);
  assert.equal(pane.data.pieces, pieces);
  pane.tab = 'files';
  await pane.poll(3000);
  pane.tab = 'general';
  pane.setOpen(false);
  await pane.poll(3100);
  pane.setOpen(true);
  document.hidden = true;
  try { await pane.poll(3200); } finally { document.hidden = false; }
  await pane.poll(3300);
  assert.deepEqual(calls.map(([, { parts }]) => parts), [{}, { pieces: true }, {}, { pieces: true }]);
});

test('Speed reads history on open, on range change and every ten seconds with live samples in between', async (t) => {
  const pane = makePane();
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  pane.row = { id: '7', download_rate: 3 * 1024, upload_rate: 0 };

  pane.select('speed');
  await Promise.resolve();
  assert.equal(pane.speed.chart(300).download.average, 1024);
  now = 1000;
  await pane.poll();
  assert.equal(pane.speed.chart(300).download.average, 2 * 1024);
  assert.equal(calls.length, 1);

  pane.selectSpeedRange(60);
  await Promise.resolve();
  assert.equal(pane.speedRange, 60);
  pane.selectSpeedRange(60);
  pane.selectSpeedRange(12);
  now = 10_999;
  await pane.poll();
  assert.equal(calls.length, 2);
  now = 11_000;
  await pane.poll();

  pane.select('general');
  await Promise.resolve();
  pane.select('speed');
  await Promise.resolve();
  assert.deepEqual(calls.map(([, { general, parts }]) => [general, parts]), [
    [false, { rateHistory: true }],
    [false, { rateHistory: true }],
    [false, { rateHistory: true }],
    [true, {}],
    [false, { rateHistory: true }],
  ]);
});

test('Speed leaves an outage gap and waits for a fresh snapshot before sampling again', async (t) => {
  const pane = makePane();
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  pane.tab = 'speed';
  pane.row = { id: '7', download_rate: 1024, upload_rate: 0 };
  await pane.poll();
  now = 1000;
  await pane.poll();
  pane.pauseSpeed();
  now = 12_000;
  await pane.poll();
  let chart = pane.speed.chart(60, null);
  assert.equal(calls.length, 1);
  assert.deepEqual(chart.download, { current: null, average: 1024, peak: 1024 });
  assert.equal(chart.downPath, 'M783.3,0.0L800.0,0.0L816.7,0.0');

  const sample = (download) => ({ download, upload: 0 });
  rateHistory = {
    sampled_through: 14,
    one_second: [sample(1024), sample(1024), ...Array(11).fill(sample(4096)), sample(2048)],
    ten_seconds: [sample(4096)],
  };
  pane.setRow({ id: '7', download_rate: 2048, upload_rate: 0 });
  pane.resumeSpeed();
  now = 13_000;
  await pane.poll();
  chart = pane.speed.chart(60);
  assert.equal(calls.length, 2);
  assert.equal(chart.downPath, 'M766.7,50.0L783.3,50.0L800.0,50.0M983.3,0.0L1000.0,0.0');
  assert.equal(chart.download.average, 4096 / 3);
  assert.equal(chart.download.peak, 2048);
  assert.equal(pane.speed.chart(1800).download.average, 2048);
});

test('a speed history request started before the outage cannot update the chart after reconnect', async (t) => {
  const pane = makePane();
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  pane.tab = 'speed';
  await pane.poll();

  let finish;
  t.mock.method(globalThis.__TAURI__.core, 'invoke', () => new Promise((resolve) => { finish = resolve; }));
  now = 10_000;
  const pending = pane.poll();
  pane.pauseSpeed();
  now = 12_000;
  pane.resumeSpeed();
  finish({ parts: { rate_history: { sampled_through: 9, one_second: [{ download: 4096, upload: 0 }] } } });
  await pending;
  assert.equal(pane.speed.chart(60).download.average, 1024);
});

test('flagged file risk follows the engine rules', async () => {
  const { flagRisk } = await import('../suspicious-files.js');
  assert.equal(flagRisk('program_in_media', 'a/setup.exe'), 'danger');
  assert.equal(flagRisk('script_in_media', 'a/run.js'), 'caution');
  assert.equal(flagRisk('shortcut', 'a/Visit site.url'), 'caution');
  assert.equal(flagRisk('shortcut', 'a/movie.lnk'), 'danger');
  assert.equal(flagRisk('not_media_despite_name', 'a/movie.rar'), 'caution');
  assert.equal(flagRisk('not_media_despite_name', 'a/movie.exe'), 'danger');
});
