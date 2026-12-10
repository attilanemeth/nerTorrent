import assert from 'node:assert/strict';
import { test } from 'node:test';

import { installSheetDom } from './fixtures/sheet-dom.js';
import { applyChanges } from '../diff.js';

globalThis.document = { getElementById() {}, addEventListener() {} };
globalThis.window = { addEventListener() {} };
const calls = [];
const file = { index: '0', path: 'test' };
const pieces = { piece_count: 4, packed: '5A==' };
const initialHistory = { sampled_through: 1, one_second: [{ download: 1024, upload: 0 }], ten_seconds: [] };
let rateHistory = initialHistory;
globalThis.__TAURI__ = { core: { invoke: async (cmd, args) => {
  calls.push([cmd, args]);
  if (args.parts.files) return { parts: { files: [file] }, files_total: 100_000 };
  if (args.parts.pieces) return { parts: { pieces } };
  if (args.parts.rateHistory) return { parts: { rate_history: rateHistory } };
  return { parts: {} };
} } };
const { DetailPane } = await import('../detail.js');
const { DEFAULT_SPEED_RANGE } = await import('../detail-speed.js');
const { ready } = await import('../api.js');
await ready;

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
  } finally {
    pane.view?.destroy();
    [globalThis.document, globalThis.ResizeObserver, globalThis.MutationObserver, globalThis.matchMedia] = saved;
  }
});

test('the detail pane asks only for the visible tab and retains the file total', async () => {
  const pane = makePane();
  for (const tab of ['general', 'files', 'trackers', 'peers']) {
    pane.tab = tab;
    await pane.poll();
  }
  assert.deepEqual(calls, [
    ['get_detail', { id: '7', general: true, parts: {} }],
    ['get_detail', { id: '7', general: false, parts: { files: true } }],
    ['get_detail', { id: '7', general: true, parts: { trackers: true } }],
    ['get_detail', { id: '7', general: true, parts: { peers: true } }],
  ]);
  assert.deepEqual(pane.data.files, [file]);
  assert.equal(pane.data.filesTotal, 100_000);
});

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
  assert.deepEqual(calls.map(([, { parts }]) => parts), [{}, { pieces: true }, {}, { files: true }, { pieces: true }]);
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
