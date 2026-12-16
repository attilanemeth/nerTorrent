import assert from 'node:assert/strict';
import { test } from 'node:test';
import { addLinkBatch, magnetInfoHash } from '../add-links.js';
import { MAX_TORRENT_BYTES, parseLinkBatch } from '../util.js';

const flush = () => new Promise(setImmediate);
const url = (i) => `https://example.test/${i}`;
const magnet = (i) => `magnet:?xt=urn:btih:${String(i).padStart(40, '0')}`;
const torrent = (name, size = 1) => ({ kind: 'torrent', file: { name, size } });
const duplicate = (id) => Object.assign(new Error('Torrent already added'), { code: 'duplicate', existing_id: id });
const codes = (batch) => batch.state.rows.map((row) => row.status);

function setup(inputs, override = {}) {
  const events = [];
  let id = 0;
  const batch = addLinkBatch(parseLinkBatch(inputs.join('\n')).rows, {
    fetchUrl: async (url) => { events.push(['fetch', url]); return torrent(url); },
    preview: async (file) => { events.push(['preview', file]); return { name: file.name, info_hash: file.name }; },
    addFile: async (file, options, selection, hash) => {
      events.push(['file', file, options, selection?.submission(), hash]);
      return { id: String(++id) };
    },
    addMagnet: async (uri, options, autoConfirm) => {
      events.push(['magnet', uri, options, autoConfirm]);
      return { id: String(++id) };
    },
    refresh: async () => { events.push(['refresh']); },
    settings: {},
    ...override,
  });
  return { batch, events };
}

test('20 distinct links add with shared options, one duplicate and one editable error', async () => {
  const valid = Array.from({ length: 20 }, (_, i) => i % 2 ? url(i) : magnet(i));
  const { batch, events } = setup([...valid, ` ${valid[1]} `, 'malformed']);
  batch.review();
  await flush();
  assert.equal(batch.state.addCount, 20);
  const options = { savePath: '/downloads/Linux', labels: ['Linux', 'Archive'], paused: true };
  const shared = { ...options, labels: [...options.labels], autoConfirm: true };
  const done = batch.submit(shared);
  shared.labels.push('Different');
  shared.savePath = '/elsewhere';
  shared.paused = false;
  await done;
  assert.deepEqual(codes(batch), [...Array(20).fill('added'), 'batch-duplicate', 'invalid']);
  const adds = events.filter(([kind]) => ['magnet', 'file'].includes(kind));
  assert.deepEqual(adds.map(([, item]) => typeof item === 'string' ? item : item.name), valid);
  assert.ok(adds.every(([, , actual]) => JSON.stringify(actual) === JSON.stringify(options)));
  assert.equal(events.filter(([kind]) => kind === 'fetch').length, 10);
  assert.equal(batch.edit(22, magnet(99)), undefined);
  assert.equal(batch.state.rows[21].line, 22);
  assert.equal(batch.state.rows[21].status, 'ready');
});

test('removing or editing a representative promotes identical inputs and verified hash duplicates', async () => {
  const { batch, events } = setup([url(1), url(1), url(2)], {
    preview: async () => ({ info_hash: 'same' }),
  });
  assert.deepEqual(codes(batch), ['queued', 'batch-duplicate', 'queued']);
  batch.review();
  await flush();
  assert.deepEqual(codes(batch), ['ready', 'batch-duplicate', 'batch-duplicate']);
  batch.remove(1);
  assert.deepEqual(codes(batch), ['queued', 'batch-duplicate']);
  batch.edit(2, magnet(1));
  assert.deepEqual(codes(batch), ['ready', 'queued']);
  batch.review();
  await flush();
  assert.deepEqual(codes(batch), ['ready', 'ready']);
  assert.deepEqual(events.filter(([kind]) => kind === 'fetch').map(([, u]) => u), [url(1), url(2), url(2)]);
});

test('out-of-order fetch and preview completions preserve row order and serialize preview and add', async () => {
  const first = Promise.withResolvers();
  const second = Promise.withResolvers();
  const firstPreview = Promise.withResolvers();
  const firstAdd = Promise.withResolvers();
  const previews = [], adds = [];
  const { batch } = setup([url(1), url(2)], {
    fetchUrl: (u) => (u === url(1) ? first : second).promise,
    preview: (file) => {
      previews.push(file.name);
      return file.name === '2' ? firstPreview.promise : { info_hash: 'first' };
    },
    addFile: async ({ name }) => {
      adds.push(name);
      return name === '1' ? firstAdd.promise : { id: '2' };
    },
  });
  batch.review();
  second.resolve(torrent('2'));
  await flush();
  first.resolve(torrent('1'));
  await flush();
  assert.deepEqual(previews, ['2']);
  assert.deepEqual(codes(batch), ['fetched', 'previewing']);
  firstPreview.resolve({ info_hash: 'second' });
  await flush();
  assert.deepEqual(previews, ['2', '1']);
  const done = batch.submit({ paused: false, autoConfirm: true });
  await flush();
  assert.deepEqual(adds, ['1']);
  firstAdd.resolve({ id: '1' });
  await done;
  assert.deepEqual(adds, ['1', '2']);
});

test('32 MiB reservations wait at 64 MiB and resume after normal adds release capacity', async () => {
  const downloads = Array.from({ length: 3 }, () => Promise.withResolvers());
  const fetched = [], options = [];
  const { batch } = setup([url(0), url(1), url(2)], {
    fetchUrl: (u) => {
      const i = Number(new URL(u).pathname.slice(1));
      fetched.push(i);
      return downloads[i].promise;
    },
    addFile: async (file, opts) => { options.push(opts); return { id: file.name }; },
  });
  batch.review();
  await flush();
  assert.deepEqual(fetched, [0, 1]);
  downloads[1].resolve(torrent('2', MAX_TORRENT_BYTES));
  await flush();
  assert.deepEqual(fetched, [0, 1]);
  downloads[0].resolve(torrent('1', MAX_TORRENT_BYTES));
  await flush();
  assert.equal(batch.state.waiting, true);
  assert.equal(batch.state.addCount, 2);
  await batch.submit({ paused: true, labels: ['Linux'] });
  await flush();
  assert.deepEqual(fetched, [0, 1, 2]);
  downloads[2].resolve(torrent('3'));
  await flush();
  await batch.submit({ paused: false });
  assert.deepEqual(codes(batch), ['added', 'added', 'added']);
  assert.deepEqual(options, Array.from({ length: 3 }, () => ({ paused: true, labels: ['Linux'] })));
});

test('retry isolates failures, reuses reviewed bytes and reconciles lost add replies', async () => {
  const file = torrent('retry').file;
  let downloads = 0;
  let fileAdds = 0;
  const trace = [];
  const { batch } = setup([magnet(1), magnet(2), url(1), url(2), 'bad'], {
    fetchUrl: async (u) => {
      trace.push(['fetch', u]);
      if (u === url(1)) return { kind: 'torrent', file };
      if (++downloads === 1) throw new Error('Try fetching again.');
      return torrent('fresh');
    },
    addFile: async (item) => {
      trace.push(['add', item]);
      if (item === file && ++fileAdds === 1) throw new Error('Reply lost.');
      if (item === file) throw duplicate('101');
      return { id: '202' };
    },
    addMagnet: async (uri) => {
      trace.push(['magnet', uri]);
      if (uri === magnet(2)) throw duplicate('9007199254740993');
      return { id: '101' };
    },
    refresh: async () => { trace.push(['refresh']); },
  });
  batch.review();
  await flush();
  await batch.submit({ paused: false, autoConfirm: true });
  assert.deepEqual(codes(batch), ['added', 'library', 'failed', 'failed', 'invalid']);
  assert.equal(batch.state.rows[1].id, '9007199254740993');
  const before = trace.length;
  await batch.retry();
  await flush();
  assert.deepEqual(trace.slice(before), [['refresh'], ['add', file], ['fetch', url(2)]]);
  assert.deepEqual(codes(batch), ['added', 'library', 'batch-duplicate', 'ready', 'invalid']);
  assert.equal(batch.state.rows[2].duplicateOf, 1);
  await batch.submit();
  assert.deepEqual(codes(batch), ['added', 'library', 'batch-duplicate', 'added', 'invalid']);
});

test('stale preview drops the opt-in and needs fresh review before a retry can add', async () => {
  const warning = { risk: 'danger', flagged_indices: [], flagged_files: 200, danger_files: 200, samples: [], reasons: [] };
  const submitted = [];
  let version = 0;
  const { batch } = setup([url(1)], {
    preview: async () => ({ info_hash: `hash${++version}`, content_warning: warning }),
    addFile: async (_file, _options, selection, hash) => {
      submitted.push({ selection: selection?.submission(), hash });
      if (submitted.length === 1) throw new Error('The torrent metadata changed. Reopen it to review the file list.');
      return { id: '1' };
    },
  });
  batch.review();
  await flush();
  batch.selectDanger(1);
  await batch.submit({ paused: false });
  assert.deepEqual(codes(batch), ['failed']);
  batch.retry();
  await flush();
  assert.equal(submitted.length, 1);
  assert.equal(batch.state.rows[0].skipDanger, true);
  await batch.submit();
  assert.deepEqual(submitted, [
    { selection: undefined, hash: 'hash1' },
    { selection: { files: [], selectionRules: {
      infoHash: 'hash2', defaultWanted: true, edits: [], dangerSelection: { afterEdits: 0, wanted: false },
    } }, hash: 'hash2' },
  ]);
});

test('stop aborts reads, discards late IPC replies and waits for an in-flight add', async () => {
  const pending = Promise.withResolvers();
  const signals = [];
  const read = setup([url(1), url(2), url(3)], {
    fetchUrl: (_, signal) => { signals.push(signal); return pending.promise; },
  });
  read.batch.review();
  await flush();
  await read.batch.stop();
  assert.equal(signals.length, 2);
  assert.ok(signals.every((signal) => signal.aborted));
  pending.resolve(torrent('late'));
  await flush();
  assert.deepEqual(read.events, []);

  const result = Promise.withResolvers();
  const adds = [];
  const { batch } = setup([magnet(1), magnet(2)], {
    addMagnet: (uri) => { adds.push(uri); return result.promise; },
  });
  const done = batch.submit({ paused: false, autoConfirm: true });
  await flush();
  let stopped = false;
  const stopping = batch.stop().then(() => { stopped = true; });
  await flush();
  assert.equal(stopped, false);
  result.resolve({ id: '56' });
  await Promise.all([done, stopping]);
  assert.deepEqual(adds, [magnet(1)]);
  assert.deepEqual(codes(batch), ['added', 'ready']);
});

test('a late earlier preview wins duplicate grouping over a faster later row', async () => {
  const first = Promise.withResolvers();
  const { batch, events } = setup([url(1), url(2), url(2)], {
    fetchUrl: (u) => u === url(1) ? first.promise : Promise.resolve(torrent('second')),
    preview: async () => ({ info_hash: 'same' }),
  });
  batch.review();
  await flush();
  assert.deepEqual(codes(batch), ['fetching', 'ready', 'batch-duplicate']);
  first.resolve(torrent('first'));
  await flush();
  assert.deepEqual(codes(batch), ['ready', 'batch-duplicate', 'batch-duplicate']);
  await batch.submit({ paused: false });
  assert.deepEqual(events.filter(([kind]) => kind === 'file').map(([, file]) => file.name), ['first']);
});

test('retrying a failed fetch can wait while reviewed rows use the full byte budget', async () => {
  let failed = false;
  const { batch, events } = setup([url(1), url(2), url(3)], {
    fetchUrl: async (u) => {
      if (u === url(1) && !failed) {
        failed = true;
        throw new Error('Try fetching again.');
      }
      return torrent(u, MAX_TORRENT_BYTES);
    },
  });
  batch.review();
  await flush();
  assert.deepEqual(codes(batch), ['failed', 'ready', 'ready']);
  batch.retry();
  assert.equal(batch.state.waiting, true);
  assert.equal(batch.state.addCount, 2);
  await batch.submit({ paused: false });
  await flush();
  assert.deepEqual(codes(batch), ['ready', 'added', 'added']);
  await batch.submit();
  assert.deepEqual(events.filter(([kind]) => kind === 'file').map(([, file]) => file.name), [url(2), url(3), url(1)]);
});

test('stop aborts a pending preview without applying a late warning or leaving a ready row', async () => {
  const pending = Promise.withResolvers();
  let signal;
  const { batch, events } = setup([url(1)], {
    preview: (_file, _page, abort) => { signal = abort; return pending.promise; },
  });
  batch.review();
  await flush();
  assert.deepEqual(codes(batch), ['previewing']);
  await batch.stop();
  assert.equal(signal.aborted, true);
  pending.resolve({ name: 'late', info_hash: 'late' });
  await flush();
  assert.equal(batch.state.addCount, 0);
  assert.notEqual(batch.state.rows[0].name, 'late');
  assert.deepEqual(events, [['fetch', url(1)]]);
});

test('invalid metainfo from legacy native fetch and preview replies requires editing', async () => {
  const { batch } = setup([url(1), url(2), url(3)], {
    fetchUrl: async (u) => {
      if (u === url(1)) throw 'response contains invalid torrent metainfo';
      if (u === url(2)) throw 'metainfo response exceeds 32 MiB';
      return torrent(u);
    },
    preview: async () => { throw 'not a valid torrent: malformed bencode'; },
  });
  batch.review();
  await flush();
  assert.deepEqual(codes(batch), ['invalid', 'invalid', 'invalid']);
  assert.equal(batch.state.failedCount, 0);
  batch.edit(1, magnet(1));
  assert.deepEqual(codes(batch), ['ready', 'invalid', 'invalid']);
});

test('two magnets of one torrent are a duplicate before Add, whatever their names or hash encoding', async () => {
  const hex = 'c12fe1c06bba254a9dc9f519b335aa7c1367a88a';
  const base32 = 'YEX6DQDLXISUVHOJ6UM3GNNKPQJWPKEK';
  assert.equal(magnetInfoHash(`magnet:?xt=urn:btih:${base32}&dn=b`), hex);
  assert.equal(magnetInfoHash(`magnet:?xt=urn:btih:${hex.toUpperCase()}`), hex);
  assert.equal(magnetInfoHash('magnet:?xt=urn:btmh:1220' + '0'.repeat(64)), undefined);
  const { batch, events } = setup([
    `magnet:?xt=urn:btih:${hex}&dn=one`,
    magnet(2),
    `magnet:?xt=urn:btih:${base32}&dn=one-again`,
  ]);
  batch.review();
  await flush();
  assert.deepEqual(codes(batch), ['ready', 'ready', 'batch-duplicate']);
  assert.equal(batch.state.rows[2].duplicateOf, 1);
  assert.equal(batch.state.addCount, 2);
  await batch.submit({ savePath: '/d', labels: [], paused: false });
  assert.equal(events.filter(([kind]) => kind === 'magnet').length, 2);
});
