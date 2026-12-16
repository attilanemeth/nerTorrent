import assert from 'node:assert/strict';
import { test } from 'node:test';
import { installSheetDom, useHttpSheetTransport } from './fixtures/sheet-dom.js';

const page = (files, next_cursor = null) => ({
  name: 'Folder', total_size: 10_000, files_total: 10_000, single_file: false,
  files, info_hash: 'test-hash', next_cursor,
});
const firstFile = { index: '0', path: ['a.txt'], size: 2 };
const secondFile = { index: '121', path: ['sub', 'b.txt'], size: 7 };
const flush = () => new Promise(setImmediate);

const root = installSheetDom();
let send;
globalThis.__TAURI__ = { core: { invoke: (cmd, args) => send(cmd, args) } };

async function open(handler, settings = {}) {
  send = handler;
  const { ctx, ready } = await import('../api.js');
  const { addFilesSheet } = await import('../sheets.js');
  await ready;
  ctx.settings = { download_dir: '/downloads', start_paused: true, ...settings };
  addFilesSheet(['/tmp/example.torrent']);
  return {
    root,
    button: (label) => root.find((el) => el.tag === 'button' && el.textContent === label),
    rows: () => root.find((el) => el.role === 'rowgroup'),
    summary: () => root.find((el) => el.className === 'add-summary').textContent,
  };
}

function change(root, label, value) {
  const control = root.find((el) => el['aria-label'] === label);
  if (typeof value === 'boolean') control.checked = value;
  else control.value = value;
  control.dispatchEvent(new Event('change'));
}

test('loads only the requested page and keeps exact edits across back and forward navigation', async () => {
  const calls = [];
  const first = Promise.withResolvers();
  const { root, button, rows, summary } = await open((cmd, args) => {
    calls.push({ cmd, args });
    if (cmd === 'preview_torrent') return args.page.cursor === '121'
      ? Promise.resolve(page([secondFile]))
      : first.promise;
    return Promise.resolve(null);
  });
  assert.equal(button('Add').disabled, true);
  assert.deepEqual(calls, [{ cmd: 'preview_torrent', args: { path: '/tmp/example.torrent', page: {} } }]);
  first.resolve(page([firstFile], '121'));
  await flush();
  assert.equal(rows().children.length, 1);
  assert.match(summary(), /10,000 of 10,000 files/);
  change(root, 'Priority for a.txt', 'high');
  button('Show more').click();
  await flush();
  assert.equal(rows().children.length, 1);
  assert.match(rows().textContent, /sub\/b.txt/);
  change(root, 'sub/b.txt', false);
  assert.match(summary(), /9,999 of 10,000 files/);
  button('Previous').click();
  await flush();
  assert.equal(root.find((el) => el['aria-label'] === 'Priority for a.txt').value, 'high');
  assert.deepEqual(calls.filter(({ cmd }) => cmd === 'preview_torrent').map(({ args }) => args.page), [
    {}, { cursor: '121', infoHash: 'test-hash', filter: '' }, { cursor: null, infoHash: 'test-hash', filter: '' },
  ]);
  button('Add').click();
  await flush();
  assert.equal(calls.at(-1).cmd, 'add_torrent_file');
  assert.deepEqual(calls.at(-1).args.filePriorities, [['0', 'high'], ['121', 'skip']]);
  assert.equal(calls.at(-1).args.previewInfoHash, 'test-hash');
  assert.equal(root.children.length, 0);
});

test('Select none then choosing one later file submits a compact Skip default', async () => {
  const submissions = [];
  let attempts = 0;
  const { root, button, summary } = await open((cmd, args) => {
    if (cmd === 'preview_torrent') {
      if (args.page.cursor == null) return Promise.resolve(page([firstFile], '121'));
      if (++attempts === 1) return Promise.reject(new Error('Preview busy'));
      return Promise.resolve(page([secondFile]));
    }
    if (cmd === 'add_torrent_file') submissions.push(args);
    return Promise.resolve(null);
  });
  await flush();
  button('Select none').click();
  assert.equal(button('Add').disabled, true);
  button('Show more').click();
  await flush();
  assert.match(root.textContent, /Preview busy/);
  button('Retry').click();
  await flush();
  assert.equal(button('Add').disabled, true);
  change(root, 'sub/b.txt', true);
  change(root, 'Priority for sub/b.txt', 'low');
  assert.match(summary(), /1 of 10,000 files · 7 B/);
  button('Add').click();
  await flush();
  assert.deepEqual(submissions[0].filePriorities, []);
  assert.deepEqual(submissions[0].skipDefault, { infoHash: 'test-hash', exceptions: [['121', 'low']] });
});

test('one click clears a paged folder whose only file was selected individually', async () => {
  const firstPage = Array.from({ length: 120 }, (_, index) => ({
    index: String(index), path: [`file-${index}.txt`], size: 1,
  }));
  const extra = { index: '120', path: ['extras', 'bonus.txt'], size: 7 };
  const preview = (files, cursor) => ({ ...page(files, cursor), files_total: 121, total_size: 127 });
  const calls = [];
  const { root, button, summary } = await open((cmd, args) => {
    calls.push({ cmd, args });
    if (cmd === 'preview_torrent') return Promise.resolve(args.page.cursor == null
      ? preview(firstPage, '120') : preview([extra]));
    if (cmd === 'torrent_selection_summary') {
      const selected = Number(args.rules.edits.at(-1).wanted);
      return Promise.resolve({ selected, size: selected * extra.size,
        ...(args.folder && { folder: { selected, count: 1 } }) });
    }
    return Promise.resolve(null);
  });
  await flush();
  button('Select none').click();
  button('Show more').click();
  await flush();
  change(root, 'Folder on this page', 'extras');
  change(root, 'extras/bonus.txt', true);
  const pending = root.find((el) => el['aria-label'] === 'Select folder extras').disabled;
  await flush();
  assert.equal(button('Add').disabled, false);

  const folder = root.find((el) => el['aria-label'] === 'Select folder extras');
  const { checked, indeterminate } = folder;
  assert.equal(folder.disabled, false);
  change(root, 'Select folder extras', !checked);
  await flush();
  assert.equal(root.find((el) => el['aria-label'] === 'extras/bonus.txt').checked, false);
  assert.equal(button('Add').disabled, true);
  assert.match(summary(), /0 of 121 files/);
  assert.equal(pending, true);
  assert.deepEqual({ checked, indeterminate }, { checked: true, indeterminate: false });
  assert.deepEqual(calls.filter(({ cmd }) => cmd === 'torrent_selection_summary')[0].args, {
    path: '/tmp/example.torrent',
    rules: { infoHash: 'test-hash', defaultWanted: false, edits: [{ index: extra.index, wanted: true }] },
    folder: { index: extra.index, folderDepth: 1 },
  });
  button('Add').click();
  assert.equal(calls.some(({ cmd }) => cmd === 'add_torrent_file'), false);
  button('Cancel').click();
});

test('folder choices are submitted without loading a later descendant', async () => {
  const calls = [];
  const stale = Promise.withResolvers();
  const latest = Promise.withResolvers();
  let summaries = 0;
  const { root, button, summary } = await open((cmd, args) => {
    calls.push({ cmd, args });
    if (cmd === 'preview_torrent') return Promise.resolve(page([secondFile], '240'));
    if (cmd === 'torrent_selection_summary') {
      if (++summaries === 1) return stale.promise;
      if (summaries === 2) return latest.promise;
      return Promise.resolve({ selected: 10_000, size: 10_000 });
    }
    return Promise.resolve(null);
  });
  await flush();
  const folder = root.find((el) => el['aria-label'] === 'Select folder sub');
  assert.ok(folder);
  change(root, 'Select folder sub', false);
  assert.equal(root.find((el) => el['aria-label'] === 'sub/b.txt').checked, false);
  assert.equal(button('Add').disabled, true);
  change(root, 'Select folder sub', true);
  change(root, 'Priority for folder sub', 'high');
  assert.equal(root.find((el) => el['aria-label'] === 'Priority for sub/b.txt').value, 'high');
  assert.equal(summaries, 1);
  stale.resolve({ selected: 3, size: 3 });
  await flush();
  assert.equal(button('Add').disabled, true);
  assert.equal(summaries, 2);
  assert.deepEqual(calls.at(-1), {
    cmd: 'torrent_selection_summary',
    args: { path: '/tmp/example.torrent', rules: {
      infoHash: 'test-hash', defaultWanted: true,
      edits: [{ index: '121', folderDepth: 1, wanted: true, priority: 'high' }],
    } },
  });
  latest.reject(new Error('Preview busy'));
  await flush();
  assert.equal(button('Add').disabled, true);
  assert.match(root.textContent, /Preview busy/);
  button('Retry').click();
  await flush();
  assert.equal(button('Add').disabled, false);
  assert.match(summary(), /10,000 of 10,000 files/);
  button('Add').click();
  await flush();
  assert.equal(calls.filter(({ cmd }) => cmd === 'preview_torrent').length, 1);
  assert.equal(calls.at(-1).cmd, 'add_torrent_file');
  assert.deepEqual(calls.at(-1).args.selectionRules, {
    infoHash: 'test-hash', defaultWanted: true,
    edits: [{ index: '121', folderDepth: 1, wanted: true, priority: 'high' }],
  });
});

test('superseded filters and responses after closing cannot replace the displayed rows', async () => {
  const old = Promise.withResolvers();
  const latest = Promise.withResolvers();
  const afterClose = Promise.withResolvers();
  const queries = [];
  const { root, button, rows } = await open((cmd, { page: args } = {}) => {
    if (cmd !== 'preview_torrent') return Promise.resolve(null);
    queries.push(args);
    if (!args.filter) return Promise.resolve(page([firstFile], '121'));
    return { old, latest, close: afterClose }[args.filter].promise;
  });
  await flush();
  const field = root.find((el) => el.type === 'search');
  function filter(value) {
    field.value = value;
    field.dispatchEvent(new Event('input'));
  }
  filter('old');
  filter('latest');
  assert.deepEqual(queries.map((args) => args.filter), [undefined, 'old']);
  old.resolve(page([{ ...firstFile, path: ['stale.txt'] }]));
  await flush();
  assert.match(rows().textContent, /a.txt/);
  assert.deepEqual(queries.at(-1), { cursor: null, infoHash: 'test-hash', filter: 'latest' });
  latest.resolve(page([secondFile]));
  await flush();
  assert.match(rows().textContent, /sub\/b.txt/);
  filter('close');
  button('Cancel').click();
  afterClose.reject(new Error('late failure'));
  await flush();
  assert.equal(root.children.length, 0);
  assert.equal(button('Add'), null);
});

test('a replaced local torrent clears the draft until a fresh preview succeeds', async () => {
  const calls = [];
  const { root, button } = await open((cmd, args) => {
    calls.push({ cmd, args });
    if (cmd === 'preview_torrent') return args.page.cursor
      ? Promise.reject(new Error('The torrent metadata changed. Reopen it to review the file list.'))
      : Promise.resolve(page([firstFile], '121'));
    return Promise.resolve(null);
  });
  await flush();
  change(root, 'Priority for a.txt', 'high');
  button('Show more').click();
  await flush();
  assert.equal(button('Add').disabled, true);
  assert.match(root.textContent, /metadata changed/);
  button('Review file list again').click();
  await flush();
  assert.deepEqual(calls.filter(({ cmd }) => cmd === 'preview_torrent').at(-1).args.page, {});
  assert.equal(root.find((el) => el['aria-label'] === 'Priority for a.txt').value, 'normal');
  button('Cancel').click();
});

test('the add button is disabled until metainfo is available and after Select none', async () => {
  const calls = [];
  const preview = Promise.withResolvers();
  const { button } = await open((cmd, args) => {
    calls.push({ cmd, args });
    if (cmd === 'preview_torrent') return preview.promise;
    return Promise.resolve(null);
  });
  assert.equal(button('Add').disabled, true);
  const files = Array.from({ length: 120 }, (_, i) => ({ index: String(i), path: [`test-${i}`], size: 1 }));
  // The largest complete preview still needs a second tree page for the folder row.
  preview.resolve({ ...page(files), total_size: files.length, files_total: files.length });
  await new Promise(setImmediate);
  assert.equal(button('Add').disabled, false);
  const rows = root.find((el) => el.className === 'add-tree-rows');
  assert.ok(rows.children.length < 200);
  button('Show more').click();
  assert.ok(rows.children.length < 200);
  assert.equal(rows.children[0]['aria-label'], 'test-119');
  assert.equal(rows.children[0]['aria-level'], 2);
  assert.equal(rows.children[0]['aria-posinset'], 120);
  assert.equal(rows.children[0]['aria-setsize'], files.length);
  button('Select none').click();
  assert.equal(button('Add').disabled, true);
  button('Add').click();
  assert.equal(calls.some(({ cmd }) => cmd === 'add_torrent_file'), false);
  button('Select all').click();
  assert.equal(button('Add').disabled, false);
  button('Add').click();
  await new Promise(setImmediate);
  assert.deepEqual(calls.at(-1), {
    cmd: 'add_torrent_file',
    args: {
      path: '/tmp/example.torrent', paused: true,
      filePriorities: [], previewInfoHash: 'test-hash', skipDefault: undefined, selectionRules: undefined,
    },
  });
  assert.equal(root.children.length, 0);
});

test('browser file and batch sheets refresh the host default before displaying the checkbox', async (t) => {
  t.mock.method(globalThis, 'setTimeout', () => 0); // Keep the error toast available for inspection.
  globalThis.FileReader = class {
    async readAsDataURL(blob) {
      this.result = `data:application/octet-stream;base64,${Buffer.from(await blob.arrayBuffer()).toString('base64')}`;
      this.onload();
    }
  };
  t.after(() => { delete globalThis.FileReader; });
  const settings = [
    Response.json({ download_dir: '/downloads', start_paused: false }),
    Response.json({ error: 'Settings unavailable' }, { status: 503 }),
  ];
  const uploads = [];
  let settingsReads = 0;
  await useHttpSheetTransport(t, (url, init) => {
    if (url === '/api/v1/cmd/get_session_settings') {
      settingsReads += 1;
      return settings.shift();
    }
    if (url === '/api/v1/torrents/preview?paged=1') {
      return Response.json({
        ...page([{ index: '0', path: [], size: 1 }]),
        name: 'sample', files_total: 1, total_size: 1, single_file: true,
      });
    }
    if (url === '/api/v1/torrents') {
      uploads.push(JSON.parse(init.body));
    } else {
      uploads.push(Object.fromEntries(new URL(url, 'http://localhost').searchParams));
    }
    return Response.json({ id: String(uploads.length) });
  });
  const { ctx, invoke } = await import('../api.js');
  const { addFilesSheet } = await import('../sheets.js');
  const { loadWebSettings } = await import('../webprefs.js');
  const file = new File(['abc'], 'sample.torrent');
  const add = () => root.find((el) => el.tag === 'button' && el.textContent === 'Add').click();
  const checkbox = () => root.find((el) => el.tag === 'label' && el.textContent === 'Start paused').querySelector('input');

  await loadWebSettings(invoke, ctx);
  assert.equal(ctx.settings.start_paused, false);
  addFilesSheet([file]);
  await new Promise(setImmediate);
  assert.equal(root.children.length, 0);
  assert.equal(document.getElementById('toasts').textContent, 'Settings unavailable');

  for (const count of [1, 2]) {
    const refresh = Promise.withResolvers();
    settings.push(refresh.promise);
    addFilesSheet(Array(count).fill(file));
    addFilesSheet([file]); // An overlapping open cannot start another settings read.
    assert.equal(root.children.length, 0);
    assert.equal(settingsReads, 2 + count);
    refresh.resolve(Response.json({ download_dir: '/downloads', start_paused: true }));
    await new Promise(setImmediate);
    assert.equal(root.children.length, 1);
    assert.equal(checkbox().checked, true);
    checkbox().checked = false;
    add();
    await new Promise(setImmediate);
    assert.equal(root.children.length, 0);
  }
  assert.deepEqual(uploads, [
    { metainfo: 'YWJj', paused: false, filePriorities: [], previewInfoHash: 'test-hash' },
    { metainfo: 'YWJj', paused: false, filePriorities: [], previewInfoHash: 'test-hash' },
    { metainfo: 'YWJj', paused: false, filePriorities: [], previewInfoHash: 'test-hash' },
  ]);
  assert.equal(settingsReads, 4);
});

const suspicious = (risk, rows) => ({
  risk, media: true, reasons: [...new Set(rows.map(({ flag }) => flag))],
  samples: rows.map(({ index, path, flag, risk }) => ({ index, path: path.join('/'), reason: flag, risk })),
  flagged_files: rows.length, flagged_indices: rows.map(({ index, risk }) => [Number(index), risk]),
  danger_files: rows.filter((row) => row.risk === 'danger').length,
  danger_size: rows.reduce((size, row) => size + (row.risk === 'danger' ? row.size : 0), 0),
});
const executable = { index: '121', path: ['sample.mkv.exe'], flag: 'double_extension', risk: 'danger', size: 7 };
const script = { index: '122', path: ['lesson.js'], flag: 'script_in_media', risk: 'caution', size: 3 };

test('Danger selections apply before later pages, and Select them restores only Danger files', async () => {
  const calls = [];
  const content_warning = suspicious('danger', [executable, script]);
  const { root, button, summary } = await open(async (cmd, args) => {
    calls.push({ cmd, args });
    if (cmd === 'preview_torrent') return {
      ...(args.page.cursor ? page([executable, script]) : page([firstFile], '121')), content_warning,
    };
  });
  await flush();
  assert.match(root.textContent, /programs disguised as video/);
  assert.match(root.textContent, /Real extension hidden \(\.mkv\.exe\)/);
  assert.match(summary(), /9,999 of 10,000 files/);
  assert.equal(button('Add').disabled, false);
  button('Show more').click();
  await flush();
  const control = (label) => root.find((el) => el.tag === 'input' && el['aria-label'] === label);
  assert.equal(control('sample.mkv.exe').checked, false);
  assert.equal(control('lesson.js').checked, true);
  assert.ok(root.find((el) => el.role === 'img' && el.title === 'Real extension hidden (.mkv.exe)'));
  change(root, 'lesson.js', false);
  button('Previous').click();
  await flush();
  button('Select them').click();
  assert.match(root.textContent, /1 flagged file selected/);
  button('Show more').click();
  await flush();
  assert.equal(control('sample.mkv.exe').checked, true);
  assert.equal(control('lesson.js').checked, false);
  button('Add').click();
  await flush();
  assert.deepEqual(calls.at(-1).args.selectionRules, {
    infoHash: 'test-hash', defaultWanted: true, edits: [{ index: '122', wanted: false }],
    dangerSelection: { afterEdits: 1, wanted: true },
  });
});

test('Caution files stay selected and the warn switch hides the entire add-sheet warning', async () => {
  const content_warning = suspicious('caution', [script]);
  for (const warn of [true, false]) {
    const { root, button } = await open(async (cmd) => cmd === 'preview_torrent'
      ? { ...page([script]), files_total: 1, total_size: 3, content_warning } : null,
    { warn_suspicious_files: warn });
    await flush();
    const banner = root.find((el) => el.className === 'content-warning');
    const glyph = root.find((el) => el.className === 'content-glyph');
    assert.equal(banner?.dataset.risk, warn ? 'caution' : undefined);
    assert.equal(glyph?.title, warn ? 'Script (.js) in a video torrent' : undefined);
    if (warn) assert.match(banner.textContent, /contains scripts or shortcuts/);
    const check = root.find((el) => el.tag === 'input' && el['aria-label'] === 'lesson.js');
    assert.equal(check.checked, true);
    assert.equal(button('Select them'), null);
    button('Cancel').click();
  }
});

test('Add stays enabled when the only file is automatically skipped', async () => {
  const calls = [];
  const content_warning = { ...suspicious('danger', [executable]), media: false };
  const { root, button } = await open(async (cmd, args) => {
    calls.push({ cmd, args });
    if (cmd === 'preview_torrent') return { ...page([executable]), files_total: 1, total_size: 7, content_warning };
  });
  await flush();
  assert.match(root.textContent, /hide what they really are/);
  assert.equal(button('Add').disabled, false);
  button('Add').click();
  await flush();
  assert.deepEqual(calls.at(-1).args.filePriorities, [['121', 'skip']]);
});

test('disabling automatic exclusion leaves the Danger warning and initial selection visible', async () => {
  const content_warning = suspicious('danger', [executable]);
  const { root, button } = await open(async (cmd) => cmd === 'preview_torrent'
    ? { ...page([executable]), files_total: 1, total_size: 7, content_warning } : null,
  { skip_suspicious_files: false });
  await flush();
  assert.equal(root.find((el) => el.tag === 'input' && el['aria-label'] === 'sample.mkv.exe').checked, true);
  assert.match(root.textContent, /1 flagged file selected/);
  assert.equal(button('Select them'), null);
  button('Cancel').click();
});

for (const count of [2, 4, 5]) {
  test(`the ${count}-file add sheet lists the files with no stray "null" line (#623)`, async () => {
    send = (cmd) => (cmd === 'preview_torrent' ? Promise.resolve(page([firstFile])) : Promise.resolve(null));
    const { addFilesSheet } = await import('../sheets.js');
    root.children = [];
    addFilesSheet(Array.from({ length: count }, (_, i) => `/tmp/t${i + 1}.torrent`));
    await flush();
    const list = root.find((el) => el.tag === 'ul' && el.className === 'list');
    const want = Array.from({ length: Math.min(count, 4) }, (_, i) => `t${i + 1}.torrent`);
    if (count > 4) want.push(`and ${count - 4} more`);
    assert.deepEqual(list.children.map((li) => li.textContent), want);
  });
}
