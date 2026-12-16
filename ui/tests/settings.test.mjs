import assert from 'node:assert/strict';
import { test } from 'node:test';

import { installSheetDom, useHttpSheetTransport } from './fixtures/sheet-dom.js';

const root = installSheetDom();
globalThis.window = new EventTarget();

let saved = { appearance: 'system', download_dir: '/downloads',
  watch_folders: [], watch_interval_secs: 5,
  engine: { announce_to_all_tiers: true, announce_to_all_trackers: false },
  limits: { download_kib: 1024, upload_kib: null },
  queue: { active_downloads: 8, active_seeds: 20, active_checking: 1, active_limit: 500 },
  seeding: { ratio_milli: 1500, seed_time_secs: 3600, action_on_reach: 'pause' },
  notify_download_finished: true };
const writes = [];
const playerCalls = [];
const goalWrites = [];
let goalView;
let interfaceRequests = 0;
const interfaces = [{ name: 'wg0', addresses: ['10.8.0.2'] }];
let desktopInterfaces = interfaces;
const directoryPicks = [];
const directoryRequests = [];
globalThis.__TAURI__ = {
  dialog: { open: async (options) => { directoryRequests.push(options); return directoryPicks.shift() ?? null; } },
  core: { invoke: async (cmd, args) => {
    switch (cmd) {
      case 'get_settings': return structuredClone(saved);
      case 'get_network_interfaces': interfaceRequests += 1; return desktopInterfaces;
      case 'get_torrent_settings': return { seeding_goals: structuredClone(goalView) };
      case 'set_seeding_goals': goalWrites.push(structuredClone(args)); return;
      case 'choose_player':
        playerCalls.push(structuredClone(args));
        if (args.reset) { saved.player_path = null; return { selectionId: null, playerPath: null }; }
        if (args.selectionId) { saved.player_path = '/Applications/VLC.app'; return { selectionId: null, playerPath: saved.player_path }; }
        return { selectionId: 'pick-1', playerPath: '/Applications/VLC.app' };
      case 'get_remote_access': return { port: 9092, username: 'admin', allowedDirs: [] };
      case 'set_settings':
        writes.push(structuredClone(args));
        saved = structuredClone(args.settings);
        return { restart: false };
      default: throw new Error(`Unexpected command ${cmd}`);
    }
  } },
};

const api = await import('../api.js');
const { seedingGoalsSheet, settingsSheet, webSettingsSheet } = await import('../sheets.js');
await api.ready;

const label = 'Notify when a download finishes';
const checkbox = () => fieldWithName(label);
const button = (label) => root.find((el) => el.tag === 'button' && el.textContent === label);
const trackerLabels = ['Announce to all tiers', 'Announce to all trackers in a tier'];
const isField = (el) => ['input', 'select', 'textarea'].includes(el?.tag);
const hasClass = (el, name) => el.className?.split(' ').includes(name);

function* walk(node) {
  yield node;
  for (const child of node.children) yield* walk(child);
}

function fieldName(field) {
  if (field['aria-labelledby']) {
    return field['aria-labelledby'].split(/\s+/).map((id) => root.find((el) => el.id === id)?.textContent).join(' ');
  }
  if (field['aria-label']) return field['aria-label'];
  return root.find((el) => el.tag === 'label'
    && (el.htmlFor ? el.htmlFor === field.id : el.find((child) => child === field)))?.textContent ?? '';
}

const fieldWithName = (name) => root.find((el) => isField(el) && fieldName(el) === name);

function assertSettingsAssociations() {
  const nodes = [...walk(root)];
  const ids = nodes.filter((el) => el.id).map((el) => el.id);
  assert.equal(new Set(ids).size, ids.length, 'mounted IDs are unique');
  for (const node of nodes) {
    if (node.tag === 'label') {
      if (node.htmlFor) assert.ok(isField(root.find((el) => el.id === node.htmlFor)), node.textContent);
      else assert.equal([...walk(node)].filter(isField).length, 1, node.textContent);
    }
    if (isField(node)) assert.ok(fieldName(node).trim(), `unnamed ${node.type ?? node.tag}`);
    for (const attr of ['aria-labelledby', 'aria-describedby']) {
      for (const id of node[attr]?.split(/\s+/) ?? []) {
        assert.ok(ids.includes(id), `${attr} target ${id} is mounted`);
      }
    }
    if (hasClass(node, 'prow')) {
      const field = node.find((el) => hasClass(el, 'c')).find(isField);
      const caption = node.find((el) => hasClass(el, 'l')).find((el) => el.tag === 'label');
      if (!field) {
        assert.equal(caption, null, 'button-only rows keep their own names');
        continue;
      }
      assert.ok(caption?.htmlFor, 'the field row has a native label');
      assert.equal(caption.htmlFor, field.id, caption.textContent);
      assert.ok(fieldName(field).toLowerCase().includes(caption.textContent.toLowerCase()), caption.textContent);
      assert.equal(caption.find((el) => el.tag === 'small'), null);
    }
  }
}

function assertQualifiedToggle(caption, text) {
  const toggle = fieldWithName(`${caption} ${text}`);
  assert.equal(toggle?.type, 'checkbox');
  const [captionId, textId] = toggle['aria-labelledby'].split(' ');
  const mainLabel = root.find((el) => el.id === captionId);
  assert.equal(mainLabel?.tag, 'label');
  assert.equal(mainLabel.htmlFor, fieldWithName(caption).id);
  assert.equal(toggle.parent.tag, 'label');
  assert.equal(toggle.parent.find((el) => el.id === textId)?.textContent, text);
}

function assertRateFields(unit) {
  for (const caption of ['Download limit', 'Upload limit']) {
    const rate = fieldWithName(caption);
    assert.equal(rate?.type, 'number');
    assert.equal(root.find((el) => el.id === rate['aria-describedby'])?.textContent, unit);
    assertQualifiedToggle(caption, 'No limit');
  }
}

function trackerCheckboxes() {
  return trackerLabels.map((label) => {
    const input = fieldWithName(label);
    assert.equal(input?.type, 'checkbox');
    const hint = root.find((el) => el.id && el.id === input['aria-describedby']);
    assert.equal(hint?.textContent, 'Private torrents always use one tracker at a time.');
    return input;
  });
}

test('desktop Settings associates captions with fields in every section and after revisiting', async () => {
  const updates = api.ctx.updates;
  api.ctx.updates = { checkNow: async () => null };
  try {
    await settingsSheet();
    assertSettingsAssociations();
    assert.equal(fieldWithName('Default download folder')?.value, '/downloads');
    assert.equal(fieldWithName('Start torrents paused')?.type, 'checkbox');
    assert.equal(fieldWithName('Appearance')?.tag, 'select');
    assert.equal(fieldWithName('Check for updates automatically')?.type, 'checkbox');
    assert.ok(button('Check now'));

    button('Connection').click();
    assertSettingsAssociations();
    assert.equal(fieldWithName('Listen port')?.type, 'number');
    assert.equal(fieldWithName('DHT')?.type, 'checkbox');
    const firstPort = fieldWithName('Listen port');

    button('Bandwidth').click();
    assertSettingsAssociations();
    // A null child appended to the section shows up as a "null" text node.
    assert.ok(!root.find((el) => !el.tag && el.textContent === 'null'), 'no null text in Bandwidth');
    assertRateFields('KiB/s');
    assert.equal(fieldWithName('Ratio')?.type, 'number');
    assert.equal(fieldWithName('Seeding time')?.type, 'number');
    assert.equal(fieldWithName('Time unit')?.tag, 'select');

    button('Advanced').click();
    assertSettingsAssociations();
    assert.equal(fieldWithName('Store buffer (MiB)')?.type, 'number');

    button('Remote access').click();
    assertSettingsAssociations();
    assert.equal(fieldWithName('Password')?.type, 'password');

    button('Connection').click();
    assertSettingsAssociations();
    assert.equal(fieldWithName('Listen port')?.type, 'number');
    assert.ok(!document.contains(firstPort));
    assert.notEqual(fieldWithName('Listen port'), firstPort);
  } finally {
    button('Cancel')?.click();
    api.ctx.updates = updates;
  }
});

test('desktop Settings Player shows the saved player and chooses or resets it at once', async () => {
  const original = saved;
  playerCalls.length = 0;
  const before = writes.length;
  try {
    saved = { ...saved, player_path: null };
    await settingsSheet();
    button('Player').click();
    assertSettingsAssociations();
    const field = fieldWithName('Media player');
    const prow = root.find((el) => el.className?.split(' ').includes('prow') && el.find((c) => c === field));
    assert.ok(prow.className.split(' ').includes('stack'));
    const control = prow.find((el) => el.className?.split(' ').includes('c'));
    assert.ok(control.find((el) => el === field));
    assert.ok(control.find((el) => el === button('Choose…')) && control.find((el) => el === button('Reset')));
    assert.equal(field.value, '');
    assert.equal(button('Reset').disabled, true);
    button('Choose…').click();
    await new Promise(setImmediate);
    assert.deepEqual(playerCalls, [{}, { selectionId: 'pick-1' }]);
    assert.equal(fieldWithName('Media player').value, '/Applications/VLC.app');
    assert.equal(button('Reset').disabled, false);
    button('Reset').click();
    await new Promise(setImmediate);
    assert.deepEqual(playerCalls.at(-1), { reset: true });
    assert.equal(fieldWithName('Media player').value, '');
    // The player never travels through the generic settings save.
    button('Save').click();
    await new Promise(setImmediate);
    assert.ok(writes.length > before && writes.slice(before).every((w) => w.settings.player_path == null));
  } finally {
    button('Cancel')?.click();
    saved = original;
    writes.length = before;
  }
});

test('desktop Settings shows and saves the accessible completion checkbox', async () => {
  await settingsSheet();
  const input = checkbox();
  assert.equal(input?.type, 'checkbox');
  assert.equal(input.checked, true);
  input.checked = false;
  input.dispatchEvent(new Event('change'));
  button('Save').click();
  await new Promise(setImmediate);
  assert.equal(writes.length, 1);
  assert.equal(writes[0].baseline.notify_download_finished, true);
  assert.equal(writes[0].settings.notify_download_finished, false);

  await settingsSheet();
  assert.equal(checkbox()?.checked, false);
  button('Cancel').click();
});

test('desktop Connection Settings shows both announce settings and saves edits', async () => {
  await settingsSheet();
  button('Connection').click();
  const [tiers, trackers] = trackerCheckboxes();
  assert.equal(tiers.checked, true);
  assert.equal(trackers.checked, false);
  for (const input of [tiers, trackers]) {
    input.checked = !input.checked;
    input.dispatchEvent(new Event('change'));
  }
  button('Save').click();
  await new Promise(setImmediate);
  assert.deepEqual(writes.at(-1).settings.engine, {
    announce_to_all_tiers: false, announce_to_all_trackers: true,
  });
});

test('desktop Watch folders stages native picker changes and saves the folders and interval', async () => {
  const previous = saved;
  try {
    await settingsSheet();
    button('Watch folders').click();
    assert.match(root.textContent, /No watch folders added/);
    assertSettingsAssociations();
    const interval = fieldWithName('Check every (seconds)');
    assert.equal(interval.value, '5');
    interval.value = '12';
    interval.dispatchEvent(new Event('input'));

    async function pick(control, path) {
      directoryPicks.push(path);
      control.click();
      await new Promise(setImmediate);
      assert.equal(directoryRequests.at(-1).directory, true);
    }
    await pick(button('Add folder…'), null);
    assert.match(root.textContent, /No watch folders added/);
    await pick(button('Add folder…'), '/watch/old');
    await pick(button('Add folder…'), '/watch/new');
    await pick(button('Add folder…'), '/watch/new');
    assert.match(root.textContent, /already in the list/);

    const group = root.find((el) => el.role === 'group' && el['aria-label'] === '/watch/new');
    const download = () => group.find((el) => el.tag === 'input');
    assert.equal(download().value, 'Default download folder');
    const browse = group.find((el) => el.textContent === 'Browse…' && el.tag === 'button');
    await pick(browse, '/other-downloads');
    assert.equal(directoryRequests.at(-1).defaultPath, '/downloads');
    assert.equal(download().value, '/other-downloads');
    group.find((el) => el['aria-label'] === 'Use default download folder for /watch/new').click();
    assert.equal(download().value, 'Default download folder');
    await pick(browse, '/other-downloads');
    const afterAdd = group.find((el) => el.tag === 'select');
    assert.equal(afterAdd.value, 'rename');
    afterAdd.value = 'delete';
    afterAdd.dispatchEvent(new Event('change'));
    root.find((el) => el['aria-label'] === 'Remove /watch/old').click();
    assert.doesNotMatch(root.textContent, /\/watch\/old/);
    assertSettingsAssociations();

    button('General').click();
    button('Watch folders').click();
    assert.equal(fieldWithName('Check every (seconds)').value, '12');
    assert.equal(fieldWithName('After adding').value, 'delete');
    button('Save').click();
    await new Promise(setImmediate);
    assert.deepEqual(writes.at(-1).baseline.watch_folders, []);
    assert.equal(writes.at(-1).baseline.watch_interval_secs, 5);
    assert.equal(writes.at(-1).settings.watch_interval_secs, 12);
    assert.deepEqual(writes.at(-1).settings.watch_folders, [{
      dir: '/watch/new', download_dir: '/other-downloads', start_paused: null, after_add: 'delete',
    }]);
  } finally {
    button('Cancel')?.click();
    saved = previous;
  }
});

test('desktop Watch folders preserves the per-folder paused override when editing an existing row', async () => {
  const previous = saved;
  saved = { ...saved, watch_folders: [{ dir: '/watch/existing', download_dir: '/custom', start_paused: false, after_add: 'delete' }] };
  try {
    await settingsSheet();
    button('Watch folders').click();
    assert.equal(fieldWithName('Download folder').value, '/custom');
    assert.equal(fieldWithName('After adding').value, 'delete');
    root.find((el) => el['aria-label'] === 'Use default download folder for /watch/existing').click();
    button('Save').click();
    await new Promise(setImmediate);
    assert.deepEqual(writes.at(-1).settings.watch_folders, [{
      dir: '/watch/existing', download_dir: null, start_paused: false, after_add: 'delete',
    }]);
  } finally {
    button('Cancel')?.click();
    saved = previous;
  }
});

const networkSelect = () => root.find((el) => el.tag === 'select' && el['aria-label'] === 'Network interface');
const networkAddress = () => root.find((el) => el.tag === 'input' && el['aria-label'] === 'IP address');
const choose = (value) => {
  const select = networkSelect();
  select.value = value;
  select.dispatchEvent(new Event('change'));
};
const inputAddress = (value) => {
  const input = networkAddress();
  input.value = value;
  input.dispatchEvent(new Event('input'));
};

test('desktop Settings browses for an incomplete folder and retains it when disabled', async () => {
  const previous = saved;
  saved = { ...saved, incomplete_dir: null, incomplete_dir_enabled: false };
  try {
    await settingsSheet();
    const folder = fieldWithName('Incomplete download folder');
    const toggle = fieldWithName('Incomplete downloads');
    assert.equal(folder.disabled, true);
    toggle.checked = true;
    toggle.dispatchEvent(new Event('change'));
    assert.equal(folder.disabled, false);
    directoryPicks.push('/partial');
    folder.parent.find((el) => el.tag === 'button').click();
    await new Promise(setImmediate);
    assert.equal(folder.value, '/partial');
    assert.equal(directoryRequests.at(-1).title, 'Incomplete download folder');
    button('Save').click();
    await new Promise(setImmediate);
    assert.equal(saved.incomplete_dir, '/partial');
    assert.equal(saved.incomplete_dir_enabled, true);

    await settingsSheet();
    const reopened = fieldWithName('Incomplete downloads');
    assert.equal(reopened.checked, true);
    reopened.checked = false;
    reopened.dispatchEvent(new Event('change'));
    assert.equal(fieldWithName('Incomplete download folder').disabled, true);
    button('Save').click();
    await new Promise(setImmediate);
    assert.equal(saved.incomplete_dir, '/partial');
    assert.equal(saved.incomplete_dir_enabled, false);
  } finally {
    button('Cancel')?.click();
    saved = previous;
  }
});

test('desktop keeps a missing interface selected and only saves a valid replacement', async () => {
  saved.network_interface_supported = true;
  saved.engine.network_interface = { interface: 'utun4' };
  api.ctx.status = { network_interface_unavailable: true, network_binding: { interface: 'utun4' } };
  await settingsSheet();
  button('Connection').click();
  assert.equal(networkSelect().value, 'interface:utun4');
  assert.match(networkSelect().textContent, /utun4 \(not available\)/);
  assert.match(root.textContent, /utun4 is unavailable — all traffic is paused/);
  assert.match(root.textContent, /\(only on the chosen interface\)/);

  desktopInterfaces = [...interfaces, { name: 'utun4', addresses: ['10.8.0.2'] }];
  api.ctx.status = { network_binding: { interface: 'utun4', address: '10.8.0.2' } };
  window.dispatchEvent(new Event('network-status-changed'));
  assert.match(root.textContent, /Connected through utun4 \(10\.8\.0\.2\)/);
  await new Promise(setImmediate);
  assert.equal(networkSelect().value, 'interface:utun4');
  assert.match(networkSelect().textContent, /utun4 · 10\.8\.0\.2 \(VPN\)/);
  desktopInterfaces = interfaces;

  choose('address');
  assert.equal(networkAddress().disabled, false);
  inputAddress('localhost');
  assert.equal(button('Save').disabled, true);
  assert.equal(networkAddress()['aria-invalid'], 'true');
  inputAddress('fe80::1');
  assert.equal(button('Save').disabled, true);
  assert.equal(networkAddress()['aria-invalid'], 'true');
  assert.match(root.textContent, /Choose a local unicast IP address/);
  inputAddress(' 2001:db8::2 ');
  assert.equal(button('Save').disabled, false);
  button('Save').click();
  await new Promise(setImmediate);
  assert.deepEqual(writes.at(-1).baseline.engine.network_interface, { interface: 'utun4' });
  assert.deepEqual(writes.at(-1).settings.engine.network_interface, { address: '2001:db8::2' });
});

test('Windows shows disabled Any and keeps the configured value in unrelated saves', async () => {
  saved.network_interface_supported = false;
  const binding = { address: '10.8.0.2' };
  saved.engine.network_interface = binding;
  const before = interfaceRequests;
  api.ctx.info.platform = 'windows';
  await settingsSheet();
  const notify = !checkbox().checked;
  checkbox().checked = notify;
  checkbox().dispatchEvent(new Event('change'));
  button('Connection').click();
  assert.equal(interfaceRequests, before);
  assert.equal(networkSelect().disabled, true);
  assert.equal(networkSelect().value, 'any');
  assert.equal(networkSelect().textContent, 'Any interface');
  assert.match(root.textContent, /Not available on Windows: traffic cannot be pinned to one interface there\./);
  assert.equal(button('Save').disabled, false);
  button('Save').click();
  await new Promise(setImmediate);
  assert.equal(writes.at(-1).settings.notify_download_finished, notify);
  assert.deepEqual(writes.at(-1).settings.engine.network_interface, binding);
  api.ctx.info.platform = 'macos';
  api.ctx.status = {};
});

test('web Settings associates field captions and saves a tracker preference as a partial update', async () => {
  const { invoke, caps } = api.transport;
  const session = { download_dir: '/downloads', incomplete_dir: null, incomplete_dir_enabled: false,
    allowed_dirs: ['/downloads'], announce_to_all_tiers: true, announce_to_all_trackers: false };
  const updates = [];
  const web = await api.selectTransport({
    fetch: async (url, options) => {
      if (url === '/api/v1/info') return Response.json({ auth_required: true, logged_in: true });
      if (url.endsWith('/set_session_settings')) {
        const update = JSON.parse(options.body);
        updates.push(update);
        Object.assign(session, update);
        return Response.json(null);
      }
      return Response.json(session);
    },
    EventSource: class {}, location: { pathname: '/', replace() {} }, setTimeout, clearTimeout,
  });
  api.transport.invoke = web.invoke;
  api.transport.caps = web.caps;
  api.ctx.caps = web.caps;
  try {
    await webSettingsSheet();
    assertSettingsAssociations();
    assert.equal(button('Player'), null);
    assert.equal(fieldWithName('Media player'), null);
    assert.equal(fieldWithName('Default download folder')?.value, '/downloads');
    assert.equal(fieldWithName('Appearance')?.tag, 'select');
    assertRateFields('kB/s');
    for (const caption of ['Active downloads', 'Active seeds']) {
      assert.equal(fieldWithName(caption)?.type, 'number');
      assertQualifiedToggle(caption, 'Limit');
    }
    assert.ok(button('Log out'));
    assert.ok(root.find((el) => el.tag === 'h3' && el.textContent === 'Connection'));
    const [tiers, trackers] = trackerCheckboxes();
    assert.equal(tiers.checked, true);
    assert.equal(trackers.checked, false);
    assert.equal(checkbox(), null);
    assert.doesNotMatch(root.textContent, new RegExp(label));
    assert.doesNotMatch(root.textContent, /Watch folders/);
    trackers.checked = true;
    trackers.dispatchEvent(new Event('change'));
    button('Save').click();
    await new Promise(setImmediate);
    assert.deepEqual(updates, [{ announce_to_all_trackers: true }]);

    await webSettingsSheet();
    const toggle = fieldWithName('Incomplete downloads');
    const folder = fieldWithName('Incomplete download folder');
    assert.equal(folder.disabled, true);
    assert.ok(folder.list);
    toggle.checked = true;
    toggle.dispatchEvent(new Event('change'));
    folder.value = ' /downloads/partial ';
    folder.dispatchEvent(new Event('input'));
    button('Save').click();
    await new Promise(setImmediate);
    assert.deepEqual(updates.at(-1), { incomplete_dir: '/downloads/partial', incomplete_dir_enabled: true });

    await webSettingsSheet();
    const reopened = fieldWithName('Incomplete downloads');
    assert.equal(fieldWithName('Incomplete download folder').value, '/downloads/partial');
    reopened.checked = false;
    reopened.dispatchEvent(new Event('change'));
    button('Save').click();
    await new Promise(setImmediate);
    assert.deepEqual(updates.at(-1), { incomplete_dir_enabled: false });
  } finally {
    button('Cancel')?.click();
    api.transport.invoke = invoke;
    api.transport.caps = caps;
    api.ctx.caps = caps;
  }
});

test('web Settings loads the host interfaces and only desktop hosts allow binding updates', async () => {
  const { invoke, caps } = api.transport;
  const session = {
    network_interface: { interface: 'utun4' }, network_interface_supported: true,
    network_interface_editable: false, announce_to_all_trackers: false,
  };
  const updates = [];
  const web = await api.selectTransport({
    fetch: async (url, options) => {
      if (url === '/api/v1/info') return Response.json({ auth_required: false, logged_in: true });
      if (url.endsWith('/get_network_interfaces')) return Response.json(interfaces);
      if (url.endsWith('/set_session_settings')) {
        updates.push(JSON.parse(options.body));
        Object.assign(session, updates.at(-1));
        return Response.json(null);
      }
      return Response.json(session);
    },
    EventSource: class {}, location: { pathname: '/', replace() {} }, setTimeout, clearTimeout,
  });
  api.transport.invoke = web.invoke;
  api.transport.caps = web.caps;
  api.ctx.caps = web.caps;
  api.ctx.status = { network_binding: { interface: 'utun4', address: '10.8.0.2' } };
  try {
    await webSettingsSheet();
    await new Promise(setImmediate);
    assert.equal(networkSelect().value, 'interface:utun4');
    assert.equal(networkSelect().disabled, true);
    assert.match(networkSelect().textContent, /wg0 · 10\.8\.0\.2 \(VPN\)/);
    assert.match(root.textContent, /restart ntd/);
    const status = root.find((el) => el.className?.startsWith('network-status'));
    assert.equal(status.className, 'network-status connected');
    api.ctx.connection = 'reconnecting';
    window.dispatchEvent(new Event('network-status-changed'));
    assert.equal(status.className, 'network-status unknown');
    assert.match(status.textContent, /unknown while disconnected/);
    api.ctx.connection = 'connected';
    api.ctx.status = { network_interface_unavailable: true, network_binding: { interface: 'utun4' } };
    window.dispatchEvent(new Event('network-status-changed'));
    assert.equal(status.className, 'network-status unavailable');
    const [, trackers] = trackerCheckboxes();
    trackers.checked = true;
    trackers.dispatchEvent(new Event('change'));
    button('Save').click();
    await new Promise(setImmediate);
    assert.deepEqual(updates, [{ announce_to_all_trackers: true }]);

    session.network_interface_editable = true;
    await webSettingsSheet();
    await new Promise(setImmediate);
    assert.equal(networkSelect().disabled, false);
    choose('address');
    assert.equal(button('Save').disabled, true);
    choose('interface:wg0');
    button('Save').click();
    await new Promise(setImmediate);
    assert.deepEqual(updates.at(-1), { network_interface: { interface: 'wg0' } });
  } finally {
    api.transport.invoke = invoke;
    api.transport.caps = caps;
    api.ctx.caps = caps;
    api.ctx.connection = 'connected';
    api.ctx.status = {};
  }
});

test('mixed seeding goals open as custom and save only the edited threshold', async () => {
  const cases = [
    ['ratio_inherited', 'Seeding time', '2', { seed_time_secs: 7200 }],
    ['time_inherited', 'Ratio', '2.5', { ratio_milli: 2500 }],
  ];
  for (const [source, label, value, goals] of cases) {
    goalView = { source, ratio_milli: 1750, seed_time_secs: 3600, action_on_reach: 'pause' };
    goalWrites.length = 0;
    await seedingGoalsSheet([{ id: '1', name: 'torrent' }]);
    const custom = root.find((el) => el.type === 'radio' && el.value === 'custom');
    assert.equal(custom.checked, true);
    assert.equal(button('Save').disabled, false);
    const input = root.find((el) => el.tag === 'input' && el['aria-label'] === label);
    assert.equal(input.disabled, false);
    root.find((el) => el.tag === 'select' && el['aria-label'] === 'Time unit').value = '3600';
    input.value = value;
    input.dispatchEvent(new Event('input'));
    button('Save').click();
    await new Promise(setImmediate);
    assert.deepEqual(goalWrites, [{ ids: ['1'], goals }]);
  }
});

test('desktop Settings saves both suspicious-file preferences', async () => {
  const original = saved;
  try {
    saved = { ...saved, warn_suspicious_files: true, skip_suspicious_files: true };
    await settingsSheet();
    for (const label of ['Warn about suspicious files when adding torrents', 'Leave suspicious files unselected']) {
      const field = fieldWithName(label);
      assert.equal(field.checked, true);
      field.checked = false;
      field.dispatchEvent(new Event('change'));
    }
    button('Save').click();
    await new Promise(setImmediate);
    assert.equal(writes.at(-1).settings.warn_suspicious_files, false);
    assert.equal(writes.at(-1).settings.skip_suspicious_files, false);
  } finally {
    button('Cancel')?.click();
    saved = original;
  }
});

const proxyView = { kind: 'none', host: '', port: 0, username: null, password_set: false,
  peers: true, trackers: true, web_seeds: true, force_proxy: false };
const typeInto = (field, value) => { field.value = value; field.dispatchEvent(new Event('input')); };
const pick = (field, value) => { field.value = value; field.dispatchEvent(new Event('change')); };
const toggle = (field, value) => { field.checked = value; field.dispatchEvent(new Event('change')); };

test('desktop Proxy settings validate, send a separate proxyUpdate and never keep the password', async () => {
  saved.engine.proxy = structuredClone(proxyView);
  try {
    await settingsSheet();
    assert.ok(button('Proxy'));
    button('Proxy').click();
    assertSettingsAssociations();
    assert.match(root.textContent, /Proxy changes apply after restarting the engine/);
    assert.equal(fieldWithName('Host').disabled, true);
    assert.equal(fieldWithName('Password').type, 'password');
    assert.equal(fieldWithName('Password').autocomplete, 'new-password');
    pick(fieldWithName('Proxy type'), 'socks5');
    assert.equal(fieldWithName('Host').disabled, false);
    assert.equal(button('Save').disabled, true);
    typeInto(fieldWithName('Host'), 'proxy.example');
    assert.equal(button('Save').disabled, true, 'port is still missing');
    typeInto(fieldWithName('Port'), '1080');
    typeInto(fieldWithName('Username'), 'alice');
    assert.equal(button('Save').disabled, true, 'username without password');
    typeInto(fieldWithName('Password'), 'p4ss');
    assert.equal(button('Save').disabled, false);
    button('Connection').click();
    button('Proxy').click();
    assert.equal(fieldWithName('Password').value, 'p4ss', 'the draft survives a section switch');
    toggle(fieldWithName('Force proxy'), true);
    for (const caption of ['Peer connections', 'HTTP(S) trackers', 'Web seeds']) {
      assert.equal(fieldWithName(caption).checked, true);
      assert.equal(fieldWithName(caption).disabled, true);
    }
    button('Save').click();
    await new Promise(setImmediate);
    const write = writes.at(-1);
    assert.deepEqual(write.proxyUpdate, {
      kind: 'socks5', host: 'proxy.example', port: 1080, username: 'alice', password: 'p4ss', force_proxy: true,
    });
    assert.equal(write.settings.engine.proxy.password, undefined);
    assert.equal(write.baseline.engine.proxy.password, undefined);
    assert.equal(JSON.stringify(api.ctx.settings).includes('p4ss'), false);
  } finally {
    delete saved.engine.proxy;
  }
});

test('desktop Proxy settings omit proxyUpdate unless edited and block a proxy with an interface', async () => {
  saved.engine.proxy = { ...proxyView, kind: 'http', host: 'p.example', port: 8080 };
  saved.network_interface_supported = true;
  saved.engine.network_interface = 'any';
  try {
    await settingsSheet();
    button('Save').click();
    await new Promise(setImmediate);
    assert.equal('proxyUpdate' in writes.at(-1), false);
    await settingsSheet();
    button('Connection').click();
    await new Promise(setImmediate);
    choose('interface:wg0');
    assert.equal(button('Save').disabled, true);
    button('Proxy').click();
    assert.match(root.textContent, /cannot be combined with a selected network interface/);
    pick(fieldWithName('Proxy type'), 'none');
    assert.equal(button('Save').disabled, false);
    button('Cancel').click();
  } finally {
    delete saved.engine.proxy;
    saved.network_interface_supported = false;
  }
});

test('web Proxy settings hide on an old server and save only real edits', async () => {
  const { invoke, caps } = api.transport;
  const session = { download_dir: '/downloads', allowed_dirs: ['/downloads'], announce_to_all_tiers: true,
    announce_to_all_trackers: false, proxy: { ...proxyView, kind: 'socks5', host: 'proxy.example', port: 1080,
      username: 'alice', password_set: true } };
  const updates = [];
  let reject = false;
  const web = await api.selectTransport({
    fetch: async (url, options) => {
      if (url === '/api/v1/info') return Response.json({ auth_required: true, logged_in: true });
      if (url.endsWith('/set_session_settings')) {
        updates.push(JSON.parse(options.body));
        if (reject) return Response.json({ error: 'Invalid proxy.' }, { status: 422 });
        return Response.json(null);
      }
      return Response.json(session);
    },
    EventSource: class {}, location: { pathname: '/', replace() {} }, setTimeout, clearTimeout,
  });
  api.transport.invoke = web.invoke;
  api.transport.caps = web.caps;
  api.ctx.caps = web.caps;
  try {
    await webSettingsSheet();
    assertSettingsAssociations();
    assert.ok(root.find((el) => el.tag === 'h3' && el.textContent === 'Proxy'));
    assert.match(root.textContent, /restarting nertorrent or ntd/);
    assert.equal(fieldWithName('Password').value, '');
    assert.equal(fieldWithName('Password').placeholder, 'Saved');
    button('Save').click();
    await new Promise(setImmediate);
    assert.deepEqual(updates, [], 'no proxy_update without an edit');

    await webSettingsSheet();
    typeInto(fieldWithName('Host'), 'other.example');
    assert.equal(button('Save').disabled, true, 'a saved password needs retyping for a new server');
    assert.match(root.textContent, /Enter the password again or clear/);
    toggle(fieldWithName('Clear saved credentials'), true);
    assert.equal(fieldWithName('Password').disabled, true);
    assert.equal(button('Save').disabled, false);
    reject = true;
    button('Save').click();
    await new Promise(setImmediate);
    assert.deepEqual(updates.at(-1), { proxy_update: { host: 'other.example', clear_password: true } });
    assert.ok(button('Save'), 'the sheet stays open after a failed save');
    reject = false;
    button('Save').click();
    await new Promise(setImmediate);
    assert.equal(updates.length, 2, 'retry sends the same edit');
    assert.deepEqual(updates.at(-1), updates.at(-2));

    delete session.proxy;
    await webSettingsSheet();
    assert.equal(root.find((el) => el.tag === 'h3' && el.textContent === 'Proxy'), null);
    assert.equal(fieldWithName('Host'), null);
  } finally {
    button('Cancel')?.click();
    api.transport.invoke = invoke;
    api.transport.caps = caps;
    api.ctx.caps = caps;
  }
});

test('desktop Settings edits label folders in a Labels section and saves the whole list', async () => {
  const previous = saved;
  saved = { ...saved, label_definitions: [{ name: 'TV', download_dir: '/tv' }, { name: 'Old', download_dir: null }] };
  try {
    await settingsSheet();
    button('Labels').click();
    assert.equal(fieldWithName('Folder for TV').value, '/tv');
    const aria = (name) => root.find((el) => el['aria-label'] === name);
    aria('Remove label Old').click();
    aria('Clear folder of TV').click();
    assert.equal(fieldWithName('Folder for TV').value, '');
    const name = fieldWithName('New label name');
    name.value = 'tv';
    button('Add').click();
    assert.match(root.textContent, /"tv" already exists/);
    name.value = 'Movies';
    directoryPicks.push('/movies');
    fieldWithName('Folder for the new label').parent.find((el) => el.tag === 'button').click();
    await new Promise(setImmediate);
    button('Add').click();
    button('Save').click();
    await new Promise(setImmediate);
    assert.deepEqual(saved.label_definitions, [{ name: 'TV', download_dir: null }, { name: 'Movies', download_dir: '/movies' }]);
  } finally {
    button('Cancel')?.click();
    saved = previous;
  }
});

for (const editable of [true, false]) {
  test(`web Settings ${editable ? 'saves label_definitions only when edited' : 'shows label folders read-only'}`, async () => {
    const { invoke, caps } = api.transport;
    const session = { download_dir: '/downloads', allowed_dirs: ['/downloads'],
      label_definitions: [{ name: 'TV', download_dir: '/downloads/tv' }], label_definitions_editable: editable };
    const updates = [];
    const web = await api.selectTransport({
      fetch: async (url, options) => {
        if (url === '/api/v1/info') return Response.json({ auth_required: true, logged_in: true });
        if (url.endsWith('/set_session_settings')) { updates.push(JSON.parse(options.body)); return Response.json(null); }
        return Response.json(session);
      },
      EventSource: class {}, location: { pathname: '/', replace() {} }, setTimeout, clearTimeout,
    });
    api.transport.invoke = web.invoke;
    api.transport.caps = web.caps;
    api.ctx.caps = web.caps;
    try {
      await webSettingsSheet();
      assert.match(root.textContent, /TV/);
      if (!editable) {
        assert.equal(fieldWithName('New label name'), null);
        assert.equal(root.find((el) => el['aria-label'] === 'Remove label TV'), null);
        button('Save').click();
        await new Promise(setImmediate);
        assert.deepEqual(updates, []);
        return;
      }
      button('Save').click();
      await new Promise(setImmediate);
      assert.deepEqual(updates, []);
      await webSettingsSheet();
      fieldWithName('Folder for TV').value = ' /downloads/shows ';
      fieldWithName('Folder for TV').dispatchEvent(new Event('input'));
      fieldWithName('New label name').value = 'Archive';
      button('Add').click();
      button('Save').click();
      await new Promise(setImmediate);
      assert.deepEqual(updates, [{ label_definitions: [
        { name: 'TV', download_dir: '/downloads/shows' }, { name: 'Archive', download_dir: null },
      ] }]);
    } finally {
      button('Cancel')?.click();
      api.transport.invoke = invoke;
      api.transport.caps = caps;
      api.ctx.caps = caps;
    }
  });
}

test('desktop Save adds a pending new label, and an invalid pending name blocks the save', async () => {
  const previous = saved;
  const before = structuredClone(saved);
  saved = { ...saved, label_definitions: [{ name: 'TV', download_dir: '/tv' }] };
  try {
    await settingsSheet();
    button('Labels').click();
    const name = fieldWithName('New label name');
    name.value = 'tv';
    button('Save').click();
    await new Promise(setImmediate);
    assert.match(root.textContent, /"tv" already exists/);
    assert.deepEqual(saved.label_definitions, [{ name: 'TV', download_dir: '/tv' }]);
    name.value = 'Movies';
    button('Save').click();
    await new Promise(setImmediate);
    assert.deepEqual(saved.label_definitions, [{ name: 'TV', download_dir: '/tv' }, { name: 'Movies', download_dir: null }]);
  } finally {
    button('Cancel')?.click();
    saved = previous ?? before;
  }
});

test('web Settings: Enter in the new-label folder adds the label and Save adds a pending one', async () => {
  const { invoke, caps } = api.transport;
  const session = { download_dir: '/downloads', allowed_dirs: ['/downloads'], label_definitions: [], label_definitions_editable: true };
  const updates = [];
  const web = await api.selectTransport({
    fetch: async (url, options) => {
      if (url === '/api/v1/info') return Response.json({ auth_required: true, logged_in: true });
      if (url.endsWith('/set_session_settings')) { updates.push(JSON.parse(options.body)); return Response.json(null); }
      return Response.json(session);
    },
    EventSource: class {}, location: { pathname: '/', replace() {} }, setTimeout, clearTimeout,
  });
  api.transport.invoke = web.invoke;
  api.transport.caps = web.caps;
  api.ctx.caps = web.caps;
  try {
    await webSettingsSheet();
    fieldWithName('New label name').value = 'TV';
    const folder = fieldWithName('Folder for the new label');
    folder.value = '/downloads/tv';
    let stopped = false;
    folder.dispatchEvent(Object.assign(new Event('keydown'), { key: 'Enter', preventDefault() {}, stopPropagation() { stopped = true; } }));
    assert.equal(stopped, true);
    assert.equal(fieldWithName('Folder for TV').value, '/downloads/tv');
    assert.equal(fieldWithName('New label name').value, '');
    fieldWithName('New label name').value = 'a,b';
    button('Save').click();
    await new Promise(setImmediate);
    assert.deepEqual(updates, []);
    assert.match(root.textContent, /cannot contain commas/);
    fieldWithName('New label name').value = 'Archive';
    button('Save').click();
    await new Promise(setImmediate);
    assert.deepEqual(updates, [{ label_definitions: [
      { name: 'TV', download_dir: '/downloads/tv' }, { name: 'Archive', download_dir: null },
    ] }]);
  } finally {
    button('Cancel')?.click();
    api.transport.invoke = invoke;
    api.transport.caps = caps;
    api.ctx.caps = caps;
  }
});

const flush = () => new Promise(setImmediate);

function changeField(name, value) {
  const field = fieldWithName(name);
  field.value = value;
  field.dispatchEvent(new Event('input'));
  return field;
}

function assertFolderError(field, message) {
  const alert = root.find((el) => el.id && el.id === field['aria-errormessage']);
  assert.equal(document.activeElement, field);
  assert.equal(field['aria-invalid'], 'true');
  assert.equal(alert?.role, 'alert');
  assert.equal(alert.hidden, false);
  assert.equal(alert.textContent, message);
  return alert;
}

const toasts = () => document.getElementById('toasts').children.length;

for (const [field, caption, status] of [
  ['download_dir', 'Default download folder', 400],
  ['incomplete_dir', 'Incomplete download folder', 422],
  ['label_download_dir', 'Folder for TV', 403],
]) {
  test(`web Settings keeps rejected ${caption} visible and lets the user correct it`, async (t) => {
    const session = {
      download_dir: '/downloads', incomplete_dir: '/downloads/staging', incomplete_dir_enabled: true,
      label_definitions_editable: true, label_definitions: [{ name: 'Archive' }, { name: 'TV' }],
    };
    const message = 'Choose a different folder.';
    const updates = [];
    await useHttpSheetTransport(t, (url, options) => {
      if (url.endsWith('/get_session_settings')) return Response.json(session);
      assert.ok(url.endsWith('/set_session_settings'));
      const update = JSON.parse(options.body);
      updates.push(update);
      if (updates.length === 1) {
        return Response.json({ error: message, field, ...(field === 'label_download_dir' ? { label: 'TV' } : {}) }, { status });
      }
      Object.assign(session, update);
      return Response.json(null);
    });
    t.after(() => button('Cancel')?.click());
    const toastCount = toasts();

    await webSettingsSheet();
    const input = changeField(caption, '/wrong');
    const [announce] = trackerCheckboxes();
    announce.checked = false;
    announce.dispatchEvent(new Event('change'));
    button('Save').click();
    await flush();
    assert.ok(button('Cancel'));
    assert.equal(button('Save').disabled, false);
    assert.equal(input.value, '/wrong');
    const alert = assertFolderError(input, message);
    assert.equal(toasts(), toastCount);

    if (field === 'label_download_dir') {
      const remove = root.find((el) => el['aria-label'] === 'Remove label Archive');
      remove.click();
      assert.equal(fieldWithName(caption), input);
      assert.equal(alert.hidden, false);
      assert.equal(input['aria-invalid'], 'true');
    }
    changeField(caption, '/downloads/corrected');
    assert.equal(alert.hidden, true);
    assert.equal(input['aria-invalid'], undefined);
    assert.equal(input['aria-errormessage'], undefined);
    button('Save').click();
    await flush();
    assert.equal(button('Cancel'), null);
    const savedFolder = field === 'label_download_dir'
      ? updates[1].label_definitions.find(({ name }) => name === 'TV').download_dir : updates[1][field];
    assert.equal(savedFolder, '/downloads/corrected');
    assert.equal(updates[1].announce_to_all_tiers, false);
    assert.equal(toasts(), toastCount);
  });
}

test('web Settings validates a missing incomplete folder inline before saving', async (t) => {
  let writes = 0;
  await useHttpSheetTransport(t, (url) => {
    if (url.endsWith('/get_session_settings')) {
      return Response.json({ download_dir: '/downloads', incomplete_dir_enabled: false });
    }
    writes++;
    return Response.json(null);
  });
  t.after(() => button('Cancel')?.click());
  const toastCount = toasts();
  await webSettingsSheet();
  const toggle = fieldWithName('Incomplete downloads');
  toggle.checked = true;
  toggle.dispatchEvent(new Event('change'));
  button('Save').click();
  const input = fieldWithName('Incomplete download folder');
  const alert = assertFolderError(input, 'Choose a folder for incomplete downloads.');
  assert.equal(toasts(), toastCount);
  assert.equal(writes, 0);

  toggle.checked = false;
  toggle.dispatchEvent(new Event('change'));
  assert.equal(alert.hidden, true);
  assert.equal(input.disabled, true);
  assert.equal(input['aria-invalid'], undefined);
});

test('web Settings keeps an unmapped save failure in the footer and clears it on retry', async (t) => {
  const message = 'Could not save settings. Check the server and try again.';
  let rejectRetry;
  let writes = 0;
  await useHttpSheetTransport(t, (url) => {
    if (url.endsWith('/get_session_settings')) return Response.json({ download_dir: '/downloads' });
    if (++writes === 1) return Response.json({ error: message }, { status: 422 });
    return new Promise((resolve) => { rejectRetry = resolve; });
  });
  t.after(() => button('Cancel')?.click());
  const toastCount = toasts();
  await webSettingsSheet();
  const input = changeField('Default download folder', '/downloads/movies');
  button('Save').click();
  await flush();
  const footer = root.find((el) => hasClass(el, 'sheet-foot'));
  const alert = footer.find((el) => el.role === 'alert');
  assert.equal(alert?.textContent, message);
  assert.equal(input['aria-invalid'], undefined);
  assert.equal(input.value, '/downloads/movies');
  assert.ok(button('Cancel'));
  assert.equal(toasts(), toastCount);

  button('Save').click();
  assert.equal(alert.textContent, '');
  assert.equal(button('Save').disabled, true);
  rejectRetry(Response.json(null));
  await flush();
  assert.equal(button('Cancel'), null);
});

test('web Settings closes after a successful save even if refreshing fails', async (t) => {
  const toastRoot = document.getElementById('toasts');
  t.mock.timers.enable({ apis: ['setTimeout'] });
  let writes = 0;
  await useHttpSheetTransport(t, (url) => {
    if (url.endsWith('/get_session_settings')) {
      return writes ? Response.json({ error: 'Server unavailable.' }, { status: 503 })
        : Response.json({ download_dir: '/downloads' });
    }
    writes++;
    return Response.json(null);
  });
  t.after(() => button('Cancel')?.click());
  await webSettingsSheet();
  changeField('Default download folder', '/downloads/movies');
  button('Save').click();
  await flush();
  assert.equal(writes, 1);
  assert.equal(button('Save'), null);
  assert.equal(toastRoot.children.at(-1)?.textContent, 'Settings saved, but could not refresh. Server unavailable.');
  t.mock.timers.tick(6000);
});

test('web Settings shows the alternative speed group and sends only the changed fields, never the mode', async () => {
  const { invoke, caps } = api.transport;
  const session = { download_dir: '/downloads', allowed_dirs: ['/downloads'], announce_to_all_tiers: true,
    announce_to_all_trackers: false, alt_speed_enabled: false, alt_speed_down: 50, alt_speed_up: 50,
    alt_speed_time_enabled: false, alt_speed_time_begin: 540, alt_speed_time_end: 1020, alt_speed_time_day: 127 };
  const updates = [];
  const web = await api.selectTransport({
    fetch: async (url, options) => {
      if (url === '/api/v1/info') return Response.json({ auth_required: true, logged_in: true });
      if (url.endsWith('/set_session_settings')) { updates.push(JSON.parse(options.body)); return Response.json(null); }
      return Response.json(session);
    },
    EventSource: class {}, location: { pathname: '/', replace() {} }, setTimeout, clearTimeout,
  });
  api.transport.invoke = web.invoke;
  api.transport.caps = web.caps;
  api.ctx.caps = web.caps;
  try {
    await webSettingsSheet();
    assertSettingsAssociations();
    assert.ok(root.find((el) => el.tag === 'h3' && el.textContent === 'Alternative speed limits'));
    assert.equal(fieldWithName('Alternative download limit').value, '50');
    assert.equal(fieldWithName('From').value, '09:00');
    assert.equal(fieldWithName('To').value, '17:00');
    assert.match(root.textContent, /Uses the host computer's local time\./);
    for (const day of ['Monday', 'Sunday']) assert.equal(fieldWithName(day).checked, true);
    // The tray toggled the mode while the sheet was open: Save must not send it.
    session.alt_speed_enabled = true;
    const up = fieldWithName('Alternative upload limit');
    up.value = '0';
    up.dispatchEvent(new Event('input'));
    button('Save').click();
    await flush();
    assert.deepEqual(updates, [{ alt_speed_up: 0 }]);

    await webSettingsSheet();
    const enable = fieldWithName('Schedule alternative speed limits');
    enable.checked = true;
    enable.dispatchEvent(new Event('change'));
    for (const day of ['Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday']) {
      const box = fieldWithName(day);
      box.checked = false;
      box.dispatchEvent(new Event('change'));
    }
    button('Save').click();
    await flush();
    assert.equal(updates.length, 1, 'no day selected: nothing is sent');
    assert.match(root.textContent, /at least one day/);
    const fri = fieldWithName('Friday');
    fri.checked = true;
    fri.dispatchEvent(new Event('change'));
    const end = fieldWithName('To');
    end.value = '06:00';
    end.dispatchEvent(new Event('input'));
    button('Save').click();
    await flush();
    assert.deepEqual(updates.at(-1), { alt_speed_time_enabled: true, alt_speed_time_end: 360, alt_speed_time_day: 32 });

    await webSettingsSheet();
    const bad = fieldWithName('From');
    bad.value = '';
    bad.dispatchEvent(new Event('input'));
    const on = fieldWithName('Schedule alternative speed limits');
    assert.equal(on.checked, false, 'the saved session was not changed by the mock');
    on.checked = true;
    on.dispatchEvent(new Event('change'));
    button('Save').click();
    await flush();
    assert.equal(updates.length, 2, 'an invalid time is rejected before sending');
  } finally {
    button('Cancel')?.click();
    api.transport.invoke = invoke;
    api.transport.caps = caps;
    api.ctx.caps = caps;
  }
});

test('web Settings hides the alternative group on a host without it', async () => {
  const { invoke, caps } = api.transport;
  const web = await api.selectTransport({
    fetch: async (url) => (url === '/api/v1/info' ? Response.json({ auth_required: true, logged_in: true })
      : Response.json({ download_dir: '/downloads', allowed_dirs: [] })),
    EventSource: class {}, location: { pathname: '/', replace() {} }, setTimeout, clearTimeout,
  });
  api.transport.invoke = web.invoke;
  api.transport.caps = web.caps;
  api.ctx.caps = web.caps;
  try {
    await webSettingsSheet();
    assert.equal(root.find((el) => el.tag === 'h3' && el.textContent === 'Alternative speed limits'), null);
  } finally {
    button('Cancel')?.click();
    api.transport.invoke = invoke;
    api.transport.caps = caps;
    api.ctx.caps = caps;
  }
});

test('desktop Bandwidth Settings edits the alternative limits and schedule and keeps the mode', async () => {
  const before = saved;
  const writesBefore = writes.length;
  saved = { ...structuredClone(saved), manual_alt_enabled: true,
    alternative_limits: { download_kib: 49, upload_kib: 49 },
    speed_schedule: { enabled: false, begin_minute: 540, end_minute: 1020, days: 127 } };
  try {
    await settingsSheet();
    button('Bandwidth').click();
    assertSettingsAssociations();
    assert.ok(root.find((el) => el.tag === 'h3' && el.textContent === 'Alternative speed limits'));
    assert.match(root.textContent, /Uses the host computer's local time\./);
    const down = fieldWithName('Alternative download limit');
    down.value = '200';
    down.dispatchEvent(new Event('input'));
    const enable = fieldWithName('Schedule alternative speed limits');
    enable.checked = true;
    enable.dispatchEvent(new Event('change'));
    const mon = fieldWithName('Monday');
    mon.checked = false;
    mon.dispatchEvent(new Event('change'));
    button('Save').click();
    await flush();
    assert.equal(writes.length, writesBefore + 1);
    const { settings } = writes.at(-1);
    assert.deepEqual(settings.alternative_limits, { download_kib: 200, upload_kib: 49 });
    assert.deepEqual(settings.speed_schedule, { enabled: true, begin_minute: 540, end_minute: 1020, days: 125 });
    assert.equal(settings.manual_alt_enabled, true);
    assert.equal(writes.at(-1).baseline.speed_schedule.enabled, false);

    saved = { ...saved, speed_schedule: { ...saved.speed_schedule } };
    await settingsSheet();
    button('Bandwidth').click();
    for (const day of ['Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday']) {
      const box = fieldWithName(day);
      box.checked = false;
      box.dispatchEvent(new Event('change'));
    }
    button('Save').click();
    await flush();
    assert.equal(writes.length, writesBefore + 1, 'an enabled schedule with no day is rejected');
    assert.match(root.textContent, /at least one day/);
  } finally {
    button('Cancel')?.click();
    saved = before;
  }
});
