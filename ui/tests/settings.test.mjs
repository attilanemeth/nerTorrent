import assert from 'node:assert/strict';
import { test } from 'node:test';

import { installSheetDom } from './fixtures/sheet-dom.js';

const root = installSheetDom();
globalThis.window = new EventTarget();

let saved = { appearance: 'system', download_dir: '/downloads',
  engine: { announce_to_all_tiers: true, announce_to_all_trackers: false },
  limits: { download_kib: 1024, upload_kib: null },
  queue: { active_downloads: 8, active_seeds: 20, active_checking: 1, active_limit: 500 },
  seeding: { ratio_milli: 1500, seed_time_secs: 3600, action_on_reach: 'pause' },
  notify_download_finished: true };
const writes = [];
const goalWrites = [];
let goalView;
let interfaceRequests = 0;
const interfaces = [{ name: 'wg0', addresses: ['10.8.0.2'] }];
let desktopInterfaces = interfaces;
globalThis.__TAURI__ = {
  core: { invoke: async (cmd, args) => {
    switch (cmd) {
      case 'get_settings': return structuredClone(saved);
      case 'get_network_interfaces': interfaceRequests += 1; return desktopInterfaces;
      case 'get_torrent_settings': return { seeding_goals: structuredClone(goalView) };
      case 'set_seeding_goals': goalWrites.push(structuredClone(args)); return;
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
      assert.equal(fieldName(field), caption.textContent);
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
  const session = { download_dir: '/downloads', announce_to_all_tiers: true, announce_to_all_trackers: false };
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
    trackers.checked = true;
    trackers.dispatchEvent(new Event('change'));
    button('Save').click();
    await new Promise(setImmediate);
    assert.deepEqual(updates, [{ announce_to_all_trackers: true }]);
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
