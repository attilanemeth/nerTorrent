import assert from 'node:assert/strict';
import { test } from 'node:test';

import { networkAddressError, networkInterfaceOptions, networkInterfaceUpdate, networkStatus, validNetworkAddress } from '../network-interface.js';

test('options label tunnel interfaces and keep the configured missing interface', () => {
  const interfaces = [
    { name: 'en0', addresses: ['192.168.1.20', 'fd00::2'] },
    ...['utun4', 'tun1', 'wg0', 'tap0', 'ppp0', 'ipsec0'].map((name) => ({ name, addresses: ['10.8.0.2'] })),
    { name: 'en1', addresses: [] },
  ];
  assert.deepEqual(networkInterfaceOptions(interfaces, { interface: 'wg-work' }, true), [
    ['any', 'Any interface (default)'],
    ['interface:en0', 'en0 · 192.168.1.20'],
    ...interfaces.slice(1, -1).map(({ name }) => [`interface:${name}`, `${name} · 10.8.0.2 (VPN)`]),
    ['interface:en1', 'en1'],
    ['interface:wg-work', 'wg-work (not available)'],
    ['address', 'Specific address…'],
  ]);
  assert.deepEqual(networkInterfaceOptions(interfaces, { interface: 'wg-work' }, false), [['any', 'Any interface']]);
});

test('address validation accepts only IPv4 and IPv6 literals', () => {
  for (const address of [' 10.8.0.2 ', '2001:DB8::5', '::1', 'fd00:1:2:3:4:5:6:7',
    '223.255.255.1', '240.0.0.1', 'fe8::1', 'ff::1', 'fec0::1', 'fe7f::1']) {
    assert.ok(validNetworkAddress(address), address);
  }
  for (const address of ['', 'example.com', '192.168.1', '10.08.0.2', '10.8.0.256', '[::1]', '::1/128',
    'fe80::1%wg0', '2001::a::1', 'http://10.8.0.2', '10.8.0.2:80', '::ffff:192.0.002.1']) {
    assert.equal(networkAddressError(address), 'Enter an IPv4 or IPv6 address.', address);
  }
});

test('new specific-address settings reject unusable source literals', () => {
  for (const address of ['0.0.0.0', '0:0:0:0:0:0:0:0', '169.254.1.2', 'fe80::1', 'FEBF:0:0:0:0:0:0:1',
    '::ffff:192.0.2.1', '0:0:0:0:0:FFFF:c000:201', '224.0.0.1', '239.255.255.255', 'ff02::1', '255.255.255.255']) {
    assert.equal(networkInterfaceUpdate('any', 'address', address, true), null, address);
    assert.match(networkAddressError(address), /Choose a local unicast IP address/, address);
  }
});

test('settings updates preserve unchanged and read-only bindings', () => {
  const configured = { interface: 'gone' };
  assert.equal(networkInterfaceUpdate(configured, 'interface:gone', '', true), undefined);
  assert.equal(networkInterfaceUpdate(configured, 'any', '', true), 'any');
  assert.deepEqual(networkInterfaceUpdate('any', 'interface:wg0', '', true), { interface: 'wg0' });
  assert.deepEqual(networkInterfaceUpdate(configured, 'address', ' fd00::2 ', true), { address: 'fd00::2' });
  assert.equal(networkInterfaceUpdate(configured, 'address', 'bad', true), null);
  assert.equal(networkInterfaceUpdate(configured, 'any', '', false), undefined);
});

test('live binding status and badge follow the running interface and clear after recovery', () => {
  const network_binding = { interface: 'utun4', address: '10.8.0.2' };
  const down = { network_interface_unavailable: true, network_binding };
  assert.deepEqual(networkStatus(down), {
    state: 'unavailable', text: 'utun4 is unavailable — all traffic is paused', badge: 'VPN down: traffic paused',
  });
  assert.deepEqual(networkStatus({ network_binding }), {
    state: 'connected', text: 'Connected through utun4 (10.8.0.2)',
  });
  assert.equal(networkStatus({ ...down, network_binding: { interface: 'en0' } }).badge, 'Network interface down: traffic paused');
  assert.deepEqual(networkStatus({ ...down, network_binding: { address: 'fd00::2' } }), {
    state: 'unavailable', text: 'fd00::2 is unavailable — all traffic is paused', badge: 'Network interface down: traffic paused',
  });
  assert.deepEqual(networkStatus({}), {});
});

test('disconnection makes both connected and paused bindings unknown', () => {
  const network_binding = { interface: 'utun4', address: '10.8.0.2' };
  for (const network_interface_unavailable of [false, true]) {
    assert.deepEqual(networkStatus({ network_binding, network_interface_unavailable }, 'reconnecting'), {
      state: 'unknown', text: 'Network binding status is unknown while disconnected.',
    });
  }
});
