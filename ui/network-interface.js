import { h, setText } from './util.js';

const ANY = 'any';
const ADDRESS = 'address';
const INTERFACE = 'interface:';
const vpn = (name) => /^(?:utun|tun|wg|tap|ppp|ipsec)/i.test(name ?? '');
const optionValue = (binding) => binding?.interface != null ? INTERFACE + binding.interface
  : binding?.address != null ? ADDRESS : ANY;

export function networkInterfaceOptions(interfaces, binding, supported, selectedName) {
  const options = [[ANY, supported ? 'Any interface (default)' : 'Any interface']];
  if (!supported) return options;
  for (const { name, addresses } of interfaces ?? []) {
    options.push([INTERFACE + name, name + (addresses[0] ? ` · ${addresses[0]}` : '') + (vpn(name) ? ' (VPN)' : '')]);
  }
  for (const name of new Set([binding?.interface, selectedName])) {
    if (name != null && !interfaces?.some((entry) => entry.name === name)) {
      options.push([INTERFACE + name, interfaces ? `${name} (not available)` : name]);
    }
  }
  options.push([ADDRESS, 'Specific address…']);
  return options;
}

function isIpv4(address) {
  const octets = address.split('.');
  return octets.length === 4 && octets.every((n) => /^(?:0|[1-9][0-9]{0,2})$/.test(n) && Number(n) <= 255);
}

const addressSyntaxError = 'Enter an IPv4 or IPv6 address.';
const addressSourceError = 'Choose a local unicast IP address. Unspecified, link-local, IPv4-mapped IPv6, multicast and broadcast addresses cannot be selected.';

export function networkAddressError(input) {
  const address = input.trim();
  if (isIpv4(address)) {
    const [first, second] = address.split('.').map(Number);
    const unusable = address === '0.0.0.0' || address === '255.255.255.255'
      || (first === 169 && second === 254) || (first >= 224 && first <= 239);
    return unusable ? addressSourceError : '';
  }
  if (!address.includes(':') || !/^[0-9a-f:.]+$/i.test(address)) return addressSyntaxError;
  // The URL parser canonicalizes equivalent IPv6 literals, including dotted IPv4 suffixes.
  try {
    const ip = new URL(`http://[${address}]/`).hostname.slice(1, -1);
    const unusable = ip === '::' || ip.startsWith('::ffff:') || /^(?:fe[89ab][0-9a-f]|ff[0-9a-f]{2}):/.test(ip);
    return unusable ? addressSourceError : '';
  } catch { return addressSyntaxError; }
}

export function validNetworkAddress(input) {
  return networkAddressError(input) === '';
}

/** Returns the changed setting, undefined for no edit, or null for an invalid address. */
export function networkInterfaceUpdate(binding, value, input, editable) {
  if (!editable) return undefined;
  if (value === ADDRESS) {
    const address = input.trim();
    if (binding?.address === address) return undefined;
    return validNetworkAddress(address) ? { address } : null;
  }
  if (value === optionValue(binding)) return undefined;
  return value === ANY ? ANY : { interface: value.slice(INTERFACE.length) };
}

export function networkStatus(status, connection) {
  if (connection === 'reconnecting') return { state: 'unknown', text: 'Network binding status is unknown while disconnected.' };
  const { interface: name, address } = status?.network_binding ?? {};
  if (status?.network_interface_unavailable) {
    return {
      state: 'unavailable',
      text: `${name ?? address ?? 'Network interface'} is unavailable — all traffic is paused`,
      badge: vpn(name) ? 'VPN down: traffic paused' : 'Network interface down: traffic paused',
    };
  }
  if (name && address) return { state: 'connected', text: `Connected through ${name} (${address})` };
  return {};
}

export function networkInterfacePicker({ binding, supported, editable, platform, note, onEdit, onRetry }) {
  const selection = h('select', {
    id: 'network-interface', class: 'field', 'aria-label': 'Network interface',
    'aria-describedby': 'network-interface-hint network-interface-list-state',
  });
  const address = h('input', {
    id: 'network-address', class: 'field', type: 'text', value: binding?.address ?? '',
    spellcheck: 'false', autocomplete: 'off', autocapitalize: 'off', maxLength: 45,
    'aria-label': 'IP address', 'aria-describedby': 'network-address-error',
  });
  const addressError = h('small', { id: 'network-address-error', class: 'err', role: 'status' });
  const addressField = h('div', { class: 'fld' }, h('label', { htmlFor: 'network-address' }, 'IP address'), address, addressError);
  const listState = h('small', { id: 'network-interface-list-state', class: 'muted', role: 'status' });
  const retry = h('button', { type: 'button', class: 'btn', onclick: onRetry }, 'Retry');
  const statusText = h('div', { role: 'status', class: 'network-status' });
  const node = h('div', { class: 'fld network-picker' },
    h('label', { htmlFor: 'network-interface' }, 'Network interface'), selection,
    h('small', { id: 'network-interface-hint', class: 'muted' }, supported
      ? 'All peer, tracker, DHT and web-seed traffic uses only this interface. If it goes down, nertorrent stops all traffic until it comes back — it never falls back to another network.'
      : platform === 'windows' ? 'Not available on Windows: traffic cannot be pinned to one interface there.'
        : 'Traffic cannot be pinned to one interface on this platform.'),
    addressField,
    listState, retry, statusText,
    supported && note ? h('p', { class: 'psec-note' }, note) : null,
  );
  let value = supported ? optionValue(binding) : ANY;
  const update = () => networkInterfaceUpdate(binding, value, address.value, supported && editable);
  function drawEdit() {
    const error = value === ADDRESS && editable && address.value.trim() !== binding?.address
      ? networkAddressError(address.value) : '';
    addressField.hidden = value !== ADDRESS;
    address.disabled = !editable || addressField.hidden;
    address.setAttribute('aria-invalid', String(!!error));
    setText(addressError, error);
    onEdit({ restricted: value !== ANY, invalid: !!error });
  }
  selection.addEventListener('change', () => { value = selection.value; drawEdit(); });
  address.addEventListener('input', drawEdit);
  function drawList(interfaces, loading = false, failed = false) {
    const name = value.startsWith(INTERFACE) ? value.slice(INTERFACE.length) : undefined;
    selection.replaceChildren(...networkInterfaceOptions(interfaces, binding, supported, name)
      .map(([value, text]) => h('option', { value }, text)));
    selection.value = value;
    selection.disabled = !supported || !editable || (loading && !interfaces);
    setText(listState, loading ? 'Loading interfaces…' : failed ? 'Could not list network interfaces.' : '');
    retry.hidden = !failed;
  }
  drawList(null, supported);
  return {
    node, update, drawEdit, drawList,
    setStatus({ state, text }) {
      statusText.className = state ? `network-status ${state}` : 'network-status';
      setText(statusText, text);
    },
  };
}
