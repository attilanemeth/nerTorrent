// SOCKS5 / HTTP CONNECT proxy form shared by the desktop and the browser Settings sheets.
//
// The backend contract (desktop `get_settings().engine.proxy`, web `get_session_settings().proxy`):
//   view   = {kind, host, port, username, password_set, peers, trackers, web_seeds, force_proxy}
//   update = {kind?, host?, port?, username?, password?, clear_password?, peers?, trackers?,
//             web_seeds?, force_proxy?}   (desktop `proxyUpdate`, web `proxy_update`)
// The password is never returned. An omitted or empty `password` keeps the saved one, and a
// saved password cannot follow a changed type, host or port unless it is retyped or cleared.
// The password lives only in the form draft; it is never copied to `ctx` or storage.

import { h, setText } from './util.js';

export const PROXY_KINDS = [['none', 'Off'], ['socks5', 'SOCKS5'], ['http', 'HTTP CONNECT']];
const MAX_CREDENTIAL_BYTES = 255;
const MAX_HOST_LENGTH = 253;

const utf8Length = (text) => new TextEncoder().encode(text).length;

/** Form draft for a proxy view from the backend. `password` holds only what the user typed. */
export function proxyDraft(view) {
  return {
    kind: view?.kind ?? 'none',
    host: view?.host ?? '',
    port: view?.port ? String(view.port) : '',
    username: view?.username ?? '',
    password: '',
    passwordSet: !!view?.password_set,
    clearPassword: false,
    peers: view?.peers !== false,
    trackers: view?.trackers !== false,
    webSeeds: view?.web_seeds !== false,
    force: !!view?.force_proxy,
  };
}

/** Parses the port field; null when it is not a whole number in 1..65535. */
export function parseProxyPort(text) {
  const s = String(text).trim();
  if (!/^\d{1,5}$/.test(s)) return null;
  const n = Number(s);
  return n >= 1 && n <= 65535 ? n : null;
}

function ipv6(text) {
  if (!text.includes(':') || !/^[0-9a-f:.]+$/i.test(text)) return false;
  try { new URL(`http://[${text}]/`); return true; } catch { return false; }
}

/** Error for a proxy host (name, IPv4 or IPv6, no scheme, path, user info or port), or ''. */
export function proxyHostError(input) {
  const host = input.trim();
  const bad = 'Enter a host name or IP address, without a scheme, path or port.';
  if (host === '') return 'Enter the proxy host.';
  if (host.startsWith('[')) return host.endsWith(']') && ipv6(host.slice(1, -1)) ? '' : bad;
  if (ipv6(host)) return '';
  if (host.length > MAX_HOST_LENGTH) return bad;
  const labels = (host.endsWith('.') ? host.slice(0, -1) : host).split('.');
  return labels.every((l) => /^[A-Za-z0-9_](?:[A-Za-z0-9_-]{0,61}[A-Za-z0-9_])?$/.test(l)) ? '' : bad;
}

function credentialError(name, value) {
  const bytes = utf8Length(value);
  if (bytes < 1 || bytes > MAX_CREDENTIAL_BYTES) return `The ${name} must be 1 to ${MAX_CREDENTIAL_BYTES} bytes.`;
  // eslint-disable-next-line no-control-regex
  if (/[\u0000-\u001f\u007f]/.test(value)) return `The ${name} cannot contain control characters.`;
  return '';
}

/**
 * Validation errors by field (`host`, `port`, `username`, `password`, `force`, `binding`);
 * empty when the draft can be saved. `restricted` is whether a network interface is selected.
 */
export function validateProxy(draft, baseline, restricted = false) {
  const errors = {};
  if (draft.kind === 'none') return errors;
  const host = proxyHostError(draft.host);
  if (host) errors.host = host;
  if (parseProxyPort(draft.port) === null) errors.port = 'Port must be 1–65535.';
  const keepsPassword = draft.passwordSet && !draft.clearPassword;
  const hasPassword = !draft.clearPassword && (draft.password !== '' || keepsPassword);
  const hasUsername = !draft.clearPassword && draft.username !== '';
  if (hasUsername !== hasPassword) {
    errors[hasUsername ? 'password' : 'username'] = hasUsername
      ? 'Enter the password for this username.' : 'Enter the username for this password.';
  } else if (hasUsername) {
    const user = credentialError('username', draft.username);
    if (user) errors.username = user;
    else if (draft.username.includes(':')) errors.username = 'The username cannot contain a colon.';
    if (draft.password !== '') {
      const pass = credentialError('password', draft.password);
      if (pass) errors.password = pass;
    }
  }
  const redirected = draft.kind !== baseline.kind || draft.host.trim() !== baseline.host
    || parseProxyPort(draft.port) !== parseProxyPort(baseline.port);
  if (!errors.password && !errors.host && !errors.port && baseline.passwordSet && keepsPassword
    && draft.password === '' && redirected) {
    errors.password = 'Enter the password again or clear the saved credentials to use another proxy server.';
  }
  if (restricted) errors.binding = 'A proxy cannot be combined with a selected network interface. Choose Any interface first.';
  return errors;
}

/** The first message of {@link validateProxy}, or ''. */
export const firstProxyError = (errors) => Object.values(errors)[0] ?? '';

/** The changed proxy fields as a backend update, or undefined when nothing changed. */
export function proxyUpdate(draft, baseline) {
  const update = {};
  if (draft.kind !== baseline.kind) update.kind = draft.kind;
  if (draft.host.trim() !== baseline.host) update.host = draft.host.trim();
  const port = parseProxyPort(draft.port);
  if (port !== null && port !== parseProxyPort(baseline.port)) update.port = port;
  if (draft.clearPassword && (baseline.passwordSet || baseline.username !== '')) update.clear_password = true;
  else {
    if (draft.username !== baseline.username) update.username = draft.username;
    if (draft.password !== '') update.password = draft.password;
  }
  if (draft.peers !== baseline.peers) update.peers = draft.peers;
  if (draft.trackers !== baseline.trackers) update.trackers = draft.trackers;
  if (draft.webSeeds !== baseline.webSeeds) update.web_seeds = draft.webSeeds;
  // Turning the proxy off switches force mode off in the backend.
  if (draft.force !== baseline.force && draft.kind !== 'none') update.force_proxy = draft.force;
  return Object.keys(update).length ? update : undefined;
}

/** Clears what the user typed once it has been saved or the sheet closed. */
export function wipeProxyPassword(draft) {
  draft.password = '';
}

/**
 * The proxy rows for a Settings sheet. `row(caption, control, note, field)` builds a settings
 * row, `restricted()` tells whether a network interface is selected, and `onChange()` runs after
 * every edit so the sheet can update its Save button. Returns `{nodes, refresh}`.
 */
export function proxySection({ draft, baseline, row, restricted = () => false, restartNote, insecure = false, onChange }) {
  const message = h('div', { class: 'err-text', role: 'alert' });
  const fields = {};
  const text = (key, attrs) => {
    const input = h('input', {
      class: 'field', type: 'text', value: draft[key], spellcheck: 'false', autocapitalize: 'off', ...attrs,
      oninput: (e) => { draft[key] = e.target.value; refresh(); },
    });
    fields[key] = input;
    return input;
  };
  const check = (key) => {
    const input = h('input', { type: 'checkbox', checked: draft[key], onchange: (e) => { draft[key] = e.target.checked; refresh(); } });
    fields[key] = input;
    return input;
  };
  const kind = h('select', { class: 'field proxy-kind', onchange: (e) => { draft.kind = e.target.value; refresh(); } },
    PROXY_KINDS.map(([value, label]) => h('option', { value, selected: draft.kind === value }, label)));
  const host = text('host', { autocomplete: 'off', placeholder: 'proxy.example.com' });
  const port = text('port', { autocomplete: 'off', inputmode: 'numeric', maxLength: 5 });
  const username = text('username', { autocomplete: 'off' });
  const password = h('input', {
    class: 'field', type: 'password', value: draft.password, autocomplete: 'new-password',
    spellcheck: 'false', oninput: (e) => { draft.password = e.target.value; refresh(); },
  });
  const canClear = baseline.passwordSet || baseline.username !== '';
  const clear = canClear ? h('input', {
    type: 'checkbox', checked: draft.clearPassword,
    onchange: (e) => {
      draft.clearPassword = e.target.checked;
      if (draft.clearPassword) { draft.username = ''; draft.password = ''; username.value = ''; password.value = ''; }
      refresh();
    },
  }) : null;
  const peers = check('peers');
  const trackers = check('trackers');
  const webSeeds = check('webSeeds');
  const force = check('force');
  const forceNote = h('p', { class: 'psec-note' },
    'Without Force proxy, UDP trackers, DHT, local discovery, uTP and port forwarding may still connect directly. '
    + 'With it, they and incoming connections are turned off so nothing bypasses the proxy.');
  const nodes = [
    h('p', { class: 'psec-note' }, restartNote),
    insecure ? h('p', { class: 'psec-note' }, 'This page is not using HTTPS, so a proxy password you type is sent unencrypted.') : null,
    row('Proxy type', kind),
    row('Host', host),
    row('Port', port),
    row('Username', username),
    row('Password', password, draft.passwordSet ? 'A password is saved. Leave empty to keep it.' : null),
    clear ? row('Clear saved credentials', clear) : null,
    row('Peer connections', peers),
    row('HTTP(S) trackers', trackers),
    row('Web seeds', webSeeds),
    row('Force proxy', force, 'Send everything through the proxy or nothing.'),
    forceNote,
    message,
  ];
  function refresh() {
    const active = draft.kind !== 'none';
    const errors = validateProxy(draft, baseline, restricted());
    for (const input of [host, port]) input.disabled = !active;
    const creds = !active || draft.clearPassword;
    username.disabled = password.disabled = creds;
    if (clear) clear.disabled = !active;
    force.disabled = !active;
    // Force mode shows every traffic switch on without losing the user's own choices.
    for (const [input, key] of [[peers, 'peers'], [trackers, 'trackers'], [webSeeds, 'webSeeds']]) {
      input.disabled = !active || draft.force;
      input.checked = draft.force && active ? true : draft[key];
    }
    force.checked = active && draft.force;
    for (const [key, input] of [['host', host], ['port', port], ['username', username], ['password', password]]) {
      input.setAttribute('aria-invalid', String(!!errors[key]));
      input.setAttribute('aria-describedby', 'proxy-error');
    }
    password.placeholder = draft.passwordSet && !draft.clearPassword ? 'Saved' : '';
    message.id = 'proxy-error';
    setText(message, firstProxyError(errors));
    message.hidden = !firstProxyError(errors);
    onChange(errors);
  }
  refresh();
  return { nodes: nodes.filter(Boolean), refresh, errors: () => validateProxy(draft, baseline, restricted()) };
}
