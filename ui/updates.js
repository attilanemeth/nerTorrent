import { initialUpdateNotice, updateNotice, visibleUpdate } from './update-state.js';
import { fmtBytes, h, setText, toast } from './util.js';

/** Connects the desktop notice to the Rust updater commands. */
export async function startUpdates(root, { invoke, listen, channel }) {
  let state = initialUpdateNotice;
  const title = h('span', { role: 'status' });
  const message = h('span', { class: 'muted', role: 'status' });
  const bytes = h('span', { class: 'muted num' });
  const progress = h('progress', { 'aria-label': 'Update download progress' });
  const install = h('button', { type: 'button', class: 'btn primary', onclick: installUpdate });
  const later = h('button', { type: 'button', class: 'btn', onclick: dismiss }, 'Later');
  root.append(title, message, progress, bytes, h('div', { class: 'update-actions' }, install, later));

  function dispatch(action) {
    const next = updateNotice(state, action);
    if (state === next) return;
    state = next;
    const offer = visibleUpdate(state);
    const hadFocus = root.contains(document.activeElement);
    root.hidden = !offer;
    if (!offer) {
      if (hadFocus) document.getElementById('viewport').focus();
      return;
    }
    const busy = state.phase === 'installing';
    const confirm = state.phase === 'confirm';
    const download = busy && state.progress?.phase === 'downloading' ? state.progress : null;
    setText(title, `nerTorrent ${offer.version} is available`);
    setText(message, !offer.can_install ? 'Update with your package manager (sudo apt upgrade)'
      : confirm ? 'Active downloads will be interrupted while nerTorrent restarts.'
        : busy ? (state.progress?.phase === 'applying' ? 'Installing update…' : 'Downloading update…') : '');
    message.hidden = !message.textContent;
    install.hidden = busy || !offer.can_install;
    later.hidden = busy;
    setText(install, confirm ? 'Confirm install and restart' : 'Install and restart');
    progress.hidden = bytes.hidden = !download;
    if (download) {
      if (download.total > 0) {
        progress.max = download.total;
        progress.value = download.received;
      } else {
        progress.removeAttribute('value');
      }
      setText(bytes, fmtBytes(download.received) + (download.total > 0 ? ` / ${fmtBytes(download.total)}` : ''));
    }
    if (busy && hadFocus) root.focus();
    else if (!busy && document.activeElement === root && !install.hidden) install.focus();
  }

  async function installUpdate() {
    const offer = visibleUpdate(state);
    if (!offer?.can_install || state.phase === 'installing') return;
    const { version } = offer;
    const confirmed = state.phase === 'confirm';
    const installing = () => state.offer?.version === version && state.phase === 'installing';
    dispatch({ type: 'install' });
    try {
      const reply = await invoke('update_install', {
        version, confirmed,
        progress: channel((progress) => { if (installing()) dispatch({ type: 'progress', progress }); }),
      });
      if (reply === 'confirm' && installing()) dispatch({ type: 'confirm' });
    } catch (error) {
      if (!installing()) return;
      dispatch({ type: 'retry' });
      if (state.manual) toast(String(error), true);
    }
  }

  function dismiss() {
    const offer = visibleUpdate(state);
    if (!offer || state.phase === 'installing') return;
    invoke('update_dismiss', { version: offer.version }).catch(() => {});
    dispatch({ type: 'later' });
  }

  let received = false;
  try {
    await listen('desktop-update', ({ payload }) => {
      received = true;
      dispatch({ type: 'offer', offer: payload });
    });
    const offer = await invoke('update_status');
    if (!received) dispatch({ type: 'offer', offer });
  } catch { /* Check now remains available. */ }

  return {
    async checkNow() {
      const offer = await invoke('update_check');
      dispatch({ type: 'offer', offer, manual: true });
      return offer;
    },
  };
}
