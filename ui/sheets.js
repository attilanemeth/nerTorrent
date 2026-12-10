// Modal sheets: add torrent, add link, remove, create torrent, limits, seeding goals, labels, settings.

import { formatTrackerTiers, trackerDraft } from './tracker-editor.js';
import { addFileTree, addPagedFileTable, fileCount, textButton } from './add-file-tree.js';
import { magnetAdd } from './add-magnet.js';
import { addTorrent, applyTheme, ctx, dialog, errText, fetchTorrentUrl, invoke, listen, previewTorrent, torrentSelectionSummary, transport } from './api.js';
import { previewSelection, selectionSubmission } from './file-selection.js';
import { addLabels, labelChips, planLabelEdits } from './filter.js';
import { icon } from './icons.js';
import { previewChanged } from './preview-pagination.js';
import { networkInterfacePicker, networkStatus } from './network-interface.js';
import { NO_TLS_HINT, addDir, buildPayload, canEnable, draftFromState, enableHint, isDirty, parsePort, removeDir, statusOf, validate } from './remote.js';
import { basename, dirname, fmtBytes, fmtGoals, h, seedTimeParts, toast } from './util.js';
import { goalsFromSession, goalsToSession, loadWebSettings, pathChoices, readAppearance, rememberPath, saveAppearance } from './webprefs.js';

const root = document.getElementById('sheet-root');
const app = document.getElementById('app');
const stack = [];
let opening = false; // a sheet's settings are loading: ignore a second open

const FOCUSABLE = ':is(button, input, select, textarea, [tabindex]):not(:disabled):not([tabindex="-1"])';

export function sheetOpen() {
  return stack.length > 0;
}

async function openWithWebSettings(show) {
  if (opening || sheetOpen()) return;
  opening = true;
  try {
    await loadWebSettings(invoke, ctx);
  } catch (e) {
    toast(errText(e), true);
    return;
  } finally {
    opening = false;
  }
  if (!sheetOpen()) show();
}

/**
 * Opens a modal sheet. `buttons` is [{label, kind, action(ctl)}]; the last one with kind
 * 'primary' (or 'danger') is the default for Enter. Returns a controller.
 */
export function openSheet({ title, subtitle, width = '', body, buttons, focus, onCancel, onClose, message }) {
  const invoker = document.activeElement;
  const scrim = h('div', { class: 'scrim' });
  const msg = h('span', { class: 'msg' }, message ?? '');
  const foot = h('div', { class: 'sheet-foot' });
  const titleId = `sheet-title-${stack.length}`;
  const sub = h('p', { class: 'sub', hidden: !subtitle, title: subtitle }, subtitle);
  const sheet = h('div', { class: `sheet ${width}`, role: 'dialog', 'aria-modal': 'true', 'aria-labelledby': titleId },
    h('h2', { id: titleId }, title), sub,
    h('div', { class: 'sheet-body' }, body), foot);
  scrim.append(sheet);
  const ctl = {
    el: sheet, foot, busy: false, msg,
    close(next) {
      const i = stack.indexOf(ctl);
      if (i < 0) return;
      stack.splice(i, 1);
      onClose?.();
      scrim.remove();
      if (!stack.length) { app.inert = false; }
      if (invoker && document.contains(invoker) && !invoker.disabled) invoker.focus();
      else document.getElementById('viewport').focus();
      // Give a replacement sheet priority over queued OS open requests.
      next?.();
      if (!sheetOpen()) root.dispatchEvent(new Event('sheets-closed'));
    },
    setButtons(list) {
      foot.replaceChildren(msg);
      ctl.defaultBtn = null;
      for (const b of list) {
        const el = h('button', { class: `btn ${b.kind ?? ''}`, type: 'button', onclick: () => b.action(ctl, el) }, b.label);
        el.disabled = !!b.disabled;
        if (b.kind === 'primary' || b.kind === 'danger') ctl.defaultBtn = el;
        foot.append(el);
      }
    },
    cancel() {
      if (ctl.busy) return;
      if (onCancel) onCancel(ctl); else ctl.close();
    },
    setSubtitle(t) { sub.textContent = sub.title = t; sub.hidden = !t; },
    setMessage(t) { msg.textContent = t; },
  };
  ctl.setButtons(buttons);
  scrim.addEventListener('mousedown', (e) => { if (e.target === scrim) ctl.cancel(); });
  scrim.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') { e.preventDefault(); e.stopPropagation(); ctl.cancel(); return; }
    if (e.key === 'Enter' && !e.isComposing && ctl.defaultBtn && !ctl.defaultBtn.disabled) {
      const t = e.target;
      if (!(t instanceof HTMLTextAreaElement) && !(t instanceof HTMLButtonElement) && !(t instanceof HTMLSelectElement)) {
        e.preventDefault();
        // Commit the focused field first: blur fires its `change`, which updates drafts.
        if (t instanceof HTMLInputElement) { t.blur(); t.focus(); }
        ctl.defaultBtn.click();
      }
    }
    if (e.key === 'Tab') {
      const els = [...sheet.querySelectorAll(FOCUSABLE)].filter((x) => x.offsetParent !== null);
      if (!els.length) return;
      const first = els[0], last = els[els.length - 1];
      if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last.focus(); }
      else if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus(); }
    }
  });
  stack.push(ctl);
  app.inert = true;
  root.append(scrim);
  const f = typeof focus === 'string' ? sheet.querySelector(focus) : focus;
  (f ?? sheet.querySelector(FOCUSABLE))?.focus();
  return ctl;
}

let listSeq = 0;

/** Browsers cannot list server folders: a text field with a datalist of known paths instead. */
function folderField(initial, label = 'Save to') {
  const input = h('input', { class: `field${ctx.caps.nativeDialogs ? ' ro' : ''}`, readOnly: ctx.caps.nativeDialogs, value: initial, 'aria-label': label });
  let choices = null;
  if (!ctx.caps.nativeDialogs) {
    const id = `paths-${++listSeq}`;
    input.setAttribute('list', id);
    input.setAttribute('autocomplete', 'off');
    input.spellcheck = false;
    choices = h('datalist', { id }, pathChoices(ctx.settings, [...ctx.rowPaths]).map((p) => h('option', { value: p })));
  }
  const browse = h('button', {
    class: 'btn', type: 'button', hidden: !ctx.caps.nativeDialogs,
    onclick: async () => {
      const p = await dialog.open({ directory: true, defaultPath: input.value || undefined, title: label });
      if (typeof p === 'string') { input.value = p; input.dispatchEvent(new Event('change')); }
    },
  }, 'Browse…');
  return { input, browse, node: h('div', { class: 'fld' }, h('label', {}, label), h('div', { class: 'hrow' }, input, browse, choices)) };
}

const nameOf = (item) => (typeof item === 'string' ? item : item.name);

function checkbox(label, checked = false) {
  const input = h('input', { type: 'checkbox', checked });
  return { input, node: h('label', { class: 'chk' }, input, h('span', {}, label)) };
}

async function submitTorrent(file, folder, paused, selection, infoHash) {
  const savePath = folder.input.value;
  const { files, skipDefault, selectionRules } = selectionSubmission(selection);
  const opts = {
    savePath, paused: paused.input.checked, filePriorities: files, skipDefault, selectionRules, previewInfoHash: infoHash,
  };
  await addTorrent(file, opts);
  if (transport.name === 'http') rememberPath(savePath);
}

function trackDiskSpace(folder, getTree) {
  if (!ctx.caps.nativeDialogs) return () => {};
  let generation = 0;
  async function refresh() {
    const tree = getTree();
    if (!tree) return;
    const request = ++generation;
    tree.setFreeSpace(null);
    try {
      const bytes = await invoke('download_disk_space', { path: folder.input.value });
      if (request === generation) tree.setFreeSpace(bytes);
    } catch { /* The free-space display is optional. */ }
  }
  folder.input.addEventListener('change', refresh);
  return refresh;
}

function addSingleTorrentSheet(file, onAdded, { savePath = ctx.settings.download_dir, startPaused = ctx.settings.start_paused } = {}) {
  const name = basename(nameOf(file));
  const folder = folderField(savePath);
  const paused = checkbox('Start paused', startPaused);
  const preview = h('div');
  const error = h('div', { class: 'err-text add-error', role: 'alert' });
  let selection, tree, infoHash;
  let request;
  let generation = 0;
  let closed = false;
  const refreshDiskSpace = trackDiskSpace(folder, () => tree);

  function cancel(ctl) {
    closed = true;
    generation += 1;
    request?.abort();
    tree?.stop?.();
    ctl.close();
  }

  const ctl = openSheet({
    title: 'Add Torrent', subtitle: name, width: 'w620',
    body: [preview, folder.node, paused.node, error],
    onCancel: cancel,
    buttons: [
      { label: 'Cancel', action: (c) => c.cancel() },
      { label: 'Add', kind: 'primary', disabled: true, action: submit },
    ],
  });
  const cancelButton = ctl.foot.querySelector('.btn');

  function updateAdd() {
    ctl.defaultBtn.disabled = ctl.busy || !selection?.canAdd;
  }

  async function submit() {
    if (ctl.busy || !selection?.canAdd) return;
    ctl.busy = true;
    folder.input.disabled = folder.browse.disabled = paused.input.disabled = cancelButton.disabled = true;
    error.textContent = '';
    tree.setBusy(true);
    updateAdd();
    try {
      await submitTorrent(file, folder, paused, selection, infoHash);
    } catch (e) {
      ctl.busy = false;
      folder.input.disabled = folder.browse.disabled = paused.input.disabled = cancelButton.disabled = false;
      if (previewChanged(e)) {
        tree.stop?.();
        invalidate(errText(e));
      } else {
        error.textContent = errText(e);
        tree.setBusy(false);
        updateAdd();
        ctl.defaultBtn.focus();
      }
      return;
    }
    cancel(ctl);
    onAdded?.();
  }

  const fetchPage = (page, signal) => previewTorrent(file, page, signal);

  function invalidate(message) {
    tree = selection = infoHash = undefined;
    error.textContent = message;
    const restart = textButton('Review file list again', load);
    preview.replaceChildren(restart);
    updateAdd();
    restart.focus();
  }

  async function load() {
    error.textContent = '';
    const version = ++generation;
    request?.abort();
    request = new AbortController();
    preview.replaceChildren(h('div', { class: 'add-preview-status', role: 'status' },
      h('span', { class: 'add-spinner', 'aria-hidden': 'true' }), 'Reading file list…'));
    try {
      const page = await fetchPage({}, request.signal);
      if (closed || version !== generation) return;
      infoHash = page.info_hash;
      selection = previewSelection(page);
      tree = page.next_cursor == null
        ? addFileTree(selection, updateAdd)
        : addPagedFileTable(selection, page, {
          fetchPage,
          fetchSummary: (request, signal) => torrentSelectionSummary(file, request, signal),
          onChange: updateAdd,
          onInvalid: invalidate,
        });
      ctl.setSubtitle(`${page.name} · ${fileCount(page.files_total)} · ${fmtBytes(page.total_size)}`);
      preview.replaceChildren(tree.node);
      refreshDiskSpace();
      updateAdd();
    } catch (e) {
      if (closed || version !== generation) return;
      error.textContent = errText(e);
      preview.replaceChildren(textButton('Retry', load));
    }
  }
  void load();
}

/**
 * Add one or more .torrent files. An item is a local path (desktop: the engine reads it) or a
 * File (browser upload or downloaded metainfo).
 */
export function addFilesSheet(initialPaths, onAdded) {
  if (transport.name === 'http') return openWithWebSettings(() => showAddFilesSheet(initialPaths, onAdded));
  showAddFilesSheet(initialPaths, onAdded);
}

function showAddFilesSheet(initialPaths, onAdded) {
  if (initialPaths.length === 1) return addSingleTorrentSheet(initialPaths[0], onAdded);
  let paths = [...initialPaths];
  const folder = folderField(ctx.settings.download_dir);
  const paused = checkbox('Start paused', ctx.settings.start_paused);
  const list = h('ul', { class: 'list' });
  const error = h('div', { class: 'err-text add-errors', role: 'alert', hidden: true });
  const renderList = () => {
    list.replaceChildren(...paths.slice(0, 4).map((p) => h('li', { title: nameOf(p) }, basename(nameOf(p)))),
      paths.length > 4 ? h('li', {}, `and ${paths.length - 4} more`) : null);
  };
  renderList();
  const ctl = openSheet({
    title: `Add ${paths.length} Torrents`,
    body: [list, folder.node, paused.node, error],
    buttons: [],
    focus: '.btn.primary',
  });
  ctl.setButtons([
    { label: 'Cancel', action: () => ctl.close() },
    {
      label: 'Add', kind: 'primary',
      action: async () => {
        const failures = [];
        const remaining = [];
        for (const p of paths) {
          try {
            await submitTorrent(p, folder, paused);
          } catch (e) { failures.push(`${basename(nameOf(p))}: ${errText(e)}`); remaining.push(p); }
        }
        onAdded?.();
        if (!failures.length) { ctl.close(); return; }
        paths = remaining;
        renderList();
        error.hidden = false;
        error.textContent = failures.join('\n');
      },
    },
  ]);
  ctl.el.querySelector('.btn.primary').focus();
}

const isTorrentUrl = (value) => /^https?:/i.test(value);

/** Add a link or reopen a held magnet from the library. A dropped or pasted URL starts loading immediately. */
export function addLinkSheet(prefill = '', onChanged, held) {
  if (!held && transport.name === 'http') return openWithWebSettings(() => showAddLinkSheet(prefill, onChanged));
  showAddLinkSheet(prefill, onChanged, held);
}

function showAddLinkSheet(prefill, onChanged, held) {
  const input = h('input', { class: 'field', id: 'link-input', value: prefill, spellcheck: false, autocomplete: 'off', 'aria-describedby': 'link-error' });
  const linkField = h('div', { class: 'fld', hidden: !!held }, h('label', { for: 'link-input' }, 'Magnet link or torrent URL'), input);
  const error = h('div', { class: 'err-text add-error', id: 'link-error', role: 'alert' });
  const folder = folderField(held?.complete_path ?? held?.save_path ?? ctx.settings.download_dir);
  const paused = checkbox('Start paused', held ? held.state === 'paused' : ctx.settings.start_paused);
  const flow = magnetAdd(invoke, held?.id);
  const message = h('span');
  const status = h('div', { class: 'add-preview-status', role: 'status' },
    h('span', { class: 'add-spinner', 'aria-hidden': 'true' }), message);
  const skip = textButton('Add without choosing', () => confirm(null));
  const retry = textButton('Retry', () => {
    flow.retry();
    error.textContent = '';
    render();
    schedulePoll();
  });
  const waiting = h('div', {}, status, retry, skip);
  const preview = h('div', { hidden: !held }, waiting);
  let selection, tree, pollTimer, urlRequest;
  let peers = 0;
  let closed = false;
  const refreshDiskSpace = trackDiskSpace(folder, () => tree);

  const ctl = openSheet({
    title: held ? 'Choose Files' : 'Add Link', subtitle: held?.name, width: 'w520',
    body: [linkField, preview, folder.node, paused.node, error],
    onCancel: cancel,
    onClose: () => urlRequest?.abort(),
    buttons: [
      { label: 'Cancel', action: (c) => c.cancel() },
      { label: 'Add', kind: 'primary', action: submit },
    ],
    focus: held ? skip : input,
  });
  const cancelButton = ctl.foot.querySelector('.btn');

  function updateAdd() {
    ctl.defaultBtn.disabled = !!urlRequest || ctl.busy || flow.phase === 'resolved' || (flow.phase !== 'input' && !selection?.canAdd);
  }

  function render() {
    const entering = flow.phase === 'input';
    const resolved = flow.phase === 'resolved';
    const downloading = urlRequest != null;
    const busy = ctl.busy || downloading;
    cancelButton.textContent = resolved ? 'Close' : 'Cancel';
    input.readOnly = downloading || !entering;
    folder.input.disabled = folder.browse.disabled = busy || !entering;
    cancelButton.disabled = ctl.busy;
    paused.input.disabled = skip.disabled = retry.disabled = busy || resolved;
    preview.hidden = (entering && !downloading) || resolved;
    status.hidden = ['retry', 'ready'].includes(flow.phase);
    retry.hidden = flow.phase !== 'retry';
    skip.hidden = entering || flow.phase === 'adding';
    const text = downloading ? 'Downloading torrent…' : flow.phase === 'adding'
      ? 'Adding magnet…' : `Fetching file list from peers… ${peers} ${peers === 1 ? 'peer' : 'peers'}`;
    if (message.textContent !== text) message.textContent = text;
    tree?.setBusy(ctl.busy);
    updateAdd();
  }

  function showFiles(page) {
    if (!page.files_total) {
      error.textContent = 'This magnet has no selectable files.';
      return;
    }
    selection = previewSelection(page);
    tree = page.next_cursor == null
      ? addFileTree(selection, updateAdd)
      : addPagedFileTable(selection, page, {
        fetchPage: flow.page,
        fetchSummary: flow.selectionSummary,
        onChange: updateAdd,
        onInvalid(message) {
          tree = selection = undefined;
          error.textContent = message;
          flow.reload();
          preview.replaceChildren(waiting);
          render();
        },
      });
    ctl.el.classList.replace('w520', 'w620');
    ctl.setSubtitle(`${page.name} · ${fileCount(page.files_total)} · ${fmtBytes(page.total_size)}`);
    const focus = [skip, retry, cancelButton, input].includes(document.activeElement);
    preview.replaceChildren(tree.node);
    refreshDiskSpace();
    if (focus) preview.querySelector('.field').focus();
  }

  function close() {
    if (closed) return;
    closed = true;
    clearTimeout(pollTimer);
    tree?.stop?.();
    ctl.close();
    onChanged?.();
  }

  function schedulePoll(delay = 0) {
    clearTimeout(pollTimer);
    if (!ctl.busy && flow.phase === 'fetching') pollTimer = setTimeout(poll, delay);
  }

  async function poll() {
    try {
      const result = await flow.poll();
      if (flow.phase === 'closed') { close(); return; }
      if (!result) return;
      peers = result.peers;
      if (result.preview) showFiles(result.preview);
    } catch (e) {
      error.textContent = errText(e);
    } finally {
      if (flow.phase !== 'closed') {
        render();
        schedulePoll(1000);
      }
    }
  }

  async function perform(action, done) {
    if (ctl.busy) return;
    clearTimeout(pollTimer);
    ctl.busy = true;
    error.textContent = '';
    input.removeAttribute('aria-invalid');
    try {
      const result = action();
      render();
      done(await result);
    } catch (e) {
      error.textContent = errText(e);
      if (flow.phase === 'input') {
        input.setAttribute('aria-invalid', 'true');
        input.focus();
      }
    } finally {
      ctl.busy = false;
      if (flow.phase !== 'closed') {
        render();
        schedulePoll();
      }
    }
  }

  function confirm(files) {
    return perform(() => flow.confirm({ paused: paused.input.checked, selection: files }), (confirmed) => {
      if (!confirmed) return;
      if (!ctx.caps.nativeDialogs) rememberPath(folder.input.value);
      close();
    });
  }

  function startMagnet(uri) {
    return perform(() => flow.start(uri, folder.input.value, paused.input.checked), () => {
      onChanged?.();
      cancelButton.focus();
    });
  }

  async function download(url) {
    const request = new AbortController();
    urlRequest = request;
    error.textContent = '';
    input.removeAttribute('aria-invalid');
    render();
    let result;
    try {
      result = await fetchTorrentUrl({ url }, request.signal);
    } catch (e) {
      if (!request.signal.aborted) {
        error.textContent = errText(e);
        input.setAttribute('aria-invalid', 'true');
        input.focus();
      }
      return;
    } finally {
      urlRequest = undefined;
      if (!request.signal.aborted) render();
    }
    if (request.signal.aborted) return;
    if (result.kind === 'magnet') {
      input.value = result.uri;
      return startMagnet(result.uri);
    }
    const defaults = { savePath: folder.input.value, startPaused: paused.input.checked };
    ctl.close(() => addSingleTorrentSheet(result.file, onChanged, defaults));
  }

  function submit() {
    if (urlRequest) return;
    if (flow.phase === 'input') {
      const link = input.value.trim();
      return isTorrentUrl(link) ? download(link) : startMagnet(link);
    }
    if (selection?.canAdd) return confirm(selection);
  }

  function cancel() {
    if (flow.phase === 'input') { ctl.close(); return; }
    if (flow.phase === 'resolved') { close(); return; }
    return perform(() => flow.cancel(), (cancelled) => { if (cancelled) close(); });
  }

  render();
  if (held) schedulePoll();
  else if (isTorrentUrl(prefill)) void download(prefill);
  else input.select();
}

/** Deliver desktop OS open requests in order as modal sheets become available. */
export async function setupOpenRequests(onAdded) {
  const pending = [];
  let draining = false;
  let notified = false;

  function showNext() {
    if (sheetOpen() || !pending.length) return;
    const { kind, value } = pending[0];
    if (kind === 'magnet') {
      pending.shift();
      addLinkSheet(value, onAdded);
      return;
    }
    // Files opened together (e.g. a multi-selection in the file manager) share one sheet.
    let n = 0;
    while (n < pending.length && pending[n].kind === 'file') n += 1;
    const files = pending.splice(0, n).map((r) => r.value);
    addFilesSheet(files, onAdded);
  }

  async function drain() {
    notified = true;
    if (draining) return;
    draining = true;
    try {
      // Take one batch at a time so concurrent IPC replies cannot reorder requests.
      while (notified) {
        notified = false;
        const batch = await invoke('take_pending').catch(() => []);
        for (const request of batch) pending.push(request);
        showNext();
      }
    } finally {
      draining = false;
    }
  }

  root.addEventListener('sheets-closed', showNext);
  await listen('open-request', drain);
  await drain();
}

/** Confirm removal of the given rows. */
export function removeSheet(rows, onDone) {
  const what = rows.length === 1 ? rows[0].name : `${rows.length} torrents`;
  const del = checkbox('Also delete downloaded files');
  const effect = h('p', { class: 'muted' }, 'Downloaded files will be kept.');
  del.input.addEventListener('change', () => {
    effect.textContent = del.input.checked ? 'Downloaded files will be deleted from disk. This cannot be undone.' : 'Downloaded files will be kept.';
  });
  const ctl = openSheet({
    title: 'Remove Torrents',
    body: [h('p', {}, rows.length === 1 ? `Remove “${what}”?` : `Remove ${what}?`), del.node, effect],
    buttons: [],
    focus: null,
  });
  let submitted = false;
  ctl.setButtons([
    { label: 'Cancel', action: () => ctl.close() },
    {
      label: 'Remove', kind: 'danger',
      action: async () => {
        if (submitted) return;
        submitted = true;
        const request = { ids: rows.map((r) => r.id), deleteFiles: del.input.checked };
        ctl.close();
        const dismiss = toast(`Removing ${what}…`, false, { persistent: true });
        try {
          await invoke('remove', request);
        } catch (e) {
          toast(errText(e), true);
        } finally {
          dismiss();
          onDone?.();
        }
      },
    },
  ]);
  ctl.foot.querySelector('.btn').focus();
}

/**
 * Edit the labels of the selected torrents. `known` lists every label in use (suggestions).
 *
 * Multi-selection edits a delta: the sheet shows the union of the torrents' labels, a label only
 * some of them have is shown muted with a count ("tv (2 of 3)"). Removing a chip removes that
 * label from every selected torrent, adding one adds it to every selected torrent; labels left
 * untouched stay as they are on each torrent (a partial label stays partial). Save issues one
 * set_labels call per group of torrents that end up with identical labels (planLabelEdits).
 */
export function labelsSheet(rows, known, onDone) {
  let added = [];
  let removed = [];
  const listId = 'labels-known';
  const chips = h('div', { class: 'chips', role: 'list', 'aria-label': 'Labels' });
  const datalist = h('datalist', { id: listId });
  const input = h('input', { class: 'field', 'aria-label': 'Add label', placeholder: 'Add a label', maxLength: 128, autocomplete: 'off', spellcheck: false });
  input.setAttribute('list', listId);
  const error = h('div', { class: 'err-text', role: 'alert', hidden: true });
  const render = () => {
    const view = labelChips(rows, added, removed);
    chips.replaceChildren(...(view.length ? view.map((c) => {
      const text = c.partial ? `${c.label} (${c.count} of ${c.total})` : c.label;
      return h('span', { class: 'chip', role: 'listitem' },
        h('span', { class: `chip-text${c.partial ? ' muted' : ''}`, title: text }, text),
        h('button', { class: 'chip-x', type: 'button', 'aria-label': `Remove ${c.label}`, html: icon('x', 'sm'),
          onclick: () => {
            const k = c.label.toLowerCase();
            added = added.filter((x) => x.toLowerCase() !== k);
            removed = [...removed, c.label];
            render(); input.focus();
          } }));
    }) : [h('span', { class: 'muted' }, 'No labels')]));
    const have = new Set(view.filter((c) => !c.partial).map((c) => c.label.toLowerCase()));
    datalist.replaceChildren(...known.filter((l) => !have.has(l.toLowerCase())).map((l) => h('option', { value: l })));
  };
  const commit = () => {
    if (!input.value.trim()) return false;
    const typed = addLabels([], input.value);
    const gone = new Set(typed.map((l) => l.toLowerCase()));
    removed = removed.filter((l) => !gone.has(l.toLowerCase()));
    added = addLabels(added, typed.join(','));
    input.value = '';
    render();
    return true;
  };
  // Enter adds the typed label; on an empty field it falls through to the default button (Save).
  input.addEventListener('keydown', (e) => { if (e.key === 'Enter' && !e.isComposing && commit()) { e.preventDefault(); e.stopPropagation(); } });
  render();
  const what = rows.length === 1 ? rows[0].name : `${rows.length} torrents`;
  const ctl = openSheet({
    title: 'Labels', subtitle: what, buttons: [], focus: input,
    body: [chips, h('div', { class: 'fld' }, h('label', {}, 'Add label'), input, datalist), error],
  });
  ctl.setButtons([
    { label: 'Cancel', action: () => ctl.close() },
    {
      label: 'Save', kind: 'primary',
      action: async (c, btn) => {
        commit();
        error.hidden = true;
        btn.disabled = true; ctl.busy = true;
        try {
          for (const g of planLabelEdits(rows, added, removed)) await invoke('set_labels', g);
          ctl.busy = false; ctl.close(); onDone?.();
        } catch (e) {
          ctl.busy = false; btn.disabled = false;
          error.textContent = errText(e); error.hidden = false;
        }
      },
    },
  ]);
}

const PIECE_SIZES = [16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384];

export function editTrackersSheet({ id, name, private: isPrivate, trackers, tracker_revision: revision }, onDone) {
  const input = h('textarea', {
    class: 'field tracker-editor', id: 'tracker-editor-input', rows: 10, wrap: 'off', spellcheck: false, autocapitalize: 'off',
    'aria-describedby': 'tracker-editor-errors tracker-editor-hint tracker-editor-summary',
  });
  input.value = formatTrackerTiers(trackers);
  const errors = h('div', { class: 'err-text', id: 'tracker-editor-errors', 'aria-live': 'polite' });
  const summary = h('p', { class: 'muted', id: 'tracker-editor-summary', role: 'status' });
  const failure = h('p', { class: 'err-text', role: 'alert', hidden: true });
  const hint = h('div', { class: 'muted', id: 'tracker-editor-hint' },
    'One URL per line. A blank line starts a new tier. Trackers in the same tier are tried in turn.');
  const warning = isPrivate ? h('p', { class: 'tracker-warning' },
    "Private torrent: peers from removed trackers are disconnected, and only the new trackers' peers are used.") : null;
  let draft;
  const render = () => {
    draft = trackerDraft(id, trackers, revision, input.value);
    errors.replaceChildren(...draft.errors.map((message) => h('div', {}, message)));
    summary.textContent = draft.summary;
    input.setAttribute('aria-invalid', String(draft.errors.length > 0));
    ctl.defaultBtn.disabled = ctl.busy || !draft.payload;
  };
  const ctl = openSheet({
    title: 'Edit Trackers', subtitle: name, width: 'w620', focus: input,
    body: [h('div', { class: 'fld' }, h('label', { for: input.id }, 'Trackers'), input, errors, hint),
      summary, warning, failure],
    buttons: [
      { label: 'Cancel', action: (c) => c.cancel() },
      { label: 'Save', kind: 'primary', disabled: true, action: async (c) => {
        if (!draft.payload || c.busy) return;
        c.busy = true;
        c.defaultBtn.disabled = true;
        input.disabled = true;
        failure.hidden = true;
        try {
          await invoke('replace_trackers', draft.payload);
        } catch (error) {
          c.busy = false;
          input.disabled = false;
          failure.textContent = errText(error);
          failure.hidden = false;
          render();
          return;
        }
        c.busy = false;
        c.close();
        onDone?.();
      } },
    ],
  });
  input.addEventListener('input', () => {
    failure.hidden = true;
    render();
  });
  render();
}

/** Create a .torrent from a file or folder. */
export function createSheet(onCreated) {
  let source = '';
  const srcInput = h('input', { class: 'field ro', readOnly: true, 'aria-label': 'Source', placeholder: 'Choose a file or folder' });
  const outInput = h('input', { class: 'field ro', readOnly: true, 'aria-label': 'Save torrent as', placeholder: 'Choose where to save' });
  const setSource = (p) => {
    if (typeof p !== 'string') return;
    source = p; srcInput.value = p;
    outInput.value = `${dirname(p)}/${basename(p)}.torrent`;
    ctl.setButtons(idleButtons());
  };
  const format = h('select', { class: 'field', 'aria-label': 'Format' },
    h('option', { value: 'hybrid' }, 'Hybrid (v1 + v2)'), h('option', { value: 'v1' }, 'v1'), h('option', { value: 'v2' }, 'v2'));
  const piece = h('select', { class: 'field', 'aria-label': 'Piece size' },
    h('option', { value: '' }, 'Automatic'),
    ...PIECE_SIZES.map((k) => h('option', { value: String(k * 1024) }, fmtBytes(k * 1024))));
  const trackers = h('textarea', { class: 'field', rows: 3, spellcheck: false, 'aria-label': 'Trackers', placeholder: 'One tracker URL per line.\nA blank line starts a new tier.' });
  const seeds = h('textarea', { class: 'field', rows: 2, spellcheck: false, 'aria-label': 'Web seeds', placeholder: 'One web seed URL per line' });
  const comment = h('input', { class: 'field', 'aria-label': 'Comment' });
  const priv = checkbox('Private torrent (no DHT or peer exchange)');
  const seed = checkbox('Start seeding after creation', true);
  const error = h('div', { class: 'err-text', role: 'alert', hidden: true });
  const bar = h('i');
  bar.style.width = '0%';
  const pct = h('span', { class: 'pct num muted' }, '0%');
  const progress = h('div', { class: 'progressline', hidden: true }, h('div', { class: 'bar' }, bar), pct);
  const fields = [srcInput, outInput, format, piece, trackers, seeds, comment, priv.input, seed.input];

  const body = [
    h('div', { class: 'fld' }, h('label', {}, 'Source'), h('div', { class: 'hrow' }, srcInput,
      h('button', { class: 'btn', type: 'button', onclick: async () => setSource(await dialog.open({ directory: false, title: 'Choose a file' })) }, 'File…'),
      h('button', { class: 'btn', type: 'button', onclick: async () => setSource(await dialog.open({ directory: true, title: 'Choose a folder' })) }, 'Folder…'))),
    h('div', { class: 'hrow' },
      h('div', { class: 'fld grow' }, h('label', {}, 'Format'), format),
      h('div', { class: 'fld grow' }, h('label', {}, 'Piece size'), piece)),
    h('div', { class: 'fld' }, h('label', {}, 'Trackers'), trackers),
    h('div', { class: 'fld' }, h('label', {}, 'Web seeds'), seeds),
    h('div', { class: 'fld' }, h('label', {}, 'Comment'), comment),
    priv.node,
    h('div', { class: 'fld' }, h('label', {}, 'Save torrent as'), h('div', { class: 'hrow' }, outInput,
      h('button', {
        class: 'btn', type: 'button',
        onclick: async () => {
          const p = await dialog.save({ defaultPath: outInput.value || undefined, filters: [{ name: 'Torrent', extensions: ['torrent'] }] });
          if (typeof p === 'string') outInput.value = p;
        },
      }, 'Choose…'))),
    seed.node, progress, error,
  ];
  let unlisten = null;
  const finish = () => { unlisten?.(); unlisten = null; };
  const idleButtons = () => [
    { label: 'Cancel', action: () => { finish(); ctl.close(); } },
    {
      label: 'Create', kind: 'primary', disabled: !source,
      action: async () => {
        error.hidden = true;
        ctl.busy = true;
        for (const f of fields) f.disabled = true;
        progress.hidden = false;
        ctl.setButtons([{ label: 'Cancel', action: () => invoke('cancel_create') }]);
        unlisten = await listen('create-progress', (e) => {
          const { hashed, total } = e.payload;
          const p = total ? Math.floor((hashed / total) * 100) : 100;
          bar.style.width = `${p}%`; pct.textContent = `${p}%`;
        });
        const output = outInput.value;
        try {
          const made = await invoke('create_torrent_cmd', {
            req: {
              source, output, format: format.value, piece_size: piece.value ? Number(piece.value) : null,
              trackers: trackers.value, web_seeds: seeds.value, comment: comment.value,
              private: priv.input.checked, overwrite: true,
            },
          });
          finish();
          ctl.busy = false;
          if (seed.input.checked) {
            try {
              await invoke('add_torrent_file', { path: made.output, savePath: dirname(source), paused: false });
            } catch (e) { toast(`Created, but not added: ${errText(e)}`, true); }
          }
          ctl.close();
          toast(`Created ${basename(made.output)}`);
          onCreated?.();
        } catch (e) {
          finish();
          ctl.busy = false;
          for (const f of fields) f.disabled = false;
          progress.hidden = true;
          if (errText(e) !== 'cancelled') { error.textContent = errText(e); error.hidden = false; }
          ctl.setButtons(idleButtons());
        }
      },
    },
  ];
  const ctl = openSheet({ title: 'Create Torrent', width: 'w520', body, buttons: [], focus: null });
  ctl.setButtons(idleButtons());
  ctl.el.querySelector('.hrow .btn').focus();
}

// ---- Rate limits and seeding goals ----

const MAX_KIB = 100_000_000;
const intIn = (el, min, max, fallback) => {
  const v = Math.round(Number(el.value));
  return el.value.trim() === '' || !Number.isFinite(v) ? fallback : Math.min(max, Math.max(min, v));
};

/** Bytes per second as the KiB/s shown in a field; null (no limit) stays null. */
// Never shows 0 ("stopped") for a limit that is not 0.
const toKib = (bytes) => (bytes == null ? null : bytes === 0 ? 0 : Math.max(1, Math.ceil(bytes / 1024)));

/**
 * One rate limit: a KiB/s number field and a "No limit" checkbox. `kib` is null for no limit.
 * With `mixed` (the selected torrents disagree) the field is empty with a "Mixed" placeholder and
 * "No limit" unchecked (`'unknown'`: the limit could not be read, placeholder "—"). `value()`
 * reports `changed` only once the user touched the direction (and, when mixed, left a value),
 * so an untouched direction is never rewritten, and the exact stored bytes survive.
 * Returns the controls, a note shown while the limit is 0, and `value()` = { changed, kib };
 * `onChange(kib)` fires on every edit.
 */
function limitField(kib, mixed = false, onChange = null, unitName = 'KiB') {
  const dflt = kib ?? 1024;
  const input = h('input', { class: 'field num', type: 'number', min: 0, max: MAX_KIB, step: 1, value: mixed ? '' : dflt, placeholder: mixed ? (mixed === 'unknown' ? '—' : 'Mixed') : null });
  const toggle = checkbox('No limit', !mixed && kib == null);
  const none = toggle.input;
  const unit = h('span', { class: 'unit' }, `${unitName}/s`);
  const note = h('div', { class: 'note0', hidden: true }, 'Transfer in this direction is stopped.');
  let touched = false;
  const blank = () => !none.checked && input.value.trim() === '';
  // Always read live from the input, so a pending (uncommitted) edit is never lost.
  const value = () => ({
    changed: touched && !(mixed && blank()),
    kib: none.checked ? null : intIn(input, 0, MAX_KIB, dflt),
  });
  const sync = () => {
    input.disabled = none.checked;
    note.hidden = blank() || none.checked || intIn(input, 0, MAX_KIB, dflt) !== 0;
  };
  const edited = () => { touched = true; sync(); onChange?.(value().kib); };
  input.addEventListener('input', edited);
  input.addEventListener('change', () => { if (!none.checked && !blank()) input.value = intIn(input, 0, MAX_KIB, dflt); sync(); onChange?.(value().kib); });
  none.addEventListener('change', edited);
  sync();
  return {
    input,
    toggle,
    unit,
    controls: [input, unit, toggle.node],
    note,
    value,
  };
}

/** The current limits and goals of each torrent; null where the engine could not be asked. */
const loadSettings = (rows) => Promise.all(rows.map((r) => invoke('get_torrent_settings', { id: r.id }).catch(() => null)));

const SEED_UNITS = [['minutes', 60], ['hours', 3600], ['days', 86400]];

/**
 * The two seeding goals as checkbox + number rows. A goal the user did not touch keeps its exact
 * original value (a time that is not whole minutes, a ratio with more than 2 decimals).
 * `value()` also carries `action_on_reach` over from `goals`.
 */
function goalFields(goals, onChange) {
  const ratio = goals.ratio_milli != null ? goals.ratio_milli / 1000 : 1;
  const secs = goals.seed_time_secs;
  const [time0, , , mult0] = secs != null ? seedTimeParts(secs) : [1, '', '', 3600];
  let fieldsOff = false, ratioTouched = false, timeTouched = false;
  const ratioOn = h('input', { type: 'checkbox', checked: goals.ratio_milli != null });
  const ratioIn = h('input', { class: 'field num', type: 'number', min: 0, max: 1000, step: 0.1, value: ratio.toFixed(2), 'aria-label': 'Ratio' });
  const timeOn = h('input', { type: 'checkbox', checked: secs != null });
  const timeIn = h('input', { class: 'field num', type: 'number', min: 0, max: 100000, step: 1, value: time0, 'aria-label': 'Seeding time' });
  const unit = h('select', { class: 'field', 'aria-label': 'Time unit' },
    SEED_UNITS.map(([n, m]) => h('option', { value: m, selected: m === mult0 }, n)));
  const refresh = () => { ratioIn.disabled = !ratioOn.checked || fieldsOff; timeIn.disabled = !timeOn.checked || fieldsOff; unit.disabled = timeIn.disabled; };
  const value = () => {
    const r = Math.min(1000, Math.max(0, Number(ratioIn.value)));
    const ratioMilli = !ratioOn.checked ? null
      : !ratioTouched && goals.ratio_milli != null ? Math.min(goals.ratio_milli, 4294967295)
      : Number.isFinite(r) ? Math.round(r * 1000) : null;
    const timeSecs = !timeOn.checked ? null
      : !timeTouched && secs != null ? secs
      : intIn(timeIn, 0, 100000, 1) * Number(unit.value);
    return { ratio_milli: ratioMilli, seed_time_secs: timeSecs, action_on_reach: goals.action_on_reach ?? 'pause' };
  };
  const changed = () => { refresh(); onChange?.(value()); };
  ratioIn.addEventListener('change', () => { ratioTouched = true; ratioIn.value = (Number.isFinite(Number(ratioIn.value)) && ratioIn.value !== '' ? Math.min(1000, Math.max(0, Number(ratioIn.value))) : ratio).toFixed(2); changed(); });
  timeIn.addEventListener('change', () => { timeTouched = true; timeIn.value = intIn(timeIn, 0, 100000, 1); changed(); });
  ratioIn.addEventListener('input', () => { ratioTouched = true; });
  timeIn.addEventListener('input', () => { timeTouched = true; });
  ratioOn.addEventListener('change', () => { ratioTouched = true; changed(); });
  for (const el of [timeOn, unit]) el.addEventListener('change', () => { timeTouched = true; changed(); });
  refresh();
  const row = (...kids) => h('div', { class: 'grow2' }, ...kids);
  return {
    rows: [
      row(h('label', { class: 'chk' }, ratioOn, h('span', {}, 'Stop at ratio')), h('div', { class: 'gc' }, ratioIn)),
      row(h('label', { class: 'chk' }, timeOn, h('span', {}, 'Stop after seeding for')), h('div', { class: 'gc' }, timeIn, unit)),
    ],
    value,
    patch() {
      const current = value();
      return {
        ...(ratioTouched ? { ratio_milli: current.ratio_milli } : {}),
        ...(timeTouched ? { seed_time_secs: current.seed_time_secs } : {}),
      };
    },
    setOff(off) { fieldsOff = off; refresh(); },
  };
}

/**
 * Per-torrent (rows) download and upload limits, prefilled from the engine. Only a direction the
 * user touched is written. When the selected torrents agree on a direction that value is shown; when they differ the field is empty ("Mixed")
 * and the direction is only written if the user changes it.
 */
export async function limitsSheet(rows, onDone) {
  if (opening || sheetOpen()) return;
  opening = true;
  let all;
  try { all = await loadSettings(rows); } finally { opening = false; }
  if (sheetOpen()) return;
  const failed = all.some((s) => !s);
  // The shared limit of a direction: { kib } when every torrent agrees (compared in bytes).
  const common = (key) => {
    const vals = all.map((s) => (s ? s.limits[key] : undefined));
    if (failed) return { kib: null, mixed: rows.length === 1 ? 'unknown' : true };
    return vals.every((v) => v === vals[0]) ? { kib: toKib(vals[0]) } : { kib: null, mixed: true };
  };
  const [d0, u0] = [common('download'), common('upload')];
  const down = limitField(d0.kib, d0.mixed);
  const up = limitField(u0.kib, u0.mixed);
  const line = (label, f) => {
    f.input.setAttribute('aria-label', `${label} in KiB per second`);
    return h('div', { class: 'limit' }, h('div', { class: 'lr' }, h('span', { class: 'ln' }, label), h('div', { class: 'lc' }, f.controls)), f.note);
  };
  const ctl = openSheet({
    title: 'Limits',
    subtitle: rows.length === 1 ? rows[0].name : `${rows.length} torrents`,
    body: [line('Download limit', down), line('Upload limit', up), failed ? h('p', { class: 'muted small' }, rows.length === 1 ? "Couldn't read the current settings" : "Couldn't read the current settings of some torrents") : null],
    buttons: [],
    focus: null,
  });
  ctl.setButtons([
    { label: 'Cancel', action: () => ctl.close() },
    {
      label: 'Save', kind: 'primary',
      action: async () => {
        const [d, u] = [down.value(), up.value()];
        try {
          await invoke('set_torrent_limits', { ids: rows.map((r) => r.id), setDownload: d.changed, downloadKib: d.kib, setUpload: u.changed, uploadKib: u.kib });
        } catch (e) { toast(errText(e), true); }
        ctl.close(); onDone?.();
      },
    },
  ]);
  ctl.el.querySelector('input:not(:disabled)')?.focus();
}

const describeGoals = (g) => fmtGoals(g)?.replace('Ratio', 'ratio').replace(' · ', ', ') ?? 'no goals';

/**
 * Seeding goals of the given torrents: "Use the default goals" (clears the torrent's own goals,
 * so it follows Settings) or custom ones. Prefilled from each torrent's goals; with mixed sources
 * neither choice is selected and Save stays disabled until one is.
 */
export async function seedingGoalsSheet(rows, onDone) {
  if (opening || sheetOpen()) return;
  opening = true;
  let all;
  try { all = await loadSettings(rows); } finally { opening = false; }
  if (sheetOpen()) return;
  const defaults = ctx.settings.seeding ?? {};
  const views = all.map((s) => s?.seeding_goals);
  const failed = views.some((v) => !v);
  const sources = new Set(views.map((v) => v?.source));
  const hasOverride = (source) => ['custom', 'ratio_inherited', 'time_inherited'].includes(source);
  const initial = sources.size === 1 && !failed ? views[0].source : null;
  const first = views.find((v) => hasOverride(v?.source)) ?? views.find(Boolean)
    ?? { ratio_milli: defaults.ratio_milli ?? null, seed_time_secs: defaults.seed_time_secs ?? null };
  const goals = goalFields({ ratio_milli: first.ratio_milli ?? null, seed_time_secs: first.seed_time_secs ?? null, action_on_reach: first.action_on_reach });
  const sameGoals = views.every((v) => v && v.ratio_milli === views[0].ratio_milli && v.seed_time_secs === views[0].seed_time_secs && v.action_on_reach === views[0].action_on_reach);
  const radio = (value, label, extra) => {
    const input = h('input', { type: 'radio', name: 'goals-mode', value, checked: (initial === 'inherited' ? 'default' : hasOverride(initial) ? 'custom' : null) === value });
    return { input, node: h('label', { class: 'chk top' }, input, h('span', {}, label, extra ? h('small', { class: 'muted block' }, extra) : null)) };
  };
  const dflt = radio('default', 'Use the default goals', `Currently ${describeGoals(defaults)}. Follows changes in Settings.`);
  const custom = radio('custom', 'Custom');
  const mode = () => (custom.input.checked ? 'custom' : dflt.input.checked ? 'default' : null);
  let save;
  const sync = () => { goals.setOff(mode() !== 'custom'); if (save) save.disabled = mode() === null; };
  for (const r of [dflt, custom]) r.input.addEventListener('change', sync);
  const mixedNote = failed ? (rows.length === 1 ? "Couldn't read the current settings" : "Couldn't read the current settings of some torrents")
    : rows.length > 1 && initial === null ? 'These torrents use different goals. Choose the default or edit a goal to apply it to all.'
    : rows.length > 1 && hasOverride(initial) && !sameGoals ? 'Selected torrents have different goals. Edits apply to all.'
    : null;
  const ctl = openSheet({
    title: 'Seeding Goals',
    subtitle: rows.length === 1 ? rows[0].name : `${rows.length} torrents`,
    body: [dflt.node, custom.node, h('div', { class: 'goals' }, goals.rows), mixedNote ? h('p', { class: 'muted small' }, mixedNote) : null, h('p', { class: 'muted small' }, 'When a goal is reached the torrent is paused.')],
    buttons: [],
    focus: null,
  });
  ctl.setButtons([
    { label: 'Cancel', action: () => ctl.close() },
    {
      label: 'Save', kind: 'primary', disabled: mode() === null,
      action: async () => {
        const ids = rows.map((r) => r.id);
        try {
          if (mode() === 'custom') {
            const patch = goals.patch();
            if (Object.keys(patch).length) await invoke('set_seeding_goals', { ids, goals: patch });
          } else if (initial !== 'inherited') {
            await invoke('clear_seeding_goals', { ids });
          }
        } catch (e) { toast(errText(e), true); }
        ctl.close(); onDone?.();
      },
    },
  ]);
  save = ctl.defaultBtn;
  goals.setOff(mode() !== 'custom');
  (dflt.input.checked ? dflt.input : custom.input.checked ? custom.input : dflt.input).focus();
}

// ---- Settings ----

const get = (o, path) => path.split('.').reduce((a, k) => a[k], o);
function set(o, path, v) {
  const ks = path.split('.');
  const last = ks.pop();
  ks.reduce((a, k) => a[k], o)[last] = v;
}

let settingsFieldSeq = 0;

function settingsRow(caption, control, note, field = control) {
  if (field && !field.id) field.id = `settings-field-${++settingsFieldSeq}`;
  return h('div', { class: 'prow' },
    h('div', { class: 'l' }, field ? h('label', { htmlFor: field.id }, caption) : caption,
      note ? h('small', {}, note) : null),
    h('div', { class: 'c' }, control));
}

function qualifySettingsToggle(row, toggle) {
  const caption = row.querySelector('.l').querySelector('label');
  const text = toggle.node.querySelector('span');
  caption.id = `${caption.htmlFor}-caption`;
  text.id = `${caption.htmlFor}-toggle`;
  toggle.input.setAttribute('aria-labelledby', `${caption.id} ${text.id}`);
}

function incompleteFolderRows(draft, note) {
  const toggle = checkbox('Use a separate folder', draft.incomplete_dir_enabled);
  const folder = folderField(draft.incomplete_dir ?? '', 'Incomplete download folder');
  folder.input.removeAttribute('aria-label');
  const sync = () => {
    draft.incomplete_dir_enabled = toggle.input.checked;
    folder.input.disabled = folder.browse.disabled = !toggle.input.checked;
  };
  const read = () => {
    const path = folder.input.value;
    draft.incomplete_dir = (ctx.caps.nativeDialogs ? path : path.trim()) || null;
  };
  toggle.input.addEventListener('change', sync);
  folder.input.addEventListener('change', read);
  folder.input.addEventListener('input', read);
  sync();
  return [
    settingsRow('Incomplete downloads', toggle.node, 'Applies to new downloads.', toggle.input),
    settingsRow('Incomplete download folder', folder.node.querySelector('.hrow'), note, folder.input),
  ];
}

function missingIncompleteFolder(draft) {
  if (!draft.incomplete_dir_enabled || draft.incomplete_dir) return false;
  toast('Choose a folder for incomplete downloads.', true);
  return true;
}

function settingsLimitRow(label, kib, onChange, unitName) {
  const field = limitField(kib, false, onChange, unitName);
  const row = settingsRow(label, field.controls, null, field.input);
  field.unit.id = `${field.input.id}-unit`;
  field.input.setAttribute('aria-describedby', field.unit.id);
  qualifySettingsToggle(row, field.toggle);
  row.querySelector('.l').append(field.note);
  return row;
}

function watchFoldersSection(draft, interval) {
  const maxFolders = 16;
  const folders = draft.watch_folders;
  const list = h('div');
  const error = h('div', { class: 'err-text', role: 'alert', hidden: true });
  const message = (text) => {
    error.textContent = text;
    error.hidden = !text;
  };
  async function pickDirectory(title, defaultPath, apply) {
    message('');
    try {
      const path = await dialog.open({ directory: true, title, defaultPath });
      if (typeof path === 'string') apply(path);
    } catch (e) { message(errText(e)); }
  }
  const add = h('button', {
    class: 'btn', type: 'button',
    onclick: async () => {
      add.disabled = true;
      await pickDirectory('Choose a watch folder', undefined, (dir) => {
        if (folders.some((folder) => folder.dir === dir)) { message('This folder is already in the list.'); return; }
        folders.push({ dir, download_dir: null, start_paused: null, after_add: 'rename' });
        draw();
      });
      add.disabled = folders.length >= maxFolders;
    },
  }, 'Add folder…');

  function folderControls(folder, index) {
    const destination = h('input', { id: `settings-field-${++settingsFieldSeq}`, class: 'field ro', readOnly: true });
    const clear = h('button', {
      class: 'btn', type: 'button', 'aria-label': `Use default download folder for ${folder.dir}`,
      onclick: () => { setDestination(null); browse.focus(); },
    }, 'Use default');
    const setDestination = (path) => {
      folder.download_dir = path;
      destination.value = path ?? 'Default download folder';
      destination.title = destination.value;
      clear.hidden = path === null;
    };
    const browse = h('button', {
      class: 'btn', type: 'button', 'aria-label': `Browse for download folder for ${folder.dir}`,
      onclick: () => pickDirectory('Choose a download folder', folder.download_dir ?? draft.download_dir, setDestination),
    }, 'Browse…');
    setDestination(folder.download_dir ?? null);
    const afterAdd = h('select', {
      class: 'field', onchange: (e) => { folder.after_add = e.target.value; },
    }, h('option', { value: 'rename' }, 'Rename to .added'), h('option', { value: 'delete' }, 'Delete'));
    afterAdd.value = folder.after_add;
    return h('div', { class: 'rbox', role: 'group', 'aria-label': folder.dir },
      h('ul', { class: 'dirs' }, h('li', {}, h('span', { class: 'chip-text', title: folder.dir }, folder.dir),
        h('button', {
          class: 'chip-x', type: 'button', 'aria-label': `Remove ${folder.dir}`, html: icon('x', 'sm'),
          onclick: () => { folders.splice(index, 1); message(''); draw(); add.focus(); },
        }))),
      h('div', { class: 'fld' }, h('label', { htmlFor: destination.id }, 'Download folder'),
        destination, h('div', { class: 'hrow' }, browse, clear)),
      settingsRow('After adding', afterAdd));
  }
  function draw() {
    list.replaceChildren(...(folders.length ? folders.map(folderControls) : [h('p', { class: 'psec-note' }, 'No watch folders added.')]));
    add.disabled = folders.length >= maxFolders;
  }
  draw();
  return [
    h('p', { class: 'psec-note' }, 'Automatically add .torrent files from these folders.'),
    settingsRow('Check every (seconds)', interval),
    list, add, error,
  ];
}

/**
 * The desktop-only "Remote access" section of the Settings sheet (the web UI never shows it).
 * It is saved by the sheet's own Save button, in the same flow as the other sections: `save()`
 * calls `set_remote_access` first (only when something changed), so a rejection keeps the sheet
 * open with the error inline and nothing else is written. The form lives in `ra.draft`, so it
 * survives switching sections; `ra.state` is the last reply from the backend.
 */
function remoteAccess() {
  const ra = {
    state: null, draft: null, loadError: null,
    render: null, // set by `section()`: redraws the panel when the data arrives or changes
    async load() {
      try { ra.state = await invoke('get_remote_access'); ra.draft = draftFromState(ra.state); } catch (e) { ra.loadError = errText(e); }
      ra.render?.();
    },
    /** Returns '' when fine, else the message to show (the sheet stays open). */
    async save() {
      if (!ra.draft || !isDirty(ra.draft, ra.state)) return '';
      const bad = Object.values(validate(ra.draft))[0];
      if (bad) throw new Error(bad); // nothing is written; the sheet stays open
      ra.state = await invoke('set_remote_access', buildPayload(ra.draft));
      ra.draft = draftFromState(ra.state);
      return ra.state.error ?? '';
    },
    section() {
      const box = h('div', { class: 'remote' });
      const draw = () => {
        const d = ra.draft;
        if (!d) { box.replaceChildren(h('p', { class: 'psec-note' }, ra.loadError ? `Remote access is unavailable: ${ra.loadError}` : 'Loading…')); return; }
        const errs = () => validate(d);
        const enable = h('input', { type: 'checkbox', checked: d.enabled, onchange: (e) => { d.enabled = e.target.checked; sync(); } });
        const hint = h('small', { class: 'err-text' });
        const port = h('input', { class: 'field', type: 'text', inputMode: 'numeric', value: d.port, oninput: (e) => { d.port = e.target.value; sync(); } });
        const lan = h('input', { type: 'checkbox', checked: d.allowLan, onchange: (e) => { d.allowLan = e.target.checked; } });
        const user = h('input', { class: 'field', value: d.username, autocomplete: 'off', spellcheck: 'false', oninput: (e) => { d.username = e.target.value; sync(); } });
        const pass = h('input', { class: 'field', type: 'password', value: d.password, autocomplete: 'new-password', placeholder: d.passwordSet ? 'saved' : '', oninput: (e) => { d.password = e.target.value; sync(); } });
        const dirs = h('ul', { class: 'dirs' });
        const drawDirs = () => dirs.replaceChildren(...(d.allowedDirs.length
          ? d.allowedDirs.map((p) => h('li', {}, h('span', { class: 'chip-text', title: p }, p),
            h('button', { class: 'chip-x', type: 'button', 'aria-label': `Remove ${p}`, html: icon('x', 'sm'), onclick: () => { d.allowedDirs = removeDir(d.allowedDirs, p); drawDirs(); } })))
          : [h('li', { class: 'none' }, 'No folders added.')]));
        const status = h('div', { class: 'rstatus', 'aria-live': 'polite' });
        const drawStatus = () => {
          const st = statusOf(ra.state);
          status.className = `rstatus ${st.kind}`;
          status.replaceChildren(st.text, ...st.urls.flatMap((u) => [' ', h('button', {
            class: 'url', type: 'button', title: 'Copy',
            onclick: async () => { try { await navigator.clipboard.writeText(u); toast('Address copied'); } catch (e) { toast(`Could not copy: ${errText(e)}`, true); } },
          }, u)]));
        };
        function sync() {
          const e = errs();
          enable.disabled = !canEnable(d) && !d.enabled;
          hint.textContent = enable.disabled ? enableHint(d) : '';
          port.setAttribute('aria-invalid', String(parsePort(d.port) === null));
          user.setAttribute('aria-invalid', String(!!e.username));
        }
        const browse = h('button', {
          class: 'btn', type: 'button',
          onclick: async () => { const p = await dialog.open({ directory: true, title: 'Allowed folder' }); if (typeof p === 'string') { d.allowedDirs = addDir(d.allowedDirs, p); drawDirs(); } },
        }, 'Add folder…');
        const folders = h('div', { class: 'prow stack' }, h('div', { class: 'l' }, 'Allowed folders', h('small', {}, 'Where the web UI may save downloads. An empty list uses the download folder selected on this desktop.')),
          h('div', { class: 'c' }, dirs, browse));
        drawDirs(); drawStatus(); sync();
        box.replaceChildren(
          h('div', { class: 'rbox' }, status, h('p', { class: 'psec-note' }, NO_TLS_HINT)),
          settingsRow('Enable remote access', enable, 'Control nerTorrent from a browser on another device.'),
          h('div', { class: 'prow-hint' }, hint),
          settingsRow('Port', port),
          settingsRow('Allow access from other devices on the network', lan, 'Off: only this computer can connect.'),
          settingsRow('Username', user),
          settingsRow('Password', pass, d.passwordSet ? 'Leave empty to keep the saved password.' : null),
          folders,
        );
      };
      ra.render = draw;
      draw();
      return box;
    },
  };
  return ra;
}

const trackerAnnounceOptions = [
  ['announce_to_all_tiers', 'Announce to all tiers'],
  ['announce_to_all_trackers', 'Announce to all trackers in a tier'],
];

function trackerAnnounceRows(values, update) {
  return trackerAnnounceOptions.map(([key, label]) => {
    const hint = `tracker-setting-${key}`;
    const control = h('input', {
      type: 'checkbox', 'aria-describedby': hint, checked: values[key],
      onchange: (e) => update(key, e.target.checked),
    });
    const row = settingsRow(label, control, 'Private torrents always use one tracker at a time.');
    row.querySelector('small').id = hint;
    return row;
  });
}

function connectionPicker(options) {
  const lifecycle = new AbortController();
  const { signal } = lifecycle;
  const picker = networkInterfacePicker({ ...options, platform: ctx.info.platform, onRetry: load });
  let interfaces = null, request = 0;
  async function load() {
    const id = ++request;
    const current = () => !signal.aborted && request === id;
    picker.drawList(interfaces, true);
    try {
      const result = await invoke('get_network_interfaces');
      if (current()) {
        interfaces = result;
        picker.drawList(interfaces);
      }
    } catch {
      if (current()) picker.drawList(interfaces, false, true);
    }
  }
  return {
    ...picker,
    start() {
      picker.drawEdit();
      if (!options.supported) return;
      const initial = networkStatus(ctx.status, ctx.connection);
      picker.setStatus(initial);
      let text = initial.text;
      window.addEventListener('network-status-changed', () => {
        const status = networkStatus(ctx.status, ctx.connection);
        if (status.text === text) return;
        text = status.text;
        picker.setStatus(status);
        if (status.state !== 'unknown') load(); // The bound device or its addresses may have changed.
      }, { signal });
      load();
    },
    close: () => lifecycle.abort(),
  };
}

export async function settingsSheet() {
  if (opening || sheetOpen()) return;
  opening = true;
  try { ctx.settings = await invoke('get_settings'); } catch (e) { toast(errText(e), true); return; } finally { opening = false; }
  if (sheetOpen()) return;
  const baseline = ctx.settings;
  const draft = structuredClone(baseline);
  const remote = ctx.caps.appSettings ? remoteAccess() : null;
  const check = (path) => h('input', { type: 'checkbox', checked: !!get(draft, path), onchange: (e) => set(draft, path, e.target.checked) });
  const num = (path, min, max) => h('input', {
    class: 'field', type: 'number', min, max, value: get(draft, path),
    oninput: (e) => { if (e.target.value.trim() !== '') set(draft, path, Math.min(max, Math.max(min, Math.round(Number(e.target.value) || 0)))); },
    onchange: (e) => { const v = Math.min(max, Math.max(min, Math.round(Number(e.target.value) || 0))); e.target.value = v; set(draft, path, v); },
  });
  // A number where an empty field means Auto (null).
  const autoNum = (path, min, max) => h('input', {
    class: 'field', type: 'number', min, max, placeholder: 'Auto', value: get(draft, path) ?? '',
    oninput: (e) => { if (e.target.value.trim() === '') set(draft, path, null); else set(draft, path, Math.min(max, Math.max(min, Math.round(Number(e.target.value) || 0)))); },
    onchange: (e) => { const n = Math.round(Number(e.target.value)); if (e.target.value.trim() === '' || !Number.isFinite(n)) { e.target.value = ''; set(draft, path, null); return; } const v = Math.min(max, Math.max(min, n)); e.target.value = v; set(draft, path, v); },
  });
  const sel = (path, options) => {
    const s = h('select', { class: 'field', onchange: (e) => set(draft, path, e.target.value) },
      options.map(([v, l]) => h('option', { value: v, selected: get(draft, path) === v }, l)));
    return s;
  };
  const group = (title, note) => [h('h3', { class: 'pgroup' }, title), note ? h('p', { class: 'psec-note' }, note) : null];
  const portmap = check('engine.enable_portmap');
  const portmapNote = h('small', { id: 'portmap-note' });
  portmap.setAttribute('aria-describedby', 'portmap-note');
  const portmapRow = settingsRow('Port forwarding', portmap);
  portmapRow.querySelector('.l').append(portmapNote);
  let saveButton;
  const picker = connectionPicker({
    binding: baseline.engine.network_interface,
    supported: baseline.network_interface_supported === true,
    editable: true,
    onEdit({ restricted, invalid }) {
      saveButton.disabled = invalid;
      portmap.disabled = restricted;
      const st = ctx.status;
      const mapping = st.mapped_port ? `Router forwards external port ${st.mapped_port} (${st.mapped_via}).`
        : st.portmap_searching ? 'Looking for a router…' : 'No port mapping.';
      portmapNote.textContent = restricted
        ? 'UPnP, NAT-PMP, PCP (only on the chosen interface). Port mapping is currently disabled for restricted bindings.'
        : `UPnP, NAT-PMP, PCP. ${mapping}`;
    },
  });
  const limitRow = (label, key) => settingsLimitRow(label, draft.limits[key], (v) => { draft.limits[key] = v; });
  const dirInput = h('input', { class: 'field ro', readOnly: true, value: draft.download_dir });
  const incompleteRows = incompleteFolderRows(draft);
  const autoUpdates = ctx.updates && check('auto_check_updates');
  const checkUpdates = ctx.updates && h('button', {
    class: 'btn', type: 'button',
    onclick: async () => {
      checkUpdates.disabled = true;
      checkUpdates.textContent = 'Checking…';
      try {
        const offer = await ctx.updates.checkNow();
        toast(offer ? `nerTorrent ${offer.version} is available` : 'nerTorrent is up to date.');
      } catch (e) { toast(errText(e), true); }
      finally {
        checkUpdates.disabled = false;
        checkUpdates.textContent = 'Check now';
      }
    },
  }, 'Check now');
  const general = () => {
    const stateDir = h('input', { class: 'field ro', readOnly: true, value: ctx.info.state_dir, title: ctx.info.state_dir });
    return [
      settingsRow('Default download folder', [dirInput, h('button', {
        class: 'btn', type: 'button', hidden: !ctx.caps.nativeDialogs,
        onclick: async () => { const p = await dialog.open({ directory: true, defaultPath: draft.download_dir }); if (typeof p === 'string') { draft.download_dir = p; dirInput.value = p; } },
      }, 'Browse…')], null, dirInput),
      ...incompleteRows,
      settingsRow('Start torrents paused', check('start_paused')),
      ...(ctx.caps.appSettings ? [settingsRow('Notify when a download finishes', check('notify_download_finished'))] : []),
      settingsRow('Appearance', sel('appearance', [['system', 'System'], ['light', 'Light'], ['dark', 'Dark']])),
      settingsRow('State directory', [stateDir,
        h('button', { class: 'btn', type: 'button', hidden: !ctx.caps.reveal, onclick: () => invoke('reveal', { savePath: ctx.info.state_dir, name: '' }).catch((e) => toast(errText(e), true)) }, 'Reveal')],
        'Torrent list, resume data and DHT nodes', stateDir),
      settingsRow('Keep resume data', check('engine.keep_resume_data'), 'Avoids a full recheck after a restart. Applies after restart.'),
      ...(checkUpdates ? [settingsRow('Check for updates automatically', [autoUpdates, checkUpdates], null, autoUpdates)] : []),
    ];
  };
  const connection = () => {
    picker.drawEdit();
    return [
      picker.node,
      h('p', { class: 'psec-note' }, 'Connection and discovery changes apply after restart.'),
      settingsRow('Listen port', num('engine.listen_port', 0, 65535), `0 picks a random port. Now: ${ctx.status.listen_port ?? '—'}.`),
      portmapRow,
      settingsRow('Max peers per torrent', num('engine.max_peers_per_torrent', 1, 5000)),
      settingsRow('New connections per second', num('engine.connects_per_second', 1, 1000)),
      settingsRow('Upload slots per torrent', num('engine.upload_slots', 1, 100)),
      settingsRow('Encryption', sel('engine.encryption', [['enabled', 'Enabled'], ['required', 'Required'], ['disabled', 'Disabled']])),
      settingsRow('uTP', sel('engine.utp', [['enabled', 'Enabled'], ['prefer', 'Prefer'], ['disabled', 'Disabled']])),
      settingsRow('DHT', check('engine.enable_dht')),
      settingsRow('Peer exchange (PEX)', check('engine.enable_pex')),
      settingsRow('Trackers', check('engine.enable_trackers')),
      settingsRow('Local peer discovery', check('engine.enable_lsd'), 'Finds peers on your local network.'),
      ...group('Tracker announce policy', 'Changes apply when you save.'),
      ...trackerAnnounceRows(draft.engine, (key, value) => { draft.engine[key] = value; }),
    ];
  };
  const bandwidth = () => {
    const goals = goalFields(draft.seeding, (v) => { draft.seeding = v; });
    return [
      h('p', { class: 'psec-note' }, 'Changes in this section apply immediately.'),
      limitRow('Download limit', 'download_kib'),
      limitRow('Upload limit', 'upload_kib'),
      ...group('Queue', '0 disables that kind of slot.'),
      settingsRow('Active downloads', num('queue.active_downloads', 0, 10000)),
      settingsRow('Active seeds', num('queue.active_seeds', 0, 10000)),
      settingsRow('Active checking', num('queue.active_checking', 0, 10000)),
      settingsRow('Total active', num('queue.active_limit', 0, 100000)),
      ...group('Seeding', 'Default goals for torrents without their own. When a goal is reached the torrent is paused.'),
      ...goals.rows,
    ];
  };
  const advanced = () => [
    h('p', { class: 'psec-note' }, 'Changes in this section apply after restart, except preallocation.'),
    settingsRow('Preallocation', sel('preallocation', [['sparse', 'Sparse'], ['full', 'Full'], ['none', 'None']]), 'How space is reserved for new downloads.'),
    settingsRow('Create symlinks from torrents (BEP 47)', check('engine.create_symlinks'), 'Only for torrents you trust; never overwrites files.'),
    settingsRow('Store buffer (MiB)', autoNum('engine.store_buffer_mib', 1, 4095), 'Memory for blocks waiting to be written. Auto: RAM/128, 64–128 MiB. Empty uses Auto.'),
    settingsRow('Sync threshold (MiB)', num('engine.sync_threshold_mib', 0, 65536), 'Written bytes after which files are flushed'),
    settingsRow('Resume checkpoint interval (s)', num('engine.checkpoint_secs', 1, 3600)),
    settingsRow('Disk threads', autoNum('engine.disk_threads', 1, 64), 'Auto: one per 4 cores, 4–8. Empty uses Auto.'),
    settingsRow('Hasher threads', autoNum('engine.hasher_threads', 1, 64), 'Auto: one per 2 cores, 2–16. Empty uses Auto.'),
    settingsRow('Network worker threads', autoNum('engine.worker_threads', 1, 16), 'Auto: one per 4 cores, 4–16. Empty uses Auto.'),
    settingsRow('Largest accepted magnet metadata (KiB)', num('engine.max_metadata_kib', 16, 65536)),
  ];
  const sections = [['General', general], ['Connection', connection], ['Bandwidth', bandwidth], ['Advanced', advanced]];
  if (ctx.caps.nativeDialogs) {
    const watch = watchFoldersSection(draft, num('watch_interval_secs', 1, 3600));
    sections.push(['Watch folders', () => watch]);
  }
  if (remote) sections.push(['Remote access', () => [remote.section()]]);
  const panel = h('div', { class: 'panel' });
  const nav = h('nav', { 'aria-label': 'Settings sections' });
  const show = (i) => {
    panel.replaceChildren(...sections[i][1]());
    [...nav.children].forEach((b, j) => (j === i ? b.setAttribute('aria-current', 'true') : b.removeAttribute('aria-current')));
  };
  sections.forEach(([name], i) => nav.append(h('button', { type: 'button', onclick: () => show(i) }, name)));
  show(0);
  if (remote) remote.load();
  const ctl = openSheet({ title: 'Settings', width: 'w560', body: h('div', { class: 'prefs' }, nav, panel), buttons: [], focus: null, onClose: picker.close });
  const restartButtons = () => [
    { label: 'Later', action: () => ctl.close() },
    {
      label: 'Restart engine', kind: 'primary',
      action: async () => {
        try { await invoke('restart_engine'); toast('Engine restarted'); } catch (e) { toast(errText(e), true); }
        ctl.close();
      },
    },
  ];
  ctl.setButtons([
    { label: 'Cancel', action: () => ctl.close() },
    {
      label: 'Save', kind: 'primary',
      action: async () => {
        const binding = picker.update();
        if (binding === null || missingIncompleteFolder(draft)) return;
        const settings = binding === undefined ? draft : { ...draft, engine: { ...draft.engine, network_interface: binding } };
        try {
          let remoteErr = '';
          try { remoteErr = (await remote?.save()) ?? ''; } catch (e) { ctl.setMessage(`Remote access: ${errText(e)}`); show(sections.length - 1); return; }
          if (remoteErr) show(sections.length - 1); // the section re-draws with the new status/error
          const { restart, warning } = await invoke('set_settings', { baseline, settings });
          ctx.settings = await invoke('get_settings');
          if (warning) toast(`Saved, but not applied to the running engine: ${warning}`, true);
          applyTheme(ctx.settings.appearance);
          window.dispatchEvent(new Event('settings-changed'));
          if (restart) { ctl.setMessage(remoteErr ? `Remote access: ${remoteErr}` : 'Some changes apply after the engine restarts.'); ctl.setButtons(restartButtons()); }
          else if (remoteErr) ctl.setMessage(`Remote access: ${remoteErr}`);
          else ctl.close();
        } catch (e) { toast(errText(e), true); }
      },
    },
  ]);
  saveButton = ctl.defaultBtn;
  picker.start();
  nav.firstElementChild.focus();
}

// ---- Web: move storage and settings ----

/** Move the torrents' data: the folder is typed, since a browser cannot browse the server. */
export function moveSheet(rows, onDone) {
  const folder = folderField(rows[0].save_path, 'Move to');
  const error = h('div', { class: 'err-text', role: 'alert', hidden: true });
  const ctl = openSheet({
    title: 'Move Storage',
    subtitle: rows.length === 1 ? rows[0].name : `${rows.length} torrents`,
    body: [folder.node, error],
    buttons: [],
    focus: folder.input,
  });
  ctl.setButtons([
    { label: 'Cancel', action: () => ctl.close() },
    {
      label: 'Move', kind: 'primary',
      action: async () => {
        const dir = folder.input.value.trim();
        if (!dir) return;
        error.hidden = true;
        const failures = [];
        for (const r of rows) {
          try { await invoke('move_storage', { id: r.id, savePath: dir }); } catch (e) { failures.push(rows.length > 1 ? `${r.name}: ${errText(e)}` : errText(e)); }
        }
        onDone?.();
        if (!failures.length) { rememberPath(dir); ctl.close(); return; }
        error.textContent = failures.join('\n');
        error.hidden = false;
      },
    },
  ]);
  folder.input.select();
}

/**
 * The browser's Settings: what `ntd` lets a session change (default folder, global limits, queue
 * sizes, default seeding goals and tracker announce policy), browser appearance and Log out.
 */
export function webSettingsSheet() {
  return openWithWebSettings(showWebSettingsSheet);
}

function showWebSettingsSheet() {
  const s = ctx.session;
  const editable = s.network_interface_editable === true;
  const picker = connectionPicker({
    binding: s.network_interface,
    supported: s.network_interface_supported === true,
    editable,
    note: editable ? 'Changes apply when the engine is restarted from the desktop app.'
      : 'To change this setting, edit [engine].network_interface in the daemon configuration and restart ntd.',
    onEdit({ invalid }) { ctl.defaultBtn.disabled = invalid; },
  });
  const draft = {
    download_dir: s.download_dir ?? '',
    incomplete_dir: s.incomplete_dir ?? null,
    incomplete_dir_enabled: s.incomplete_dir_enabled === true,
    speed_limit_down_enabled: !!s.speed_limit_down_enabled, speed_limit_down: s.speed_limit_down ?? 0,
    speed_limit_up_enabled: !!s.speed_limit_up_enabled, speed_limit_up: s.speed_limit_up ?? 0,
    download_queue_enabled: !!s.download_queue_enabled, download_queue_size: s.download_queue_size ?? 0,
    seed_queue_enabled: !!s.seed_queue_enabled, seed_queue_size: s.seed_queue_size ?? 0,
    announce_to_all_tiers: s.announce_to_all_tiers ?? true,
    announce_to_all_trackers: s.announce_to_all_trackers ?? false,
  };
  let goals = goalsFromSession(s);
  // What the sheet opened with: Save sends only the settings edited here, so a value another
  // client changed meanwhile is not overwritten with this sheet's stale copy.
  const opened = { ...draft, ...goalsToSession(goals) };
  let appearance = readAppearance();
  const dir = folderField(draft.download_dir, 'Default download folder');
  dir.input.removeAttribute('aria-label');
  dir.input.addEventListener('input', () => { draft.download_dir = dir.input.value; });
  const speed = (label, key) => settingsLimitRow(label, draft[`${key}_enabled`] ? draft[key] : null,
    (v) => {
      draft[`${key}_enabled`] = v != null;
      if (v != null) draft[key] = v;
    }, 'kB');
  // `base` is download_queue or seed_queue: the server fields are <base>_size and <base>_enabled.
  const queue = (label, base) => {
    const key = `${base}_size`;
    const en = `${base}_enabled`;
    const toggle = checkbox('Limit', draft[en]);
    const on = toggle.input;
    const n = h('input', { class: 'field num', type: 'number', min: 0, max: 10000, step: 1, value: draft[key], disabled: !draft[en] });
    on.addEventListener('change', () => { draft[en] = on.checked; n.disabled = !on.checked; });
    n.addEventListener('change', () => { const v = intIn(n, 0, 10000, draft[key]); n.value = v; draft[key] = v; });
    const row = settingsRow(label, [n, toggle.node], null, n);
    qualifySettingsToggle(row, toggle);
    return row;
  };
  const theme = h('select', { class: 'field',
    onchange: (e) => { appearance = e.target.value; applyTheme(appearance); } },
    [['system', 'System'], ['light', 'Light'], ['dark', 'Dark']].map(([v, l]) => h('option', { value: v, selected: appearance === v }, l)));
  const goalFieldsView = goalFields({ ...goals, action_on_reach: 'pause' }, (v) => { goals = v; });
  const body = [
    h('h3', { class: 'pgroup first' }, 'Downloads'),
    settingsRow('Default download folder', dir.node.querySelector('.hrow'), 'Must be inside an allowed folder.', dir.input),
    ...(typeof s.incomplete_dir_enabled === 'boolean'
      ? incompleteFolderRows(draft, 'Must be inside an allowed folder.') : []),
    h('h3', { class: 'pgroup' }, 'Speed limits'),
    speed('Download limit', 'speed_limit_down'),
    speed('Upload limit', 'speed_limit_up'),
    h('h3', { class: 'pgroup' }, 'Queue'),
    queue('Active downloads', 'download_queue'),
    queue('Active seeds', 'seed_queue'),
    h('h3', { class: 'pgroup' }, 'Default seeding goals'),
    h('p', { class: 'psec-note' }, 'For torrents without their own goals. When a goal is reached the torrent is paused.'),
    ...goalFieldsView.rows,
    h('h3', { class: 'pgroup' }, 'Connection'),
    picker.node,
    ...trackerAnnounceRows(draft, (key, value) => { draft[key] = value; }),
    h('h3', { class: 'pgroup' }, 'This browser'),
    settingsRow('Appearance', theme),
    transport?.caps.logout ? settingsRow('Session', h('button', { class: 'btn', type: 'button', onclick: async () => {
      try { await transport.logout(); } catch (e) { toast(errText(e), true); }
    } }, 'Log out'), null, null) : null,
  ];
  const ctl = openSheet({ title: 'Settings', width: 'w560', body: h('div', { class: 'webprefs' }, body), buttons: [], focus: null,
    onCancel: (c) => { applyTheme(ctx.settings.appearance); c.close(); }, onClose: picker.close });
  ctl.setButtons([
    { label: 'Cancel', action: (c) => c.cancel() },
    {
      label: 'Save', kind: 'primary',
      action: async () => {
        const binding = picker.update();
        if (binding === null || missingIncompleteFolder(draft)) return;
        const next = { ...draft, download_dir: draft.download_dir.trim(), ...goalsToSession(goals) };
        const groups = [['download_dir'], ['incomplete_dir'], ['incomplete_dir_enabled'],
          ['speed_limit_down_enabled', 'speed_limit_down'],
          ['speed_limit_up_enabled', 'speed_limit_up'], ['download_queue_enabled', 'download_queue_size'],
          ['seed_queue_enabled', 'seed_queue_size'], ['seed_ratio_limited', 'seed_ratio_limit'],
          ['idle_seeding_limit_enabled', 'idle_seeding_limit'],
          ...trackerAnnounceOptions.map(([key]) => [key])];
        const update = {};
        for (const keys of groups) {
          if (keys.some((k) => next[k] !== opened[k])) for (const k of keys) if (k in next) update[k] = next[k];
        }
        if (!update.download_dir) delete update.download_dir;
        if (!update.incomplete_dir) delete update.incomplete_dir;
        if (binding !== undefined) update.network_interface = binding;
        try {
          if (Object.keys(update).length) await invoke('set_session_settings', update);
          saveAppearance(appearance);
          if (update.download_dir) rememberPath(update.download_dir);
          await loadWebSettings(invoke, ctx);
          ctx.settings.appearance = appearance;
          applyTheme(appearance);
          window.dispatchEvent(new Event('settings-changed'));
          ctl.close();
        } catch (e) { toast(errText(e), true); }
      },
    },
  ]);
  picker.start();
  ctl.el.querySelector('input:not(:disabled)')?.focus();
}
