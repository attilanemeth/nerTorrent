// Modal sheets: add torrent, add link, remove, create torrent, limits, seeding goals, labels, settings.

import { formatTrackerTiers, trackerDraft } from './tracker-editor.js';
import { addPreviewFiles, fileCount, textButton } from './add-file-tree.js';
import { addHeldMagnet, magnetAdd } from './add-magnet.js';
import { addLinkBatch } from './add-links.js';
import { linkBatchSheet } from './add-links-sheet.js';
import { addTorrent, applyTheme, ctx, dialog, errText, fetchTorrentUrl, invoke, listen, previewTorrent, torrentSelectionSummary, transport } from './api.js';
import { batchFileSelection, batchFileSelectionSubmission, selectionSubmission } from './file-selection.js';
import { addLabels, labelChips, planLabelEdits } from './filter.js';
import { icon } from './icons.js';
import { createDestination, definitionsEditable, definitionsOf, definitionsUpdate, labelSuggestions, validateName, withDefinition, withFolder, withoutDefinition } from './label-defaults.js';
import { contentBanner } from './suspicious-files.js';
import { previewChanged } from './preview-pagination.js';
import { networkInterfacePicker, networkStatus } from './network-interface.js';
import { playback } from './playback.js';
import { proxyDraft, proxySection, proxyUpdate, validateProxy, wipeProxyPassword } from './proxy.js';
import { NO_TLS_HINT, addDir, buildPayload, canEnable, draftFromState, enableHint, isDirty, parsePort, removeDir, statusOf, validate } from './remote.js';
import { DAYS, altFromDesktop, altFromSession, altSessionPatch, altToDesktop, dayMaskHas, dayMaskSet, minutesToTime, timeToMinutes, validateAlt } from './speed-limits.js';
import { basename, dirname, fmtBytes, fmtGoals, h, parseLinkBatch, seedTimeParts, toast, visibleFilePath } from './util.js';
import { goalsFromSession, goalsToSession, loadWebSettings, pathChoices, readAppearance, readContentPreferences, rememberPath, saveAppearance, saveContentPreferences } from './webprefs.js';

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

let folderErrorSeq = 0;

function folderFeedback(input) {
  const node = h('div', { class: 'err-text folder-error', id: `folder-error-${++folderErrorSeq}`, role: 'alert', hidden: true });
  const clear = () => {
    node.hidden = true;
    node.textContent = '';
    input.removeAttribute('aria-invalid');
    input.removeAttribute('aria-errormessage');
  };
  input.addEventListener('input', clear);
  input.addEventListener('change', clear);
  return {
    node, clear,
    show(message) {
      node.hidden = false;
      node.textContent = message;
      input.setAttribute('aria-invalid', 'true');
      input.setAttribute('aria-errormessage', node.id);
      input.focus();
      node.scrollIntoView({ block: 'nearest' });
    },
  };
}

let labelListSeq = 0;

/**
 * The folder and label fields of an add sheet. The folder follows the labels (automatic) until the
 * user picks one; "Use label default" goes back. `savePath` starts a manual choice (a folder carried
 * over from another sheet). `onFolder` runs when the shown folder changes (free-space display).
 */
function destinationFields({ labels = [], savePath, onFolder } = {}) {
  const definitions = definitionsOf(ctx.settings);
  const state = createDestination({ definitions, fallback: ctx.settings.download_dir, labels, savePath });
  const folder = folderField(state.folder);
  const chips = h('div', { class: 'chips', role: 'list', 'aria-label': 'Labels' });
  const listId = `add-labels-${++labelListSeq}`;
  const datalist = h('datalist', { id: listId });
  const input = h('input', { class: 'field', 'aria-label': 'Add label', placeholder: 'Add a label', maxLength: 128, autocomplete: 'off', spellcheck: false });
  input.setAttribute('list', listId);
  const reset = h('button', { class: 'btn', type: 'button', hidden: true, onclick: () => { state.useDefault(); sync(); } }, 'Use label default');
  const note = h('small', { class: 'muted dest-note' });
  let disabled = false;

  function sync(notify = true) {
    if (folder.input.value !== state.folder) folder.input.value = state.folder;
    reset.hidden = !state.manual;
    note.textContent = !state.manual && state.labelFolder ? 'Chosen by the first label with a folder.' : '';
    const have = new Set(state.labels.map((l) => l.toLowerCase()));
    datalist.replaceChildren(...labelSuggestions(definitions, ctx.knownLabels ?? [])
      .filter((l) => !have.has(l.toLowerCase())).map((l) => h('option', { value: l })));
    renderChips();
    if (notify) onFolder?.();
  }
  function renderChips() {
    chips.replaceChildren(...state.labels.map((label) => h('span', { class: 'chip', role: 'listitem' },
      h('span', { class: 'chip-text', title: label }, label),
      h('button', { class: 'chip-x', type: 'button', disabled, 'aria-label': `Remove ${label}`, html: icon('x', 'sm'),
        onclick: () => { state.removeLabel(label); sync(); input.focus(); } }))));
  }
  const commit = () => {
    if (!input.value.trim()) return false;
    state.addLabels(input.value);
    input.value = '';
    sync();
    return true;
  };
  input.addEventListener('keydown', (e) => { if (e.key === 'Enter' && !e.isComposing && commit()) { e.preventDefault(); e.stopPropagation(); } });
  input.addEventListener('change', commit);
  const edited = (e) => {
    if (folder.input.value === state.folder) return;
    // While typing, a blank field keeps the manual choice; leaving it blank means automatic.
    if (!folder.input.value.trim() && e.type !== 'change') return;
    state.chooseFolder(folder.input.value);
    sync();
  };
  folder.input.addEventListener('input', edited);
  folder.input.addEventListener('change', edited);
  sync(false);
  const labelNode = h('div', { class: 'fld' }, h('label', {}, 'Labels'), chips, input, datalist);
  folder.node.querySelector('.hrow').append(reset);
  folder.node.append(note);
  return {
    state, folder, labelNode,
    nodes: [labelNode, folder.node],
    /** Add options for the host: labels, and a save path only after a manual folder choice. */
    submission() { commit(); return state.submission(); },
    setDisabled(value) {
      if (disabled === value) return;
      disabled = value;
      input.disabled = folder.input.disabled = folder.browse.disabled = reset.disabled = value;
      renderChips();
    },
  };
}

const nameOf = (item) => (typeof item === 'string' ? item : item.name);

const contentPreferences = [
  ['warn_suspicious_files', 'Warn about suspicious files when adding torrents'],
  ['skip_suspicious_files', 'Leave suspicious files unselected'],
];

function checkbox(label, checked = false) {
  const input = h('input', { type: 'checkbox', checked });
  return { input, node: h('label', { class: 'chk' }, input, h('span', {}, label)) };
}

function addOptions(dest, paused) {
  return { ...dest.submission(), paused: paused.input.checked };
}

async function submitTorrent(file, options, selection, infoHash) {
  const { files, skipDefault, selectionRules } = selectionSubmission(selection);
  const added = await addTorrent(file, {
    ...options, filePriorities: files, skipDefault, selectionRules, previewInfoHash: infoHash,
  });
  if (transport.name === 'http' && options.savePath !== undefined) rememberPath(options.savePath);
  return added;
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

function addSingleTorrentSheet(file, onAdded, { savePath, labels = [], startPaused = ctx.settings.start_paused } = {}) {
  const name = basename(nameOf(file));
  const dest = destinationFields({ labels, savePath, onFolder: () => refreshDiskSpace() });
  const folder = dest.folder;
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
    body: [preview, ...dest.nodes, paused.node, error],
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
    dest.setDisabled(true);
    paused.input.disabled = cancelButton.disabled = true;
    error.textContent = '';
    tree.setBusy(true);
    updateAdd();
    try {
      await submitTorrent(file, addOptions(dest, paused), selection, infoHash);
    } catch (e) {
      ctl.busy = false;
      dest.setDisabled(false);
      paused.input.disabled = cancelButton.disabled = false;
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
      tree = addPreviewFiles(page, ctx.settings, {
        fetchPage,
        fetchSummary: (request, signal) => torrentSelectionSummary(file, request, signal),
        onChange: updateAdd,
        onInvalid: invalidate,
      });
      selection = tree.selection;
      ctl.setSubtitle(`${visibleFilePath(page.name)} · ${fileCount(page.files_total)} · ${fmtBytes(page.total_size)}`);
      preview.replaceChildren(...tree.nodes);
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
  const dest = destinationFields();
  const paused = checkbox('Start paused', ctx.settings.start_paused);
  const list = h('ul', { class: 'list' });
  const warnings = h('div');
  const error = h('div', { class: 'err-text add-errors', role: 'alert' });
  const retry = textButton('Retry previews', load);
  let entries = initialPaths.map((file) => ({ file }));
  let request;
  const ctl = openSheet({
    title: `Add ${entries.length} Torrents`,
    body: [list, warnings, ...dest.nodes, paused.node, error, retry],
    onClose: () => request?.abort(),
    buttons: [
      { label: 'Cancel', action: (c) => c.cancel() },
      { label: 'Add', kind: 'primary', disabled: true, action: submit },
    ],
  });
  const cancel = ctl.foot.querySelector('.btn');

  function render() {
    list.replaceChildren(...entries.slice(0, 4).map(({ file }) =>
      h('li', { title: nameOf(file) }, visibleFilePath(basename(nameOf(file))))),
    ...(entries.length > 4 ? [h('li', {}, `and ${entries.length - 4} more`)] : []));
    warnings.replaceChildren(...entries.flatMap((entry) => entry.banner ? [entry.banner.node] : []));
    for (const entry of entries) {
      entry.banner?.update(entry.warning.flagged_files - (entry.skipDanger ? entry.warning.danger_files : 0), ctl.busy);
    }
    error.textContent = entries.flatMap(({ file, error }) => error ? [`${basename(nameOf(file))}: ${error}`] : []).join('\n');
    retry.hidden = !!request || !entries.some((entry) => !entry.infoHash);
    retry.disabled = ctl.busy;
    ctl.defaultBtn.disabled = !!request || ctl.busy || !entries.some((entry) => entry.infoHash);
  }

  async function load() {
    const controller = new AbortController();
    request = controller;
    ctl.setMessage('Reading file lists…');
    render();
    for (const entry of entries) {
      if (entry.infoHash) continue;
      try {
        const { info_hash, content_warning } = await previewTorrent(entry.file, {}, controller.signal);
        if (controller.signal.aborted) return;
        Object.assign(entry, batchFileSelection(info_hash, content_warning, ctx.settings));
        entry.error = undefined;
        if (!entry.warning) continue;
        entry.banner = contentBanner(entry.warning, {
          showSelection: true,
          name: visibleFilePath(basename(nameOf(entry.file))),
          selectDanger: entry.skipDanger ? () => { entry.skipDanger = false; render(); } : undefined,
        });
      } catch (reason) {
        if (controller.signal.aborted) return;
        entry.error = errText(reason);
      }
    }
    request = undefined;
    ctl.setMessage('');
    render();
  }

  async function submit() {
    if (ctl.busy || request) return;
    ctl.busy = paused.input.disabled = cancel.disabled = true;
    dest.setDisabled(true);
    render();
    const remaining = [];
    let added = false;
    const options = addOptions(dest, paused);
    for (const entry of entries) {
      if (entry.infoHash) {
        const { file, infoHash } = entry;
        try {
          await submitTorrent(file, options, batchFileSelectionSubmission(entry), infoHash);
          added = true;
          continue;
        } catch (reason) {
          entry.error = errText(reason);
          if (previewChanged(reason)) {
            entry.infoHash = entry.banner = undefined;
          }
        }
      }
      remaining.push(entry);
    }
    if (added) onAdded?.();
    if (!remaining.length) { ctl.close(); return; }
    entries = remaining;
    ctl.busy = paused.input.disabled = cancel.disabled = false;
    dest.setDisabled(false);
    render();
  }

  void load();
}

const isTorrentUrl = (value) => /^https?:/i.test(value);

/** Add a link or reopen a held magnet from the library. A dropped or pasted URL starts loading immediately. */
export function addLinkSheet(prefill = '', onChanged, held, onShowTorrent) {
  const show = () => {
    const parsed = parseLinkBatch(prefill);
    if (!held && parsed.rows.length > 1) return showBatchLinkSheet(parsed.rows, onChanged, onShowTorrent);
    const value = parsed.rows.length === 1 ? parsed.rows[0].value : prefill;
    showAddLinkSheet(value, onChanged, held, onShowTorrent, parsed.error ?? parsed.rows[0]?.error);
  };
  if (!held && transport.name === 'http') return openWithWebSettings(show);
  show();
}

function showBatchLinkSheet(rows, onChanged, onShowTorrent, initial = {}) {
  const dest = destinationFields(initial);
  const paused = checkbox('Start paused', initial.paused ?? ctx.settings.start_paused);
  linkBatchSheet({
    openSheet, dest, paused, autoStart: checkbox('Start magnets when their file list arrives', true), onShowTorrent,
    makeBatch: (onChange) => addLinkBatch(rows, {
      fetchUrl: (url, signal) => fetchTorrentUrl({ url }, signal, { retainMetainfo: false }),
      preview: previewTorrent,
      addFile: submitTorrent,
      async addMagnet(uri, options, autoConfirm) {
        const added = await addHeldMagnet(invoke, uri, options, autoConfirm);
        if (transport.name === 'http' && options.savePath !== undefined) rememberPath(options.savePath);
        return added;
      },
      refresh: onChanged, settings: ctx.settings, onChange,
    }),
  });
}

function showAddLinkSheet(prefill, onChanged, held, onShowTorrent, inputError) {
  const multiline = !held && (!prefill || !!inputError);
  const input = h(multiline ? 'textarea' : 'input', {
    class: multiline ? 'field link-text' : 'field', id: 'link-input', value: prefill,
    rows: multiline ? 4 : undefined, spellcheck: false, autocomplete: 'off',
    'aria-describedby': 'link-error', 'aria-invalid': inputError ? 'true' : undefined,
  });
  const linkField = h('div', { class: 'fld', hidden: !!held }, h('label', { for: 'link-input' }, 'Magnet link or torrent URL'), input);
  const error = h('div', { class: 'err-text add-error', id: 'link-error', role: 'alert' }, inputError);
  // A held magnet already has its labels and folder: show them, read-only.
  const dest = destinationFields({
    labels: held?.labels ?? [], savePath: held ? (held.complete_path ?? held.save_path) : undefined,
    onFolder: () => refreshDiskSpace(),
  });
  const folder = dest.folder;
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
    title: held ? 'Choose Files' : prefill && !inputError ? 'Add Link' : 'Add Links', subtitle: held?.name, width: 'w520',
    body: [linkField, preview, ...dest.nodes, paused.node, error],
    onCancel: cancel,
    onClose: () => urlRequest?.abort(),
    buttons: [
      { label: 'Cancel', action: (c) => c.cancel() },
      { label: 'Add', kind: 'primary', action: submit },
    ],
    focus: held ? skip : input,
  });
  const cancelButton = ctl.foot.querySelector('.btn');

  input.addEventListener('input', () => {
    const { rows, error: limit } = parseLinkBatch(input.value);
    const problem = limit ?? (rows.length === 1 ? rows[0].error : undefined);
    ctl.defaultBtn.textContent = rows.length > 1 ? 'Continue' : 'Add';
    error.textContent = problem ?? '';
    if (problem) input.setAttribute('aria-invalid', 'true');
    else input.removeAttribute('aria-invalid');
  });
  input.addEventListener('keydown', (event) => {
    if (multiline && event.key === 'Enter' && !event.isComposing && !ctl.defaultBtn.disabled &&
        (event.ctrlKey || event.metaKey)) {
      event.preventDefault();
      event.stopPropagation();
      ctl.defaultBtn.click();
    }
  });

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
    dest.setDisabled(busy || !entering);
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
    tree = addPreviewFiles(page, ctx.settings, {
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
    selection = tree.selection;
    ctl.el.classList.replace('w520', 'w620');
    ctl.setSubtitle(`${visibleFilePath(page.name)} · ${fileCount(page.files_total)} · ${fmtBytes(page.total_size)}`);
    const focus = [skip, retry, cancelButton, input].includes(document.activeElement);
    preview.replaceChildren(...tree.nodes);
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
      if (!ctx.caps.nativeDialogs && !held && dest.state.manual) rememberPath(folder.input.value);
      close();
    });
  }

  function startMagnet(uri) {
    return perform(() => flow.start(uri, dest.submission(), paused.input.checked), () => {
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
    const { savePath, labels } = dest.submission();
    const defaults = { savePath, labels, startPaused: paused.input.checked };
    ctl.close(() => addSingleTorrentSheet(result.file, onChanged, defaults));
  }

  function submit() {
    if (urlRequest) return;
    if (flow.phase === 'input') {
      const { rows, error: limit } = parseLinkBatch(input.value);
      const problem = limit ?? (rows.length === 1 ? rows[0].error : undefined);
      if (problem) {
        error.textContent = problem;
        input.setAttribute('aria-invalid', 'true');
        input.focus();
        return;
      }
      if (rows.length > 1) {
        const initial = addOptions(dest, paused);
        ctl.close(() => showBatchLinkSheet(rows, onChanged, onShowTorrent, initial));
        return;
      }
      const link = rows[0]?.value ?? input.value.trim();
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
  else if (!inputError && isTorrentUrl(prefill)) void download(prefill);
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

/**
 * The Labels list of Settings. `getList`/`setList` read and replace the draft definitions. Each row
 * has a name, an optional folder, Clear folder and Remove; the last row adds a label. Read-only
 * (names and folders as text) when the host does not allow edits.
 */
function labelDefinitionsEditor(getList, setList, editable) {
  const rows = h('div', { class: 'label-defs' });
  let folders = new Map();
  const error = h('div', { class: 'err-text', role: 'alert' });
  const nameInput = h('input', { class: 'field', 'aria-label': 'New label name', placeholder: 'Label name', maxLength: 128, autocomplete: 'off', spellcheck: false });
  const folderNew = folderField('', 'Folder for the new label');
  folderNew.input.placeholder = 'Folder (optional)';
  const apply = (list) => { setList(list); error.textContent = ''; render(); };
  const add = () => {
    const message = validateName(getList(), nameInput.value);
    error.textContent = message;
    if (message) { nameInput.setAttribute('aria-invalid', 'true'); nameInput.focus(); return false; }
    nameInput.removeAttribute('aria-invalid');
    apply(withDefinition(getList(), nameInput.value, folderNew.input.value.trim()));
    nameInput.value = folderNew.input.value = '';
    nameInput.focus();
    return true;
  };
  for (const input of [nameInput, folderNew.input]) {
    input.addEventListener('keydown', (e) => { if (e.key === 'Enter' && !e.isComposing) { e.preventDefault(); e.stopPropagation(); add(); } });
  }
  function render() {
    const list = getList();
    const nextFolders = new Map();
    const body = list.length ? list.map((def, i) => {
      if (!editable) {
        return h('div', { class: 'label-def label-def-ro', role: 'listitem' },
          h('span', { class: 'label-def-name', title: def.name }, def.name),
          h('span', { class: 'label-def-folder muted', title: def.download_dir ?? '' }, def.download_dir ?? 'No folder'));
      }
      let entry = folders.get(def.name);
      if (!entry) {
        const folder = folderField(def.download_dir ?? '', `Folder for ${def.name}`);
        const sync = () => {
          const current = getList();
          setList(withFolder(current, current.findIndex((item) => item.name === def.name), folder.input.value));
        };
        folder.input.addEventListener('input', sync);
        folder.input.addEventListener('change', sync);
        entry = { folder, feedback: folderFeedback(folder.input) };
      }
      const { folder, feedback } = entry;
      if (folder.input.value.trim() !== (def.download_dir ?? '')) {
        folder.input.value = def.download_dir ?? '';
        feedback.clear();
      }
      folder.input.title = def.download_dir ?? '';
      nextFolders.set(def.name, entry);
      return h('div', { class: 'label-def', role: 'listitem' },
        h('span', { class: 'label-def-name', title: def.name }, def.name),
        h('div', { class: 'label-def-folder' }, folder.input, folder.browse),
        h('button', { class: 'btn', type: 'button', 'aria-label': `Clear folder of ${def.name}`, disabled: !def.download_dir,
          onclick: () => apply(withFolder(getList(), i, '')) }, 'Clear folder'),
        h('button', { class: 'btn', type: 'button', 'aria-label': `Remove label ${def.name}`,
          onclick: () => apply(withoutDefinition(getList(), i)) }, 'Remove'),
        feedback.node);
    }) : [h('span', { class: 'muted' }, 'No labels have settings yet.')];
    rows.replaceChildren(...body);
    folders = nextFolders;
  }
  render();
  const note = editable
    ? 'A label with a folder selects that folder when you add a torrent with it. Changing labels later never moves files.'
    : 'This host does not allow editing label folders here. Use the desktop app Settings.';
  return {
    nodes: [
      h('p', { class: 'psec-note' }, note),
      h('div', { role: 'list', 'aria-label': 'Label folders' }, rows),
      ...(editable ? [h('div', { class: 'label-def label-def-new' }, nameInput,
        h('div', { class: 'label-def-folder' }, folderNew.input, folderNew.browse),
        h('button', { class: 'btn', type: 'button', onclick: add }, 'Add')), error] : []),
    ],
    refresh: render,
    clearFolderErrors() {
      for (const { feedback } of folders.values()) feedback.clear();
    },
    showFolderError(label, path, message) {
      const entry = folders.get(label);
      if (!entry || entry.folder.input.value.trim() !== path) return false;
      entry.feedback.show(message);
      return true;
    },
    /** Adds a pending new-label row as if Add were pressed; false (with the inline error) when invalid. */
    commitPending: () => !editable || !nameInput.value.trim() || add(),
  };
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
      h('p', { class: 'psec-note' }, 'Seeding time includes idle time while the torrent is available to peers.'),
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
  const feedback = folderFeedback(folder.input);
  const sync = () => {
    draft.incomplete_dir_enabled = toggle.input.checked;
    folder.input.disabled = folder.browse.disabled = !toggle.input.checked;
    if (folder.input.disabled) feedback.clear();
  };
  const read = () => {
    const path = folder.input.value;
    draft.incomplete_dir = (ctx.caps.nativeDialogs ? path : path.trim()) || null;
  };
  toggle.input.addEventListener('change', sync);
  folder.input.addEventListener('change', read);
  folder.input.addEventListener('input', read);
  sync();
  const rows = [
    settingsRow('Incomplete downloads', toggle.node, 'Applies to new downloads.', toggle.input),
    settingsRow('Incomplete download folder', h('div', { class: 'fld settings-folder' }, folder.node.querySelector('.hrow'), feedback.node), note, folder.input),
  ];
  return { rows, folder, feedback };
}

const MISSING_INCOMPLETE_FOLDER = 'Choose a folder for incomplete downloads.';

function settingsLimitRow(label, kib, onChange, unitName) {
  const field = limitField(kib, false, onChange, unitName);
  const row = settingsRow(label, field.controls, null, field.input);
  field.unit.id = `${field.input.id}-unit`;
  field.input.setAttribute('aria-describedby', field.unit.id);
  qualifySettingsToggle(row, field.toggle);
  row.querySelector('.l').append(field.note);
  return row;
}


/**
 * The "Alternative speed limits" rows shared by both Settings views: two limits, the schedule
 * switch, From/To times, weekday boxes and the local-time note. `model` is { down, up, enabled,
 * begin, end, days } (see speed-limits.js); it is edited in place and `onChange(model)` fires on
 * every edit. A time that is not valid is null, which `validateAlt` rejects on Save.
 */
function altSpeedRows(model, unitName, onChange) {
  const changed = () => onChange?.(model);
  const limit = (label, key) => {
    const input = h('input', { class: 'field num', type: 'number', min: 0, max: MAX_KIB, step: 1, value: model[key], 'aria-label': `Alternative ${label.toLowerCase()}` });
    const unit = h('span', { class: 'unit' }, `${unitName}/s`);
    input.addEventListener('input', () => {
      const v = Number(input.value);
      model[key] = input.value.trim() !== '' && Number.isInteger(v) ? v : null;
      changed();
    });
    const row = settingsRow(label, [input, unit], 'Zero stops that direction.', input);
    input.setAttribute('aria-describedby', (unit.id = `${input.id}-unit`));
    return row;
  };
  const schedule = h('div', { class: 'alt-schedule', hidden: !model.enabled });
  const on = checkbox('Schedule alternative speed limits', model.enabled);
  on.input.addEventListener('change', () => { model.enabled = on.input.checked; schedule.hidden = !model.enabled; changed(); });
  const time = (key, label) => {
    const input = h('input', { class: 'field', type: 'time', value: minutesToTime(model[key]), 'aria-label': label });
    input.addEventListener('input', () => { model[key] = timeToMinutes(input.value); changed(); });
    return input;
  };
  const from = time('begin', null);
  const to = time('end', 'To');
  const days = h('div', { class: 'alt-days', role: 'group', 'aria-label': 'Days' },
    DAYS.map((d) => {
      const c = checkbox(d.label, dayMaskHas(model.days, d.bit));
      c.input.setAttribute('aria-label', d.name);
      c.input.addEventListener('change', () => { model.days = dayMaskSet(model.days, d.bit, c.input.checked); changed(); });
      return c.node;
    }));
  const error = h('div', { class: 'alt-error', role: 'alert', hidden: true });
  schedule.append(
    settingsRow('From', h('div', { class: 'alt-time' }, from, h('span', {}, 'To'), to), null, from),
    h('div', { class: 'alt-row' }, days),
    h('p', { class: 'psec-note' }, "Uses the host computer's local time."),
    error);
  return {
    nodes: [limit('Download limit', 'down'), limit('Upload limit', 'up'), h('div', { class: 'alt-row' }, on.node), schedule],
    /** Shows the validation error (or clears it) and returns it. */
    check() {
      const msg = validateAlt(model);
      error.textContent = msg ?? '';
      error.hidden = !msg;
      if (msg) toast(msg, true);
      return msg;
    },
  };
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

/** A yes/no sheet. Resolves true on the confirm button, false on Cancel, Escape or any other close. */
export function confirmSheet({ title, message, detail, confirmLabel = 'OK' }) {
  return new Promise((resolve) => {
    let answer = false;
    openSheet({
      title,
      body: [h('p', {}, message), detail ? h('p', {}, h('bdi', {}, detail)) : null],
      buttons: [
        { label: 'Cancel', action: (ctl) => ctl.close() },
        { label: confirmLabel, kind: 'primary', action: (ctl) => { answer = true; ctl.close(); } },
      ],
      onClose: () => resolve(answer),
    });
  });
}

/** Settings → Player (desktop): the saved player and its Choose and Reset buttons. Applies at once. */
function playerSection(row) {
  const path = h('input', { class: 'field ro', readOnly: true, 'aria-label': 'Media player', placeholder: 'Not chosen' });
  const reset = h('button', { class: 'btn', type: 'button' }, 'Reset');
  const choose = h('button', { class: 'btn', type: 'button' }, 'Choose…');
  const show = () => {
    const value = ctx.settings?.player_path ?? '';
    path.value = value;
    path.title = value;
    reset.disabled = !value;
  };
  const guarded = (work) => async () => {
    choose.disabled = reset.disabled = true;
    try { await work(); } catch (e) { toast(errText(e), true); } finally { choose.disabled = false; show(); }
  };
  choose.addEventListener('click', guarded(() => playback.choosePlayer()));
  reset.addEventListener('click', guarded(() => playback.resetPlayer()));
  show();
  // Label and hint on top at full width, the path and buttons on a line below.
  const stacked = row('Media player', [path, choose, reset], 'Plays audio and video while they download. The stream address is passed to this app and may stay in its history.', path);
  stacked.classList.add('stack');
  return [
    h('p', { class: 'psec-note' }, 'Changes in this section apply immediately.'),
    stacked,
  ];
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
  // Only real nodes: the section is filled with `append`, which would show a null as text.
  const group = (title, note) => (note ? [h('h3', { class: 'pgroup' }, title), h('p', { class: 'psec-note' }, note)] : [h('h3', { class: 'pgroup' }, title)]);
  const portmap = check('engine.enable_portmap');
  const portmapNote = h('small', { id: 'portmap-note' });
  portmap.setAttribute('aria-describedby', 'portmap-note');
  const portmapRow = settingsRow('Port forwarding', portmap);
  portmapRow.querySelector('.l').append(portmapNote);
  let saveButton;
  // The proxy form keeps its own draft, so the typed password never enters `ctx` or `draft`.
  const proxyBaseline = baseline.engine.proxy ? proxyDraft(baseline.engine.proxy) : null;
  const proxyForm = proxyBaseline && structuredClone(proxyBaseline);
  let proxyView = null, pickerInvalid = false, pickerRestricted = false;
  const updateSave = () => {
    if (!saveButton) return;
    saveButton.disabled = pickerInvalid
      || (!!proxyForm && Object.keys(validateProxy(proxyForm, proxyBaseline, pickerRestricted)).length > 0);
  };
  const picker = connectionPicker({
    binding: baseline.engine.network_interface,
    supported: baseline.network_interface_supported === true,
    editable: true,
    onEdit({ restricted, invalid }) {
      pickerInvalid = invalid;
      pickerRestricted = restricted;
      if (proxyView) proxyView.refresh(); else updateSave();
      portmap.disabled = restricted;
      const st = ctx.status;
      const mapping = st.mapped_port ? `Router forwards external port ${st.mapped_port} (${st.mapped_via}).`
        : st.portmap_searching ? 'Looking for a router…' : 'No port mapping.';
      portmapNote.textContent = restricted
        ? 'UPnP, NAT-PMP, PCP (only on the chosen interface). Port mapping is currently disabled for restricted bindings.'
        : `UPnP, NAT-PMP, PCP. ${mapping}`;
    },
  });
  const alt = baseline.alternative_limits ? altSpeedRows(altFromDesktop(baseline), 'KiB', (m) => altToDesktop(draft, m)) : null;
  const limitRow = (label, key) => settingsLimitRow(label, draft.limits[key], (v) => { draft.limits[key] = v; });
  const dirInput = h('input', { class: 'field ro', readOnly: true, value: draft.download_dir });
  const incomplete = incompleteFolderRows(draft);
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
      ...incomplete.rows,
      settingsRow('Start torrents paused', check('start_paused')),
      ...contentPreferences.map(([key, label]) => settingsRow(label, check(key))),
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
  const proxy = () => {
    proxyView = proxySection({
      draft: proxyForm, baseline: proxyBaseline, row: settingsRow, restricted: () => pickerRestricted, onChange: updateSave,
      restartNote: 'Proxy changes apply after restarting the engine.',
    });
    return proxyView.nodes;
  };
  const bandwidth = () => {
    const goals = goalFields(draft.seeding, (v) => { draft.seeding = v; });
    return [
      h('p', { class: 'psec-note' }, 'Changes in this section apply immediately.'),
      ...group('Speed limits'),
      limitRow('Download limit', 'download_kib'),
      limitRow('Upload limit', 'upload_kib'),
      ...(alt ? [...group('Alternative speed limits'), ...alt.nodes] : []),
      ...group('Queue', '0 disables that kind of slot.'),
      settingsRow('Active downloads', num('queue.active_downloads', 0, 10000)),
      settingsRow('Active seeds', num('queue.active_seeds', 0, 10000), 'Concurrent seed transfers. Idle seeds stay advertised and can request a slot when a peer needs data.'),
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
  draft.label_definitions = definitionsOf(draft);
  const labelsView = labelDefinitionsEditor(() => draft.label_definitions, (list) => { draft.label_definitions = list; }, definitionsEditable(draft));
  const sections = [['General', general], ['Labels', () => labelsView.nodes], ['Connection', connection], ['Bandwidth', bandwidth], ['Advanced', advanced]];
  if (proxyForm) sections.splice(3, 0, ['Proxy', proxy]);
  if (ctx.caps.playback) sections.push(['Player', () => playerSection(settingsRow)]);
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
  const ctl = openSheet({ title: 'Settings', width: 'w560', body: h('div', { class: 'prefs' }, nav, panel), buttons: [], focus: null,
    onClose: () => { picker.close(); if (proxyForm) wipeProxyPassword(proxyForm); } });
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
        incomplete.feedback.clear();
        const binding = picker.update();
        if (binding === null) return;
        if (draft.incomplete_dir_enabled && !draft.incomplete_dir) {
          show(0);
          incomplete.feedback.show(MISSING_INCOMPLETE_FOLDER);
          return;
        }
        if (!labelsView.commitPending()) { show(1); return; }
        if (alt?.check()) { show(sections.findIndex(([name]) => name === 'Bandwidth')); return; }
        const settings = binding === undefined ? draft : { ...draft, engine: { ...draft.engine, network_interface: binding } };
        try {
          let remoteErr = '';
          try { remoteErr = (await remote?.save()) ?? ''; } catch (e) { ctl.setMessage(`Remote access: ${errText(e)}`); show(sections.length - 1); return; }
          if (remoteErr) show(sections.length - 1); // the section re-draws with the new status/error
          const proxyChange = proxyForm && proxyUpdate(proxyForm, proxyBaseline);
          const { restart, warning } = await invoke('set_settings', { baseline, settings, ...(proxyChange ? { proxyUpdate: proxyChange } : {}) });
          ctx.settings = await invoke('get_settings');
          if (proxyForm) {
            // Start over from what was saved; the typed password is dropped.
            Object.assign(proxyBaseline, proxyDraft(ctx.settings.engine?.proxy));
            Object.assign(proxyForm, proxyBaseline);
          }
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
  // The browser hides the section on a host that does not report a proxy.
  const proxyBaseline = s.proxy ? proxyDraft(s.proxy) : null;
  const proxyForm = proxyBaseline && structuredClone(proxyBaseline);
  let proxyView = null, pickerInvalid = false, pickerRestricted = false;
  const updateSave = () => {
    if (!ctl) return;
    ctl.defaultBtn.disabled = ctl.busy || pickerInvalid
      || (!!proxyForm && Object.keys(validateProxy(proxyForm, proxyBaseline, pickerRestricted)).length > 0);
  };
  let ctl;
  const picker = connectionPicker({
    binding: s.network_interface,
    supported: s.network_interface_supported === true,
    editable,
    note: editable ? 'Changes apply when the engine is restarted from the desktop app.'
      : 'To change this setting, edit [engine].network_interface in the daemon configuration and restart ntd.',
    onEdit({ restricted, invalid }) {
      pickerInvalid = invalid;
      pickerRestricted = restricted;
      if (proxyView) proxyView.refresh(); else updateSave();
    },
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
  let labelList = definitionsOf(s);
  const labelsOpened = definitionsOf(s);
  const labelsView = labelDefinitionsEditor(() => labelList, (list) => { labelList = list; }, s.label_definitions_editable === true);
  // Hosts without alternative limits do not report them: the group is hidden.
  const altModel = altFromSession(s);
  const altOpened = { ...altModel };
  const alt = typeof s.alt_speed_down === 'number' ? altSpeedRows(altModel, 'kB') : null;
  // What the sheet opened with: Save sends only the settings edited here, so a value another
  // client changed meanwhile is not overwritten with this sheet's stale copy.
  const opened = { ...draft, ...goalsToSession(goals) };
  let appearance = readAppearance();
  const content = readContentPreferences();
  const dir = folderField(draft.download_dir, 'Default download folder');
  dir.input.removeAttribute('aria-label');
  const dirFeedback = folderFeedback(dir.input);
  dir.input.addEventListener('input', () => { draft.download_dir = dir.input.value; });
  const incomplete = typeof s.incomplete_dir_enabled === 'boolean'
    ? incompleteFolderRows(draft, 'Must be inside an allowed folder.') : null;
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
    const note = base === 'seed_queue'
      ? 'Concurrent seed transfers. Idle seeds stay advertised and can request a slot when a peer needs data.'
      : null;
    const row = settingsRow(label, [n, toggle.node], note, n);
    qualifySettingsToggle(row, toggle);
    return row;
  };
  const theme = h('select', { class: 'field',
    onchange: (e) => { appearance = e.target.value; applyTheme(appearance); } },
    [['system', 'System'], ['light', 'Light'], ['dark', 'Dark']].map(([v, l]) => h('option', { value: v, selected: appearance === v }, l)));
  const goalFieldsView = goalFields({ ...goals, action_on_reach: 'pause' }, (v) => { goals = v; });
  const body = [
    h('h3', { class: 'pgroup first' }, 'Downloads'),
    settingsRow('Default download folder', h('div', { class: 'fld settings-folder' }, dir.node.querySelector('.hrow'), dirFeedback.node), 'Must be inside an allowed folder.', dir.input),
    ...(incomplete?.rows ?? []),
    ...contentPreferences.map(([key, label]) => settingsRow(label, h('input', {
      type: 'checkbox', checked: content[key], onchange: (e) => { content[key] = e.target.checked; },
    }))),
    ...(Array.isArray(s.label_definitions) ? [h('h3', { class: 'pgroup' }, 'Labels'), ...labelsView.nodes] : []),
    h('h3', { class: 'pgroup' }, 'Speed limits'),
    speed('Download limit', 'speed_limit_down'),
    speed('Upload limit', 'speed_limit_up'),
    ...(alt ? [h('h3', { class: 'pgroup' }, 'Alternative speed limits'), ...alt.nodes] : []),
    h('h3', { class: 'pgroup' }, 'Queue'),
    queue('Active downloads', 'download_queue'),
    queue('Active seeds', 'seed_queue'),
    h('h3', { class: 'pgroup' }, 'Default seeding goals'),
    h('p', { class: 'psec-note' }, 'For torrents without their own goals. When a goal is reached the torrent is paused.'),
    ...goalFieldsView.rows,
    h('h3', { class: 'pgroup' }, 'Connection'),
    picker.node,
    ...trackerAnnounceRows(draft, (key, value) => { draft[key] = value; }),
    ...(proxyForm ? [h('h3', { class: 'pgroup' }, 'Proxy'), ...(proxyView = proxySection({
      draft: proxyForm, baseline: proxyBaseline, row: settingsRow, restricted: () => pickerRestricted, onChange: updateSave,
      restartNote: 'Proxy changes apply after restarting nertorrent or ntd.',
      insecure: typeof location !== 'undefined' && location.protocol === 'http:',
    })).nodes] : []),
    h('h3', { class: 'pgroup' }, 'This browser'),
    settingsRow('Appearance', theme),
    transport?.caps.logout ? settingsRow('Session', h('button', { class: 'btn', type: 'button', onclick: async () => {
      try { await transport.logout(); } catch (e) { toast(errText(e), true); }
    } }, 'Log out'), null, null) : null,
  ];
  const form = h('div', { class: 'webprefs' }, body);
  ctl = openSheet({ title: 'Settings', width: 'w560', body: form, buttons: [], focus: null,
    onCancel: (c) => { applyTheme(ctx.settings.appearance); c.close(); },
    onClose: () => { picker.close(); if (proxyForm) wipeProxyPassword(proxyForm); } });
  ctl.msg.setAttribute('role', 'alert');
  ctl.msg.classList.add('settings-save-error');
  const reportSaveError = (error, update) => {
    const message = errText(error);
    if (error?.field === 'download_dir' && dir.input.value.trim() === update.download_dir) {
      dirFeedback.show(message);
    } else if (error?.field === 'incomplete_dir' && incomplete && !incomplete.folder.input.disabled
      && incomplete.folder.input.value.trim() === update.incomplete_dir) {
      incomplete.feedback.show(message);
    } else if (error?.field === 'label_download_dir'
      && labelsView.showFolderError(error.label,
        update.label_definitions?.find((def) => def.name === error.label)?.download_dir, message)) {
      return;
    } else {
      ctl.setMessage(message);
    }
  };
  ctl.setButtons([
    { label: 'Cancel', action: (c) => c.cancel() },
    {
      label: 'Save', kind: 'primary',
      action: async () => {
        if (ctl.busy) return;
        ctl.setMessage('');
        dirFeedback.clear();
        incomplete?.feedback.clear();
        labelsView.clearFolderErrors();
        const binding = picker.update();
        if (binding === null) return;
        if (incomplete && draft.incomplete_dir_enabled && !draft.incomplete_dir) {
          incomplete.feedback.show(MISSING_INCOMPLETE_FOLDER);
          return;
        }
        if (!labelsView.commitPending()) return;
        if (alt?.check()) return;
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
        // Only the alternative fields the user changed; never `alt_speed_enabled` (the mode).
        if (alt) Object.assign(update, altSessionPatch(altOpened, altModel));
        if (binding !== undefined) update.network_interface = binding;
        const labelChange = s.label_definitions_editable === true ? definitionsUpdate(labelsOpened, labelList) : undefined;
        if (labelChange) update.label_definitions = labelChange;
        const proxyChange = proxyForm && proxyUpdate(proxyForm, proxyBaseline);
        if (proxyChange) update.proxy_update = proxyChange;
        ctl.busy = form.inert = true;
        updateSave();
        try {
          if (Object.keys(update).length) await invoke('set_session_settings', update);
        } catch (error) {
          ctl.busy = form.inert = false;
          updateSave();
          reportSaveError(error, update);
          return;
        }
        if (proxyForm) wipeProxyPassword(proxyForm);
        saveAppearance(appearance);
        saveContentPreferences(content);
        if (update.download_dir) rememberPath(update.download_dir);
        let refreshError;
        try {
          await loadWebSettings(invoke, ctx);
        } catch (error) {
          refreshError = errText(error);
        }
        Object.assign(ctx.settings, content, { appearance });
        applyTheme(appearance);
        window.dispatchEvent(new Event('settings-changed'));
        ctl.close();
        if (refreshError) toast(`Settings saved, but could not refresh. ${refreshError}`, true);
      },
    },
  ]);
  picker.start();
  ctl.el.querySelector('input:not(:disabled)')?.focus();
}
