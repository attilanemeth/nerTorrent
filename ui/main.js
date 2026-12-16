import { contentReason } from './suspicious-files.js';
import { applyTheme, ctx, dialog, errText, invoke, listen, ready, transport } from './api.js';
import { DetailPane } from './detail.js';
import { createSnapshotOrder } from './diff.js';
import { NO_FILTER, STATE_FILTERS, allLabels, applyFilter, compareRows, filterBarState, visibleSelection } from './filter.js';
import { icon } from './icons.js';
import { dispatchToolbarShortcut, emptyText, listViewMenuItems, tidyMenu, watchPhone } from './layout.js';
import { createLongPress } from './longpress.js';
import { menuOpen, openMenu } from './menu.js';
import { networkStatus } from './network-interface.js';
import { playback } from './playback.js';
import { createReleaseNotice } from './release-notice.js';
import { addFilesSheet, addLinkSheet, confirmSheet, createSheet, labelsSheet, limitsSheet, moveSheet, openSheet, removeSheet, seedingGoalsSheet, settingsSheet, setupOpenRequests, sheetOpen, webSettingsSheet } from './sheets.js';
import { createSpeedToggle } from './speed-limits.js';
import { columnByKey, columnTemplate, nextSort, sortGetter, visibleColumns } from './torrent-columns.js';
import { createTorrentHeader } from './torrent-header.js';
import { loadColumns, loadSort, saveColumns, saveSort } from './torrent-list-prefs.js';
import { createRow, updateRow } from './torrent-row.js';
import { startUpdates } from './updates.js';
import { fmtBytes, h, parseLinkBatch, setText, toast, trackerIssueMessages } from './util.js';
import { loadWebSettings, readAppearance, readContentPreferences } from './webprefs.js';

const $ = (id) => document.getElementById(id);
const viewport = $('viewport');
const tbody = $('tbody');
const thead = $('thead');

// ---- State ----
const rows = new Map(); // id -> TorrentRow
const els = new Map(); // id -> row element
let visible = []; // ids in display order
const selected = new Set();
let anchor = null;
let focused = null;
let columns = loadColumns();
let desktopColumns = visibleColumns(columns);
let sort = loadSort();
let filter = { ...NO_FILTER }; // state, label and name query (the filter bar)
const snapshotOrder = createSnapshotOrder();
let totals = {};
let lastSelKey = null;
// Phone layout (docs/WEBUI.md §7): the CSS media query decides the look, `phone` mirrors it for the
// behaviour that differs (tap and long-press on rows, the full-screen detail page).
const phoneWatch = watchPhone(window, (p) => setPhone(p));
let phone = phoneWatch.phone;
let detailPage = false; // phone: the detail is open as a full-screen page
let pageInHistory = false; // that page owns a history entry, so the system Back gesture closes it

const mod = (e) => (ctx.isMac ? e.metaKey : e.ctrlKey);
const K = (mac, other) => (ctx.isMac ? mac : other);

// ---- Columns ----
const header = createTorrentHeader({
  thead, getColumns: () => columns, setColumns, getSort: () => sort, onSort, openMenu,
});

function applyColumnTemplate() {
  const { template, minWidth } = columnTemplate(columns);
  viewport.style.setProperty('--torrent-cols', template);
  viewport.style.setProperty('--torrent-min-width', `${minWidth}px`);
}

function setColumns(next) {
  const { scrollLeft, scrollTop } = viewport;
  columns = next;
  desktopColumns = visibleColumns(columns);
  saveColumns(columns);
  applyColumnTemplate();
  header.render();
  renderTable();
  viewport.scrollLeft = scrollLeft;
  viewport.scrollTop = scrollTop;
}

function describeSort() {
  const direction = sort.dir > 0 ? 'ascending' : 'descending';
  viewport.setAttribute('aria-description', `Sorted by ${columnByKey(sort.key).label}, ${direction}`);
}

function onSort(key) {
  sort = nextSort(sort, key);
  saveSort(sort);
  describeSort();
  header.markSort();
  renderTable();
}

// ---- Rows ----
function renderTable() {
  const all = [...rows.values()];
  syncFilterBar(all);
  const { key, dir } = sort;
  const get = sortGetter(key);
  const list = applyFilter(all, filter).sort((a, b) => compareRows(a, b, get, dir));
  visible = list.map((r) => r.id);
  const seen = new Set(visible);
  for (const [id, el] of els) if (!seen.has(id)) { el.remove(); els.delete(id); }
  let ref = tbody.firstChild;
  for (const r of list) {
    let el = els.get(r.id);
    if (!el) { el = createRow(r.id); els.set(r.id, el); }
    updateRow(el, r, desktopColumns, phone);
    if (el === ref) ref = ref.nextSibling; else tbody.insertBefore(el, ref);
  }
  for (const id of [...selected]) if (!rows.has(id)) selected.delete(id);
  if (focused != null && !seen.has(focused)) focused = visible.find((id) => selected.has(id)) ?? visible[0] ?? null;
  if (anchor != null && !rows.has(anchor)) anchor = focused;
  paintSelection();
  const empty = rows.size === 0;
  $('empty').hidden = !empty;
  $('empty-text').textContent = empty ? emptyText(phone, false) : '';
  if (!empty && visible.length === 0) { $('empty').hidden = false; $('empty-text').textContent = emptyText(phone, true); $('empty-add').hidden = true; }
  else $('empty-add').hidden = !canAddFile();
}

function paintSelection() {
  for (const [id, el] of els) {
    const on = selected.has(id);
    el.setAttribute('aria-selected', String(on));
    el.classList.toggle('focused', id === focused);
  }
  if (focused != null && els.has(focused)) viewport.setAttribute('aria-activedescendant', `row-${focused}`);
  else viewport.removeAttribute('aria-activedescendant');
  updateActions();
  updateStatus();
  const key = visibleSelection(selected, visible).sort().join(',');
  if (key !== lastSelKey) { lastSelKey = key; scheduleDetail(); }
  if (detailPage && selectedRows().length !== 1) closeDetailPage(); // the torrent is gone
  applyLayout();
}

// Filtering can hide selected rows. They stay in `selected` (so clearing the filter brings the
// selection back) but every action, the detail pane and the status bar see only visible ones.
function selectedRows() {
  return visibleSelection(selected, visible).map((id) => rows.get(id)).filter(Boolean);
}

function revealFocused() {
  const el = els.get(focused);
  if (!el) return;
  const top = el.offsetTop - (phone ? 0 : 26), bottom = el.offsetTop + el.offsetHeight;
  if (top < viewport.scrollTop) viewport.scrollTop = top;
  else if (bottom > viewport.scrollTop + viewport.clientHeight) viewport.scrollTop = bottom - viewport.clientHeight;
}

function selectOnly(id) { selected.clear(); selected.add(id); anchor = id; focused = id; }

function selectRange(to) {
  const a = visible.indexOf(anchor), b = visible.indexOf(to);
  if (a < 0 || b < 0) { selectOnly(to); return; }
  selected.clear();
  for (let i = Math.min(a, b); i <= Math.max(a, b); i++) selected.add(visible[i]);
  focused = to;
}

tbody.addEventListener('mousedown', (e) => {
  if (phone) return; // phone: see the tap handlers below
  if (e.button !== 0 && e.button !== 2) return;
  const el = e.target.closest('.row');
  if (!el) return;
  const id = el.dataset.id;
  if (e.button === 2) { if (!selected.has(id)) selectOnly(id); else focused = id; }
  else if (mod(e)) { if (selected.has(id)) selected.delete(id); else selected.add(id); anchor = id; focused = id; }
  else if (e.shiftKey) selectRange(id);
  else selectOnly(id);
  paintSelection();
});

// ---- Phone: tap opens the detail page, long-press selects ----
let lastPointer = 'mouse';
let swallowClick = false; // the click that follows a long press must not also open the row
const longPress = createLongPress({
  onLongPress: (id) => { if (!phone || !rows.has(id)) return; toggleSelected(id); navigator.vibrate?.(8); }, // the row may be gone by now
});
const rowId = (e) => e.target.closest?.('.row')?.dataset.id;

tbody.addEventListener('pointerdown', (e) => {
  lastPointer = e.pointerType;
  swallowClick = false; // a new touch has begun; any click of the previous one is long gone
  const id = rowId(e);
  if (phone && id != null && e.pointerType !== 'mouse' && e.isPrimary) longPress.start(e.clientX, e.clientY, id);
});
tbody.addEventListener('pointermove', (e) => longPress.move(e.clientX, e.clientY));
tbody.addEventListener('pointerup', () => { if (longPress.end()) swallowClick = true; });
tbody.addEventListener('pointercancel', () => longPress.cancel());
tbody.addEventListener('click', (e) => {
  const id = rowId(e);
  if (swallowClick) { swallowClick = false; return; }
  if (!phone || id == null) return;
  if (selectedRows().length) toggleSelected(id);
  else if (rows.get(id)?.awaiting_file_selection) addLinkSheet('', pull, rows.get(id));
  else openDetailPage(id);
});

tbody.addEventListener('dblclick', (e) => {
  const row = rows.get(rowId(e));
  if (!phone && row?.awaiting_file_selection) addLinkSheet('', pull, row);
});

function toggleSelected(id) {
  if (selected.has(id)) selected.delete(id); else selected.add(id);
  anchor = id; focused = id;
  paintSelection();
}

function clearSelection() { selected.clear(); paintSelection(); }

function selectAllVisible() {
  for (const id of visible) selected.add(id);
  anchor = visible[0] ?? null; focused = focused ?? visible[0] ?? null;
  paintSelection();
}

viewport.addEventListener('keydown', (e) => {
  if (thead.contains(e.target)) return;
  if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
    e.preventDefault();
    if (!visible.length) return;
    const i = visible.indexOf(focused);
    const j = Math.max(0, Math.min(visible.length - 1, i < 0 ? 0 : i + (e.key === 'ArrowDown' ? 1 : -1)));
    const id = visible[j];
    if (e.shiftKey) selectRange(id); else selectOnly(id);
    paintSelection(); revealFocused();
  } else if (e.key === 'Home' || e.key === 'End') {
    e.preventDefault();
    const id = e.key === 'Home' ? visible[0] : visible[visible.length - 1];
    if (id == null) return;
    if (e.shiftKey) selectRange(id); else selectOnly(id);
    paintSelection(); revealFocused();
  } else if (e.key === 'Enter' && rows.get(focused)?.awaiting_file_selection) {
    e.preventDefault();
    addLinkSheet('', pull, rows.get(focused));
  } else if (e.key === 'ContextMenu' || (e.key === 'F10' && e.shiftKey)) {
    e.preventDefault();
    const el = els.get(focused);
    const r = el?.getBoundingClientRect();
    if (el && !selected.has(focused)) { selectOnly(focused); paintSelection(); }
    openContextMenu(r ? r.left + 24 : 24, r ? r.bottom : 60);
  }
});

// ---- Actions ----
const canPause = (r) => !r.awaiting_file_selection && r.state !== 'paused' && r.state !== 'error';
const canResume = (r) => !r.awaiting_file_selection && (r.state === 'paused' || r.state === 'error');

async function act(cmd, args) {
  try { await invoke(cmd, args); } catch (e) { toast(errText(e), true); }
  await pull();
}

const doPause = () => { const ids = selectedRows().filter(canPause).map((r) => r.id); if (ids.length) act('pause', { ids }); };
const doResume = () => { const ids = selectedRows().filter(canResume).map((r) => r.id); if (ids.length) act('resume', { ids }); };
const doToggle = () => {
  const sel = selectedRows();
  if (sel.some(canPause)) doPause(); else doResume();
};
const doRemove = () => { const sel = selectedRows(); if (sel.length) removeSheet(sel, pull); };

const canAddFile = () => ctx.caps.nativeDialogs || ctx.caps.upload;
const openSettings = () => (ctx.caps.webSettings ? webSettingsSheet() : settingsSheet());
const canSettings = () => ctx.caps.appSettings || ctx.caps.webSettings;
const isTorrentName = (name) => /\.torrent$/i.test(name);
let fileInput = null; // web: the hidden file picker

async function addFiles() {
  if (ctx.caps.upload) {
    if (!fileInput) {
      fileInput = h('input', { type: 'file', accept: '.torrent,application/x-bittorrent', multiple: true, hidden: true, 'aria-hidden': 'true', tabindex: '-1' });
      fileInput.addEventListener('change', () => {
        const files = [...fileInput.files].filter((f) => isTorrentName(f.name));
        const skipped = fileInput.files.length - files.length;
        fileInput.value = '';
        if (skipped) toast('Only .torrent files can be added', true);
        if (files.length && sheetsReady()) addFilesSheet(files, pull);
      });
      document.body.append(fileInput);
    }
    fileInput.click();
    return;
  }
  const picked = await dialog.open({ multiple: true, filters: [{ name: 'Torrent', extensions: ['torrent'] }], title: 'Add Torrent' });
  const paths = Array.isArray(picked) ? picked : typeof picked === 'string' ? [picked] : [];
  if (paths.length) addFilesSheet(paths, pull);
}

function sheetsReady() { return !sheetOpen(); }

// ---- Toolbar ----
// `desk` buttons are hidden and `phone` buttons shown by the phone media query (style.css).
const BUTTONS = [
  { id: 'add', icon: 'plus', label: 'Add', run: (e) => openAddMenu(e.currentTarget), phone: true },
  { id: 'add-file', icon: 'file-plus-2', label: 'Add Torrent File…', key: () => `${K('⌘', 'Ctrl+')}O`, run: addFiles, cap: canAddFile, desk: true },
  { id: 'add-magnet', icon: 'magnet', label: 'Add Links…', key: () => `${K('⇧⌘', 'Ctrl+Shift+')}O`, run: () => openLinks(), desk: true },
  { id: 'create', icon: 'file-archive', label: 'Create Torrent…', key: () => `${K('⌘', 'Ctrl+')}N`, run: () => createSheet(pull), cap: 'createTorrent', desk: true },
  'sep',
  { id: 'pause', icon: 'pause', label: 'Pause', run: doPause },
  { id: 'resume', icon: 'play', label: 'Resume', run: doResume },
  { id: 'remove', icon: 'trash-2', label: 'Remove…', key: () => K('⌘⌫', 'Delete'), run: doRemove, desk: true },
  'spacer',
  { id: 'more', icon: 'ellipsis', label: 'More', run: (e) => openOverflowMenu(e.currentTarget), phone: true },
  { id: 'detail', icon: 'panel-bottom', label: 'Show or Hide Details', key: () => `${K('⌘', 'Ctrl+')}I`, run: () => toggleDetail(), pressed: true, desk: true },
  { id: 'settings', icon: 'settings', label: 'Settings…', key: () => `${K('⌘', 'Ctrl+')},`, run: openSettings, cap: canSettings, desk: true },
];
const btnEls = {};
let labelChip, labelChipText;

function buildToolbar() {
  const tb = $('toolbar');
  for (const b of BUTTONS) {
    if (b.cap && !(typeof b.cap === 'function' ? b.cap() : ctx.caps[b.cap])) continue;
    if (b === 'sep') tb.append(h('span', { class: 'sep', role: 'separator' }));
    else if (b === 'spacer') tb.append(h('span', { class: 'spacer' }));
    else {
      const title = b.key ? `${b.label} (${b.key()})` : b.label;
      const el = h('button', { class: `ibtn${b.desk ? ' desk-only' : ''}${b.phone ? ' phone-only' : ''}`, type: 'button', id: `btn-${b.id}`, title, 'aria-label': b.label, html: icon(b.icon), onclick: b.run });
      if (b.pressed) el.setAttribute('aria-pressed', 'true');
      btnEls[b.id] = el;
      tb.append(el);
    }
  }
  labelChipText = h('span', { class: 'chip-text' });
  labelChip = h('button', { class: 'chip label-filter-chip', type: 'button', hidden: true, onclick: () => {
    setLabelFilter('');
    btnEls.more.focus();
  } }, labelChipText, h('span', { 'aria-hidden': 'true', html: icon('x', 'sm') }));
  btnEls.more.before(labelChip);
}

// Phone: the Add button opens a File / Magnet menu, the ellipsis button the remaining actions.
function openMenuBelow(items, button, alignRight = false) {
  const r = button.getBoundingClientRect();
  openMenu(items, alignRight ? r.right : r.left, r.bottom + 4); // the menu clamps itself into the viewport
}

function openAddMenu(button) {
  openMenuBelow([
    { label: 'Torrent File…', on: canAddFile(), run: addFiles },
    { label: 'Links…', on: true, run: () => openLinks() },
  ], button);
}

function overflowItems() {
  const sel = selectedRows();
  const items = listViewMenuItems({
    labels: allLabels(rows.values()), sortKey: sort.key, sortDir: sort.dir,
    label: filter.label, sortBy: onSort, setLabelFilter,
  });
  items.push('hr');
  if (sel.length) {
    const own = contextItems(sel);
    const pick = (label) => own.find((i) => i !== 'hr' && i.label === label);
    const lead = ['Pause', 'Resume', 'Remove…', 'Labels…'];
    items.push(pick('Remove…'), pick('Labels…'), 'hr', ...own.filter((i) => i === 'hr' || !lead.includes(i.label)));
  } else {
    items.push({ label: 'Remove…', on: false, danger: true }, { label: 'Labels…', on: false });
  }
  items.push('hr');
  if (ctx.caps.createTorrent) items.push({ label: 'Create Torrent…', on: true, run: () => createSheet(pull) });
  if (canSettings()) items.push({ label: 'Settings…', on: true, run: openSettings });
  return tidyMenu(items);
}

function openOverflowMenu(button) { openMenuBelow(overflowItems(), button, true); }

// ---- Filter bar ----
const fbar = { buttons: {}, counts: {}, options: {}, stateSelect: null, select: null, search: null, labelKey: null };

function setLabelFilter(value) {
  filter.label = value;
  renderTable();
}

function buildFilterBar() {
  const seg = h('div', { class: 'seg', role: 'group', 'aria-label': 'State' });
  for (const f of STATE_FILTERS) {
    const count = h('span', { class: 'cnt' });
    fbar.counts[f.key] = count;
    fbar.buttons[f.key] = h('button', { class: 'segbtn', type: 'button', 'aria-pressed': String(f.key === filter.state),
      onclick: () => { filter.state = f.key; renderTable(); } }, h('span', {}, f.label), count);
    seg.append(fbar.buttons[f.key]);
  }
  // Phone: the segmented control collapses to this select (the label select is hidden there).
  fbar.stateSelect = h('select', { class: 'field state-select', 'aria-label': 'State',
    onchange: (e) => { filter.state = e.target.value; renderTable(); } });
  for (const f of STATE_FILTERS) {
    fbar.options[f.key] = h('option', { value: f.key }, f.label);
    fbar.stateSelect.append(fbar.options[f.key]);
  }
  fbar.select = h('select', { class: 'field label-select', 'aria-label': 'Label',
    onchange: (e) => setLabelFilter(e.target.value) });
  fbar.search = h('input', { id: 'filter', type: 'search', placeholder: 'Filter', 'aria-label': 'Filter torrents by name', spellcheck: false,
    oninput: (e) => { filter.query = e.target.value; renderTable(); },
    onkeydown: (e) => { if (e.key === 'Escape') { e.target.value = ''; filter.query = ''; renderTable(); viewport.focus(); } } });
  $('filterbar').append(seg, fbar.select, fbar.stateSelect, h('span', { class: 'spacer' }),
    h('div', { class: 'filter' }, h('span', { html: icon('search') }), fbar.search));
}

/** Refreshes counts and the label list from the current rows; a vanished label resets to All. */
function syncFilterBar(all) {
  const { labels, label, counts } = filterBarState(all, filter);
  filter.label = label;
  ctx.knownLabels = labels;
  for (const f of STATE_FILTERS) {
    setText(fbar.counts[f.key], String(counts[f.key]));
    fbar.buttons[f.key].setAttribute('aria-pressed', String(f.key === filter.state));
    setText(fbar.options[f.key], `${f.label} (${counts[f.key]})`);
  }
  if (fbar.stateSelect.value !== filter.state) fbar.stateSelect.value = filter.state;
  const key = labels.join('\n');
  if (key !== fbar.labelKey) {
    fbar.labelKey = key;
    fbar.select.replaceChildren(h('option', { value: '' }, 'All labels'), ...labels.map((l) => h('option', { value: l }, l)));
  }
  if (fbar.select.value !== label) fbar.select.value = label;
  labelChip.hidden = !phone || !label;
  if (labelChipText.textContent !== label) {
    setText(labelChipText, label);
    labelChip.setAttribute('aria-label', `Clear label filter: ${label}`);
  }
}

function updateActions() {
  const sel = selectedRows();
  btnEls.pause.disabled = !sel.some(canPause);
  btnEls.resume.disabled = !sel.some(canResume);
  btnEls.remove.disabled = sel.length === 0;
}

// ---- Context menu ----
const idsOf = (list) => list.map((r) => r.id);
const hasMeta = (r) => r.pieces_total > 0;
const checkOf = (list, key) => (list.every((r) => r[key]) ? true : list.some((r) => r[key]) ? 'mixed' : false);

/** Reports every failure through the toast; several moves may run at once. */
async function doMove(sel) {
  const dir = await dialog.open({ directory: true, defaultPath: sel[0].save_path, title: 'Move Storage' });
  if (typeof dir !== 'string') return;
  for (const r of sel) {
    invoke('move_storage', { id: r.id, savePath: dir })
      .catch((e) => toast(sel.length > 1 ? `${r.name}: ${errText(e)}` : errText(e), true))
      .finally(pull);
  }
  setTimeout(pull, 150);
}

/** Moves the selected auto-managed torrents as a block, keeping their relative order. */
function doQueue(sel, to) {
  const byPos = (a, b) => (a.queue_position ?? 1e9) - (b.queue_position ?? 1e9);
  let list = sel.filter((r) => r.auto_managed).sort(byPos);
  if (to === 'up' || to === 'down') {
    // Items already pressed against the edge cannot move; skipping them keeps the order intact.
    const queue = [...rows.values()].filter((r) => r.auto_managed).sort(byPos);
    if (to === 'down') queue.reverse();
    const ids = new Set(list.map((r) => r.id));
    const stuck = new Set();
    for (const r of queue) { if (!ids.has(r.id)) break; stuck.add(r.id); }
    list = list.filter((r) => !stuck.has(r.id));
  }
  if (to === 'down' || to === 'top') list.reverse(); // process from the bottom (or top-most last)
  if (list.length) act('queue_move', { ids: idsOf(list), to });
}

function toggleFlag(sel, cmd, key) {
  act(cmd, { ids: idsOf(sel), enabled: checkOf(sel, key) !== true });
}

function openContextMenu(x, y) {
  const sel = selectedRows();
  if (!sel.length) return;
  openMenu(contextItems(sel), x, y);
}

async function revealTorrent(row) {
  const reveal = () => invoke('reveal', { savePath: row.save_path, name: row.name }).catch((e) => toast(errText(e), true));
  if (row.content_risk === 'danger') {
    // The existing command reveals the payload itself for a single-file torrent.
    const { detail, parts } = await invoke('get_detail', { id: row.id, general: true, parts: { files: true } });
    const file = parts?.files?.find((file) => file.path === row.name && file.flag);
    const danger = detail?.content_warning?.samples.find((sample) => sample.index === file?.index && sample.risk === 'danger');
    if (danger) {
      openSheet({
        title: 'Show Suspicious File',
        body: [h('p', {}, `This file was flagged as suspicious (${contentReason(danger.reason, file.path)}). Open it anyway?`)],
        buttons: [
          { label: 'Cancel', action: (ctl) => ctl.close() },
          { label: 'Show in folder', action: (ctl) => ctl.close(reveal) },
        ],
      });
      return;
    }
  }
  await reveal();
}

/** Opens the Files tab of a torrent (Play with several media files: the user chooses). */
function showTorrentFiles(id) {
  if (!rows.has(id)) return;
  detailPane.select('files');
  if (phone) openDetailPage(id);
  else {
    selectOnly(id);
    paintSelection();
    revealFocused();
    toggleDetail(true);
  }
}

function contextItems(sel) {
  const one = sel.length === 1 ? sel[0] : null;
  const auto = sel.some((r) => r.auto_managed);
  const movable = sel.filter((r) => !r.awaiting_file_selection);
  const items = [
    ...(one?.awaiting_file_selection ? [{ label: 'Choose files…', on: true, run: () => addLinkSheet('', pull, one) }] : []),
    ...(ctx.caps.playback ? [{ label: 'Play', on: !!one && hasMeta(one) && !one.awaiting_file_selection, run: () => playback.playTorrent({ id: one.id, name: one.name }) }] : []),
    { label: 'Pause', on: sel.some(canPause), run: doPause },
    { label: 'Resume', on: sel.some(canResume), run: doResume },
    'hr',
    { label: ctx.isMac ? 'Show in Finder' : 'Show in File Manager', on: !!one && ctx.caps.reveal, run: () => revealTorrent(one).catch((e) => toast(errText(e), true)) },
    { label: 'Copy Magnet Link', on: !!one, run: async () => {
      try {
        const uri = await invoke('magnet_uri', { id: one.id });
        if (uri) { await navigator.clipboard.writeText(uri); toast('Magnet link copied'); }
      } catch (e) { toast(errText(e), true); }
    } },
    { label: 'Save .torrent…', on: !!one && hasMeta(one) && (ctx.caps.nativeDialogs || ctx.caps.download), run: async () => {
      if (ctx.caps.download) { const a = h('a', { href: transport.torrentUrl(one.id), download: `${one.name}.torrent`, hidden: true }); document.body.append(a); a.click(); a.remove(); return; }
      const p = await dialog.save({ defaultPath: `${one.name}.torrent`, filters: [{ name: 'Torrent', extensions: ['torrent'] }] });
      if (typeof p === 'string') act('save_torrent', { id: one.id, path: p });
    } },
    'hr',
    { label: 'Recheck', on: sel.some(hasMeta), run: () => act('recheck', { ids: idsOf(sel.filter(hasMeta)) }) },
    { label: 'Force Reannounce', on: sel.some((r) => r.state !== 'paused'), run: () => act('force_reannounce', { ids: idsOf(sel.filter((r) => r.state !== 'paused')) }) },
    { label: 'Move Storage…', on: movable.length > 0, run: () => (ctx.caps.nativeDialogs ? doMove(movable) : moveSheet(movable, pull)) },
    { label: 'Set Limits…', on: true, run: () => limitsSheet(sel, pull) },
    'hr',
    { label: 'Queue', on: true, sub: [
      { label: 'Move Up', on: auto, run: () => doQueue(sel, 'up') },
      { label: 'Move Down', on: auto, run: () => doQueue(sel, 'down') },
      { label: 'Move to Top', on: auto, run: () => doQueue(sel, 'top') },
      { label: 'Move to Bottom', on: auto, run: () => doQueue(sel, 'bottom') },
      'hr',
      { label: 'Auto-managed', on: true, check: checkOf(sel, 'auto_managed'), run: () => toggleFlag(sel, 'set_auto_managed', 'auto_managed') },
    ] },
    'hr',
    { label: 'Sequential Download', on: true, check: checkOf(sel, 'sequential'), run: () => toggleFlag(sel, 'set_sequential', 'sequential') },
    'hr',
    { label: 'Seeding Goals…', on: true, run: () => seedingGoalsSheet(sel, pull) },
    { label: 'Labels…', on: true, run: () => labelsSheet(sel, allLabels(rows.values()), pull) },
    'hr',
    { label: 'Remove…', on: true, danger: true, run: doRemove },
  ];
  return items;
}

viewport.addEventListener('contextmenu', (e) => {
  if (thead.contains(e.target)) return;
  e.preventDefault();
  const id = rowId(e);
  if (phone) { if (id != null && lastPointer === 'mouse') toggleSelected(id); return; } // touch: the long-press timer did it
  if (id != null) openContextMenu(e.clientX, e.clientY);
});
window.addEventListener('blur', () => document.body.classList.add('blurred'));
window.addEventListener('focus', () => document.body.classList.remove('blurred'));

// ---- Alternative speed toggle (outside the rebuilt status-items) ----
const altButton = $('alt-speed');
const altToggle = createSpeedToggle({
  button: {
    get hidden() { return altButton.hidden; }, set hidden(v) { altButton.hidden = v; },
    get disabled() { return altButton.disabled; }, set disabled(v) { altButton.disabled = v; },
    setAttribute: (k, v) => altButton.setAttribute(k, v),
    setLabel: (t) => setText($('alt-speed-label'), t),
    setActive: (on) => altButton.classList.toggle('on', on),
  },
  request: async (enabled) => {
    if (transport.name === 'http') {
      await invoke('set_session_settings', { alt_speed_enabled: enabled });
      const s = await invoke('get_session_settings', {});
      return { ...(altToggle.status ?? {}), enabled: s.alt_speed_enabled === true, scheduled: s.alt_speed_time_enabled === true };
    }
    return invoke('set_alt_speed_enabled', { enabled });
  },
  onError: (e) => toast(errText(e), true),
});
altButton.addEventListener('click', () => altToggle.toggle());

// ---- Status bar ----
function updateStatus() {
  const n = rows.size, s = selectedRows().length;
  const st = ctx.status ?? {};
  const dhtOn = ctx.settings?.engine?.enable_dht;
  setText($('status-count'), `${n} torrent${n === 1 ? '' : 's'}${s ? `, ${s} selected` : ''}`);
  const badge = networkStatus(st, ctx.connection).badge;
  setText($('network-outage'), badge);
  $('statusbar').classList.toggle('network-paused', !!badge);
  const items = [];
  if (ctx.settings?.engine) items.push(h('span', { class: 'item' }, dhtOn ? `DHT ${st.dht_nodes ?? 0} nodes` : 'DHT off'));
  if (st.listen_port) {
    const mapped = st.mapped_port ? ` (forwarded ${st.mapped_port}${st.mapped_via ? `, ${st.mapped_via}` : ''})` : '';
    items.push(h('span', { class: 'item' }, `Port ${st.listen_port}${mapped}`));
  }
  if (ctx.settings?.engine && ctx.settings.engine.utp !== 'disabled') items.push(h('span', { class: 'item' }, `uTP ${st.utp_connections ?? 0}`));
  if (ctx.connection === 'reconnecting') items.push(h('span', { class: 'item offline', role: 'status' }, 'Disconnected, retrying…'));
  items.push(h('span', { class: 'item grow' }));
  const rate = (dir, v, label) => h('span', { class: 'item rate', title: label, 'aria-label': `${label}: ${v > 0 ? `${fmtBytes(v)} per second` : 'idle'}` },
    h('span', { html: icon(dir, 'sm') }), v > 0 ? `${fmtBytes(v)}/s` : '0 B/s');
  items.push(rate('arrow-down', totals.download_rate ?? 0, 'Download rate'), rate('arrow-up', totals.upload_rate ?? 0, 'Upload rate'));
  $('status-items').replaceChildren(...items);
}

// ---- Detail pane ----
const detailPane = new DetailPane({ tabs: $('tabs'), panel: $('tabpanel') });
let detailOpen = true;
let detailTimer = null;

function scheduleDetail() {
  clearTimeout(detailTimer);
  detailTimer = setTimeout(refreshDetail, 30);
}

/** The pane is live when it is visible: the bottom pane on desktop, the full-screen page on a phone. */
const detailActive = () => (phone ? detailPage : detailOpen);

function syncDetail() {
  const on = detailActive();
  detailPane.setOpen(on);
  if (on) refreshDetail();
}

function refreshDetail() {
  if (!detailActive()) return;
  const sel = selectedRows();
  if (sel.length === 1) setText(detailTitle, sel[0].name);
  detailPane.show(sel.length === 1 ? sel[0] : null, sel.length);
}

function toggleDetail(force) {
  detailOpen = force ?? !detailOpen;
  $('main').classList.toggle('no-detail', !detailOpen);
  btnEls.detail.setAttribute('aria-pressed', String(detailOpen));
  try { localStorage.setItem('detailOpen', detailOpen ? '1' : '0'); } catch { /* no storage */ }
  syncDetail();
}

// ---- Phone: the detail as a full-screen page, the selection bar ----
const detailTitle = h('span', { class: 'detail-title' });
const selCount = h('span', { class: 'selcount' });

function buildPhoneChrome() {
  $('detail-head').append(
    h('button', { class: 'ibtn', type: 'button', id: 'detail-back', title: 'Back', 'aria-label': 'Back', html: icon('chevron-left'), onclick: () => closeDetailPage() }),
    detailTitle);
  $('selbar').append(
    h('button', { class: 'ibtn', type: 'button', title: 'Clear selection', 'aria-label': 'Clear selection', html: icon('x'), onclick: clearSelection }),
    selCount, h('span', { class: 'spacer' }),
    h('button', { class: 'tbtn', type: 'button', onclick: selectAllVisible }, 'Select all'));
  window.addEventListener('popstate', () => {
    if (!detailPage) return;
    pageInHistory = false; // the system Back already consumed the entry
    closeDetailPage();
  });
}

function openDetailPage(id) {
  selectOnly(id);
  detailPage = true;
  if (!pageInHistory) { history.pushState({ ntDetail: true }, ''); pageInHistory = true; }
  paintSelection();
  syncDetail();
}

/** Back from the detail page; the single selection that opened it goes away with it. */
function closeDetailPage({ keepSelection = false } = {}) {
  if (!detailPage) return;
  detailPage = false;
  if (pageInHistory) { pageInHistory = false; history.back(); }
  if (!keepSelection) selected.clear();
  paintSelection();
  syncDetail();
}

function applyLayout() {
  const n = phone && !detailPage ? selectedRows().length : 0;
  document.body.classList.toggle('detail-page', phone && detailPage);
  document.body.classList.toggle('selecting', n > 0);
  $('selbar').hidden = n === 0;
  setText(selCount, `${n} selected`);
}

/** The window crossed the phone breakpoint (resize, rotation). */
function setPhone(p) {
  phone = p;
  if (p) header.cancel();
  if (!fbar.stateSelect) return; // the breakpoint can change while boot awaits the transport
  if (!p) closeDetailPage({ keepSelection: true });
  applyLayout();
  syncDetail();
  renderTable();
}

function setupSplitter() {
  const sp = $('splitter');
  const apply = (px) => {
    const max = $('main').clientHeight - 150;
    const v = Math.max(96, Math.min(max, px));
    document.documentElement.style.setProperty('--detail-h', `${v}px`);
    return v;
  };
  try { const saved = Number(localStorage.getItem('detailH')); if (saved) apply(saved); } catch { /* no storage */ }
  sp.addEventListener('pointerdown', (e) => {
    sp.setPointerCapture(e.pointerId); sp.classList.add('drag');
    const move = (ev) => apply($('main').getBoundingClientRect().bottom - ev.clientY);
    const up = () => {
      sp.classList.remove('drag'); sp.removeEventListener('pointermove', move); sp.removeEventListener('pointerup', up);
      try { localStorage.setItem('detailH', String(parseInt(getComputedStyle(document.documentElement).getPropertyValue('--detail-h'), 10))); } catch { /* no storage */ }
    };
    sp.addEventListener('pointermove', move); sp.addEventListener('pointerup', up);
  });
  sp.addEventListener('keydown', (e) => {
    const cur = parseInt(getComputedStyle(document.documentElement).getPropertyValue('--detail-h'), 10);
    if (e.key === 'ArrowUp') { e.preventDefault(); apply(cur + 16); }
    if (e.key === 'ArrowDown') { e.preventDefault(); apply(cur - 16); }
  });
}

// ---- Snapshot ----
function applyPush(push, fromStream = false) {
  if (!snapshotOrder.accept(push)) return;
  playback.setGeneration(push.generation ?? 0);
  const { snapshot, status } = push;
  if (fromStream && transport.name === 'http') ctx.connection = 'connected';
  ctx.status = status;
  window.dispatchEvent(new Event('network-status-changed'));
  totals = snapshot.session;
  const seen = new Set();
  for (const [id, { row }] of Object.entries(snapshot.torrents)) {
    for (const message of trackerIssueMessages(row, rows.get(id))) toast(message, true);
    rows.set(id, row);
    seen.add(id);
    if (!ctx.caps.nativeDialogs && row.save_path && ctx.rowPaths.size < 50) ctx.rowPaths.add(row.save_path);
  }
  for (const id of [...rows.keys()]) if (!seen.has(id)) rows.delete(id);
  renderTable();
  updateStatus();
  if (detailActive()) { const sel = selectedRows(); if (sel.length === 1) { setText(detailTitle, sel[0].name); detailPane.setRow(sel[0]); } }
  if (fromStream) detailPane.resumeSpeed();
}

async function pull() {
  try {
    applyPush(await invoke('get_snapshot'));
    hideBanner();
  } catch (e) { showBanner(errText(e)); }
}

function showBanner(text) {
  $('empty-text').textContent = text;
  $('empty').hidden = false;
}
function hideBanner() {}

// ---- Drag and drop, paste ----
const LINK_TYPES = ['text/uri-list', 'text/plain'];
const isTextField = (target) => target instanceof HTMLInputElement || target instanceof HTMLTextAreaElement || target?.isContentEditable;

function transferredLink(data) {
  for (const type of LINK_TYPES) {
    const text = data?.getData(type) ?? '';
    if (parseLinkBatch(text).hasLinks) return text;
  }
  return null;
}

function openLinks(text = '') {
  addLinkSheet(text, pull, undefined, (id, chooseFiles) => {
    function show() {
      if (sheetOpen()) return;
      const row = rows.get(id);
      if (!row) { toast('The torrent is no longer available.', true); return; }
      if (!visible.includes(id)) {
        filter = { ...NO_FILTER };
        fbar.search.value = '';
        renderTable();
      }
      selectOnly(id);
      paintSelection();
      revealFocused();
      if (chooseFiles && row.awaiting_file_selection) addLinkSheet('', pull, row);
      else if (phone) openDetailPage(id);
      else viewport.focus();
    }
    if (rows.has(id)) show();
    else void pull().then(show);
  });
}

/** Use DOM link drops where the webview delivers them, and DOM file drops for browser uploads. */
function setupDomDrop(zone) {
  const acceptsDrop = (e) => {
    const types = [...(e.dataTransfer?.types ?? [])];
    if (types.includes('Files')) return ctx.caps.upload;
    return !isTextField(e.target) && types.some((type) => LINK_TYPES.includes(type));
  };
  let depth = 0;
  document.addEventListener('dragenter', (e) => {
    if (!acceptsDrop(e)) return;
    e.preventDefault();
    depth += 1;
    if (sheetsReady()) zone.hidden = false;
  });
  document.addEventListener('dragover', (e) => { if (acceptsDrop(e)) e.preventDefault(); });
  document.addEventListener('dragleave', (e) => {
    if (!acceptsDrop(e)) return;
    depth = Math.max(0, depth - 1);
    if (!depth) zone.hidden = true;
  });
  document.addEventListener('drop', (e) => {
    depth = 0;
    zone.hidden = true;
    if (!acceptsDrop(e)) return;
    if ([...e.dataTransfer.types].includes('Files')) {
      e.preventDefault();
      const files = [...e.dataTransfer.files].filter((f) => isTorrentName(f.name));
      if (!files.length) { toast('Only .torrent files can be dropped', true); return; }
      if (sheetsReady()) addFilesSheet(files, pull);
      return;
    }
    if (!ctx.settings || !sheetsReady()) return;
    const text = transferredLink(e.dataTransfer);
    if (text) { e.preventDefault(); openLinks(text); }
  });
}

function setupDrop() {
  const zone = $('dropzone');
  setupDomDrop(zone);
  if (ctx.caps.upload || !ctx.caps.localPaths) return;
  // Some native handlers return URI-list entries as paths, without preserving URL encoding.
  const isPath = (p) => !/^(https?:\/\/|magnet:)/i.test(p);
  const isTorrent = (p) => isPath(p) && /\.torrent$/i.test(p);
  listen('tauri://drag-enter', (e) => { if ((e.payload.paths ?? []).some(isTorrent) && sheetsReady()) zone.hidden = false; });
  listen('tauri://drag-leave', () => { zone.hidden = true; });
  listen('tauri://drag-drop', (e) => {
    zone.hidden = true;
    const dropped = e.payload.paths ?? [];
    if (!dropped.length) return;
    const paths = dropped.filter(isTorrent);
    if (!paths.length) {
      if (dropped.some(isPath)) toast('Only .torrent files can be dropped', true);
      return;
    }
    if (sheetsReady()) addFilesSheet(paths, pull);
  });
}

document.addEventListener('paste', (e) => {
  if (!ctx.settings || isTextField(e.target) || !sheetsReady()) return;
  const text = transferredLink(e.clipboardData);
  if (!text) return;
  e.preventDefault();
  openLinks(text);
});

// ---- Global keys ----
document.addEventListener('keydown', (e) => {
  if (menuOpen() || sheetOpen()) return;
  if (dispatchToolbarShortcut(e, btnEls, ctx.isMac)) return;
  if (e.key === 'Escape' && phone) {
    if (detailPage) { closeDetailPage(); return; }
    if (selectedRows().length) { clearSelection(); return; }
  }
  const typing = e.target instanceof HTMLInputElement || e.target instanceof HTMLTextAreaElement || e.target instanceof HTMLSelectElement;
  const key = e.key.toLowerCase();
  const inDetail = !!e.target.closest?.('#detail');
  if (mod(e)) {
    if (key === 'f') {
      const search = $('filter');
      if (!search) return;
      e.preventDefault();
      search.focus();
      search.select();
      return;
    }
    if (key === 'a' && !typing && !inDetail) {
      e.preventDefault();
      for (const id of visible) selected.add(id);
      anchor = visible[0] ?? null; focused = focused ?? visible[0] ?? null;
      paintSelection();
      return;
    }
  }
  if (typing || inDetail || e.target.closest?.('#thead')) return;
  if (e.key === ' ' && !e.target.closest?.('button')) { e.preventDefault(); doToggle(); return; }
  if ((e.key === 'Delete' || (e.key === 'Backspace' && mod(e))) && selectedRows().length) { e.preventDefault(); doRemove(); }
});

// ---- Boot ----
/** Browser: info and settings come from the server's `info` and session settings. */
async function bootWeb() {
  const showRelease = createReleaseNotice($('release-notice'));
  showRelease(transport.info.update);
  await listen('release-update', (e) => showRelease(e.payload));
  ctx.info = { platform: transport.info.platform, state_dir: '', error: null };
  const agent = (navigator.userAgentData?.platform ?? navigator.platform ?? '');
  ctx.isMac = /mac|iphone|ipad/i.test(agent);
  ctx.settings = { download_dir: '', start_paused: false, appearance: readAppearance(), ...readContentPreferences(), seeding: {}, engine: null };
  applyTheme(ctx.settings.appearance);
  await listen('speed-mode', (e) => altToggle.setStatus(e.payload));
  try {
    await loadWebSettings(invoke, ctx);
    applyTheme(ctx.settings.appearance);
    // A host without alternative limits reports no mode: the toggle stays hidden.
    if (typeof ctx.session?.alt_speed_enabled === 'boolean' && !altToggle.status) {
      altToggle.setStatus({ enabled: ctx.session.alt_speed_enabled, scheduled: ctx.session.alt_speed_time_enabled });
    }
  } catch (e) { toast(errText(e), true); }
}

async function boot() {
  try { await ready; } catch (e) { showBanner(errText(e)); return; }
  try { detailOpen = localStorage.getItem('detailOpen') !== '0'; } catch { /* no storage */ }
  applyColumnTemplate();
  describeSort();
  header.render();
  buildToolbar();
  buildFilterBar();
  buildPhoneChrome();
  setupSplitter();
  setupDrop();
  $('empty-add').addEventListener('click', addFiles);
  if (transport.name === 'http') await bootWeb();
  else {
    try {
      ctx.info = await invoke('get_app_info');
      ctx.settings = await invoke('get_settings');
      ctx.isMac = ctx.info.platform === 'macos';
      applyTheme(ctx.settings.appearance);
      if (ctx.settings.speed_status) altToggle.setStatus(ctx.settings.speed_status);
    } catch (e) { toast(errText(e), true); }
    await listen('speed-mode', (e) => altToggle.setStatus(e.payload));
    if (transport.name === 'tauri' && ctx.info.updater_enabled) {
      ctx.updates = await startUpdates($('update-notice'), transport);
    }
  }
  for (const b of BUTTONS) if (b !== 'sep' && b !== 'spacer' && b.key && btnEls[b.id]) btnEls[b.id].title = `${b.label} (${b.key()})`;
  toggleDetail(detailOpen);
  window.addEventListener('settings-changed', updateStatus);
  await listen('toast-error', (e) => toast(String(e.payload), true));
  if (transport.name === 'http') {
    await listen('toast', (e) => toast(String(e.payload)));
    await listen('connection', (e) => {
      if (e.payload === 'connected') {
        snapshotOrder.reset(); // a restarted daemon starts counting again
        return; // Stay disconnected until the stream's fresh snapshot is applied.
      }
      ctx.connection = e.payload;
      detailPane.pauseSpeed();
      window.dispatchEvent(new Event('network-status-changed'));
      updateStatus();
    });
  }
  await listen('snapshot', (e) => applyPush(e.payload, true));
  if (ctx.caps.playback) {
    playback.configure({ confirm: confirmSheet, showFiles: showTorrentFiles });
    await playback.start($('playback-strip'));
  }
  if (ctx.caps.localPaths) {
    await listen('open-suspicious-torrent', async ({ payload: id }) => {
      if (!rows.has(id)) await pull();
      if (!rows.has(id)) return;
      detailPane.select('general');
      if (phone) openDetailPage(id);
      else {
        selectOnly(id);
        paintSelection();
        revealFocused();
        toggleDetail(true);
      }
    });
    await setupOpenRequests(pull);
  }
  if (ctx.info.error) showBanner(ctx.info.error);
  await pull();
  updateActions();
  updateStatus();
}

boot();
