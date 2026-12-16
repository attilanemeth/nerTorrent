// The Files tab: a breadcrumb plus one page of the current folder. Navigation, paging and the
// requests live in file-browser.js; this module draws the page and handles selection and actions.

import { ctx, errText, invoke } from './api.js';
import { createFileBrowser, fileKey, folderKey } from './file-browser.js';
import { Grid, progressCell } from './grid.js';
import { icon } from './icons.js';
import { openMenu } from './menu.js';
import { playback } from './playback.js';
import { openSheet } from './sheets.js';
import { contentReason, flagRisk, warningGlyph } from './suspicious-files.js';
import { fmtBytes, fmtInt, h, setText, toast, visibleFilePath } from './util.js';

const PRIORITIES = [['skip', 'Skip'], ['low', 'Low'], ['normal', 'Normal'], ['high', 'High']];
const isFolderKey = (key) => key.startsWith('d:');
const plural = (n) => `${fmtInt(n)} file${n === 1 ? '' : 's'}`;

export class FilesView {
  constructor(pane) {
    this.pane = pane;
    this.id = pane.id; // fixed for this view: a different torrent gets a new view
    this.row = null;
    this.waiting = false;
    this.awaitingSelection = false;
    this.entries = new Map(); // grid key -> { entry, path } on the current page
    this.browser = createFileBrowser({ invoke: (cmd, args, signal) => invoke(cmd, args, signal), id: this.id, onChange: () => this.render() });
    this.crumbs = h('nav', { class: 'files-crumbs', 'aria-label': 'Folder path' });
    this.crumbKey = null;
    this.msg = h('div', { class: 'quiet' });
    this.retryButton = h('button', { class: 'tbtn', type: 'button', hidden: true, onclick: () => this.browser.retry() }, 'Retry');
    this.previousButton = h('button', { class: 'tbtn', type: 'button', onclick: () => this.page(-1) }, 'Previous');
    this.nextButton = h('button', { class: 'tbtn', type: 'button', onclick: () => this.page(1) }, 'Next');
    this.pageLabel = h('span', { class: 'files-page-label' });
    this.pager = h('div', { class: 'files-pager', hidden: true }, this.previousButton, this.pageLabel, this.nextButton);
    this.grid = new Grid({
      label: 'Files',
      template: 'minmax(0, 1fr) 88px 88px 104px',
      minWidth: 480,
      cols: [{ label: 'Name' }, { label: 'Size', r: true }, { label: 'Progress' }, { label: 'Priority' }],
      build: (key) => (isFolderKey(key) ? this.buildFolder(key) : this.buildFile(key)),
      onMenu: (keys, x, y) => this.menu(keys, x, y),
      onOpen: (key) => this.open(key),
      onBack: () => this.up(),
    });
    this.selects = new Map(); // file grid key -> its priority select
    this.el = h('div', { class: 'view files-view' }, this.crumbs, this.msg, this.retryButton, this.grid.el, this.pager);
  }

  destroy() { this.browser.stop(); }

  buildFolder(key) {
    const nameText = h('span');
    const name = h('div', { class: 'dc folder-name' }, h('span', { class: 'folder-icon', 'aria-hidden': 'true', html: icon('folder', 'sm') }), nameText);
    const size = h('div', { class: 'dc r' });
    const count = h('div', { class: 'dc r' });
    const select = h('select', { onchange: () => {
      const priority = select.value;
      select.value = '';
      if (priority) this.apply(key, priority);
    } }, h('option', { value: '' }, 'Set priority…'), PRIORITIES.map(([v, l]) => h('option', { value: v }, l)));
    const el = h('div', {}, name, size, count, h('div', { class: 'dc' }, select));
    return {
      el,
      update: ({ entry }) => {
        setText(nameText, entry.name);
        name.title = entry.name;
        setText(size, fmtBytes(entry.size));
        setText(count, plural(entry.files));
        select.setAttribute('aria-label', `Set priority of folder ${entry.name}`);
        select.disabled = this.awaitingSelection;
      },
    };
  }

  buildFile(key) {
    const fileName = h('span');
    const flag = h('span');
    const name = h('div', { class: 'dc' }, flag, fileName);
    const size = h('div', { class: 'dc r' });
    const prog = progressCell();
    const select = h('select', { 'aria-label': 'Priority', onchange: () => this.apply(key, select.value) },
      PRIORITIES.map(([v, l]) => h('option', { value: v }, l)));
    const el = h('div', {}, name, size, prog.el, h('div', { class: 'dc' }, select));
    this.selects.set(key, select);
    return {
      el,
      update: ({ entry, path, status }) => {
        const shown = entry.flag === 'spoofed_name' ? visibleFilePath(entry.name) : entry.name;
        if (fileName._t !== shown) name.title = shown;
        setText(fileName, shown);
        const reason = contentReason(entry.flag, path);
        if (flag._reason !== reason) {
          flag._reason = reason;
          flag.replaceChildren(...(reason ? [warningGlyph(reason, flagRisk(entry.flag, path))] : []));
        }
        name.classList.toggle('muted', status?.priority === 'skip');
        setText(size, fmtBytes(entry.size));
        prog.set(status ? status.progress : null);
        select.setAttribute('aria-label', `Priority of ${shown}`);
        select.disabled = this.awaitingSelection || !status;
        if (status && document.activeElement !== select && select.value !== status.priority) select.value = status.priority;
      },
    };
  }

  /** The rows a change applies to: the selection if the row is in it, else just the row. */
  targets(key) {
    return this.grid.selected.has(key) && this.grid.selected.size > 1 ? [...this.grid.selected] : [key];
  }

  status(key) { return this.browser.state.statuses.get(this.entries.get(key)?.entry.index); }

  /** Files go in one set_file_priorities call; each folder is one set_folder_priority call. */
  async apply(key, priority, keys = this.targets(key)) {
    const files = keys.filter((k) => !isFolderKey(k) && this.entries.has(k));
    const folders = keys.filter((k) => isFolderKey(k) && this.entries.has(k));
    try {
      if (files.length) {
        await invoke('set_file_priorities', { id: this.id, files: files.map((k) => [this.entries.get(k).entry.index, priority]) });
      }
      for (const k of folders) await this.browser.setFolderPriority(this.entries.get(k).entry, priority);
    } catch (e) {
      toast(errText(e), true);
      // Put the selects back to what the engine last reported.
      for (const k of files) {
        const select = this.selects.get(k), status = this.status(k);
        if (select && status) select.value = status.priority;
      }
    }
    this.browser.refreshStatus();
  }

  menu(keys, x, y) {
    if (this.awaitingSelection || keys.length === 0) return;
    const single = keys.length === 1 ? keys[0] : null;
    const one = single && !isFolderKey(single) ? this.entries.get(single)?.entry : null;
    const play = one && one.size > 0 && playback.isMedia(one.name)
      ? [{ label: 'Play', on: true, run: () => this.play(single) }] : [];
    const open = ctx.caps.openFile && one ? [{ label: 'Open', on: this.isDone(single), run: () => this.open(single) }] : [];
    const head = play.length || open.length ? [...play, ...open, 'hr'] : [];
    const folderOnly = keys.every(isFolderKey);
    openMenu([...head, ...['high', 'normal', 'low', 'skip'].map((p) => ({
      label: PRIORITIES.find(([v]) => v === p)[1], on: true,
      check: folderOnly ? undefined : keys.every((k) => isFolderKey(k) || this.status(k)?.priority === p),
      run: () => this.apply(keys[0], p, keys),
    }))], x, y);
  }

  isDone(key) {
    const entry = this.entries.get(key)?.entry;
    const status = this.status(key);
    return !!entry && !!status && (entry.size === 0 || status.downloaded >= entry.size);
  }

  /** A folder opens; a finished file opens with the system's default app; a flagged file asks first. */
  open(key) {
    const item = this.entries.get(key);
    if (!item || this.awaitingSelection && !isFolderKey(key)) return;
    if (isFolderKey(key)) { this.browser.open(item.entry); this.grid.el.focus?.(); return; }
    if (!ctx.caps.openFile) return;
    if (!this.isDone(key)) { toast('This file is not fully downloaded yet'); return; }
    // The torrent and the file are fixed now, whatever the confirmation takes to answer.
    const { id } = this;
    const { entry, path } = item;
    const run = (confirmed) => invoke('open_file', { id, index: entry.index, confirmed }).catch((e) => toast(errText(e), true));
    if (!entry.flag) { run(false); return; }
    openSheet({
      title: 'Open Suspicious File',
      body: [h('p', {}, `This file was flagged as suspicious (${contentReason(entry.flag, path)}). Open it anyway?`)],
      buttons: [
        { label: 'Cancel', action: (ctl) => ctl.close() },
        { label: 'Open', action: (ctl) => ctl.close(() => run(true)) },
      ],
    });
  }

  /** Play (menu only): works on a partial file; the backend asks for whatever confirmation it needs. */
  play(key) {
    const item = this.entries.get(key);
    const infoHash = this.browser.state.infoHash;
    if (!item || isFolderKey(key) || this.awaitingSelection || !infoHash) return;
    playback.playFile({ id: this.id, infoHash, index: item.entry.index });
  }

  up() { this.browser.up(); }

  page(delta) {
    if (delta > 0) this.browser.next(); else this.browser.previous();
  }

  /** Called by the pane on every row change. */
  update(_data, row) {
    this.row = row;
    this.awaitingSelection = !!row?.awaiting_file_selection;
    this.waiting = !!row && row.pieces_total === 0;
    if (!this.waiting) this.browser.start();
    this.render();
  }

  /** The 1 s poll: only the visible file rows are sampled. */
  poll() { if (!this.waiting) this.browser.tick(); }

  renderCrumbs(state) {
    const root = this.row?.name ?? 'Torrent';
    const names = [root, ...state.crumbs.slice(1)];
    const signature = names.join('\u0000');
    if (signature === this.crumbKey) return;
    this.crumbKey = signature;
    const last = names.length - 1;
    const parts = [];
    names.forEach((name, depth) => {
      if (depth > 0) parts.push(h('span', { class: 'sep', 'aria-hidden': 'true' }, '/'));
      parts.push(depth === last
        ? h('span', { class: 'crumb current', 'aria-current': 'location' }, visibleFilePath(name))
        : h('button', { class: 'tbtn crumb', type: 'button', onclick: () => { this.browser.goTo(depth); this.grid.el.focus?.(); } }, visibleFilePath(name)));
    });
    const up = last > 0 ? [h('button', { class: 'tbtn crumb-up', type: 'button', 'aria-label': 'Up one folder', onclick: () => this.up() }, 'Up')] : [];
    this.crumbs.replaceChildren(...up, ...parts);
  }

  render() {
    const state = this.browser.state;
    const { page, statuses } = state;
    this.renderCrumbs(state);
    const entries = page?.entries ?? [];
    const failed = !page && state.error != null;
    let message = null;
    if (this.waiting) message = 'Waiting for metadata';
    else if (failed) message = `Could not load the files: ${state.error}`;
    else if (!page) message = 'Loading files…';
    else if (entries.length === 0) message = 'No files';
    this.msg.hidden = message == null;
    if (message != null) setText(this.msg, message);
    this.msg.classList.toggle('err', failed && !this.waiting);
    this.retryButton.hidden = !failed || this.waiting;
    this.grid.el.hidden = entries.length === 0;
    this.pager.hidden = !state.hasPrevious && !state.hasNext;
    this.previousButton.disabled = !state.hasPrevious;
    this.nextButton.disabled = !state.hasNext;
    setText(this.pageLabel, `Page ${state.pageNumber + 1}`);

    this.entries = new Map();
    const dir = page?.path ?? [];
    const items = entries.map((entry) => {
      const folder = entry.kind === 'folder';
      const key = folder ? folderKey(entry) : fileKey(entry);
      const path = [...dir, entry.name].join('/');
      this.entries.set(key, { entry, path });
      return { key, data: { entry, path, status: folder ? null : statuses.get(String(entry.index)) } };
    });
    for (const key of this.selects.keys()) if (!this.entries.has(key)) this.selects.delete(key);
    this.grid.sync(items);
    if (state.focusKey != null && this.grid.rows.has(state.focusKey)) {
      this.grid.only(state.focusKey);
      this.grid.paint();
      this.grid.rows.get(state.focusKey).el.scrollIntoView?.({ block: 'nearest' });
      this.browser.clearFocus();
    }
  }
}
