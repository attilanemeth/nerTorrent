import { previewSelection } from './file-selection.js';
import { contentBanner, contentReason, warningGlyph } from './suspicious-files.js';
import { icon } from './icons.js';
import { previewPagination, previewSelectionSummary } from './preview-pagination.js';
import { fmtBytes, fmtInt, h, visibleFilePath } from './util.js';

const PAGE_SIZE = 120;
const priorityLabel = { high: 'High', normal: 'Normal', low: 'Low', skip: 'Skip', mixed: 'Mixed' };

/** Shares the warning and selection controls between file, URL and magnet previews. */
export function addPreviewFiles(first, settings, { fetchPage, fetchSummary, onChange, onInvalid }) {
  const selection = previewSelection(first, settings);
  const warning = settings.warn_suspicious_files !== false ? first.content_warning : null;
  let busy = false;
  const banner = contentBanner(warning, {
    showSelection: true,
    selectDanger: warning?.risk === 'danger' && settings.skip_suspicious_files !== false
      ? () => tree.selectDanger() : undefined,
  });
  const changed = () => {
    banner?.update(selection.flaggedSelected, busy);
    onChange();
  };
  const tree = first.next_cursor == null
    ? addFileTree(selection, changed, !!warning)
    : addPagedFileTable(selection, first, { fetchPage, fetchSummary, onChange: changed, onInvalid, warn: !!warning });
  banner?.update(selection.flaggedSelected, busy);
  return {
    selection,
    nodes: [banner?.node, tree.node].filter(Boolean),
    stop: tree.stop,
    setFreeSpace: tree.setFreeSpace,
    setBusy(value) {
      busy = value;
      tree.setBusy(value);
      banner?.update(selection.flaggedSelected, busy);
    },
  };
}

/** Renders one bounded page of the expanded file tree. Selection always covers the whole torrent. */
export function addFileTree(model, onChange, warn = false) {
  const expanded = new Set(model.roots.filter((node) => node.children));
  const filter = h('input', { class: 'field', type: 'search', placeholder: 'Filter files…', 'aria-label': 'Filter files' });
  const tree = h('div', { class: 'add-tree-rows', role: 'tree', 'aria-label': 'Files', 'aria-multiselectable': 'true' });
  const range = h('span', { class: 'add-tree-range' });
  const summary = h('div', { class: 'add-summary', role: 'status' });
  const free = h('span', { class: 'add-free-space', hidden: true });
  let visible = model.visible(expanded);
  let active = visible[0];
  const positions = new Map();
  const siblingCounts = new Map();
  countSiblings();
  let offset = 0;
  let busy = false;
  let filterCollapsed = new Set();
  const controls = new Map();
  const all = textButton('Select all', () => update(() => model.setAll(true)));
  const none = textButton('Select none', () => update(() => model.setAll(false)));
  const previous = textButton('Previous', () => page(offset - PAGE_SIZE));
  const more = textButton('Show more', () => page(offset + PAGE_SIZE));
  const pagination = h('div', { class: 'add-tree-pages' }, range, previous, more);

  const node = h('div', { class: 'add-files' },
    h('div', { class: 'fld' }, h('span', { class: 'lbl' }, 'Files'),
      h('div', { class: 'add-file-tools' }, filter, all, none)),
    h('div', { class: 'add-tree' },
      h('div', { class: 'add-tree-header', 'aria-hidden': 'true' },
        h('span', {}, 'Name'), h('span', { class: 'add-file-size' }, 'Size'), h('span', {}, 'Priority')),
      tree, pagination),
    h('div', { class: 'add-file-footer' }, summary, free));

  function setActive(file) {
    if (controls.has(active)) {
      controls.get(active).row.tabIndex = -1;
      controls.get(active).priority.tabIndex = -1;
    }
    active = file;
    controls.get(active).row.tabIndex = 0;
    controls.get(active).priority.tabIndex = 0;
  }

  function page(start, index = start) {
    offset = start;
    active = visible[index];
    render('row');
    tree.scrollTop = 0;
    controls.get(active)?.row.scrollIntoView({ block: 'nearest' });
  }

  function focusAt(index) {
    if (index < 0 || index >= visible.length) return;
    if (index < offset || index >= offset + PAGE_SIZE) {
      page(Math.floor(index / PAGE_SIZE) * PAGE_SIZE, index);
    } else controls.get(visible[index]).row.focus();
  }

  function countSiblings() {
    positions.clear();
    siblingCounts.clear();
    for (const file of visible) {
      const position = (siblingCounts.get(file.parent) ?? 0) + 1;
      siblingCounts.set(file.parent, position);
      positions.set(file, position);
    }
  }

  function refreshVisible() {
    visible = model.visible(expanded, filter.value, filterCollapsed);
    countSiblings();
    const index = visible.indexOf(active);
    if (index < 0) active = visible[0];
    offset = Math.floor(Math.max(0, index) / PAGE_SIZE) * PAGE_SIZE;
  }

  function toggle(folder) {
    const filtering = filter.value.trim() !== '';
    const set = filtering ? filterCollapsed : expanded;
    if (!set.delete(folder)) set.add(folder);
    refreshVisible();
    render('row');
  }

  function update(action, focus) {
    if (busy) return;
    action();
    render(focus);
    onChange();
  }

  function fileRow(file) {
    const folder = !!file.children;
    const opened = filter.value.trim() ? !filterCollapsed.has(file) : expanded.has(file);
    const { checked, priority: selectedPriority, count } = model.state(file);
    const label = file.name;
    const check = h('input', { type: 'checkbox', tabIndex: -1, checked: checked === true, disabled: busy,
      'aria-label': label, onchange: () => {
        setActive(file);
        update(() => model.setChecked(file, checked !== true), 'row');
      } });
    check.indeterminate = checked === 'mixed';
    const chevron = folder
      ? h('button', { type: 'button', tabIndex: -1, class: 'add-chevron',
        'aria-label': `${opened ? 'Collapse' : 'Expand'} ${label}`, onclick: () => { setActive(file); toggle(file); },
        html: icon(opened ? 'chevron-down' : 'chevron-right') })
      : h('span', { class: 'add-chevron' });
    const choices = !checked ? ['skip'] : [
      ...(selectedPriority === 'mixed' ? ['mixed'] : []), 'high', 'normal', 'low',
    ];
    const priority = h('select', {
      class: 'add-priority', tabIndex: file === active ? 0 : -1,
      'aria-label': `Priority for ${label}`, disabled: busy || !checked,
      onchange: (event) => {
        setActive(file);
        update(() => model.setPriority(file, event.target.value), 'priority');
      },
    }, choices.map((value) => h('option', { value, disabled: value === 'mixed' }, priorityLabel[value])));
    priority.value = selectedPriority;
    const row = h('div', {
      class: `add-tree-row${checked ? '' : ' skipped'}`, role: 'treeitem',
      'aria-label': label, 'aria-level': file.depth + 1, 'aria-checked': String(checked),
      'aria-posinset': positions.get(file), 'aria-setsize': siblingCounts.get(file.parent),
      'aria-expanded': folder ? String(opened) : null, tabIndex: file === active ? 0 : -1,
      'data-depth': Math.min(4, file.depth),
      onfocusin: () => setActive(file),
      onkeydown: (event) => {
        if (event.target !== row) return;
        const index = visible.indexOf(file);
        switch (event.key) {
          case 'ArrowDown': focusAt(index + 1); break;
          case 'ArrowUp': focusAt(index - 1); break;
          case 'ArrowRight':
            if (folder && !opened) toggle(file);
            else if (folder && visible[index + 1]?.parent === file) focusAt(index + 1);
            break;
          case 'ArrowLeft':
            if (folder && opened) toggle(file);
            else focusAt(visible.indexOf(file.parent));
            break;
          case 'Home': focusAt(0); break;
          case 'End': focusAt(visible.length - 1); break;
          case ' ': update(() => model.setChecked(file, checked !== true), 'row'); break;
          default: return;
        }
        event.preventDefault();
        event.stopPropagation();
      },
    }, h('div', { class: 'add-file-name' }, chevron, check,
      h('span', { class: 'add-file-icon', html: icon(folder ? 'folder' : 'file') }),
      warn && file.flag ? warningGlyph(contentReason(file.flag, label), file.risk) : null,
      h(folder ? 'strong' : 'span', { class: 'add-file-title', title: label }, label),
      folder && !opened ? h('span', { class: 'add-folder-count', 'aria-hidden': 'true' }, fileCount(count)) : null),
    h('span', { class: 'add-file-size' }, fmtBytes(file.size)), priority);
    priority.classList.toggle('high', selectedPriority === 'high');
    controls.set(file, { row, priority });
    return row;
  }

  function render(focus) {
    const end = Math.min(visible.length, offset + PAGE_SIZE);
    controls.clear();
    tree.replaceChildren(...visible.slice(offset, end).map(fileRow));
    if (!visible.length) tree.append(h('p', { class: 'add-tree-empty', role: 'none' },
      filter.value.trim() ? 'No matching files' : 'No files available'));
    pagination.hidden = visible.length <= PAGE_SIZE;
    range.textContent = `${fmtInt(offset + 1)}–${fmtInt(end)} of ${fmtInt(visible.length)}`;
    previous.disabled = offset === 0;
    more.disabled = end === visible.length;
    const { selected, count, size, total } = model.summary;
    summary.replaceChildren(h('strong', {}, `${fmtInt(selected)} of ${fileCount(count)}`),
      document.createTextNode(` · ${fmtBytes(size)} of ${fmtBytes(total)} will be downloaded`));
    controls.get(active)?.[focus]?.focus({ preventScroll: true });
  }

  filter.addEventListener('input', () => {
    filterCollapsed = new Set();
    active = null;
    refreshVisible();
    render();
    tree.scrollTop = 0;
  });
  render();
  return {
    node,
    selectDanger: () => update(() => model.selectDanger()),
    setBusy(value) {
      if (busy === value) return;
      busy = value;
      filter.disabled = all.disabled = none.disabled = value;
      render();
    },
    setFreeSpace(bytes) {
      free.hidden = bytes == null;
      if (bytes != null) free.textContent = `Free on disk: ${fmtBytes(bytes)}`;
    },
  };
}

export function textButton(label, onclick) {
  return h('button', { class: 'add-text-button', type: 'button', onclick }, label);
}

export const fileCount = (n) => `${fmtInt(n)} ${n === 1 ? 'file' : 'files'}`;

function pageFolders({ files, name, single_file: singleFile }) {
  const folders = new Map();
  for (const file of files) {
    let path = '';
    for (let depth = 1; depth < file.path.length; depth += 1) {
      path += `${depth === 1 ? '' : '/'}${file.path[depth - 1]}`;
      if (!folders.has(path) || file.display_path) {
        const label = file.display_path?.slice(0, depth).join('/') ?? path;
        folders.set(path, { ...file, folderDepth: depth, label });
      }
    }
  }
  if (!singleFile && files.length) {
    folders.set('', { ...files[0], folderDepth: 0, label: `${visibleFilePath(name)} (all files)` });
  }
  return folders;
}

/** Renders only the fetched rows. The model owns choices across all pages. */
export function addPagedFileTable(model, first, { fetchPage, fetchSummary, onChange, onInvalid, warn }) {
  const filter = h('input', { class: 'field', type: 'search', placeholder: 'Filter files…', 'aria-label': 'Filter files' });
  const rows = h('div', { class: 'add-tree-rows', role: 'rowgroup' });
  const range = h('span', { class: 'add-tree-range', role: 'status' });
  const feedback = h('span', { class: 'err-text', role: 'alert' });
  const summary = h('div', { class: 'add-summary', role: 'status' });
  const free = h('span', { class: 'add-free-space', hidden: true });
  const previous = textButton('Previous', () => pagination.previous());
  const more = textButton('Show more', () => pagination.next());
  const retry = textButton('Retry', () => {
    if (pagination.state.error != null) pagination.retry();
    else {
      selectionSummary.retry();
      renderStatus();
    }
  });
  const all = textButton('Select all', () => setAll(true));
  const none = textButton('Select none', () => setAll(false));
  const pagination = previewPagination(first, fetchPage, render, invalidate);
  const selectionSummary = previewSelectionSummary(model, fetchSummary, () => {
    syncFolder();
    renderStatus();
    onChange();
  }, invalidate);
  let busy = false;
  let folderPage;
  let folders;
  const folderPicker = h('select', { class: 'field', 'aria-label': 'Folder on this page', onchange: () => {
    refreshSelection();
    syncFolder();
    renderStatus();
  } });
  const folderCheck = h('input', { type: 'checkbox',
    onchange: () => changeFolder((folder) => model.setChecked(folder, folderCheck.checked)) });
  const folderPriority = h('select', { class: 'add-priority',
    onchange: () => changeFolder((folder) => model.setPriority(folder, folderPriority.value)) },
  ['high', 'normal', 'low', 'skip', 'mixed'].map((value) =>
    h('option', { value, disabled: value === 'skip' || value === 'mixed' }, priorityLabel[value])));
  const folderTools = h('div', { class: 'add-folder-tools' },
    folderPicker, h('label', { class: 'chk' }, folderCheck, 'Download folder'), folderPriority);

  const node = h('div', { class: 'add-files' },
    h('div', { class: 'fld' }, h('span', { class: 'lbl' }, 'Files'),
      h('div', { class: 'add-file-tools' }, filter, all, none)),
    folderTools,
    h('div', { class: 'add-tree' },
      h('div', { role: 'table', 'aria-label': 'Files' },
        h('div', { class: 'add-tree-header', role: 'row' },
          h('span', { role: 'columnheader' }, 'Name'),
          h('span', { class: 'add-file-size', role: 'columnheader' }, 'Size'),
          h('span', { role: 'columnheader' }, 'Priority')),
        rows),
      h('div', { class: 'add-tree-pages' }, feedback, range, previous, more, retry)),
    h('div', { class: 'add-file-footer' }, summary, free));

  function stop() {
    pagination.stop();
    selectionSummary.stop();
  }

  function invalidate(message) {
    stop();
    onInvalid(message);
  }

  function renderStatus() {
    const state = pagination.state;
    const selection = selectionSummary.state;
    const error = state.error ?? selection.error;
    range.textContent = state.loading ? 'Reading file list…' : `Page ${fmtInt(state.pageNumber + 1)}`;
    feedback.textContent = error ?? '';
    retry.hidden = error == null;
    retry.disabled = busy || state.loading;
    previous.disabled = busy || state.loading || !!state.error || !state.previous;
    more.disabled = busy || state.loading || !!state.error || !state.next;
    const { selected, count, size, total } = model.summary;
    if (selected === null) {
      summary.textContent = selection.loading ? 'Counting selected files…' : '';
      return;
    }
    summary.replaceChildren(h('strong', {}, `${fmtInt(selected)} of ${fileCount(count)}`),
      document.createTextNode(` · ${fmtBytes(size)} of ${fmtBytes(total)} will be downloaded`));
  }

  function setAll(checked) {
    model.setAll(checked);
    refreshSelection();
    render();
    onChange();
  }

  function changeFolder(change) {
    const folder = folders.get(folderPicker.value);
    if (busy || !folder) return;
    change(folder);
    refreshSelection();
    render();
    onChange();
  }

  function refreshSelection() {
    selectionSummary.refresh(folders.get(folderPicker.value));
  }

  function syncFolder() {
    const folder = folders.get(folderPicker.value);
    if (!folder) return;
    const { checked, priority } = model.folderState(folder);
    folderCheck.setAttribute('aria-label', `Select folder ${folder.label}`);
    folderCheck.checked = checked === true;
    folderCheck.indeterminate = checked === 'mixed';
    folderCheck.disabled = busy || checked === null;
    folderPriority.setAttribute('aria-label', `Priority for folder ${folder.label}`);
    folderPriority.disabled = busy || checked === false || checked === null;
    folderPriority.value = priority;
  }

  function fileRow(file, page) {
    const label = file.display_path?.join('/') ?? (page.single_file ? page.name : file.path.join('/'));
    const check = h('input', { type: 'checkbox', disabled: busy, 'aria-label': label,
      onchange: () => { model.setChecked(file, check.checked); update(); } });
    const priority = h('select', {
      class: 'add-priority', 'aria-label': `Priority for ${label}`,
      onchange: () => { model.setPriority(file, priority.value); update(); },
    }, ['high', 'normal', 'low', 'skip'].map((value) =>
      h('option', { value, disabled: value === 'skip' }, priorityLabel[value])));
    const row = h('div', { class: 'add-tree-row', role: 'row' },
      h('div', { class: 'add-file-name', role: 'cell' }, check,
        warn && file.flag ? warningGlyph(contentReason(file.flag, label), file.risk) : null,
        h('span', { class: 'add-file-title', title: label }, label)),
      h('span', { class: 'add-file-size', role: 'cell' }, fmtBytes(file.size)),
      h('div', { role: 'cell' }, priority));

    function sync() {
      const current = model.priorityOf(file);
      check.checked = current !== 'skip';
      priority.disabled = busy || !check.checked;
      priority.value = current;
      priority.classList.toggle('high', current === 'high');
      row.classList.toggle('skipped', !check.checked);
    }

    function update() {
      refreshSelection();
      sync();
      syncFolder();
      renderStatus();
      onChange();
    }

    sync();
    return row;
  }

  function render() {
    const state = pagination.state;
    filter.disabled = all.disabled = none.disabled = busy;
    folderPicker.disabled = busy;
    if (folderPage !== state.page) {
      const current = folderPage ? folderPicker.value : undefined;
      folderPage = state.page;
      folders = pageFolders(folderPage);
      const names = [...folders.keys()];
      folderPicker.replaceChildren(...names.map((name) => h('option', { value: name }, folders.get(name).label)));
      folderPicker.value = folders.has(current) ? current : names[0] ?? '';
      folderTools.hidden = !folders.size;
      refreshSelection();
    }
    syncFolder();
    rows.setAttribute('aria-busy', String(state.loading));
    rows.replaceChildren(...state.page.files.map((file) => fileRow(file, state.page)));
    if (!state.page.files.length) {
      rows.append(h('div', { role: 'row' },
        h('p', { class: 'add-tree-empty', role: 'cell' }, 'No matching files')));
    }
    renderStatus();
  }

  filter.addEventListener('input', () => pagination.filter(filter.value));
  render();
  return {
    node,
    stop,
    selectDanger() {
      if (busy) return;
      model.selectDanger();
      refreshSelection();
      render();
      onChange();
    },
    setBusy(value) {
      if (busy === value) return;
      busy = value;
      if (value) {
        pagination.interrupt();
        filter.value = pagination.state.filter;
      }
      render();
    },
    setFreeSpace(bytes) {
      free.hidden = bytes == null;
      if (bytes != null) free.textContent = `Free on disk: ${fmtBytes(bytes)}`;
    },
  };
}
