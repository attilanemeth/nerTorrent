import { icon } from './icons.js';
import { fmtBytes, fmtInt, h } from './util.js';

const PAGE_SIZE = 120;
const priorityLabel = { high: 'High', normal: 'Normal', low: 'Low', skip: 'Skip', mixed: 'Mixed' };

/** Renders one bounded page of the expanded file tree. Selection always covers the whole torrent. */
export function addFileTree(model, onChange) {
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
