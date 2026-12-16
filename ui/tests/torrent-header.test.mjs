import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTorrentHeader } from '../torrent-header.js';
import {
  COLUMNS, DEFAULT_SORT, columnWidth, defaultColumns, moveColumn, nextSort, resizeColumn,
  toggleColumn, visibleColumns,
} from '../torrent-columns.js';
import { createHeaderDom, fire } from './fixtures/header-dom.js';

function setup({ columns = defaultColumns(), sort = DEFAULT_SORT } = {}) {
  const dom = createHeaderDom();
  const { doc, win, viewport, thead } = dom;
  const commits = [], sorts = [], menus = [];
  let measurements = 0;
  doc.measure = (el) => {
    measurements++;
    let left = 20 - viewport.scrollLeft;
    for (const { key } of visibleColumns(columns)) {
      const width = columnWidth(columns, key) ?? 320;
      if (el.closest('.th')?.dataset.key === key) return { left, right: left + width, width, bottom: 25 };
      if (el !== thead) left += width;
    }
    return { left, right: left, width: 0, bottom: 25 };
  };
  const header = createTorrentHeader({
    thead, doc, win, getColumns: () => columns, getSort: () => sort,
    setColumns(next) { commits.push(next); columns = next; header.render(); },
    onSort(key) { sorts.push(key); sort = nextSort(sort, key); header.markSort(); },
    openMenu(items, x, y) { menus.push({ items, x, y }); },
  });
  header.render();
  const cell = (key) => thead.children.find((el) => el.dataset.key === key);
  const button = (key) => cell(key).children[0];
  const separator = (key) => cell(key).children[1];
  const indicator = () => thead.children.find((el) => el.className === 'col-drag-indicator');
  const context = (key) => {
    fire(button(key), 'contextmenu', { clientX: 44, clientY: 72 });
    return menus.at(-1).items;
  };
  return {
    ...dom, header, commits, sorts, menus, cell, button, separator, indicator, context,
    columns: () => columns, sort: () => sort, measurements: () => measurements,
  };
}

const pointer = (target, type, clientX, fields = {}) =>
  fire(target, type, { button: 0, pointerId: 1, clientX, detail: 1, ...fields });
const keyboard = (target, key, fields = {}) => fire(target, 'keydown', { key, ...fields });
const item = (items, label) => items.find((entry) => entry.label === label);

test('header renders visible columns with native sort buttons, sort direction and separator values', () => {
  const { thead, cell, button, separator, context } = setup();
  assert.deepEqual(thead.children.map((el) => el.dataset.key), visibleColumns(defaultColumns()).map(({ key }) => key));
  assert.equal(cell('name').getAttribute('role'), 'columnheader');
  assert.equal(cell('name').getAttribute('aria-sort'), 'ascending');
  assert.match(button('name').children[1].innerHTML, /m18 15-6-6/);
  assert.equal(cell('size').className, 'th r');
  assert.equal(button('size').tag, 'button');
  assert.equal(button('size').type, 'button');
  assert.equal(button('size').textContent, 'Size');
  assert.equal(button('size').children[0].className, 'chev');
  assert.equal(separator('size').tabIndex, 0);
  for (const [attribute, value] of Object.entries({
    role: 'separator', 'aria-orientation': 'vertical', 'aria-label': 'Resize Size column',
    'aria-valuemin': '64', 'aria-valuemax': '1024', 'aria-valuenow': '88', 'aria-valuetext': '88 px',
  })) assert.equal(separator('size').getAttribute(attribute), value, attribute);
  assert.equal(separator('name').getAttribute('aria-valuenow'), '320');

  button('size').click();
  assert.equal(cell('name').getAttribute('aria-sort'), null);
  assert.equal(cell('size').getAttribute('aria-sort'), 'ascending');
  button('size').click();
  assert.equal(cell('size').getAttribute('aria-sort'), 'descending');
  assert.match(button('size').children[0].innerHTML, /m6 9 6 6/);
  item(item(context('size'), 'Sort by').sub, 'Completed').run();
  assert.ok(thead.children.every((el) => el.getAttribute('aria-sort') === null));
});

test('movement under 5 px still sorts, exactly 5 px starts a drag and suppresses its click', () => {
  const { header, button, sorts, commits, indicator, flushFrames } = setup();
  const labels = button('labels');
  pointer(labels, 'pointerdown', 380);
  pointer(labels, 'pointermove', 384);
  assert.equal(header.isDragging(), false);
  flushFrames();
  assert.equal(indicator(), undefined);
  pointer(labels, 'pointerup', 384);
  pointer(labels, 'click', 384);
  assert.deepEqual(sorts, ['labels']);

  pointer(labels, 'pointerdown', 380);
  pointer(labels, 'pointermove', 385);
  assert.equal(header.isDragging(), true);
  flushFrames();
  assert.ok(indicator());
  pointer(labels, 'pointerup', 385);
  pointer(labels, 'click', 385);
  assert.deepEqual(sorts, ['labels']);
  assert.equal(commits.length, 0);
  assert.equal(indicator(), undefined);
  assert.equal(labels.hasPointerCapture(1), false);
  labels.click(); // Native keyboard activation has detail 0.
  assert.deepEqual(sorts, ['labels', 'labels']);
  pointer(labels, 'pointerdown', 380);
  pointer(labels, 'pointerup', 380);
  pointer(labels, 'click', 380);
  assert.deepEqual(sorts, ['labels', 'labels', 'labels']);
});

test('dragging Name never reorders it and a drop to the far left stays after Name', () => {
  const { header, button, columns, commits } = setup();
  pointer(button('name'), 'pointerdown', 100);
  pointer(button('name'), 'pointermove', 700);
  pointer(button('name'), 'pointerup', 700);
  assert.equal(header.isDragging(), false);
  assert.equal(commits.length, 0);
  pointer(button('size'), 'pointerdown', 510);
  pointer(button('size'), 'pointermove', 50);
  pointer(button('size'), 'pointerup', 50);
  assert.deepEqual(columns().order.slice(0, 3), ['name', 'size', 'labels']);
});

test('500 reorder moves reuse one indicator, measure once and commit the release position once', () => {
  const { header, button, viewport, columns, commits, sorts, indicator, flushFrames, frames, measurements } = setup();
  const labels = button('labels');
  const sizeRight = button('size').getBoundingClientRect().right;
  pointer(labels, 'pointerdown', 380);
  const measured = measurements();
  pointer(labels, 'pointermove', sizeRight - 10);
  flushFrames();
  const line = indicator();
  for (let i = 0; i < 500; i++) pointer(labels, 'pointermove', sizeRight - 10 + i / 100);
  assert.equal(frames.size, 1);
  assert.equal(commits.length, 0);
  assert.equal(button('labels'), labels);
  flushFrames();
  assert.equal(indicator(), line);
  assert.equal(line.style.transform, `translateX(${sizeRight - 20}px)`);
  assert.equal(measurements(), measured);

  viewport.scrollLeft = 100;
  // Including the scroll delta at release places Labels after Progress.
  pointer(labels, 'pointerup', 575);
  assert.deepEqual(columns().order.slice(0, 5), ['name', 'size', 'progress', 'labels', 'state']);
  assert.equal(commits.length, 1);
  assert.equal(header.isDragging(), false);
  assert.equal(indicator(), undefined);
  pointer(button('labels'), 'click', 575);
  assert.deepEqual(sorts, []);
});

test('500 resize moves only update the indicator and commit a fixed Name and clamped width once', () => {
  const { header, separator, button, columns, commits, sorts, indicator, flushFrames, frames, measurements } = setup();
  const size = separator('size');
  pointer(size, 'pointerdown', 567);
  const measured = measurements();
  assert.equal(header.isDragging(), true);
  for (let i = 0; i < 500; i++) pointer(size, 'pointermove', 567 - i);
  assert.equal(frames.size, 1);
  assert.equal(commits.length, 0);
  assert.equal(measurements(), measured);
  flushFrames();
  assert.equal(indicator().style.transform, 'translateX(524px)');
  pointer(size, 'pointerup', 200);
  assert.deepEqual(columns().widths, { name: 320, size: 64 });
  assert.equal(commits.length, 1);
  assert.equal(separator('size').getAttribute('aria-valuetext'), '64 px');
  assert.equal(indicator(), undefined);
  assert.equal(frames.size, 0);
  pointer(button('size'), 'click', 200);
  assert.deepEqual(sorts, []);
});

for (const [reason, interrupt] of [
  ['Escape', ({ doc }) => keyboard(doc.body, 'Escape')],
  ['pointercancel', (_, target) => pointer(target, 'pointercancel', 540)],
  ['lostpointercapture', (_, target) => pointer(target, 'lostpointercapture', 540)],
  ['window blur', ({ win }) => fire(win, 'blur')],
  ['switching to phone layout', ({ phone }) => { phone.matches = true; fire(phone, 'change', { matches: true }); }],
  ['explicit cancel', ({ header }) => header.cancel()],
]) {
  test(`${reason} cancels both resize and reorder, releasing capture and discarding the preview`, () => {
    for (const part of ['button', 'separator']) {
      const ui = setup();
      const { header, button, columns, commits, sorts, indicator, flushFrames, frames } = ui;
      const before = columns();
      const target = ui[part]('labels');
      pointer(target, 'pointerdown', 400);
      pointer(target, 'pointermove', 540);
      flushFrames();
      assert.ok(indicator());
      pointer(target, 'pointermove', 541);
      assert.equal(frames.size, 1);
      interrupt(ui, target);
      assert.equal(indicator(), undefined);
      assert.equal(frames.size, 0);
      assert.equal(header.isDragging(), false);
      assert.equal(target.hasPointerCapture(1), false);
      pointer(target, 'pointerup', 541);
      pointer(button('labels'), 'click', 541);
      assert.deepEqual(commits, []);
      assert.deepEqual(sorts, []);
      assert.equal(columns(), before);
    }
  });
}

test('keyboard resize steps by 8 px or Shift 1 px, then Home restores the default', () => {
  const { separator, columns, commits, doc } = setup();
  separator('size').focus();
  for (const [key, shiftKey, width] of [
    ['ArrowRight', false, 96], ['ArrowLeft', false, 88],
    ['ArrowRight', true, 89], ['ArrowLeft', true, 88], ['Home', false, undefined],
  ]) {
    const e = keyboard(separator('size'), key, { shiftKey });
    assert.equal(e.defaultPrevented, true);
    assert.equal(columns().widths.size, width);
    assert.equal(doc.activeElement, separator('size'));
  }
  assert.equal(commits.length, 5);
  assert.deepEqual(columns().widths, { name: 320 });
  assert.equal(separator('size').getAttribute('aria-valuenow'), '88');
  keyboard(separator('name'), 'Home');
  assert.deepEqual(columns().widths, {});
  assert.equal(separator('name').getAttribute('aria-valuenow'), '320');
});

test('resizer double click resets its own width with no sort or no-op resize commits', () => {
  const { separator, button, columns, commits, sorts } = setup({
    columns: resizeColumn(resizeColumn(defaultColumns(), 'name', 450), 'labels', 150),
  });
  const labels = separator('labels');
  for (let i = 0; i < 2; i++) {
    pointer(labels, 'pointerdown', 618);
    pointer(labels, 'pointerup', 618);
    pointer(labels, 'click', 618);
  }
  assert.equal(commits.length, 0);
  pointer(labels, 'dblclick', 618);
  pointer(button('labels'), 'click', 618);
  assert.equal(commits.length, 1);
  assert.deepEqual(columns().widths, { name: 450 });
  assert.deepEqual(sorts, []);
});

test('menu moves skip hidden columns, preserve focus and disable moves at the pinned boundaries', () => {
  const { context, doc, viewport, button, columns, commits } = setup({
    columns: toggleColumn(defaultColumns(), 'size'),
  });
  for (const [key, left, right] of [
    ['name', false, false], ['labels', false, true], ['progress', true, true], ['added', true, false],
  ]) {
    const items = context(key);
    assert.equal(item(items, 'Move left').on, left);
    assert.equal(item(items, 'Move right').on, right);
  }
  const move = item(context('labels'), 'Move right');
  viewport.focus(); // A mouse click in the menu can take focus away from the invoking control.
  move.run();
  assert.deepEqual(columns().order.slice(0, 4), ['name', 'progress', 'size', 'labels']);
  assert.equal(doc.activeElement, button('labels'));
  item(context('labels'), 'Move left').run();
  assert.deepEqual(columns().order.slice(0, 4), ['name', 'labels', 'size', 'progress']);
  assert.equal(doc.activeElement, button('labels'));
  assert.equal(commits.length, 2);
});

test('Columns and Sort by submenus reflect current order, visibility and sort, including hidden keys', () => {
  const columns = moveColumn(defaultColumns(), 'labels', 1);
  const { context, doc, button, columns: current, sorts } = setup({ columns, sort: { key: 'ratio', dir: -1 } });
  const menu = context('labels');
  assert.deepEqual(menu.map((entry) => entry.label ?? entry), [
    'Columns', 'Sort by', 'hr', 'Move left', 'Move right', 'Reset column width', 'hr', 'Reset columns',
  ]);
  const visibility = item(menu, 'Columns').sub;
  assert.deepEqual(visibility.map(({ label }) => label), columns.order.map((key) => COLUMNS.find((def) => def.key === key).label));
  assert.deepEqual(item(visibility, 'Name'), { label: 'Name', on: false, check: true, run: undefined });
  assert.equal(item(visibility, 'Added').check, true);
  assert.equal(item(visibility, 'Completed').check, false);
  item(visibility, 'Labels').run();
  assert.ok(current().hidden.includes('labels'));
  assert.equal(doc.activeElement, button('progress'));
  const sorting = item(context('progress'), 'Sort by').sub;
  assert.equal(sorting.length, COLUMNS.length);
  assert.ok(sorting.every(({ on }) => on));
  assert.deepEqual(sorting.filter(({ check }) => check).map(({ label }) => label), ['Ratio (descending)']);
  item(sorting, 'Ratio (descending)').run();
  assert.deepEqual(sorts, ['ratio']);
  assert.equal(doc.activeElement, button('progress'));
});

test('Reset column width and Reset columns commit independently of sort', () => {
  const columns = resizeColumn(toggleColumn(defaultColumns(), 'size'), 'progress', 250);
  const sort = { key: 'completed', dir: -1 };
  const { context, columns: current, sort: currentSort, commits } = setup({ columns, sort });
  const resetWidth = item(context('progress'), 'Reset column width');
  assert.equal(resetWidth.on, true);
  resetWidth.run();
  assert.deepEqual(current(), toggleColumn(defaultColumns(), 'size'));
  assert.equal(item(context('progress'), 'Reset column width').on, false);
  item(context('progress'), 'Reset columns').run();
  assert.deepEqual(current(), defaultColumns());
  assert.deepEqual(currentSort(), sort);
  assert.equal(commits.length, 2);
});

test('keyboard context menus use focused header geometry and header keydowns stay out of the list', () => {
  const { doc, viewport, button, separator, menus, sorts } = setup();
  const leaked = [];
  viewport.addEventListener('keydown', (e) => leaked.push(e.key));
  viewport.addEventListener('contextmenu', (e) => leaked.push(e.type));
  button('size').focus();
  assert.equal(keyboard(button('size'), 'Enter').defaultPrevented, false);
  button('size').click();
  assert.deepEqual(sorts, ['size']);
  assert.equal(keyboard(button('size'), 'F10', { shiftKey: true }).defaultPrevented, true);
  const { left, bottom } = button('size').getBoundingClientRect();
  assert.deepEqual({ x: menus[0].x, y: menus[0].y }, { x: left, y: bottom });
  separator('size').focus();
  assert.equal(keyboard(separator('size'), 'ContextMenu').defaultPrevented, true);
  assert.equal(menus.length, 2);
  assert.equal(doc.activeElement, separator('size'));
  assert.equal(keyboard(separator('size'), 'Home').defaultPrevented, true);
  assert.equal(keyboard(separator('size'), 'Tab').defaultPrevented, false);
  assert.equal(pointer(button('size'), 'contextmenu', 200, { clientY: 15 }).defaultPrevented, true);
  assert.equal(menus.length, 3);
  assert.deepEqual(leaked, []);
});

test('long menus reveal the keyboard-marked item and tolerate a missing scrollIntoView', async (t) => {
  const { Element, doc, win, menuRoot } = createHeaderDom();
  const previous = ['Node', 'document', 'window'].map((key) => [key, Object.getOwnPropertyDescriptor(globalThis, key)]);
  Object.assign(globalThis, { Node: Element, document: doc, window: win });
  t.after(() => {
    for (const [key, descriptor] of previous) {
      if (descriptor) Object.defineProperty(globalThis, key, descriptor); else delete globalThis[key];
    }
  });
  const { openMenu, closeMenu, menuKey } = await import('../menu.js');
  const choices = Array.from({ length: 20 }, (_, i) => ({ label: `Row ${i + 1}`, on: i !== 0 }));
  openMenu([{ label: 'Columns', on: true, sub: choices }], 10, 10);
  menuKey({ key: 'ArrowRight' });
  const submenu = menuRoot.children.at(-1);
  assert.deepEqual(submenu.children[1].revealed, [{ block: 'nearest' }]);
  menuKey({ key: 'End' });
  assert.equal(submenu.children[19].classList.contains('active'), true);
  assert.deepEqual(submenu.children[19].revealed, [{ block: 'nearest' }]);
  submenu.children[1].scrollIntoView = undefined;
  menuKey({ key: 'ArrowDown' });
  assert.equal(submenu.children[1].classList.contains('active'), true);
  assert.deepEqual(submenu.children[0].revealed, []);
  closeMenu();
});
