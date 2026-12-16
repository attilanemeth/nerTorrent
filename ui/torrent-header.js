// Torrent list header interactions. The caller owns and persists column and sort state.
import { icon } from './icons.js';
import { watchPhone } from './layout.js';
import {
  canMove, columnByKey, columnWidth, defaultColumns, isVisible, moveColumn, moveColumnBefore,
  resetColumnWidth, resizeColumn, toggleColumn, visibleColumns,
} from './torrent-columns.js';

const DRAG_THRESHOLD = 5;
const clampWidth = (def, width) => Math.min(def.maxWidth, Math.max(def.minWidth, Math.round(width)));
const sortDirection = (dir) => dir > 0 ? 'ascending' : 'descending';

/** Bind a list header. Apply column state and call render() synchronously from setColumns. */
export function createTorrentHeader({ thead, getColumns, setColumns, getSort, onSort, openMenu, doc = document, win = window }) {
  const cells = new Map();
  let gesture = null;
  let frame = null;
  let suppressPointerSort = false;

  function element(tag, className) {
    const el = doc.createElement(tag);
    el.className = className;
    return el;
  }

  const indicator = element('span', 'col-drag-indicator');
  indicator.setAttribute('aria-hidden', 'true');

  function control(target) {
    const cell = target?.closest?.('.th');
    const key = cell?.dataset.key;
    const entry = cells.get(key);
    if (!entry || entry.cell !== cell) return null;
    return { key, part: target === entry.resizer ? 'resizer' : 'sort' };
  }

  function restoreFocus(origin, previousOrder) {
    let target = cells.get(origin.key);
    // If the original column was hidden, choose the closest remaining neighbour.
    const index = previousOrder.indexOf(origin.key);
    for (let distance = 1; !target && distance < previousOrder.length; distance++) {
      target = cells.get(previousOrder[index + distance]) ?? cells.get(previousOrder[index - distance]);
    }
    const el = target?.[origin.part];
    if (el && doc.activeElement !== el) el.focus();
  }

  function setWidthAria(resizer, width) {
    resizer.setAttribute('aria-valuenow', width);
    resizer.setAttribute('aria-valuetext', `${width} px`);
  }

  function measuredNameWidth() {
    const def = columnByKey('name');
    return clampWidth(def, cells.get('name').cell.getBoundingClientRect().width);
  }

  function updateFlexibleNameAria() {
    if (cells.has('name') && columnWidth(getColumns(), 'name') === null) {
      setWidthAria(cells.get('name').resizer, measuredNameWidth());
    }
  }

  const nameObserver = win.ResizeObserver ? new win.ResizeObserver(updateFlexibleNameAria) : null;

  function render() {
    const origin = control(doc.activeElement);
    const previousOrder = [...cells.keys()];
    cancel();
    nameObserver?.disconnect();
    cells.clear();
    const state = getColumns();
    for (const def of visibleColumns(state)) {
      const { key, label, minWidth, maxWidth, num } = def;
      const cell = element('div', num ? 'th r' : 'th');
      cell.setAttribute('role', 'columnheader');
      cell.dataset.key = key;
      const sort = element('button', 'th-sort');
      sort.type = 'button';
      const chev = element('span', 'chev');
      const text = doc.createElement('span');
      text.textContent = label;
      sort.append(...(num ? [chev, text] : [text, chev]));

      const resizer = element('span', 'col-resizer');
      resizer.tabIndex = 0;
      resizer.setAttribute('role', 'separator');
      resizer.setAttribute('aria-orientation', 'vertical');
      resizer.setAttribute('aria-label', `Resize ${label} column`);
      resizer.setAttribute('aria-valuemin', minWidth);
      resizer.setAttribute('aria-valuemax', maxWidth);
      setWidthAria(resizer, columnWidth(state, key) ?? minWidth);
      cell.append(sort, resizer);
      cells.set(key, { cell, sort, chev, resizer });
    }
    thead.replaceChildren(...Array.from(cells.values(), ({ cell }) => cell));
    if (columnWidth(state, 'name') === null) {
      updateFlexibleNameAria();
      nameObserver?.observe(cells.get('name').cell);
    }
    markSort();
    if (origin) restoreFocus(origin, previousOrder);
  }

  function markSort() {
    const { key, dir } = getSort();
    for (const [column, { cell, chev }] of cells) {
      if (column === key) {
        cell.setAttribute('aria-sort', sortDirection(dir));
        chev.innerHTML = icon(dir > 0 ? 'chevron-up' : 'chevron-down', 'sm');
      } else {
        cell.removeAttribute('aria-sort');
      }
    }
  }

  function applyWidth(key, width, initialWidth, nameWidth) {
    if (width === initialWidth) return;
    let state = getColumns();
    if (key !== 'name' && columnWidth(state, 'name') === null) state = resizeColumn(state, 'name', nameWidth);
    setColumns(resizeColumn(state, key, width));
  }

  function resetWidth(key) {
    const state = getColumns();
    if (Object.hasOwn(state.widths, key)) setColumns(resetColumnWidth(state, key));
  }

  function showMenu(origin, x, y) {
    cancel();
    const state = getColumns();
    const { key } = origin;
    const order = [...cells.keys()];
    const restore = () => restoreFocus(origin, order);
    const action = (run) => () => { run(); restore(); };
    const sort = getSort();
    const columns = state.order.map((key) => columnByKey(key));
    restore();
    openMenu([
      { label: 'Columns', on: true, sub: columns.map(({ key, label, pinned }) => ({
        label, on: !pinned, check: isVisible(state, key),
        run: pinned ? undefined : action(() => setColumns(toggleColumn(getColumns(), key))),
      })) },
      { label: 'Sort by', on: true, sub: columns.map(({ key, label }) => ({
        label: key === sort.key ? `${label} (${sortDirection(sort.dir)})` : label,
        on: true, check: key === sort.key, run: action(() => onSort(key)),
      })) },
      'hr',
      ...[-1, 1].map((delta) => ({
        label: delta < 0 ? 'Move left' : 'Move right', on: canMove(state, key, delta),
        run: action(() => {
          const current = getColumns();
          if (canMove(current, key, delta)) setColumns(moveColumn(current, key, delta));
        }),
      })),
      { label: 'Reset column width', on: Object.hasOwn(state.widths, key), run: action(() => resetWidth(key)) },
      'hr',
      { label: 'Reset columns', on: true, run: action(() => setColumns(defaultColumns())) },
    ], x, y);
  }

  function resizeGesture(key, rect) {
    const state = getColumns();
    const def = columnByKey(key);
    const initialWidth = columnWidth(state, key) ?? clampWidth(def, rect.width);
    const nameWidth = key !== 'name' && columnWidth(state, 'name') === null ? measuredNameWidth() : null;
    const widthAt = (delta) => clampWidth(def, initialWidth + delta);
    return {
      indicatorAt: (delta) => rect.right + widthAt(delta) - initialWidth,
      commit: (delta) => applyWidth(key, widthAt(delta), initialWidth, nameWidth),
    };
  }

  function reorderGesture(key, startX) {
    const columns = Array.from(cells, ([key, { cell }]) => ({ key, rect: cell.getBoundingClientRect() }));
    const index = columns.findIndex((column) => column.key === key);
    const current = columns[index];
    const next = columns[index + 1];
    const candidates = columns.slice(1).filter((column) => column !== current);
    const before = (delta) => candidates.find(({ rect }) => startX + delta < rect.left + rect.width / 2);
    return {
      indicatorAt(delta) {
        const target = before(delta);
        if (target === next) return current.rect.left;
        return target?.rect.left ?? columns.at(-1).rect.right;
      },
      commit(delta) {
        const target = before(delta);
        if (target !== next) setColumns(moveColumnBefore(getColumns(), key, target?.key ?? null));
      },
    };
  }

  function pointerDown(e) {
    if (e.button !== 0 || gesture || phoneWatch.phone) return;
    suppressPointerSort = false;
    const origin = control(e.target);
    if (!origin) return;
    const { key, part } = origin;
    const { cell, [part]: owner } = cells.get(key);
    const resizing = part === 'resizer';
    if (!resizing && columnByKey(key).pinned) return;
    const viewport = thead.parentElement;
    gesture = {
      owner, id: e.pointerId, active: resizing, viewport,
      startX: e.clientX, startScroll: viewport?.scrollLeft ?? 0,
      headerLeft: thead.getBoundingClientRect().left, delta: 0,
      ...(resizing ? resizeGesture(key, cell.getBoundingClientRect()) : reorderGesture(key, e.clientX)),
    };
    // Capture on the control so an ordinary click still reaches the native sort button.
    owner.setPointerCapture(e.pointerId);
    if (resizing) queueIndicator();
  }

  function updateGesture(e) {
    const dx = e.clientX - gesture.startX;
    if (Math.abs(dx) >= DRAG_THRESHOLD) gesture.active = true;
    gesture.delta = dx + (gesture.viewport?.scrollLeft ?? 0) - gesture.startScroll;
  }

  function queueIndicator() {
    if (frame !== null) return;
    frame = win.requestAnimationFrame(() => {
      frame = null;
      const x = gesture.indicatorAt(gesture.delta) - gesture.headerLeft;
      indicator.style.transform = `translateX(${x}px)`;
      if (indicator.parentElement !== thead) thead.append(indicator);
    });
  }

  function endGesture(suppress) {
    const ended = gesture;
    gesture = null;
    suppressPointerSort = suppress;
    if (frame !== null) win.cancelAnimationFrame(frame);
    frame = null;
    indicator.remove();
    if (ended.owner.hasPointerCapture(ended.id)) ended.owner.releasePointerCapture(ended.id);
  }

  function cancel() {
    if (gesture) endGesture(true);
  }

  const phoneWatch = watchPhone(win, (phone) => { if (phone) cancel(); });
  const ownsPointer = (e) => gesture !== null && gesture.id === e.pointerId;
  thead.addEventListener('pointerdown', pointerDown);
  thead.addEventListener('pointermove', (e) => {
    if (!ownsPointer(e)) return;
    updateGesture(e);
    if (gesture.active) queueIndicator();
  });
  thead.addEventListener('pointerup', (e) => {
    if (!ownsPointer(e)) return;
    updateGesture(e);
    const { active, commit, delta } = gesture;
    endGesture(active);
    if (active) commit(delta);
  });
  thead.addEventListener('pointercancel', (e) => { if (ownsPointer(e)) cancel(); });
  thead.addEventListener('lostpointercapture', (e) => {
    if (ownsPointer(e) && e.target === gesture.owner) cancel();
  });
  win.addEventListener('blur', cancel);
  win.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape' || !gesture) return;
    e.preventDefault();
    e.stopPropagation();
    cancel();
  }, true);

  thead.addEventListener('click', (e) => {
    const origin = control(e.target);
    if (origin?.part !== 'sort' || !cells.get(origin.key).sort.contains(e.target)) return;
    if (suppressPointerSort && e.detail > 0) {
      e.preventDefault();
      e.stopPropagation();
      return;
    }
    onSort(origin.key);
  });
  thead.addEventListener('dblclick', (e) => {
    const origin = control(e.target);
    if (origin?.part === 'resizer') resetWidth(origin.key);
  });
  thead.addEventListener('contextmenu', (e) => {
    const origin = control(e.target);
    if (!origin) return;
    e.preventDefault();
    e.stopPropagation();
    showMenu(origin, e.clientX, e.clientY);
  });
  thead.addEventListener('keydown', (e) => {
    // Cmd/Ctrl shortcuts (find, add, open…) stay global; the list handlers ignore #thead themselves.
    if (!e.metaKey && !e.ctrlKey) e.stopPropagation();
    const origin = control(e.target);
    if (!origin) return;
    const { key, part } = origin;
    if (e.key === 'ContextMenu' || (e.shiftKey && e.key === 'F10')) {
      e.preventDefault();
      const { left, bottom } = cells.get(key)[part].getBoundingClientRect();
      showMenu(origin, left, bottom);
    } else if (part === 'resizer' && ['ArrowLeft', 'ArrowRight', 'Home'].includes(e.key)) {
      e.preventDefault();
      cancel();
      if (e.key === 'Home') {
        resetWidth(key);
      } else {
        const { commit } = resizeGesture(key, cells.get(key).cell.getBoundingClientRect());
        const step = e.shiftKey ? 1 : 8;
        commit(e.key === 'ArrowLeft' ? -step : step);
      }
    }
  });

  return { render, markSort, cancel, isDragging: () => !!gesture?.active };
}
