// Context menus with a check column, separators and one level of submenu.
// Items: 'hr' | { label, on, run, danger, check (true | false | 'mixed'), sub: [items] }.

import { icon } from './icons.js';
import { h } from './util.js';

const root = document.getElementById('menu-root');
let levels = []; // open menus, outermost first; the last one has the keyboard
let invoker = null;

export const menuOpen = () => levels.length > 0;

export function closeMenu(restore = true) {
  if (!levels.length) return;
  for (const l of levels) l.el.remove();
  levels = [];
  if (restore && invoker && document.contains(invoker)) invoker.focus();
}

function closeFrom(depth) {
  while (levels.length > depth) levels.pop().el.remove();
}

function place(el, x, y, leftOf = null) {
  const w = el.offsetWidth, hgt = el.offsetHeight;
  let left = x;
  if (left + w > window.innerWidth - 4) left = leftOf != null ? leftOf - w : window.innerWidth - w - 4;
  el.style.left = `${Math.max(4, left)}px`;
  el.style.top = `${Math.max(4, Math.min(y, window.innerHeight - hgt - 4))}px`;
}

function build(items, depth) {
  const el = h('div', { class: 'menu', role: 'menu' });
  const level = { el, depth, buttons: [], idx: -1, items: new Map() };
  for (const it of items) {
    if (it === 'hr') { el.append(h('hr', { role: 'separator' })); continue; }
    const role = it.check === undefined ? 'menuitem' : 'menuitemcheckbox';
    const b = h('button', {
      type: 'button', role, class: it.danger ? 'danger' : '', tabindex: -1,
      'aria-haspopup': it.sub ? 'menu' : null,
      'aria-checked': it.check === undefined ? null : it.check === 'mixed' ? 'mixed' : String(!!it.check),
    },
    h('span', { class: 'ck', html: it.check === true ? icon('check') : it.check === 'mixed' ? icon('minus') : '' }),
    h('span', { class: 'lbl' }, it.label),
    it.sub ? h('span', { class: 'arrow', html: icon('chevron-right') }) : null);
    b.disabled = !it.on;
    b.addEventListener('click', () => {
      if (it.sub) { openSub(level, b, it, false); return; }
      closeMenu(false);
      it.run?.();
    });
    level.buttons.push(b);
    level.items.set(b, it);
    el.append(b);
  }
  el.addEventListener('mousemove', (e) => {
    const b = e.target.closest('button');
    if (!b || b.disabled) return;
    mark(level, enabled(level).indexOf(b));
    const it = level.items.get(b);
    if (it.sub) { if (levels[depth + 1]?.owner !== b) openSub(level, b, it, false); }
    else closeFrom(depth + 1);
  });
  return level;
}

const enabled = (level) => level.buttons.filter((b) => !b.disabled);

function mark(level, i, reveal = false) {
  const buttons = enabled(level);
  buttons.forEach((b, j) => b.classList.toggle('active', j === i));
  level.idx = i;
  if (reveal) buttons[i]?.scrollIntoView?.({ block: 'nearest' });
}

function openSub(parent, btn, it, focusFirst) {
  closeFrom(parent.depth + 1);
  const level = build(it.sub, parent.depth + 1);
  level.owner = btn;
  levels.push(level);
  root.append(level.el);
  const r = btn.getBoundingClientRect();
  place(level.el, r.right - 2, r.top - 5, r.left + 2);
  mark(parent, enabled(parent).indexOf(btn));
  if (focusFirst) mark(level, 0, true);
}

export function openMenu(items, x, y) {
  closeMenu(false);
  invoker = document.activeElement;
  const level = build(items, 0);
  levels.push(level);
  root.append(level.el);
  place(level.el, x, y);
  mark(level, 0, true);
}

/** Handles a key while a menu is open; returns true when it was consumed. */
export function menuKey(e) {
  const level = levels[levels.length - 1];
  if (!level) return false;
  const list = enabled(level);
  const move = (d) => mark(level, list.length ? (level.idx + d + list.length) % list.length : -1, true);
  switch (e.key) {
    case 'Escape': if (levels.length > 1) closeFrom(levels.length - 1); else closeMenu(); break;
    case 'ArrowDown': move(1); break;
    case 'ArrowUp': move(-1); break;
    case 'Home': mark(level, 0, true); break;
    case 'End': mark(level, list.length - 1, true); break;
    case 'ArrowRight': {
      const b = list[level.idx];
      if (b && level.items.get(b).sub) openSub(level, b, level.items.get(b), true);
      break;
    }
    case 'ArrowLeft': if (levels.length > 1) closeFrom(levels.length - 1); break;
    case 'Enter': case ' ': {
      const b = list[level.idx];
      if (b) { const it = level.items.get(b); if (it.sub) openSub(level, b, it, true); else b.click(); }
      break;
    }
    case 'Tab': closeMenu(); break;
    default: return false;
  }
  return true;
}

document.addEventListener('keydown', (e) => {
  if (levels.length && menuKey(e)) { e.preventDefault(); e.stopPropagation(); }
}, true);
document.addEventListener('mousedown', (e) => {
  if (levels.length && !levels.some((l) => l.el.contains(e.target))) closeMenu(false);
}, true);
window.addEventListener('blur', () => closeMenu(false));
