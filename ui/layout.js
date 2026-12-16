// Phone layout helpers. The CSS breakpoint (style.css, `@media (max-width: 640px)`) and this
// module must agree, so the width lives in one place and the JS asks the browser through the very
// same media query instead of measuring the window itself.

import { COLUMNS } from './torrent-columns.js';

export const PHONE_MAX_WIDTH = 640;
export const PHONE_QUERY = `(max-width: ${PHONE_MAX_WIDTH}px)`;

/** True when a viewport this wide (CSS pixels) gets the phone layout. */
export const isPhoneWidth = (width) => Number(width) <= PHONE_MAX_WIDTH;

/**
 * Tracks the phone layout: `watch.phone` is the current mode and `onChange(phone)` runs when it
 * flips (window resize, rotation). `win` is the global object; without `matchMedia` the layout
 * is the desktop one.
 */
export function watchPhone(win, onChange) {
  const mq = typeof win?.matchMedia === 'function' ? win.matchMedia(PHONE_QUERY) : null;
  const watch = {
    phone: !!mq?.matches,
    dispose() { mq?.removeEventListener?.('change', listener); },
  };
  function listener(e) {
    const phone = !!(e?.matches ?? mq.matches);
    if (phone === watch.phone) return;
    watch.phone = phone;
    onChange?.(phone);
  }
  mq?.addEventListener?.('change', listener);
  return watch;
}

/**
 * Cleans a menu item list: no leading, trailing or doubled separators. Items are the `menu.js`
 * shape ('hr' or objects); the input is not modified.
 */
export function tidyMenu(items) {
  const out = [];
  for (const it of items) {
    if (it === 'hr' && (out.length === 0 || out[out.length - 1] === 'hr')) continue;
    out.push(it);
  }
  while (out[out.length - 1] === 'hr') out.pop();
  return out;
}

/** Dispatches a shortcut only when the toolbar registered an enabled action. */
export function dispatchToolbarShortcut(event, buttons, isMac) {
  if (!(isMac ? event.metaKey : event.ctrlKey)) return false;
  let action;
  switch (event.key.toLowerCase()) {
    case 'n': action = 'create'; break;
    case 'o': action = event.shiftKey ? 'add-magnet' : 'add-file'; break;
    case 'u': action = 'add-magnet'; break;
    case 'i': action = 'detail'; break;
    case ',': action = 'settings'; break;
    default: return false;
  }
  const button = buttons[action];
  if (!button || button.disabled) return false;
  event.preventDefault();
  button.click();
  return true;
}

/** Phone sorting uses the full catalogue, including columns hidden on the desktop. */
export function listViewMenuItems({ columns = COLUMNS, labels, sortKey, sortDir, label, sortBy, setLabelFilter }) {
  const direction = sortDir > 0 ? 'ascending' : 'descending';
  return [
    { label: 'Sort by', on: true, sub: columns.map(({ key, label: name }) => ({
      label: key === sortKey ? `${name} (${direction})` : name,
      on: true, check: key === sortKey, run: () => sortBy(key),
    })) },
    { label: 'Filter by label', on: true, sub: ['', ...labels].map((value) => ({
      label: value || 'All labels',
      on: true, check: value === label, run: () => setLabelFilter(value),
    })) },
  ];
}

/** The text shown in the list's empty state; phones cannot drop files. */
export function emptyText(phone, hasRows) {
  if (hasRows) return 'No matching torrents';
  return phone ? 'Add a .torrent file or link' : 'Drop .torrent files or links to add';
}
