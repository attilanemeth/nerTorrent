// Browser and desktop list preferences. Storage may be unavailable even in a browser.
import { normalizeColumns, normalizeSort, serializeColumns, serializeSort } from './torrent-columns.js';

export const COLUMNS_STORAGE_KEY = 'nertorrent.torrentList.columns.v1';
export const SORT_STORAGE_KEY = 'nertorrent.torrentList.sort.v1';

function getStorage(storage) {
  return storage === undefined ? globalThis.localStorage : storage;
}

function readPreference(key, storage) {
  try {
    return JSON.parse(getStorage(storage).getItem(key));
  } catch { return null; }
}

function writePreference(key, value, serialize, storage) {
  try {
    getStorage(storage).setItem(key, JSON.stringify(serialize(value)));
    return true;
  } catch { return false; }
}

export function loadColumns(storage) {
  return normalizeColumns(readPreference(COLUMNS_STORAGE_KEY, storage));
}

export function saveColumns(state, storage) {
  return writePreference(COLUMNS_STORAGE_KEY, state, serializeColumns, storage);
}

export function clearColumns(storage) {
  try {
    getStorage(storage).removeItem(COLUMNS_STORAGE_KEY);
    return true;
  } catch { return false; }
}

export function loadSort(storage) {
  const saved = readPreference(SORT_STORAGE_KEY, storage);
  return normalizeSort(saved?.version === 1 ? saved : null);
}

export function saveSort(sort, storage) {
  return writePreference(SORT_STORAGE_KEY, sort, serializeSort, storage);
}
