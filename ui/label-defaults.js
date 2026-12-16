// Label default folders: pure state for the Settings -> Labels list and the add sheets (no DOM).
//
// A label definition is `{name, download_dir}` with `download_dir` null for a label without a
// folder. The host resolves the real destination when a torrent is added; the add sheets only
// mirror that choice so the user sees the folder, and they omit the save path in automatic mode.

import { addLabels } from './filter.js';

const fold = (s) => s.toLowerCase();
const MAX_NAME_BYTES = 128;
const MAX_DEFINITIONS = 128;

/** The definitions of a settings object as plain `{name, download_dir}` copies. */
export function definitionsOf(settings) {
  const list = Array.isArray(settings?.label_definitions) ? settings.label_definitions : [];
  return list.filter((d) => d && typeof d.name === 'string').map((d) => ({
    name: d.name,
    download_dir: typeof d.download_dir === 'string' && d.download_dir ? d.download_dir : null,
  }));
}

/** Desktop settings carry no flag (always editable); the web UI sets it from the host's reply. */
export const definitionsEditable = (settings) => settings?.label_definitions_editable !== false;

/** The folder the first label with a folder maps to (label order, case-insensitive), or null. */
export function folderForLabels(labels, definitions) {
  for (const label of labels) {
    const key = fold(label);
    const def = definitions.find((d) => fold(d.name) === key && d.download_dir);
    if (def) return def.download_dir;
  }
  return null;
}

/** Suggestions for a label field: defined labels first, then used ones, without duplicates. */
export function labelSuggestions(definitions, used = []) {
  return addLabels([], [...definitions.map((d) => d.name), ...used].join(','));
}

/** An error message for a new definition name, or '' when it can be added. */
export function validateName(definitions, text) {
  const name = text.trim();
  if (!name) return 'Enter a label name.';
  if (/[,\u0000-\u001f\u007f]/.test(name)) return 'A label cannot contain commas or control characters.';
  if (new TextEncoder().encode(name).length > MAX_NAME_BYTES) return `A label is at most ${MAX_NAME_BYTES} bytes.`;
  if (definitions.some((d) => fold(d.name) === fold(name))) return `"${name}" already exists.`;
  if (definitions.length >= MAX_DEFINITIONS) return `At most ${MAX_DEFINITIONS} labels can have settings.`;
  return '';
}

/** A new list with the definition added (without a folder, or with `folder`). */
export function withDefinition(definitions, text, folder = null) {
  return [...definitions, { name: text.trim(), download_dir: (typeof folder === 'string' && folder.trim()) || null }];
}

/** A new list without the definition at `index`. */
export function withoutDefinition(definitions, index) {
  return definitions.filter((_, i) => i !== index);
}

/** A new list where the definition at `index` has `folder` (blank clears it). */
export function withFolder(definitions, index, folder) {
  const value = typeof folder === 'string' ? folder.trim() : '';
  return definitions.map((d, i) => (i === index ? { ...d, download_dir: value || null } : d));
}

/** The `label_definitions` value for a settings update, or undefined when nothing changed. */
export function definitionsUpdate(opened, draft) {
  return JSON.stringify(opened) === JSON.stringify(draft) ? undefined : draft;
}

/**
 * Destination state of one add sheet. In automatic mode the folder follows the labels; after a
 * manual choice it stays until `useDefault()`. `fallback` is the general download folder.
 */
export function createDestination({ definitions = [], fallback = '', labels = [], savePath } = {}) {
  let current = addLabels([], labels.join(','));
  let manual = typeof savePath === 'string' && savePath ? savePath : null;
  const auto = () => folderForLabels(current, definitions) ?? fallback;
  return {
    get labels() { return [...current]; },
    get manual() { return manual !== null; },
    /** The folder to show: the chosen one, or what the labels (else the default folder) give. */
    get folder() { return manual ?? auto(); },
    /** Whether the labels (not a manual choice) select a mapped folder. */
    get labelFolder() { return folderForLabels(current, definitions); },
    setLabels(list) { current = addLabels([], list.join(',')); },
    addLabels(text) { current = addLabels(current, text); },
    removeLabel(label) { current = current.filter((l) => fold(l) !== fold(label)); },
    chooseFolder(path) {
      manual = typeof path === 'string' && path.trim() ? path : null; // an emptied folder field means automatic again
    },
    useDefault() { manual = null; },
    /** Add options: labels when there are any, and `savePath` only for a manual folder. */
    submission() {
      const out = {};
      if (current.length) out.labels = [...current];
      if (manual !== null) out.savePath = manual;
      return out;
    },
  };
}
