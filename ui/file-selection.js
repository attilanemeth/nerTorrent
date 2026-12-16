import { visibleFilePath } from './util.js';

/** Compact whole-torrent selection for sheets that only show an aggregate warning. */
export function batchFileSelection(infoHash, contentWarning, settings) {
  const skipDanger = settings.skip_suspicious_files !== false && contentWarning?.risk === 'danger';
  let warning;
  if (contentWarning && settings.warn_suspicious_files !== false) {
    const { flagged_indices, ...aggregate } = contentWarning;
    warning = { ...aggregate, index_count: flagged_indices.length };
  }
  return { infoHash, warning, skipDanger };
}

export function batchFileSelectionSubmission({ infoHash, skipDanger }) {
  if (!skipDanger) return undefined;
  return { submission: () => ({ files: [], selectionRules: {
    infoHash, defaultWanted: true, edits: [], dangerSelection: { afterEdits: 0, wanted: false },
  } }) };
}

// The add dialog's file tree and selection. Indices always refer to metainfo order.
const PRIORITIES = ['skip', 'low', 'normal', 'high'];
const SKIP = 0;
const NORMAL = 2;

const branch = (name, parent) => ({
  name, parent, depth: parent ? parent.depth + 1 : -1,
  children: [], folders: new Map(), counts: [0, 0, 0, 0], size: 0,
});

export function fileSelection(files, skipDanger = false) {
  const root = branch('', null);
  const leaves = files.map(({ index, path, display_path, size, priority, flag, risk }) => {
    let parent = root;
    for (let depth = 0; depth < path.length - 1; depth += 1) {
      const name = path[depth];
      if (!parent.folders.has(name)) {
        const folder = branch(name, parent);
        parent.folders.set(name, folder);
        parent.children.push(folder);
      }
      parent = parent.folders.get(name);
      if (display_path) parent.name = display_path[depth];
    }
    const initial = skipDanger && risk === 'danger' ? SKIP : Math.max(0, PRIORITIES.indexOf(priority ?? 'normal'));
    const file = {
      name: display_path?.at(-1) ?? path.at(-1), parent, depth: parent.depth + 1, index: String(index),
      size, priority: initial, preference: initial || NORMAL, flag, risk,
      searchPath: (display_path ?? path).join('/').toLowerCase(),
    };
    parent.children.push(file);
    for (let folder = parent; folder; folder = folder.parent) {
      folder.counts[initial] += 1;
      folder.size += size;
    }
    return file;
  });
  const flagged = leaves.filter((file) => file.flag);
  const allDanger = skipDanger && leaves.length > 0 && leaves.every((file) => file.risk === 'danger');
  let explicitlyCleared = false;
  let selectedSize = leaves.reduce((sum, file) => sum + (file.priority === SKIP ? 0 : file.size), 0);

  function changeFile(file, priority) {
    if (file.priority === priority) return;
    if (file.priority === SKIP) selectedSize += file.size;
    if (priority === SKIP) selectedSize -= file.size;
    for (let folder = file.parent; folder; folder = folder.parent) {
      folder.counts[file.priority] -= 1;
      folder.counts[priority] += 1;
    }
    file.priority = priority;
    if (priority !== SKIP) file.preference = priority;
  }

  function change(node, choose) {
    if (!node.children) {
      changeFile(node, choose(node));
      return;
    }
    for (const child of node.children) change(child, choose);
  }

  function state(node) {
    if (!node.children) return { checked: node.priority !== SKIP, priority: PRIORITIES[node.priority], count: 1 };
    const count = node.counts.reduce((sum, n) => sum + n, 0);
    const skipped = node.counts[SKIP];
    const uniform = node.counts.indexOf(count);
    return {
      count,
      checked: skipped === 0 && count > 0 ? true : skipped === count ? false : 'mixed',
      priority: uniform < 0 ? 'mixed' : PRIORITIES[uniform],
    };
  }

  function visible(expanded, filter = '', filterCollapsed = new Set()) {
    const query = filter.trim().toLowerCase();
    const rows = [];
    function visit(node, shown) {
      if (!node.children) {
        const matches = !query || node.searchPath.includes(query);
        if (shown && matches) rows.push(node);
        return matches;
      }
      if (shown) rows.push(node);
      if (!query && !expanded.has(node)) return true;
      const showChildren = shown && (!query || !filterCollapsed.has(node));
      let matches = !query;
      for (const child of node.children) if (visit(child, showChildren)) matches = true;
      if (shown && !matches) rows.pop();
      return matches;
    }
    for (const child of root.children) visit(child, true);
    return rows;
  }

  return {
    roots: root.children,
    state, visible,
    setChecked: (node, checked) => change(node, (file) => checked ? file.preference : SKIP),
    setAll(checked) {
      explicitlyCleared = !checked;
      change(root, (file) => checked ? file.preference : SKIP);
    },
    selectDanger() {
      for (const file of flagged) if (file.risk === 'danger') changeFile(file, file.preference);
    },
    get flaggedSelected() { return flagged.filter((file) => file.priority !== SKIP).length; },
    setPriority(node, priority) {
      const value = PRIORITIES.indexOf(priority);
      if (value > SKIP) change(node, () => value);
    },
    get summary() {
      return { selected: leaves.length - root.counts[SKIP], count: leaves.length, size: selectedSize, total: root.size };
    },
    get canAdd() { return root.counts[SKIP] < leaves.length || (allDanger && !explicitlyCleared); },
    payload() {
      const pairs = [];
      for (const file of leaves) {
        if (file.priority !== NORMAL) {
          pairs.push([file.index, PRIORITIES[file.priority]]);
        }
      }
      return pairs;
    },
  };
}

/** Turns a complete preview into the storage-relative paths expected by the tree. */
export function previewTreeSelection(preview, skipDanger) {
  return fileSelection(preview.files.map((file) => ({
    ...file, path: [preview.name, ...file.path],
    display_path: file.display_path && (preview.single_file ? file.display_path : [visibleFilePath(preview.name), ...file.display_path]),
  })), skipDanger);
}

/** Tracks whole-torrent choices without retaining the rows from visited pages. */
export function pagedFileSelection({ files_total: count, total_size: total, info_hash: infoHash, content_warning: warning }, skipDanger, showWarning) {
  const flagged = new Map((warning?.flagged_indices ?? []).map(([index, risk]) => [String(index), risk]));
  const flaggedCount = warning?.flagged_files ?? 0;
  const dangerCount = warning?.danger_files ?? 0;
  const dangerSize = warning?.danger_size ?? 0;
  let dangerEdit = skipDanger ? { order: 0, value: false } : undefined;
  let flaggedSelected = flaggedCount - (skipDanger ? dangerCount : 0);
  const wantedEdits = new Map();
  const preferences = new Map();
  let defaultWanted = true;
  let hasFolderWantedEdits = false;
  let selected = count - (skipDanger ? dangerCount : 0);
  let size = total - (skipDanger ? dangerSize : 0);
  let folderSummary;
  let order = 0;

  const keyOf = ({ index, path, folderDepth }) => folderDepth != null
    ? `${path.slice(0, folderDepth).join('/')}/` : index;

  function latest(edits, target) {
    let rule = target.folderDepth == null ? edits.get(target.index) : undefined;
    const root = edits.get('/');
    if (root && (!rule || root.order > rule.order)) rule = root;
    const depth = target.folderDepth ?? (target.path?.length ?? 0) - 1;
    let prefix = '';
    for (let i = 0; i < depth; i += 1) {
      prefix += `${target.path[i]}/`;
      const parent = edits.get(prefix);
      if (parent && (!rule || parent.order > rule.order)) rule = parent;
    }
    return rule;
  }

  const riskOf = (file) => file.risk ?? flagged.get(file.index);
  function wantedOf(file) {
    const rule = latest(wantedEdits, file);
    if (dangerEdit && riskOf(file) === 'danger' && dangerEdit.order > (rule?.order ?? -1)) return dangerEdit.value;
    return rule?.value ?? defaultWanted;
  }
  const priorityOf = (file) => wantedOf(file) ? latest(preferences, file)?.value ?? 'normal' : 'skip';

  function folderValue(edits, folder, fallback) {
    const rule = latest(edits, folder);
    const value = rule?.value ?? fallback;
    const prefix = keyOf(folder);
    for (const edit of edits.values()) {
      const target = edit.target;
      if (edit.value !== value && edit.order > (rule?.order ?? -1)
        && (target.folderDepth ?? target.path?.length) > folder.folderDepth
        && `${target.path.slice(0, folder.folderDepth).join('/')}/` === prefix
        && latest(edits, target) === edit) return 'mixed';
    }
    return value;
  }

  function folderChecked(folder) {
    if (selected === 0) return false;
    if (selected === count) return true;
    if (folder.folderDepth === 0 && selected !== null) return 'mixed';
    if (folderSummary?.key === keyOf(folder)) {
      const { selected, count } = folderSummary;
      return selected === 0 ? false : selected === count ? true : 'mixed';
    }
    if (dangerEdit) return null;
    const wanted = folderValue(wantedEdits, folder, defaultWanted);
    // A descendant override only proves a difference from the default, not partial coverage.
    return wanted === 'mixed' ? null : wanted;
  }

  function folderState(folder) {
    const checked = folderChecked(folder);
    const priority = checked === true ? folderValue(preferences, folder, 'normal')
      : checked === false ? 'skip' : 'mixed';
    return { checked, priority };
  }

  function setWanted(target, wanted) {
    if (target.folderDepth === 0) {
      setAll(wanted);
      return;
    }
    folderSummary = undefined;
    if (target.folderDepth != null) hasFolderWantedEdits = true;
    if (hasFolderWantedEdits) {
      selected = size = flaggedSelected = null;
    } else {
      const delta = Number(wanted) - Number(wantedOf(target));
      selected += delta;
      size += delta * target.size;
      if (riskOf(target)) flaggedSelected += delta;
    }
    wantedEdits.set(keyOf(target), { target, value: wanted, order });
  }

  function setAll(wanted) {
    defaultWanted = wanted;
    dangerEdit = undefined;
    flaggedSelected = wanted ? flaggedCount : 0;
    wantedEdits.clear();
    folderSummary = undefined;
    hasFolderWantedEdits = false;
    selected = wanted ? count : 0;
    size = wanted ? total : 0;
  }

  function selectionRules(includeFlagged = false) {
    const edits = new Map();
    const add = (rules, field) => {
      for (const { target, value, order } of rules.values()) {
        const { index, folderDepth } = target;
        const edit = edits.get(order) ?? { index };
        if (folderDepth != null) edit.folderDepth = folderDepth;
        edit[field] = value;
        edits.set(order, edit);
      }
    };
    add(wantedEdits, 'wanted');
    add(preferences, 'priority');
    const ordered = [...edits].sort(([a], [b]) => a - b);
    const rules = { infoHash, defaultWanted, edits: ordered.map(([, edit]) => edit) };
    if (dangerEdit) rules.dangerSelection = {
      afterEdits: ordered.filter(([order]) => order < dangerEdit.order).length,
      wanted: dangerEdit.value,
    };
    if (includeFlagged) rules.includeFlagged = true;
    return rules;
  }

  function submission() {
    const allEdits = [...wantedEdits.values(), ...preferences.values()];
    if (dangerEdit || allEdits.some(({ target }) => target.folderDepth != null)) {
      return { files: [], selectionRules: selectionRules() };
    }
    const pairs = [];
    for (const index of new Set([...wantedEdits.keys(), ...preferences.keys()])) {
      const priority = priorityOf({ index });
      if (priority !== (defaultWanted ? 'normal' : 'skip')) pairs.push([index, priority]);
    }
    return defaultWanted ? { files: pairs } : { files: [], skipDefault: { infoHash, exceptions: pairs } };
  }

  return {
    priorityOf, folderState, submission, setAll,
    selectDanger() {
      order += 1;
      dangerEdit = { order, value: true };
      folderSummary = undefined;
      if (hasFolderWantedEdits) {
        selected = size = flaggedSelected = null;
        return;
      }
      selected = defaultWanted ? count : dangerCount;
      size = defaultWanted ? total : dangerSize;
      flaggedSelected = defaultWanted ? flaggedCount : dangerCount;
      for (const { target, value } of wantedEdits.values()) {
        const risk = riskOf(target);
        if (risk === 'danger') continue;
        const delta = Number(value) - Number(defaultWanted);
        selected += delta;
        size += delta * target.size;
        if (risk) flaggedSelected += delta;
      }
    },
    get flaggedSelected() { return flaggedSelected; },
    setPriority(target, priority) {
      order += 1;
      setWanted(target, true);
      preferences.set(keyOf(target), { target, value: priority, order });
    },
    setChecked(target, checked) {
      order += 1;
      setWanted(target, checked);
    },
    summaryRequest(folder) {
      if (folder?.folderDepth > 0 && folderChecked(folder) === null) {
        const { index, folderDepth } = folder;
        return { rules: selectionRules(showWarning), folder: { index, folderDepth } };
      }
      if (selected === null) return { rules: selectionRules(showWarning) };
    },
    applySummary(summary, folder) {
      selected = summary.selected;
      size = summary.size;
      if (showWarning) flaggedSelected = summary.flagged_selected;
      if (folder) folderSummary = { key: keyOf(folder), ...summary.folder };
    },
    get summary() { return { selected, count, size, total }; },
    get canAdd() {
      if (selected === null) return dangerEdit?.value === true && dangerEdit.order === order;
      return selected > 0 || (defaultWanted && dangerEdit?.value === false && dangerCount === count);
    },
  };
}

export function previewSelection(preview, { warn_suspicious_files = true, skip_suspicious_files = true } = {}) {
  const danger = skip_suspicious_files && preview.content_warning?.risk === 'danger';
  const showWarning = warn_suspicious_files && !!preview.content_warning;
  return preview.next_cursor == null ? previewTreeSelection(preview, danger)
    : pagedFileSelection(preview, danger, showWarning);
}

export function selectionSubmission(selection) {
  return selection?.submission?.() ?? { files: selection?.payload() ?? [] };
}
