// The add dialog's file tree and selection. Indices always refer to metainfo order.
const PRIORITIES = ['skip', 'low', 'normal', 'high'];
const SKIP = 0;
const NORMAL = 2;

const branch = (name, parent) => ({
  name, parent, depth: parent ? parent.depth + 1 : -1,
  children: [], folders: new Map(), counts: [0, 0, 0, 0], size: 0,
});

export function fileSelection(files) {
  const root = branch('', null);
  const leaves = files.map(({ index, path, size, priority }) => {
    let parent = root;
    for (const name of path.slice(0, -1)) {
      if (!parent.folders.has(name)) {
        const folder = branch(name, parent);
        parent.folders.set(name, folder);
        parent.children.push(folder);
      }
      parent = parent.folders.get(name);
    }
    const initial = Math.max(0, PRIORITIES.indexOf(priority ?? 'normal'));
    const file = {
      name: path.at(-1), parent, depth: parent.depth + 1, index: String(index),
      size, priority: initial, preference: initial || NORMAL,
      searchPath: path.join('/').toLowerCase(),
    };
    parent.children.push(file);
    for (let folder = parent; folder; folder = folder.parent) {
      folder.counts[initial] += 1;
      folder.size += size;
    }
    return file;
  });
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
    setAll: (checked) => change(root, (file) => checked ? file.preference : SKIP),
    setPriority(node, priority) {
      const value = PRIORITIES.indexOf(priority);
      if (value > SKIP) change(node, () => value);
    },
    get summary() {
      return { selected: leaves.length - root.counts[SKIP], count: leaves.length, size: selectedSize, total: root.size };
    },
    get canAdd() { return root.counts[SKIP] < leaves.length; },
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
