// Paged folder browser for the Files tab. No DOM here: it owns navigation, paging and the
// requests behind them, so the view stays small and the rules can be tested with a mock transport.
//
// Wire contract (docs/WEBUI.md): get_file_children pages a folder's direct children (100 per page),
// get_file_status samples progress and priority of the visible files only, and
// set_folder_priority applies one priority to every descendant of a folder. Each kind has at most
// one request in flight; replies that belong to an older view (navigation, torrent switch,
// changed info-hash) are dropped.

const STALE = /stale/i;

/** The server answers a request made for another version of the torrent with a "stale" error. */
export const isStale = (error) => STALE.test(error?.message ?? String(error));

export const fileKey = (entry) => `f:${entry.index}`;
export const folderKey = (entry) => `d:${entry.index}:${entry.folderDepth}`;
export const folderRef = (entry) => ({ index: entry.index, folderDepth: entry.folderDepth });

const rootLevel = () => ({ folder: undefined, name: null, cursors: [null], pageNumber: 0 });

/**
 * `invoke(cmd, args, signal)` is the command layer. `onChange()` runs after every state change.
 * The returned object is the controller; read `state` for what to draw.
 */
export function createFileBrowser({ invoke, id, onChange }) {
  let infoHash;
  let levels = [rootLevel()];
  let page = null;
  let statuses = new Map(); // file index (string) -> { progress, priority, downloaded }
  let generation = 0;
  let loading; // AbortController of the children request in flight
  let wanted = false; // a children load is waiting for the one in flight to finish
  let statusRunning = false;
  let error;
  let focusKey;
  let started = false;
  let stopped = false;

  function load() {
    if (stopped) return;
    generation += 1;
    page = null;
    statuses = new Map();
    error = undefined;
    wanted = true;
    loading?.abort();
    run();
    onChange();
  }

  function reset() {
    infoHash = undefined;
    levels = [rootLevel()];
    focusKey = undefined;
    load();
  }

  async function run() {
    if (loading || !wanted || stopped) return;
    wanted = false;
    const version = generation;
    const level = levels.at(-1);
    const controller = new AbortController();
    loading = controller;
    try {
      const args = { id };
      if (infoHash) args.infoHash = infoHash;
      if (level.folder) args.folder = level.folder;
      const cursor = level.cursors[level.pageNumber];
      if (cursor != null) args.cursor = cursor;
      const reply = await invoke('get_file_children', args, controller.signal);
      if (version !== generation) return;
      if (infoHash && reply.infoHash !== infoHash) { reset(); return; }
      infoHash = reply.infoHash;
      page = { path: reply.path ?? [], entries: reply.entries ?? [], nextCursor: reply.nextCursor ?? null, totalFiles: reply.totalFiles };
      void pollStatus();
    } catch (reason) {
      if (version !== generation) return;
      if (isStale(reason)) { reset(); return; }
      error = reason?.message ?? String(reason);
    } finally {
      loading = undefined;
      if (wanted) run();
      else if (!stopped) onChange();
    }
  }

  async function pollStatus() {
    if (statusRunning || !page || !infoHash || stopped) return;
    const indices = page.entries.filter((entry) => entry.kind === 'file').map((entry) => entry.index);
    if (indices.length === 0) return;
    const version = generation;
    statusRunning = true;
    try {
      const reply = await invoke('get_file_status', { id, infoHash, indices });
      if (version !== generation) return;
      for (const file of reply?.files ?? []) statuses.set(String(file.index), file);
    } catch (reason) {
      // Keep the last authentic sample on a busy or failed read; the next tick samples again.
      if (version === generation && isStale(reason)) reset();
    } finally {
      statusRunning = false;
      if (version !== generation) void pollStatus();
      else if (!stopped) onChange();
    }
  }

  return {
    get state() {
      const level = levels.at(-1);
      return {
        infoHash, page, statuses, error, focusKey,
        crumbs: levels.map((l) => l.name),
        loading: !page && error == null && started,
        pageNumber: level.pageNumber,
        hasPrevious: level.pageNumber > 0,
        hasNext: page?.nextCursor != null,
      };
    },
    /** Loads the root once; later calls do nothing. */
    start() {
      if (started || stopped) return;
      started = true;
      load();
    },
    /** The 1 s poll: samples the visible files, or retries a failed first load. */
    tick() {
      if (!started || stopped) return;
      if (!page && error != null && levels.length === 1 && !loading) load();
      else void pollStatus();
    },
    refreshStatus() { void pollStatus(); },
    retry() { if (error != null) load(); },
    open(entry) {
      levels.push({ folder: folderRef(entry), name: entry.name, cursors: [null], pageNumber: 0 });
      focusKey = undefined;
      load();
    },
    up() {
      if (levels.length < 2) return;
      focusKey = folderKey(levels.pop().folder);
      load();
    },
    /** Goes to breadcrumb `depth` (0 is the root). */
    goTo(depth) {
      if (depth < 0 || depth >= levels.length - 1) return;
      const left = levels[depth + 1];
      focusKey = folderKey({ ...left.folder });
      levels.length = depth + 1;
      load();
    },
    next() {
      const level = levels.at(-1);
      if (page?.nextCursor == null) return;
      level.cursors[level.pageNumber + 1] = page.nextCursor;
      level.pageNumber += 1;
      focusKey = undefined;
      load();
    },
    previous() {
      const level = levels.at(-1);
      if (level.pageNumber === 0) return;
      level.pageNumber -= 1;
      level.cursors.length = level.pageNumber + 1;
      focusKey = undefined;
      load();
    },
    clearFocus() { focusKey = undefined; },
    /** One command applies the priority to every file under the folder, on any page. */
    async setFolderPriority(entry, priority) {
      if (!infoHash) throw new Error('The file list is not loaded yet.');
      try {
        await invoke('set_folder_priority', { id, infoHash, folder: folderRef(entry), priority });
      } catch (reason) {
        if (isStale(reason)) reset();
        throw reason;
      }
      void pollStatus();
    },
    stop() {
      stopped = true;
      generation += 1;
      wanted = false;
      loading?.abort();
    },
  };
}
