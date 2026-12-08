const CHANGED = 'The torrent metadata changed. Reopen it to review the file list.';
export const previewChanged = (error) => (error?.message ?? String(error)) === CHANGED;

// Keep one summary request in flight and evaluate only the latest queued selection.
export function previewSelectionSummary(model, fetchSummary, onChange, onInvalid) {
  let requested;
  let running;
  let error;
  let stopped = false;

  function run() {
    if (running || !requested || stopped) return;
    const current = requested;
    const controller = new AbortController();
    running = controller;
    void (async () => {
      try {
        const summary = await fetchSummary(current.request, controller.signal);
        if (requested !== current) return;
        model.applySummary(summary, current.folder);
        requested = undefined;
      } catch (reason) {
        if (requested !== current) return;
        const message = reason?.message ?? String(reason);
        if (previewChanged(reason)) {
          onInvalid(message);
          return;
        }
        error = message;
      } finally {
        running = undefined;
        if (requested && requested !== current) run();
        else if (!stopped) onChange();
      }
    })();
  }

  return {
    get state() { return { error, loading: !!requested && error == null }; },
    refresh(folder) {
      const request = model.summaryRequest(folder);
      requested = request ? { request, folder: request.folder ? folder : undefined } : undefined;
      error = undefined;
      run();
    },
    retry() {
      if (error == null) return;
      error = undefined;
      run();
    },
    stop() {
      stopped = true;
      requested = undefined;
      running?.abort();
    },
  };
}

// Keeps one request in flight, with at most the latest filter change waiting behind it.
export function previewPagination(first, fetchPage, onChange, onInvalid) {
  const hash = first.info_hash;
  let page = first;
  let pageNumber = 0;
  let cursors = [null];
  let filter = '';
  let pageFilter = '';
  let running;
  let pending;
  let failed;
  let generation = 0;
  let error;
  let stopped = false;

  function run() {
    if (running || !pending) return;
    const target = pending;
    const version = generation;
    const controller = new AbortController();
    running = controller;
    pending = undefined;
    void (async () => {
      try {
        const result = await fetchPage({
          cursor: target.cursor, infoHash: hash, filter: target.filter,
        }, controller.signal);
        if (version !== generation) return;
        if (result.info_hash !== hash) {
          stop();
          onInvalid(CHANGED);
          return;
        }
        page = result;
        pageFilter = target.filter;
        pageNumber = target.number;
        cursors[pageNumber] = target.cursor;
        cursors.length = pageNumber + 1;
      } catch (reason) {
        if (version !== generation) return;
        const message = reason?.message ?? String(reason);
        if (previewChanged(reason)) {
          stop();
          onInvalid(message);
          return;
        }
        error = message;
        failed = target;
      } finally {
        running = undefined;
        if (pending) run();
        else if (!stopped) onChange();
      }
    })();
  }

  function invalidate() {
    generation += 1;
    pending = failed = error = undefined;
    running?.abort();
  }

  function stop() {
    stopped = true;
    invalidate();
  }

  function go(target) {
    if (stopped) return;
    invalidate();
    pending = target;
    run();
    onChange();
  }

  return {
    get state() {
      return {
        page, pageNumber, filter, error, loading: !!(running || pending),
        previous: pageNumber > 0, next: page.next_cursor != null,
      };
    },
    previous() {
      if (pageNumber > 0 && !running && !failed) {
        go({ cursor: cursors[pageNumber - 1], number: pageNumber - 1, filter });
      }
    },
    next() {
      if (page.next_cursor != null && !running && !failed) {
        go({ cursor: page.next_cursor, number: pageNumber + 1, filter });
      }
    },
    filter(value) {
      filter = value;
      go({ cursor: null, number: 0, filter });
    },
    retry() { if (failed) go(failed); },
    interrupt() { invalidate(); filter = pageFilter; },
    stop,
  };
}
