import { selectionSubmission } from './file-selection.js';

export function addHeldMagnet(invoke, uri, options, autoConfirm = false) {
  return invoke('add_magnet_for_selection', { uri, ...options, ...(autoConfirm ? { autoConfirm } : {}) });
}

// Coordinates a persisted magnet selection and ignores polls from before a mutation.

export function magnetAdd(invoke, existingId) {
  let id = existingId;
  let phase = id == null ? 'input' : 'fetching';
  let generation = 0;
  let polling;

  async function finish(command, args) {
    const previous = phase;
    const cancelling = command === 'cancel_file_selection';
    phase = cancelling ? 'cancelling' : 'confirming';
    generation += 1;
    polling?.abort();
    try {
      await invoke(command, { id, ...args });
    } catch (error) {
      // A lost response can be reconciled only against the requested end state.
      const current = await invoke('get_detail', { id, general: true, parts: {} }).catch(() => undefined);
      const removed = current?.detail === null;
      const confirmed = current?.detail?.awaiting_file_selection === false;
      if (!(cancelling ? removed : confirmed)) {
        phase = removed || confirmed ? 'resolved' : previous;
        throw error;
      }
    }
    phase = 'closed';
    return true;
  }

  return {
    get phase() { return phase; },
    /** `destination` is `{labels?, savePath?}`: `savePath` is absent when the host should choose it. */
    async start(uri, destination, paused) {
      if (phase !== 'input') return;
      phase = 'adding';
      try {
        ({ id } = await addHeldMagnet(invoke, uri, { ...destination, paused }));
        phase = 'fetching';
      } catch (error) {
        phase = 'input';
        throw error;
      }
    },
    async page(page, signal) {
      return invoke('get_magnet_files', { id, page }, signal);
    },
    async selectionSummary(request, signal) {
      return invoke('magnet_selection_summary', { id, ...request }, signal);
    },
    async poll() {
      if (phase !== 'fetching' || polling) return;
      const request = generation;
      polling = new AbortController();
      const { signal } = polling;
      try {
        const { detail } = await invoke('get_detail', { id, general: true, parts: {} }, signal);
        if (request !== generation) return;
        if (!detail?.awaiting_file_selection) {
          phase = 'closed';
          return;
        }
        if (detail.stats?.error) throw new Error(detail.stats.error);
        const peers = detail.stats?.peers ?? 0;
        if (!detail.has_metadata) return { peers };
        const preview = await invoke('get_magnet_files', { id, page: {} }, signal);
        if (request !== generation) return;
        phase = 'ready';
        return { peers, preview };
      } catch (error) {
        if (request !== generation) return;
        phase = 'retry';
        throw error;
      } finally {
        polling = undefined;
      }
    },
    retry() {
      if (phase === 'retry') phase = 'fetching';
    },
    reload() {
      if (phase === 'ready') phase = 'retry';
    },
    async confirm({ paused, selection }) {
      if (!['fetching', 'ready', 'retry'].includes(phase)) return false;
      if (selection && !selection.canAdd) return false;
      return finish('confirm_file_selection', { ...selectionSubmission(selection), paused });
    },
    async cancel() {
      if (!['fetching', 'ready', 'retry'].includes(phase)) return false;
      return finish('cancel_file_selection');
    },
  };
}
