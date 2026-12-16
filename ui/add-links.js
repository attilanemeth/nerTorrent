import { batchFileSelection, batchFileSelectionSubmission } from './file-selection.js';
import { previewChanged } from './preview-pagination.js';
import { MAX_TORRENT_BYTES, parseLinkBatch } from './util.js';

const BUDGET = 2 * MAX_TORRENT_BYTES;
const terminal = (row) => row.stage === 'added' || row.stage === 'library' || row.stage === 'batch-duplicate';
// Native fetch and preview still return the host's plain-text validation replies.
const invalidFetch = new Set([
  'response contains invalid torrent metainfo',
  'metainfo response exceeds 32 MiB',
  'invalid HTTP(S) metainfo URL',
  'Torrent body exceeds 32 MiB.',
]);

const BASE32 = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567';

/** The v1 info-hash of a magnet as lowercase hex (40 hex or 32 base32 digits), or undefined. */
export function magnetInfoHash(uri) {
  let params;
  try { params = new URLSearchParams(uri.slice(uri.indexOf('?') + 1)); } catch { return undefined; }
  for (const xt of params.getAll('xt')) {
    const m = /^urn:btih:([0-9a-z]+)$/i.exec(xt);
    if (!m) continue;
    const digits = m[1];
    if (/^[0-9a-f]{40}$/i.test(digits)) return digits.toLowerCase();
    if (digits.length !== 32) continue;
    let bits = '';
    for (const c of digits.toUpperCase()) {
      const v = BASE32.indexOf(c);
      if (v < 0) { bits = ''; break; }
      bits += v.toString(2).padStart(5, '0');
    }
    if (bits) return bits.match(/.{8}/g).map((b) => parseInt(b, 2).toString(16).padStart(2, '0')).join('');
  }
  return undefined;
}

function newRow(entry) {
  const row = { ...entry, stage: entry.kind === 'invalid' ? 'invalid' : entry.kind === 'magnet' ? 'ready' : 'queued' };
  // A magnet names its hash, so a second magnet for the same torrent is a duplicate before anything is added.
  if (row.kind === 'magnet') row.infoHash = magnetInfoHash(row.value);
  return row;
}

function forgetFile(row) {
  row.file = row.selection = undefined;
}

function fail(row, error, stage) {
  const message = error?.message ?? String(error);
  const invalidPreview = stage === 'preview' && message.startsWith('not a valid torrent:');
  row.stage = error?.code === 'invalid_input' || invalidPreview || (stage === 'fetch' && invalidFetch.has(message))
    ? 'invalid'
    : 'failed';
  row.error = message;
  row.failedAt = stage;
}

function displayName(row) {
  if (row.name) return row.name;
  if (row.kind === 'url') {
    const { host, pathname } = new URL(row.value);
    return host + pathname;
  }
  if (row.kind === 'magnet') return new URLSearchParams(row.value.slice(8)).get('dn') || 'Magnet link';
  return row.value;
}

/** One sheet's scheduler. Only read operations receive an abort signal. */
export function addLinkBatch(entries, { fetchUrl, preview, addFile, addMagnet, refresh, settings, onChange }) {
  let rows = entries.map(newRow);
  const addedIds = new Map();
  const reads = new AbortController();
  let reviewScope;
  let fetches = 0;
  let previewing = false;
  let mutation;
  let options;
  // The controller is never reopened. Stopping also invalidates late native replies.
  let stopped = false;

  function groupDuplicates() {
    const links = new Map();
    const hashes = new Map();
    // A durable outcome remains the representative if an earlier row is later edited.
    for (const row of [...rows.filter(terminal), ...rows.filter((row) => !terminal(row))]) {
      if (row.kind === 'invalid' || row.stage === 'batch-duplicate') continue;
      const link = row.uri ?? row.value;
      const owner = links.get(row.value) ?? links.get(link) ?? hashes.get(row.infoHash);
      row.duplicateOf = undefined;
      if (owner && !terminal(row)) {
        row.duplicateOf = owner.line;
        row.infoHash ??= owner.infoHash;
        links.set(row.value, owner);
        if (row.file && row.stage === 'ready') {
          forgetFile(row);
          row.stage = 'queued';
        }
      } else {
        links.set(row.value, row);
        links.set(link, row);
        if (row.infoHash) hashes.set(row.infoHash, row);
      }
    }
  }

  const liveRows = () => rows.filter((row) => row.duplicateOf == null);
  const pending = () => liveRows().filter((row) => reviewScope?.has(row) && row.stage === 'queued');
  const bytesInUse = () => fetches * MAX_TORRENT_BYTES + rows.reduce((sum, row) => sum + (row.file?.size ?? 0), 0);
  const reading = () => fetches > 0 || previewing;
  const waiting = () => !reading() && pending().length > 0 && bytesInUse() + MAX_TORRENT_BYTES > BUDGET;

  const eligible = () => liveRows().filter((row) => row.stage === 'ready');

  async function fetchRow(row) {
    fetches += 1;
    row.stage = 'fetching';
    try {
      await Promise.resolve();
      if (stopped) return;
      const result = await fetchUrl(row.value, reads.signal);
      if (stopped) return;
      if (result.kind === 'magnet') {
        row.infoHash = row.name = undefined;
        row.uri = result.uri;
        row.stage = 'ready';
      } else {
        if (!Number.isSafeInteger(result.file?.size) || result.file.size < 0 || result.file.size > MAX_TORRENT_BYTES) {
          throw Object.assign(new Error('Torrent body exceeds 32 MiB.'), { code: 'invalid_input' });
        }
        row.file = result.file;
        row.stage = 'fetched';
      }
    } catch (error) {
      if (!stopped) {
        row.infoHash = row.name = undefined;
        fail(row, error, 'fetch');
      }
    } finally {
      fetches -= 1;
      pump();
    }
  }

  async function previewRow(row) {
    previewing = true;
    row.stage = 'previewing';
    try {
      await Promise.resolve();
      if (stopped) return;
      const { name, info_hash, content_warning } = await preview(row.file, {}, reads.signal);
      if (stopped) return;
      if (!info_hash) throw new Error('The preview did not identify this torrent. Retry the preview.');
      row.name = name;
      row.infoHash = info_hash;
      row.selection = batchFileSelection(info_hash, content_warning, settings);
      row.stage = 'ready';
    } catch (error) {
      if (!stopped) {
        row.infoHash = row.name = undefined;
        fail(row, error, 'preview');
      }
      forgetFile(row);
    } finally {
      previewing = false;
      pump();
    }
  }

  function pump() {
    if (stopped) return;
    groupDuplicates();
    if (!mutation) {
      for (const row of rows) {
        if (row.stage === 'fetched' && row.duplicateOf != null) {
          forgetFile(row);
          row.stage = 'queued';
        }
      }
      // A failed upload may keep its reviewed bytes for Retry. Let queued reviews use
      // that space if there is no ready submission that could make room.
      if (waiting() && !eligible().length) {
        for (const row of rows.filter((row) => row.stage === 'failed' && row.file)) {
          forgetFile(row);
          row.infoHash = undefined;
          if (!waiting()) break;
        }
      }
      if (!previewing) {
        const row = liveRows().find((row) => row.stage === 'fetched');
        if (row) void previewRow(row);
      }
      for (const row of pending()) {
        if (fetches === 2 || bytesInUse() + MAX_TORRENT_BYTES > BUDGET) break;
        void fetchRow(row);
      }
      if (!reading() && !pending().length) reviewScope = undefined;
    }
    onChange?.();
  }

  async function submitRows(targets) {
    let refreshLibrary = false;
    for (const row of targets) {
      if (stopped) break;
      row.stage = 'adding';
      onChange?.();
      const { autoConfirm, ...destination } = options;
      const { file } = row;
      try {
        const { id } = file
          ? await addFile(file, destination, batchFileSelectionSubmission(row.selection), row.infoHash)
          : await addMagnet(row.uri ?? row.value, destination, autoConfirm);
        row.id = id;
        row.chooseFiles = !file && !autoConfirm;
        row.stage = 'added';
        addedIds.set(id, row.line);
        forgetFile(row);
        refreshLibrary = true;
      } catch (error) {
        if (error?.code === 'duplicate') {
          row.id = error.existing_id;
          row.duplicateOf = addedIds.get(row.id);
          row.stage = row.duplicateOf == null ? 'library' : 'batch-duplicate';
          forgetFile(row);
        } else {
          fail(row, error, 'add');
          if (previewChanged(error) || row.stage === 'invalid') {
            forgetFile(row);
            row.infoHash = undefined;
          }
          // An acknowledged validation rejection needs no reconciliation.
          refreshLibrary ||= row.stage === 'failed';
        }
      }
      onChange?.();
    }
    if (refreshLibrary) await refresh?.();
  }

  function runAdds(targets, retry = false) {
    // Defer invocation until the mutation is visible to Stop and the renderer.
    mutation = Promise.resolve().then(async () => {
      if (retry && targets.some((row) => row.failedAt === 'add')) await refresh?.();
      await submitRows(targets);
    }).finally(() => {
      mutation = undefined;
      pump();
    });
    onChange?.();
    return mutation;
  }

  groupDuplicates();
  return {
    get state() {
      const busy = reading() || !!mutation;
      return {
        rows: rows.map(({ file, stage, selection, ...row }) => ({
          ...row, name: displayName(row), status: row.duplicateOf == null ? stage : 'batch-duplicate',
          warning: selection?.warning, skipDanger: selection?.skipDanger,
        })),
        reading: reading(), adding: !!mutation, waiting: waiting(), submitted: !!options,
        needsReview: !reviewScope && liveRows().some((row) => row.stage === 'queued'),
        addCount: busy || stopped ? 0 : eligible().length,
        failedCount: liveRows().filter((row) => row.stage === 'failed').length,
        hasMagnets: rows.some((row) => row.kind === 'magnet' || row.uri),
        mayFetch: rows.some((row) => row.kind === 'url'),
      };
    },
    replace(entries) {
      if (options || reading() || stopped) return;
      rows = entries.map(newRow);
      reviewScope = undefined;
      pump();
    },
    edit(line, value) {
      if (reading() || mutation || stopped) return;
      const edit = parseLinkBatch(value);
      if (edit.error) return edit.error;
      if (edit.rows.length !== 1 || /[\r\n]/.test(value.trim())) return 'Enter one link on this line.';
      const position = rows.findIndex((row) => row.line === line && !terminal(row));
      if (position < 0) return;
      const combined = parseLinkBatch(rows.map((row, i) => i === position ? edit.rows[0].value : row.value).join('\n'));
      if (combined.error) return combined.error;
      reviewScope?.delete(rows[position]);
      forgetFile(rows[position]);
      rows[position] = newRow({ ...edit.rows[0], line });
      pump();
    },
    remove(line) {
      if (reading() || mutation || stopped) return;
      const row = rows.find((row) => row.line === line);
      if (!row || row.stage === 'added' || row.stage === 'library') return;
      reviewScope?.delete(row);
      forgetFile(row);
      rows = rows.filter((candidate) => candidate !== row);
      pump();
    },
    selectDanger(line) {
      if (mutation || stopped) return;
      const row = rows.find((row) => row.line === line);
      if (!row?.selection) return;
      row.selection.skipDanger = false;
      onChange?.();
    },
    review() {
      if (stopped || reading() || mutation) return;
      reviewScope = new Set(liveRows().filter((row) => row.stage === 'queued'));
      pump();
    },
    submit(shared) {
      if (stopped || reading() || mutation) return;
      const targets = eligible();
      if (!targets.length) return;
      options ??= Object.freeze({ ...shared, ...(shared.labels ? { labels: Object.freeze([...shared.labels]) } : {}) });
      return runAdds(targets);
    },
    retry() {
      if (stopped || reading() || mutation) return;
      const failed = liveRows().filter((row) => row.stage === 'failed');
      const recheck = new Set();
      const reusable = [];
      for (const row of failed) {
        row.error = undefined;
        if (row.file || row.kind === 'magnet' || row.uri) {
          reusable.push(row);
        } else {
          row.stage = 'queued';
          recheck.add(row);
        }
      }
      reviewScope = new Set([...(reviewScope ?? []), ...recheck]);
      if (reusable.length) return runAdds(reusable, true);
      pump();
    },
    async stop() {
      stopped = true;
      reads.abort();
      for (const row of rows) forgetFile(row);
      await mutation;
    },
  };
}
