// Row operations use the externally tagged JSON representation of nt_api::diff::RowChange.
function applyRows(rows, changes, update) {
  if (!changes) return rows;
  const next = { ...rows };
  for (const [id, change] of Object.entries(changes)) {
    const present = Object.hasOwn(rows, id);
    if (change === 'removed') {
      if (!present) throw new Error(`Cannot remove missing row ${id}`);
      delete next[id];
    } else if (Object.hasOwn(change, 'added')) {
      if (present) throw new Error(`Cannot add existing row ${id}`);
      next[id] = change.added;
    } else {
      if (!present) throw new Error(`Cannot change missing row ${id}`);
      next[id] = update(rows[id], change.changed);
    }
  }
  return next;
}

function patchFields(row, patch) {
  return { ...row, ...patch };
}

function patchTorrent(torrent, patch) {
  const row = patch.row ? patchFields(torrent.row, patch.row) : torrent.row;
  // A patch clears tracker issues with [], but the full row omits an empty list.
  if (patch.row?.tracker_issues?.length === 0) delete row.tracker_issues;
  return {
    row,
    peers: applyRows(torrent.peers, patch.peers, patchFields),
    files: applyRows(torrent.files, patch.files, patchFields),
  };
}

// Inputs and unchanged branches can be shared by callers as immutable JSON data.
export function applyChanges(snapshot, changes) {
  if (snapshot.version !== changes.base_version) {
    throw new Error(`Changes require base version ${changes.base_version}, got ${snapshot.version}`);
  }
  return {
    ...snapshot,
    version: changes.version,
    session: changes.session ? patchFields(snapshot.session, changes.session) : snapshot.session,
    torrents: applyRows(snapshot.torrents, changes.torrents, patchTorrent),
  };
}

/** Orders desktop snapshots by engine generation and version. HTTP resets on reconnect. */
export function createSnapshotOrder() {
  let generation = 0;
  let version = -1n;
  return {
    accept({ snapshot, generation: nextGeneration = 0 }) {
      const nextVersion = BigInt(snapshot.version);
      if (nextGeneration < generation || (nextGeneration === generation && nextVersion < version)) return false;
      generation = nextGeneration;
      version = nextVersion;
      return true;
    },
    reset() {
      generation = 0;
      version = -1n;
    },
  };
}
