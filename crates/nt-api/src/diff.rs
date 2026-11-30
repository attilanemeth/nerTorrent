//! Compute and apply versioned changes without an engine or a runtime.
//!
//! An in-process UI can simply render each new [`Snapshot`]. A client on the other side of a
//! wire (a web UI, a remote) can send a full snapshot once and then [`Changes`] made by
//! [`diff`], which the receiver turns back into the next snapshot with [`apply`].

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::id::decimal;
use crate::snapshot::{
    FilePatch, FileRow, PeerPatch, PeerRow, SessionPatch, Snapshot, TorrentPatch, TorrentSnapshot,
};
use crate::{FileIndex, PeerId, TorrentId};

/// Changes from one snapshot version to a strictly newer version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Changes {
    /// Version of the snapshot these changes apply to.
    #[serde(with = "decimal")]
    pub base_version: u64,
    /// Version of the snapshot they produce.
    #[serde(with = "decimal")]
    pub version: u64,
    /// Changed session fields, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionPatch>,
    /// Added, removed and changed torrents; unchanged torrents are left out.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub torrents: BTreeMap<TorrentId, RowChange<TorrentSnapshot, TorrentChanges>>,
}

/// What happened to one row of a table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RowChange<Row, Patch> {
    /// A new row, in full.
    Added(Row),
    /// The row is gone.
    Removed,
    /// Only the fields that changed.
    Changed(Patch),
}

/// Changes to one torrent that exists in both snapshots.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorrentChanges {
    /// Changed list-row fields, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row: Option<TorrentPatch>,
    /// Peer table changes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub peers: BTreeMap<PeerId, RowChange<PeerRow, PeerPatch>>,
    /// File table changes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub files: BTreeMap<FileIndex, RowChange<FileRow, FilePatch>>,
}

/// Why [`diff`] or [`apply`] refused its input.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Error)]
#[serde(rename_all = "snake_case")]
pub enum DiffError {
    /// The target version is not newer than the base.
    #[error("snapshot version {next} must be greater than {previous}")]
    NonIncreasingVersion {
        /// Base version.
        #[serde(with = "decimal")]
        previous: u64,
        /// Target version.
        #[serde(with = "decimal")]
        next: u64,
    },
    /// The changes were made against another snapshot; fetch a full snapshot again.
    #[error("changes require base version {expected}, got {actual}")]
    BaseVersionMismatch {
        /// The base the changes need.
        #[serde(with = "decimal")]
        expected: u64,
        /// The version they were applied to.
        #[serde(with = "decimal")]
        actual: u64,
    },
    /// A torrent map key differs from the id inside its row.
    #[error("torrent key {key:?} disagrees with embedded ID {row:?}")]
    TorrentIdMismatch {
        /// The map key.
        key: TorrentId,
        /// The id in the row.
        row: TorrentId,
    },
    /// An add of an existing row, or a change or removal of a missing one.
    #[error("invalid row operation for {row:?}")]
    InvalidRowChange {
        /// The offending row.
        row: RowId,
    },
}

/// Identifies the row of a rejected operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RowId {
    /// A torrent row.
    Torrent(TorrentId),
    /// A peer row.
    Peer {
        /// The torrent.
        torrent: TorrentId,
        /// The peer.
        peer: PeerId,
    },
    /// A file row.
    File {
        /// The torrent.
        torrent: TorrentId,
        /// The file.
        file: FileIndex,
    },
}

/// Compare rows by stable ID, traversing ordered tables once and materializing only
/// added rows, removed IDs and changed fields.
///
/// # Errors
/// Returns an error for equal or regressing versions or mismatched torrent IDs.
pub fn diff(prev: &Snapshot, next: &Snapshot) -> Result<Changes, DiffError> {
    check_versions(prev.version, next.version)?;
    check_torrent_ids(prev)?;
    check_torrent_ids(next)?;
    Ok(Changes {
        base_version: prev.version,
        version: next.version,
        session: prev.session.changes(&next.session),
        torrents: diff_rows(&prev.torrents, &next.torrents, TorrentChanges::between),
    })
}

/// Apply changes to their exact base, leaving the original snapshot available to the caller.
///
/// # Errors
/// Rejects a wrong base version, a non-increasing target version, a mismatched
/// torrent ID or an operation incompatible with the base table's row membership.
pub fn apply(prev: &Snapshot, changes: &Changes) -> Result<Snapshot, DiffError> {
    if prev.version != changes.base_version {
        return Err(DiffError::BaseVersionMismatch {
            expected: changes.base_version,
            actual: prev.version,
        });
    }
    check_versions(prev.version, changes.version)?;
    check_torrent_ids(prev)?;

    let mut next = prev.clone();
    next.version = changes.version;
    if let Some(session) = &changes.session {
        next.session.apply_changes(session);
    }
    apply_rows(
        &mut next.torrents,
        &changes.torrents,
        RowId::Torrent,
        TorrentChanges::apply,
    )?;
    check_torrent_ids(&next)?;
    Ok(next)
}

fn check_versions(previous: u64, next: u64) -> Result<(), DiffError> {
    if next <= previous {
        return Err(DiffError::NonIncreasingVersion { previous, next });
    }
    Ok(())
}

fn check_torrent_ids(snapshot: &Snapshot) -> Result<(), DiffError> {
    for (&key, torrent) in &snapshot.torrents {
        if torrent.row.id != key {
            return Err(DiffError::TorrentIdMismatch {
                key,
                row: torrent.row.id,
            });
        }
    }

    Ok(())
}

impl TorrentChanges {
    fn between(prev: &TorrentSnapshot, next: &TorrentSnapshot) -> Option<Self> {
        let row = prev.row.changes(&next.row);
        let peers = diff_rows(&prev.peers, &next.peers, PeerRow::changes);
        let files = diff_rows(&prev.files, &next.files, FileRow::changes);
        if row.is_none() && peers.is_empty() && files.is_empty() {
            return None;
        }
        Some(Self { row, peers, files })
    }

    fn apply(
        id: TorrentId,
        torrent: &mut TorrentSnapshot,
        changes: &Self,
    ) -> Result<(), DiffError> {
        if let Some(row) = &changes.row {
            torrent.row.apply_changes(row);
        }
        apply_rows(
            &mut torrent.peers,
            &changes.peers,
            |peer| RowId::Peer { torrent: id, peer },
            |_, row, patch| {
                row.apply_changes(patch);
                Ok(())
            },
        )?;
        apply_rows(
            &mut torrent.files,
            &changes.files,
            |file| RowId::File { torrent: id, file },
            |_, row, patch| {
                row.apply_changes(patch);
                Ok(())
            },
        )
    }
}

fn diff_rows<Id: Ord + Copy, Row: Clone, Patch>(
    prev: &BTreeMap<Id, Row>,
    next: &BTreeMap<Id, Row>,
    compare: impl Fn(&Row, &Row) -> Option<Patch>,
) -> BTreeMap<Id, RowChange<Row, Patch>> {
    let mut changes = BTreeMap::new();
    let mut pending = next.iter().peekable();
    for (&id, old) in prev {
        while let Some((&added_id, row)) = pending.next_if(|&(&key, _)| key < id) {
            changes.insert(added_id, RowChange::Added(row.clone()));
        }
        if let Some((_, row)) = pending.next_if(|&(&key, _)| key == id) {
            if let Some(patch) = compare(old, row) {
                changes.insert(id, RowChange::Changed(patch));
            }
        } else {
            changes.insert(id, RowChange::Removed);
        }
    }
    changes.extend(pending.map(|(&id, row)| (id, RowChange::Added(row.clone()))));
    changes
}

fn apply_rows<Id: Ord + Copy, Row: Clone, Patch>(
    rows: &mut BTreeMap<Id, Row>,
    changes: &BTreeMap<Id, RowChange<Row, Patch>>,
    row_id: impl Fn(Id) -> RowId,
    update: impl Fn(Id, &mut Row, &Patch) -> Result<(), DiffError>,
) -> Result<(), DiffError> {
    for (&id, change) in changes {
        match (rows.entry(id), change) {
            (Entry::Vacant(entry), RowChange::Added(row)) => {
                entry.insert(row.clone());
            }
            (Entry::Occupied(entry), RowChange::Removed) => {
                entry.remove();
            }
            (Entry::Occupied(mut entry), RowChange::Changed(patch)) => {
                update(id, entry.get_mut(), patch)?;
            }
            _ => return Err(DiffError::InvalidRowChange { row: row_id(id) }),
        }
    }
    Ok(())
}
