//! The adapter's own persistence (`torrents.json`) and the file-deletion guard.

use std::collections::HashSet;
use std::fs;
use std::io::{self, Read as _, Write as _};
use std::path::{Path, PathBuf};

use nt_api::command::{FilePriority, Limits, Preallocation, SeedingGoals};
use nt_api::{FileIndex, TorrentId};
use nt_metainfo::{FileEntry, MAX_FILES, Metainfo, path::is_sanitized_component};
use nt_storage::bound::{
    OffLengthCopies, OwnedDirectory, PayloadRemoval, RemovalAttempt, RemovalEvidence, RemovalKind,
    SaveDirectory,
};
use serde::de::{self, IgnoredAny, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};

pub(crate) const STATE_FILE: &str = "torrents.json";
pub(crate) const TORRENT_DIR: &str = "torrents";
// Version 4 records the physical partial-file variant in deletion evidence.
// Older versions must not replay deletion against reconstructed logical paths.
const VERSION: u32 = 4;
const MAX_STATE_BYTES: u64 = 64 * 1024 * 1024;
// Includes paths near the Windows extended-length limit encoded as UTF-8.
const MAX_DELETE_ROOT_BYTES: usize = 96 * 1024;
pub(crate) const MAX_TORRENTS: usize = 100_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum StoredSource {
    /// Existing payload that this library entry may only read.
    Seed {
        path: PathBuf,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        root_name: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        path_mappings: Vec<(String, String)>,
    },
    /// A copy of the `.torrent` file kept under the state directory.
    File {
        path: PathBuf,
        /// Local multi-file root, independent of the kept metainfo.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        root_name: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        path_mappings: Vec<(String, String)>,
    },
    Magnet {
        uri: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SeedingOverride {
    Inherited,
    Custom(SeedingGoals),
}

/// All-time counters and timestamps last seen for a torrent, shown while it has no live stats
/// (paused, or not yet started in this run).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StoredTotals {
    #[serde(default)]
    pub uploaded: u64,
    #[serde(default)]
    pub downloaded: u64,
    #[serde(default)]
    pub active_secs: u64,
    #[serde(default)]
    pub seeding_secs: u64,
    /// Unix seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub added_at: Option<i64>,
    /// Unix seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<i64>,
}

impl StoredTotals {
    pub(crate) fn from_stats(s: &nt_session::TorrentStats) -> Self {
        Self {
            uploaded: s.total_uploaded,
            downloaded: s.total_downloaded,
            active_secs: s.active_secs,
            seeding_secs: s.seeding_secs,
            added_at: s.added_at,
            completed_at: s.completed_at,
        }
    }

    pub(crate) fn from_settled_stats(s: &nt_session::TorrentStats) -> Self {
        let seeding_secs = s.seeding_clock.elapsed.as_secs();
        Self {
            active_secs: seeding_secs.saturating_add(s.downloading_clock.elapsed.as_secs()),
            seeding_secs,
            ..Self::from_stats(s)
        }
    }

    pub(crate) fn transfer_seconds(self) -> (u64, u64) {
        (
            self.active_secs.saturating_sub(self.seeding_secs),
            self.seeding_secs,
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StoredSelection {
    pub pieces_total: u32,
    pub total_bytes: u64,
    pub wanted_bytes: u64,
    pub wanted_verified_bytes: u64,
}

impl StoredSelection {
    pub fn from_stats(s: &nt_session::TorrentStats) -> Self {
        Self {
            pieces_total: s.pieces_total,
            total_bytes: s.total_bytes,
            wanted_bytes: s.wanted_bytes,
            wanted_verified_bytes: s.wanted_verified_bytes,
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MagnetSelection {
    #[default]
    Default,
    Awaiting,
    Confirmed,
    /// An empty selection was confirmed before the output paths were known.
    ConfirmedUnresolved,
}

impl MagnetSelection {
    pub(crate) fn is_confirmed(self) -> bool {
        matches!(self, Self::Confirmed | Self::ConfirmedUnresolved)
    }

    fn is_default(&self) -> bool {
        *self == Self::Default
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StoredTorrent {
    pub id: TorrentId,
    pub source: StoredSource,
    pub save_path: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub save_scope: Option<crate::SavePathScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_root: Option<DeleteRoot>,
    /// The other root of an unsettled move. Keep both claims until it settles.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interrupted_move_root: Option<DeleteRoot>,
    /// Durable manual-move intent: written before a move mutates payload, so a crash
    /// leaves the destination known. Forward recovery is available once the engine
    /// journaled an off-length copy; the intent itself may carry zero copy entries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interrupted_move: Option<InterruptedMove>,
    /// Final binding and write-ahead marker for an automatic completion move.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion: Option<StoredCompletion>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub save_volume: Option<nt_session::SaveVolume>,
    /// The save path was absent when the library bound its existing ancestor.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub create_save_root: bool,
    pub paused: bool,
    #[serde(default, skip_serializing_if = "MagnetSelection::is_default")]
    pub magnet_selection: MagnetSelection,
    /// A held magnet should ask the host for a selection once its metadata is ready.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub auto_confirm: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preallocation: Option<Preallocation>,
    /// Selection fallback before the session has written its first resume record.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub file_priorities: Vec<(FileIndex, FilePriority)>,
    #[serde(default)]
    pub limits: Limits,
    /// A configured empty list disables all trackers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tracker_override: Option<Vec<Vec<String>>>,
    /// Absent for torrents whose overrides are known only to the session queue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seeding_override: Option<SeedingOverride>,
    /// Last observed sequential mode, available before the session opens the torrent.
    #[serde(default)]
    pub sequential: bool,
    /// Explicit library setting, authoritative over an older session checkpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequential_override: Option<bool>,
    /// Verified bytes when the torrent was last stopped, to show progress while paused.
    #[serde(default)]
    pub verified_bytes: u64,
    /// Last observed selection counters, for paused torrents without a running actor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<StoredSelection>,
    /// Absent in older lists, whose stop cause comes from the session's queue state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seeding_goal_reached: Option<bool>,
    /// All-time totals and times when the torrent was last stopped.
    #[serde(default)]
    pub totals: StoredTotals,
    /// User labels.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct InterruptedMove {
    pub save_path: PathBuf,
    pub save_scope: Option<crate::SavePathScope>,
    pub off_length_copies: OffLengthCopies,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StoredCompletion {
    pub path: PathBuf,
    pub scope: Option<crate::SavePathScope>,
    pub output_root: DeleteRoot,
    pub volume: nt_session::SaveVolume,
    pub create_missing: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub started: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StoredState {
    pub version: u32,
    /// Absent in lists saved before the strict seeding-time goal.
    #[serde(default)]
    pub seed_time_migrated: bool,
    pub next_id: u64,
    /// The most recent session default from an API command, when supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seeding_goals: Option<SeedingGoals>,
    #[serde(deserialize_with = "deserialize_torrents")]
    pub torrents: Vec<StoredTorrent>,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        rename = "pending_deletes_v2",
        deserialize_with = "deserialize_torrents"
    )]
    pub pending_deletes: Vec<StoredDelete>,
    #[serde(
        default,
        rename = "pending_deletes",
        skip_serializing,
        deserialize_with = "deserialize_torrents"
    )]
    // Drained into the in-memory pending list on load. The old field is never written.
    pub legacy_pending_deletes: Vec<StoredDelete>,
}

/// The metadata backing this record remains in the state directory until the
/// deletion is complete and the record's removal is durable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StoredDelete {
    pub id: TorrentId,
    pub key: String,
    /// Retained after the library entry is removed, for deletion recovery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_name: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub path_mappings: Vec<(String, String)>,
    /// The other wire ID of a hybrid. Both registrations use the same checkpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub other_key: Option<String>,
    pub roots: Vec<DeleteRoot>,
    /// Parallel to roots. Older pending records lack a deletion-time snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence: Option<Vec<RootEvidence>>,
    /// File torrents normally reuse their kept .torrent. Resolved magnets have
    /// a private copy of the verified info dictionary, independent of the cache.
    pub info_dictionary: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RootEvidence {
    pub root: RemovalEvidence,
    #[serde(deserialize_with = "deserialize_entries")]
    pub entries: Vec<DeleteEntry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DeleteEntry {
    pub index: u32,
    /// Capture the physical variant once; replay must never select a different leaf.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub partial: bool,
    /// Null explicitly records a missing leaf or relative parent.
    pub evidence: Option<RemovalEvidence>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub owned_link: bool,
}

impl StoredDelete {
    /// Heap allocations moved into a disk job with this record.
    pub(crate) fn heap_bytes(&self) -> usize {
        let mut bytes = self.key.capacity()
            + self.root_name.as_ref().map_or(0, String::capacity)
            + path_mappings_heap_bytes(&self.path_mappings)
            + self.other_key.as_ref().map_or(0, String::capacity)
            + self.roots.capacity() * size_of::<DeleteRoot>();
        for root in &self.roots {
            bytes += root.path.capacity()
                + root.allowed_root.capacity()
                + root.directories.capacity() * size_of::<OwnedDirectory>();
            bytes += root
                .directories
                .iter()
                .map(|(path, _, _)| path.capacity())
                .sum::<usize>();
        }
        if let Some(evidence) = &self.evidence {
            bytes += evidence.capacity() * size_of::<RootEvidence>();
            bytes += evidence
                .iter()
                .map(|root| root.entries.capacity() * size_of::<DeleteEntry>())
                .sum::<usize>();
        }
        bytes
    }

    pub(crate) fn validate_evidence(&self, meta: &Metainfo) -> io::Result<&[RootEvidence]> {
        let snapshots = self.evidence.as_deref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "legacy pending deletion has no filesystem identity evidence",
            )
        })?;
        let invalid = || {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid pending deletion evidence",
            )
        };
        if !(1..=2).contains(&snapshots.len())
            || snapshots.len() != self.roots.len()
            || meta.files.len() > MAX_FILES
        {
            return Err(invalid());
        }
        for snapshot in snapshots {
            if snapshot.root.kind != RemovalKind::Directory || !snapshot.root.is_usable() {
                return Err(invalid());
            }
            let mut observed = snapshot.entries.iter();
            for (index, file) in removal_entries(meta) {
                let entry = observed.next().ok_or_else(invalid)?;
                if entry.index as usize != index
                    || entry.evidence.is_some_and(|evidence| {
                        !evidence.is_usable() || evidence.kind == RemovalKind::Directory
                    })
                    || (entry.partial && file.is_symlink())
                    || (entry.owned_link
                        && (file.symlink_target.is_none()
                            || !entry.evidence.is_some_and(|evidence| {
                                matches!(
                                    evidence.kind,
                                    RemovalKind::Symlink | RemovalKind::DirectorySymlink
                                )
                            })))
                {
                    return Err(invalid());
                }
                removal_path(meta, index)?;
            }
            if observed.next().is_some() {
                return Err(invalid());
            }
        }
        Ok(snapshots)
    }

    pub(crate) fn validate_roots(&self) -> io::Result<()> {
        // A live command records its primary root and at most one interrupted move target.
        if !(1..=2).contains(&self.roots.len())
            || self.roots.iter().any(|root| !root.is_valid())
            || matches!(self.roots.as_slice(), [first, second] if first.path == second.path)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid pending deletion roots",
            ));
        }
        Ok(())
    }

    pub(crate) fn matches_key(&self, key: &str) -> bool {
        self.key == key || self.other_key.as_deref() == Some(key)
    }

    pub(crate) fn metadata_path(&self, dir: &Path) -> io::Result<PathBuf> {
        if self.key.len() != 40 || !self.key.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid removal info hash",
            ));
        }
        Ok(if self.info_dictionary {
            dir.join(format!("pending-delete-{}.info", self.id.0))
        } else {
            dir.join(TORRENT_DIR).join(format!("{}.torrent", self.key))
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DeleteRoot {
    pub path: PathBuf,
    pub allowed_root: PathBuf,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub directories: Vec<OwnedDirectory>,
}

impl DeleteRoot {
    pub(crate) fn is_valid(&self) -> bool {
        let valid_path = |path: &Path| {
            let bytes = path.as_os_str().as_encoded_bytes();
            bytes.len() <= MAX_DELETE_ROOT_BYTES
                && !bytes.contains(&0)
                && path.is_absolute()
                && !path
                    .components()
                    .any(|part| part == std::path::Component::ParentDir)
        };
        valid_path(&self.path)
            && valid_path(&self.allowed_root)
            && self.path.starts_with(&self.allowed_root)
    }

    pub(crate) fn remember_directories(&mut self, directories: Vec<OwnedDirectory>) {
        if directories.is_empty() {
            return;
        }
        let by_path: std::collections::BTreeMap<_, _> = self
            .directories
            .drain(..)
            .chain(directories)
            .map(|(path, id, created)| (path, (id, created)))
            .collect();
        self.directories = by_path
            .into_iter()
            .map(|(path, (id, created))| (path, id, created))
            .collect();
    }
}

fn deserialize_torrents<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Vec<T>, D::Error> {
    deserialize_bounded::<_, _, MAX_TORRENTS>(deserializer)
}

fn deserialize_entries<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<DeleteEntry>, D::Error> {
    deserialize_bounded::<_, _, MAX_FILES>(deserializer)
}

fn deserialize_bounded<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>, const MAX: usize>(
    deserializer: D,
) -> Result<Vec<T>, D::Error> {
    struct Bounded<T, const MAX: usize>(std::marker::PhantomData<T>);

    impl<'de, T: Deserialize<'de>, const MAX: usize> Visitor<'de> for Bounded<T, MAX> {
        type Value = Vec<T>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "a list with at most {MAX} items")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut items = Vec::new();
            while items.len() < MAX {
                let Some(item) = seq.next_element()? else {
                    return Ok(items);
                };
                items.push(item);
            }
            if seq.next_element::<IgnoredAny>()?.is_some() {
                return Err(de::Error::custom("list has too many entries"));
            }
            Ok(items)
        }
    }

    deserializer.deserialize_seq(Bounded::<T, MAX>(std::marker::PhantomData))
}

impl Default for StoredState {
    fn default() -> Self {
        Self {
            version: VERSION,
            seed_time_migrated: true,
            next_id: 1,
            seeding_goals: None,
            torrents: Vec::new(),
            pending_deletes: Vec::new(),
            legacy_pending_deletes: Vec::new(),
        }
    }
}

fn json_err(e: serde_json::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e)
}

/// Loads the list. Invalid or unsupported state fails startup without discarding claims.
pub(crate) fn load_state(dir: &Path) -> io::Result<StoredState> {
    let path = dir.join(STATE_FILE);
    let file = match fs::File::open(&path) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(StoredState::default()),
        Err(e) => return Err(e),
    };
    // Inspect and cap the open handle, including when the file grows after the size check.
    let state = if file.metadata()?.len() > MAX_STATE_BYTES {
        Err("torrent list exceeds 64 MiB".into())
    } else {
        let mut bytes = Vec::new();
        file.take(MAX_STATE_BYTES + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_STATE_BYTES {
            Err("torrent list exceeds 64 MiB".into())
        } else {
            serde_json::from_slice::<StoredState>(&bytes).map_err(|e| e.to_string())
        }
    };
    match state.and_then(|mut s| {
        if s.pending_deletes.len() + s.legacy_pending_deletes.len() > MAX_TORRENTS {
            return Err("pending deletion list has too many entries".into());
        }
        s.pending_deletes
            .extend(s.legacy_pending_deletes.drain(..).map(|mut record| {
                record.evidence = None;
                record
            }));
        if !(1..=VERSION).contains(&s.version) {
            return Err(format!("unsupported torrent list version {}", s.version));
        }
        s.version = VERSION;
        // IDs also identify output claims and the row omitted by a removal.
        let mut ids = HashSet::with_capacity(s.torrents.len());
        if s.torrents
            .iter()
            .map(|torrent| torrent.id)
            .chain(s.pending_deletes.iter().map(|pending| pending.id))
            .any(|id| !ids.insert(id))
        {
            return Err("torrent list contains duplicate IDs".into());
        }
        Ok(s)
    }) {
        Ok(mut state) => {
            for torrent in &mut state.torrents {
                if let StoredSource::File { path, .. } | StoredSource::Seed { path, .. } =
                    &mut torrent.source
                    && path.is_relative()
                {
                    // Legacy entries stored `<relative state_dir>/torrents/<hash>.torrent`.
                    // Replace the old directory prefix with the library being restored.
                    let name = path
                        .file_name()
                        .and_then(|name| name.to_str())
                        .unwrap_or_default();
                    *path = dir.join(format!("{TORRENT_DIR}/{name}"));
                }
            }
            Ok(state)
        }
        Err(error) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "cannot load {}: {error}; restore a compatible state backup",
                path.display()
            ),
        )),
    }
}

/// Opens the parent directory of `path` for a standalone output, creating a missing
/// directory chain and committing it before the caller publishes the file. An existing
/// trusted alias (e.g. `/tmp` on macOS) is canonicalized so the no-follow open resolves to
/// the real directory; a missing suffix is created by [`SaveDirectory::open_within`],
/// which canonicalizes its existing ancestor itself.
pub(crate) fn open_parent_for_output(path: &Path) -> io::Result<SaveDirectory> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let opened = match parent.canonicalize() {
        Ok(resolved) => SaveDirectory::open_within(&resolved, None, false),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            SaveDirectory::open_within(parent, None, true)
        }
        Err(error) => return Err(error),
    };
    let directory = opened?;
    // Commit a just-created directory chain before the file is published into it.
    directory.sync_new_root_parents()?;
    Ok(directory)
}

/// Writes `bytes` to `path` through a temporary file and a rename, durably on its own.
/// Syncs the destination directory and any directory chain it created before reporting success.
pub(crate) fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    write_atomic_synced(path, bytes, SaveDirectory::sync_entries)
}

fn write_atomic_synced(
    path: &Path,
    bytes: &[u8],
    sync_directory: impl FnOnce(&SaveDirectory) -> io::Result<()>,
) -> io::Result<()> {
    let directory = open_parent_for_output(path)?;
    write_replacing(path, bytes, fs::File::sync_all)?;
    sync_directory(&directory).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("output was published but its directory sync failed: {error}"),
        )
    })
}

/// Like [`write_atomic`], leaving the drive-cache flush to [`sync_state_dir`].
/// A library record that references a file in a nested directory also syncs that
/// directory before publishing the list.
pub(crate) fn write_state_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    write_replacing(path, bytes, sync_to_device)
}

/// Creates unreferenced metainfo without replacing another file. The library
/// only publishes its path after the contents and the parent entry are synced.
pub(crate) fn create_kept_metainfo(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    fs::create_dir_all(parent)?;
    let mut file = fs::File::create_new(path)?;
    let result = file.write_all(bytes).and_then(|()| sync_to_device(&file));
    drop(file);
    let result = result.and_then(|()| sync_kept_metainfo(path));
    if result.is_err() {
        let _ = fs::remove_file(path);
    }
    result
}

pub(crate) fn sync_existing_metainfo(path: &Path) -> io::Result<()> {
    let mut options = fs::File::options();
    options.read(true);
    // FlushFileBuffers requires a handle opened for writing.
    #[cfg(windows)]
    options.write(true);
    sync_to_device(&options.open(path)?)?;
    sync_kept_metainfo(path)
}

/// Commit the rename of kept metainfo before saving a list that depends on it.
pub(crate) fn sync_kept_metainfo(path: &Path) -> io::Result<()> {
    let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    if !fs::symlink_metadata(path)?.is_file() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    // On Apple platforms save_state's final full flush covers this earlier fsync.
    #[cfg(unix)]
    return sync_to_device(&fs::File::open(parent)?);
    #[cfg(not(unix))]
    SaveDirectory::open_within(parent, None, false)?.sync_entries()
}

/// `fsync` without Apple's `F_FULLFSYNC` drive-cache flush, which `File::sync_all` adds and
/// which costs 100-300 ms per call on a USB hard disk. Elsewhere `sync_all` is already that.
fn sync_to_device(file: &fs::File) -> io::Result<()> {
    #[cfg(target_vendor = "apple")]
    {
        rustix::fs::fsync(file).map_err(io::Error::from)
    }
    #[cfg(not(target_vendor = "apple"))]
    {
        file.sync_all()
    }
}

fn write_replacing(
    path: &Path,
    bytes: &[u8],
    sync: fn(&fs::File) -> io::Result<()>,
) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    // Unique per call (process id + counter), so concurrent writers never share a staging file.
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(format!(
        ".{}.{}.tmp",
        std::process::id(),
        SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let tmp = PathBuf::from(tmp);
    let result = (|| {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(bytes)?;
        sync(&f)?;
        drop(f);
        std::fs::rename(&tmp, path)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result
}

/// Publishes the state by atomic rename. On success, the caller must sync the directory.
pub(crate) fn publish_state(dir: &Path, state: &StoredState) -> io::Result<()> {
    let bytes = serde_json::to_vec_pretty(state).map_err(json_err)?;
    if bytes.len() as u64 > MAX_STATE_BYTES
        || state.torrents.len() > MAX_TORRENTS
        || state.pending_deletes.len() > MAX_TORRENTS
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "torrent list is too large",
        ));
    }
    write_state_file(&dir.join(STATE_FILE), &bytes)
}

pub(crate) fn sync_state_dir(dir: &Path) -> io::Result<()> {
    // One full flush per save: the directory sync (`F_FULLFSYNC` on Apple platforms)
    // commits the rename and flushes the drive cache, which also covers the list's data and
    // earlier file and directory syncs.
    #[cfg(unix)]
    fs::File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

#[cfg(test)]
pub(crate) fn save_state(dir: &Path, state: &StoredState) -> io::Result<()> {
    publish_state(dir, state)?;
    sync_state_dir(dir)
}

pub(crate) fn removal_entries(meta: &Metainfo) -> impl Iterator<Item = (usize, &FileEntry)> {
    meta.files.iter().enumerate().filter(|(_, file)| !file.pad)
}

/// Use the same validated metainfo mapping at capture, validation and cleanup.
pub(crate) fn removal_path(meta: &Metainfo, index: usize) -> io::Result<PathBuf> {
    let parts = meta.storage_file_path(index);
    if parts.is_empty() || !parts.iter().all(|part| is_sanitized_component(part)) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unsafe torrent file path",
        ));
    }
    Ok(parts.iter().collect())
}

pub(crate) fn path_mappings_heap_bytes(mappings: &Vec<(String, String)>) -> usize {
    mappings.capacity() * size_of::<(String, String)>()
        + mappings
            .iter()
            .map(|(from, to)| from.capacity() + to.capacity())
            .sum::<usize>()
}

pub(crate) fn delete_content(
    root: &SaveDirectory,
    directories: &[OwnedDirectory],
    entries: &[DeleteEntry],
    meta: &Metainfo,
    attempt: RemovalAttempt,
) -> io::Result<()> {
    delete_content_with_sync(root, directories, entries, meta, attempt, |removal| {
        removal.sync()
    })
}

fn delete_content_with_sync(
    root: &SaveDirectory,
    directories: &[OwnedDirectory],
    entries: &[DeleteEntry],
    meta: &Metainfo,
    attempt: RemovalAttempt,
    sync: impl FnOnce(PayloadRemoval<'_>) -> io::Result<()>,
) -> io::Result<()> {
    let mut removal = PayloadRemoval::new(root, directories, attempt);
    let mut first_error = None;
    for ((index, file), entry) in removal_entries(meta).zip(entries) {
        let result = removal_path(meta, index)
            .map(|path| {
                if entry.partial {
                    nt_storage::partial_file_path(&path)
                } else {
                    path
                }
            })
            .and_then(|path| removal.remove(&path, entry.evidence, !file.is_symlink()));
        if let Err(error) = result {
            first_error.get_or_insert_with(|| {
                io::Error::new(
                    error.kind(),
                    format!("payload index {}: {error}", entry.index),
                )
            });
        }
    }
    let synced = sync(removal);
    first_error.map_or(synced, Err)
}

#[cfg(test)]
mod tests {
    use std::io::Seek as _;

    use nt_metainfo::builder::TorrentFormat;
    use nt_storage::create::{
        BuildInput, BuildOptions, CancellationToken, TorrentFile, build_torrent,
    };

    use super::*;

    #[test]
    fn standalone_output_reports_failed_directory_sync_after_publication() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("output");
        fs::write(&path, b"old").unwrap();
        let error = write_atomic_synced(&path, b"complete new output", |_| {
            Err(io::Error::other("injected directory error"))
        })
        .unwrap_err();
        assert!(error.to_string().contains("published"));
        assert_eq!(fs::read(&path).unwrap(), b"complete new output");
        assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 1);
        write_atomic(&path, b"durable retry").unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"durable retry");
    }

    #[cfg(unix)]
    #[test]
    fn standalone_output_accepts_trusted_parent_aliases_and_missing_suffixes() {
        let temp = tempfile::tempdir().unwrap();
        let real = temp.path().join("real");
        let alias = temp.path().join("alias");
        fs::create_dir(&real).unwrap();
        std::os::unix::fs::symlink(&real, &alias).unwrap();
        for suffix in ["output", "new/nested/output"] {
            write_atomic(&alias.join(suffix), b"complete").unwrap();
            assert_eq!(fs::read(real.join(suffix)).unwrap(), b"complete");
        }
    }

    fn captured(root: &SaveDirectory, meta: &Metainfo) -> io::Result<Vec<DeleteEntry>> {
        removal_entries(meta)
            .map(|(index, _)| {
                let path = removal_path(meta, index)?;
                Ok(DeleteEntry {
                    index: u32::try_from(index).unwrap(),
                    partial: false,
                    evidence: root.removal_entry_evidence(&path)?,
                    owned_link: false,
                })
            })
            .collect()
    }

    fn delete_content_within(
        root: &Path,
        allowed_root: Option<&Path>,
        directories: &[OwnedDirectory],
        meta: &Metainfo,
    ) -> io::Result<()> {
        let root = SaveDirectory::open_within(root, allowed_root, false)?;
        let entries = captured(&root, meta)?;
        delete_content(&root, directories, &entries, meta, RemovalAttempt::Live)
    }

    fn multi_file(format: TorrentFormat, paths: &[&[&str]]) -> Metainfo {
        let source = tempfile::NamedTempFile::new().unwrap();
        fs::write(source.path(), b"x").unwrap();
        let input = BuildInput::Files {
            name: "torrent".into(),
            files: paths
                .iter()
                .map(|path| TorrentFile {
                    path: path.iter().map(|part| (*part).to_owned()).collect(),
                    source: source.path().to_path_buf(),
                })
                .collect(),
        };
        let mut options = BuildOptions::default();
        options.metainfo.format = format;
        let created = build_torrent(input, options, &CancellationToken::default(), |_| {}).unwrap();
        Metainfo::from_bytes(created.torrent.bytes()).unwrap()
    }

    #[test]
    fn state_round_trip_and_corrupt_file() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(load_state(dir.path()).unwrap(), StoredState::default());
        let state = StoredState {
            version: VERSION,
            seed_time_migrated: true,
            next_id: 7,
            pending_deletes: Vec::new(),
            legacy_pending_deletes: Vec::new(),
            seeding_goals: Some(SeedingGoals {
                ratio_milli: Some(1500),
                ..SeedingGoals::default()
            }),
            torrents: vec![
                StoredTorrent {
                    id: TorrentId(3),
                    source: StoredSource::File {
                        path: dir.path().join(TORRENT_DIR).join("a.torrent"),
                        root_name: None,
                        path_mappings: Vec::new(),
                    },
                    save_path: "/dl".into(),
                    save_scope: None,
                    output_root: None,
                    interrupted_move_root: None,
                    interrupted_move: None,
                    completion: None,
                    save_volume: None,
                    create_save_root: false,
                    paused: true,
                    magnet_selection: MagnetSelection::Default,
                    auto_confirm: false,
                    preallocation: Some(Preallocation::Full),
                    file_priorities: Vec::new(),
                    limits: Limits {
                        upload: Some(0),
                        download: Some(1024),
                    },
                    tracker_override: Some(vec![vec!["https://example.org/announce".into()]]),
                    seeding_override: Some(SeedingOverride::Inherited),
                    sequential: true,
                    sequential_override: Some(true),
                    verified_bytes: 12,
                    selection: Some(StoredSelection {
                        pieces_total: 4,
                        total_bytes: 16,
                        wanted_bytes: 12,
                        wanted_verified_bytes: 12,
                    }),
                    seeding_goal_reached: Some(true),
                    totals: StoredTotals {
                        uploaded: 5,
                        downloaded: 4,
                        active_secs: 3,
                        seeding_secs: 2,
                        added_at: Some(1_700_000_000),
                        completed_at: Some(1_700_000_100),
                    },
                    labels: vec!["tv".into(), "Ünï".into()],
                },
                StoredTorrent {
                    id: TorrentId(6),
                    source: StoredSource::Magnet {
                        uri: "magnet:?xt=urn:btih:x".into(),
                    },
                    save_path: "/dl".into(),
                    save_scope: None,
                    output_root: None,
                    interrupted_move_root: None,
                    interrupted_move: None,
                    completion: None,
                    save_volume: None,
                    create_save_root: false,
                    paused: false,
                    magnet_selection: MagnetSelection::Default,
                    auto_confirm: false,
                    preallocation: None,
                    file_priorities: Vec::new(),
                    limits: Limits::default(),
                    tracker_override: None,
                    seeding_override: Some(SeedingOverride::Custom(SeedingGoals::default())),
                    sequential: false,
                    sequential_override: None,
                    verified_bytes: 0,
                    selection: None,
                    seeding_goal_reached: Some(false),
                    totals: StoredTotals::default(),
                    labels: Vec::new(),
                },
            ],
        };
        save_state(dir.path(), &state).unwrap();
        assert_eq!(load_state(dir.path()).unwrap(), state);
        std::fs::write(dir.path().join(STATE_FILE), b"{nope").unwrap();
        assert!(load_state(dir.path()).is_err());
        assert_eq!(fs::read(dir.path().join(STATE_FILE)).unwrap(), b"{nope");
    }

    #[test]
    fn legacy_metainfo_path_is_rebased_to_the_loaded_library() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join(STATE_FILE),
            br#"{"version":1,"next_id":2,"torrents":[{"id":"1","source":{"type":"file","path":"old/location/torrents/a.torrent"},"save_path":"downloads","paused":true}]}"#,
        )
        .unwrap();
        assert_eq!(
            load_state(dir.path()).unwrap().torrents[0].source,
            StoredSource::File {
                path: dir.path().join(TORRENT_DIR).join("a.torrent"),
                root_name: None,
                path_mappings: Vec::new(),
            }
        );
    }

    #[test]
    fn legacy_state_upgrades_to_a_version_that_gates_local_root_mappings() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(STATE_FILE);
        fs::write(
            &path,
            br#"{"version":1,"next_id":2,"torrents":[{"id":"1","source":{"type":"file","path":"torrents/a.torrent"},"save_path":"downloads","paused":true}]}"#,
        ).unwrap();
        let state = load_state(dir.path()).unwrap();
        assert_eq!(state.version, VERSION);
        assert!(matches!(
            &state.torrents[0].source,
            StoredSource::File {
                root_name: None,
                path_mappings,
                ..
            } if path_mappings.is_empty()
        ));
        save_state(dir.path(), &state).unwrap();
        let saved: serde_json::Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert_eq!(saved["version"], VERSION);
        assert!(saved["torrents"][0]["source"].get("root_name").is_none());
    }

    #[test]
    fn version_two_defaults_and_mapped_source_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join(STATE_FILE), br#"{"version":2,"next_id":2,"torrents":[{"id":"1","source":{"type":"file","path":"a.torrent"},"save_path":"downloads","paused":true}]}"#).unwrap();
        let mut state = load_state(dir.path()).unwrap();
        assert_eq!(state.version, VERSION);
        let StoredSource::File { path_mappings, .. } = &mut state.torrents[0].source else {
            panic!("file source");
        };
        assert!(path_mappings.is_empty());
        path_mappings.push(("original".into(), "local".into()));
        save_state(dir.path(), &state).unwrap();
        assert_eq!(load_state(dir.path()).unwrap(), state);
    }

    #[test]
    fn unsupported_versions_and_malformed_mappings_leave_the_library_intact() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(STATE_FILE);
        for bytes in [
            br#"{"version":5,"next_id":2,"torrents":[]}"#.as_slice(),
            br#"{"version":3,"next_id":2,"torrents":[{"id":"1","source":{"type":"file","path":"a.torrent","path_mappings":[["a",7]]},"save_path":"downloads","paused":true}]}"#,
        ] {
            fs::write(&path, bytes).unwrap();
            assert_eq!(load_state(dir.path()).unwrap_err().kind(), io::ErrorKind::InvalidData);
            assert_eq!(fs::read(&path).unwrap(), bytes);
            assert!(!dir.path().join("torrents.json.corrupt").exists());
        }
    }

    #[test]
    fn state_file_writes_replace_and_leave_no_staging_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(TORRENT_DIR).join("a.torrent");
        write_state_file(&path, b"one").unwrap();
        write_state_file(&path, b"two").unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"two");
        let names: Vec<_> = fs::read_dir(dir.path().join(TORRENT_DIR))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, ["a.torrent"]);
    }

    #[test]
    fn seed_only_schema_upgrades_legacy_state_and_rejects_future_versions() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(STATE_FILE);
        fs::write(&path, br#"{"version":1,"next_id":2,"torrents":[{"id":"1","source":{"type":"file","path":"torrents/a.torrent"},"save_path":"downloads","paused":true}]}"#).unwrap();
        let state = load_state(dir.path()).unwrap();
        assert_eq!(state.version, VERSION);
        assert!(matches!(
            state.torrents[0].source,
            StoredSource::File { .. }
        ));
        save_state(dir.path(), &state).unwrap();
        let saved: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved["version"], VERSION);
        fs::write(&path, br#"{"version":999,"next_id":2,"torrents":[]}"#).unwrap();
        assert!(load_state(dir.path()).is_err());
        assert!(path.exists());
        assert!(!dir.path().join("torrents.json.corrupt").exists());
    }

    #[test]
    fn valid_json_over_byte_limit_is_preserved_and_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(STATE_FILE);
        let mut file = fs::File::create(&path).unwrap();
        file.write_all(br#"{"version":1,"next_id":17,"torrents":[]}"#)
            .unwrap();
        let spaces = [b' '; 64 * 1024];
        for _ in 0..(MAX_STATE_BYTES / spaces.len() as u64) {
            file.write_all(&spaces).unwrap();
        }
        drop(file);
        assert!(load_state(dir.path()).is_err());
        assert!(path.exists());
    }

    #[test]
    fn torrent_list_rejects_the_entry_after_the_limit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(STATE_FILE);
        let mut file = io::BufWriter::new(fs::File::create(&path).unwrap());
        write!(
            file,
            "{{\"version\":1,\"next_id\":{},\"torrents\":[",
            MAX_TORRENTS + 2
        )
        .unwrap();
        for id in 1..=MAX_TORRENTS {
            if id > 1 {
                file.write_all(b",").unwrap();
            }
            write!(
                file,
                r#"{{"id":"{id}","source":{{"type":"file","path":"a.torrent"}},"save_path":"downloads","paused":true}}"#
            )
            .unwrap();
        }
        file.write_all(b"]}").unwrap();
        file.flush().unwrap();
        assert_eq!(load_state(dir.path()).unwrap().torrents.len(), MAX_TORRENTS);

        file.seek(io::SeekFrom::End(-2)).unwrap();
        write!(
            file,
            r#",{{"id":"{}","source":{{"type":"file","path":"last.torrent"}},"save_path":"downloads","paused":true}}]}}"#,
            MAX_TORRENTS + 1,
        )
        .unwrap();
        file.flush().unwrap();
        drop(file);
        assert_eq!(
            load_state(dir.path()).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert!(path.exists());
    }

    #[test]
    fn old_state_loads_with_default_settings() {
        let dir = tempfile::tempdir().unwrap();
        let state = StoredState {
            version: VERSION,
            seed_time_migrated: true,
            next_id: 2,
            pending_deletes: Vec::new(),
            legacy_pending_deletes: Vec::new(),
            seeding_goals: None,
            torrents: vec![StoredTorrent {
                id: TorrentId(1),
                source: StoredSource::Magnet {
                    uri: "magnet:?xt=urn:btih:x".into(),
                },
                save_path: "/dl".into(),
                save_scope: None,
                output_root: None,
                interrupted_move_root: None,
                interrupted_move: None,
                completion: None,
                save_volume: None,
                create_save_root: false,
                paused: false,
                magnet_selection: MagnetSelection::Default,
                auto_confirm: false,
                preallocation: Some(Preallocation::Full),
                file_priorities: Vec::new(),
                limits: Limits::default(),
                tracker_override: None,
                seeding_override: None,
                sequential: false,
                sequential_override: None,
                verified_bytes: 0,
                selection: None,
                seeding_goal_reached: Some(false),
                totals: StoredTotals::default(),
                labels: Vec::new(),
            }],
        };
        let mut json = serde_json::to_value(&state).unwrap();
        let torrent = json["torrents"][0].as_object_mut().unwrap();
        for field in ["preallocation", "limits", "sequential", "totals"] {
            assert!(torrent.remove(field).is_some());
        }
        std::fs::write(dir.path().join(STATE_FILE), json.to_string()).unwrap();
        let state = load_state(dir.path()).unwrap();
        assert!(state.pending_deletes.is_empty());
        assert_eq!(state.torrents.len(), 1, "{state:?}");
        assert_eq!(state.seeding_goals, None);
        assert_eq!(state.torrents[0].preallocation, None);
        assert_eq!(state.torrents[0].limits, Limits::default());
        assert_eq!(state.torrents[0].seeding_override, None);
        assert!(!state.torrents[0].sequential);
        assert_eq!(state.torrents[0].totals, StoredTotals::default());
        assert!(state.torrents[0].labels.is_empty());
    }

    #[test]
    fn deletes_nested_payload_and_preserves_unowned_parents_in_all_formats() {
        for format in [TorrentFormat::V1, TorrentFormat::V2, TorrentFormat::Hybrid] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("downloads");
            let content = root.join("torrent");
            fs::create_dir_all(content.join("nested/inner")).unwrap();
            fs::write(content.join("nested/inner/one"), b"x").unwrap();
            fs::write(content.join("nested/two"), b"x").unwrap();
            // Part of the listed path is already missing; its existing parents are empty.
            fs::create_dir_all(content.join("partial")).unwrap();
            let meta = multi_file(
                format,
                &[
                    &["nested", "inner", "one"],
                    &["nested", "two"],
                    &["partial", "missing", "three"],
                ],
            );

            delete_content_within(&root, None, &[], &meta).unwrap();
            assert!(!content.join("nested/inner/one").exists(), "{format:?}");
            assert!(!content.join("nested/two").exists(), "{format:?}");
            assert!(content.join("nested/inner").is_dir(), "{format:?}");
            assert!(content.join("partial").is_dir(), "{format:?}");
            assert!(root.is_dir());
            delete_content_within(&root, None, &[], &meta).unwrap();
        }
    }

    #[test]
    fn directory_flush_failure_fails_the_payload_removal() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("torrent/nested");
        fs::create_dir_all(&data).unwrap();
        let payload = data.join("file");
        fs::write(&payload, b"x").unwrap();
        let meta = multi_file(TorrentFormat::V1, &[&["nested", "file"]]);
        let root = SaveDirectory::open(dir.path()).unwrap();
        let evidence = captured(&root, &meta).unwrap();
        let error =
            delete_content_with_sync(&root, &[], &evidence, &meta, RemovalAttempt::Live, |_| {
                assert!(!payload.exists());
                Err(io::Error::other("injected directory flush failure"))
            })
            .unwrap_err();
        assert_eq!(error.to_string(), "injected directory flush failure");
        delete_content(&root, &[], &evidence, &meta, RemovalAttempt::Live).unwrap();
        assert!(data.is_dir());
    }

    #[test]
    fn skips_hybrid_padding() {
        let dir = tempfile::tempdir().unwrap();
        let content = dir.path().join("torrent");
        fs::create_dir_all(&content).unwrap();
        let meta = multi_file(TorrentFormat::Hybrid, &[&["one"], &["two"]]);
        let padding = meta.files.iter().find(|file| file.pad).unwrap();
        let pad_path = content.join(padding.path.iter().collect::<PathBuf>());
        fs::create_dir_all(pad_path.parent().unwrap()).unwrap();
        fs::write(&pad_path, b"user data").unwrap();
        fs::write(content.join("one"), b"x").unwrap();
        fs::write(content.join("two"), b"x").unwrap();

        delete_content_within(dir.path(), None, &[], &meta).unwrap();
        assert!(!content.join("one").exists());
        assert!(!content.join("two").exists());
        assert_eq!(fs::read(pad_path).unwrap(), b"user data");
    }

    #[test]
    fn single_file_removes_sanitized_output_and_leaves_a_same_named_directory() {
        let dir = tempfile::tempdir().unwrap();
        let meta = Metainfo::from_bytes(
            b"d4:infod6:lengthi0e4:name5:a:b. 12:piece lengthi16384e6:pieces0:ee",
        )
        .unwrap();
        assert!(meta.is_single_file());
        let payload = dir.path().join("a_b");
        fs::write(&payload, b"").unwrap();
        delete_content_within(dir.path(), None, &[], &meta).unwrap();
        assert!(!payload.exists());

        fs::create_dir(&payload).unwrap();
        assert_eq!(
            delete_content_within(dir.path(), None, &[], &meta)
                .unwrap_err()
                .kind(),
            io::ErrorKind::IsADirectory
        );
        assert!(payload.is_dir());
        fs::write(payload.join("user"), b"keep").unwrap();
        assert!(delete_content_within(dir.path(), None, &[], &meta).is_err());
        assert_eq!(fs::read(payload.join("user")).unwrap(), b"keep");
    }

    #[test]
    fn hostile_names_and_paths_cannot_escape_the_save_directory() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("downloads");
        let content = root.join("torrent");
        fs::create_dir_all(&content).unwrap();
        let sentinel = dir.path().join("keep");
        fs::write(&sentinel, b"keep").unwrap();
        let meta = multi_file(TorrentFormat::V1, &[&["keep"], &["valid"]]);
        for hostile in ["..", "../..", "..\\..", "sub/dir", "sub\\dir"] {
            let mut bad_name = meta.clone();
            bad_name.name = hostile.into();
            assert_eq!(
                delete_content_within(&root, None, &[], &bad_name)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidInput,
            );

            let mut bad_path = meta.clone();
            bad_path.files[0].path = vec![hostile.into(), "..".into(), "keep".into()];
            fs::write(content.join("valid"), b"x").unwrap();
            assert_eq!(
                delete_content_within(&root, None, &[], &bad_path)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidInput,
            );
            assert!(content.join("valid").exists());
            assert_eq!(fs::read(&sentinel).unwrap(), b"keep");
            fs::create_dir_all(&content).unwrap();
        }
    }

    #[test]
    fn capture_refuses_a_non_directory_parent_before_deleting_any_file() {
        let dir = tempfile::tempdir().unwrap();
        let content = dir.path().join("torrent");
        fs::create_dir(&content).unwrap();
        fs::write(content.join("blocked"), b"keep").unwrap();
        fs::write(content.join("valid"), b"x").unwrap();
        let meta = multi_file(TorrentFormat::V1, &[&["blocked", "file"], &["valid"]]);
        assert_eq!(
            delete_content_within(dir.path(), None, &[], &meta)
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotADirectory,
        );
        assert_eq!(fs::read(content.join("blocked")).unwrap(), b"keep");
        assert!(content.join("valid").exists());
    }

    #[cfg(unix)]
    #[test]
    fn refuses_symlink_parents_and_unlinks_listed_symlinks() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("downloads");
        let content = root.join("torrent");
        let outside = dir.path().join("outside");
        fs::create_dir_all(&content).unwrap();
        fs::create_dir(&outside).unwrap();
        let sentinel = outside.join("keep");
        fs::write(&sentinel, b"keep").unwrap();
        symlink(&outside, content.join("blocked")).unwrap();
        symlink(&outside, content.join("dir-link")).unwrap();
        symlink(&sentinel, content.join("file-link")).unwrap();
        symlink(outside.join("absent"), content.join("dangling-link")).unwrap();
        let meta = multi_file(
            TorrentFormat::V1,
            &[
                &["blocked", "keep"],
                &["dir-link"],
                &["file-link"],
                &["dangling-link"],
            ],
        );

        assert!(delete_content_within(&root, None, &[], &meta).is_err());
        assert_eq!(fs::read_link(content.join("blocked")).unwrap(), outside);
        fs::remove_file(content.join("blocked")).unwrap();
        delete_content_within(&root, None, &[], &meta).unwrap();
        for removed in ["dir-link", "file-link", "dangling-link"] {
            assert_eq!(
                fs::symlink_metadata(content.join(removed))
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::NotFound,
            );
        }
        assert_eq!(fs::read(sentinel).unwrap(), b"keep");
    }

    #[cfg(unix)]
    #[test]
    fn refuses_a_symlink_as_the_save_directory() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let content = dir.path().join("torrent");
        fs::create_dir(&content).unwrap();
        fs::write(content.join("file"), b"keep").unwrap();
        let link = dir.path().join("link");
        symlink(dir.path(), &link).unwrap();
        let meta = multi_file(TorrentFormat::V1, &[&["file"]]);

        assert!(delete_content_within(&link.join(""), None, &[], &meta).is_err());
        assert_eq!(fs::read_link(link).unwrap(), dir.path());
        assert_eq!(fs::read(content.join("file")).unwrap(), b"keep");
    }
}
