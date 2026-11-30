//! The adapter's own persistence (`torrents.json`) and the file-deletion guard.

use std::collections::HashSet;
use std::fs;
use std::io::{self, Read as _, Write as _};
use std::path::{Path, PathBuf};

use nt_api::TorrentId;
use nt_api::command::{Limits, Preallocation, SeedingGoals};
use nt_metainfo::{Metainfo, path::is_sanitized_component};
use serde::de::{self, IgnoredAny, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};

pub(crate) const STATE_FILE: &str = "torrents.json";
pub(crate) const TORRENT_DIR: &str = "torrents";
const VERSION: u32 = 1;
const MAX_STATE_BYTES: u64 = 64 * 1024 * 1024;
pub(crate) const MAX_TORRENTS: usize = 100_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum StoredSource {
    /// A copy of the `.torrent` file kept under the state directory.
    File {
        path: PathBuf,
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
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StoredTorrent {
    pub id: TorrentId,
    pub source: StoredSource,
    pub save_path: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub save_scope: Option<crate::SavePathScope>,
    pub paused: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preallocation: Option<Preallocation>,
    #[serde(default)]
    pub limits: Limits,
    /// Absent for torrents whose overrides are known only to the session queue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seeding_override: Option<SeedingOverride>,
    /// Last observed sequential mode, available before the session opens the torrent.
    #[serde(default)]
    pub sequential: bool,
    /// Verified bytes when the torrent was last stopped, to show progress while paused.
    #[serde(default)]
    pub verified_bytes: u64,
    /// All-time totals and times when the torrent was last stopped.
    #[serde(default)]
    pub totals: StoredTotals,
    /// User labels.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StoredState {
    pub version: u32,
    pub next_id: u64,
    /// The most recent session default from an API command, when supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seeding_goals: Option<SeedingGoals>,
    #[serde(deserialize_with = "deserialize_torrents")]
    pub torrents: Vec<StoredTorrent>,
}

fn deserialize_torrents<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<StoredTorrent>, D::Error> {
    struct Torrents;

    impl<'de> Visitor<'de> for Torrents {
        type Value = Vec<StoredTorrent>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "a list with at most {MAX_TORRENTS} torrents")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut torrents = Vec::new();
            while torrents.len() < MAX_TORRENTS {
                let Some(torrent) = seq.next_element()? else {
                    return Ok(torrents);
                };
                torrents.push(torrent);
            }
            if seq.next_element::<IgnoredAny>()?.is_some() {
                return Err(de::Error::custom("torrent list has too many entries"));
            }
            Ok(torrents)
        }
    }

    deserializer.deserialize_seq(Torrents)
}

impl Default for StoredState {
    fn default() -> Self {
        Self {
            version: VERSION,
            next_id: 1,
            seeding_goals: None,
            torrents: Vec::new(),
        }
    }
}

fn json_err(e: serde_json::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e)
}

/// Loads the list. A missing file is an empty list; an unreadable one is moved aside.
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
    match state.and_then(|s| {
        if s.version != VERSION {
            return Err(format!("unsupported torrent list version {}", s.version));
        }
        // IDs also identify output claims and the row omitted by a removal.
        let mut ids = HashSet::with_capacity(s.torrents.len());
        if s.torrents.iter().any(|torrent| !ids.insert(torrent.id)) {
            return Err("torrent list contains duplicate IDs".into());
        }
        Ok(s)
    }) {
        Ok(state) => Ok(state),
        Err(error) => {
            tracing::warn!(path = %path.display(), %error, "ignoring invalid torrent list");
            if let Err(error) = fs::rename(&path, dir.join(format!("{STATE_FILE}.corrupt"))) {
                tracing::warn!(%error, "cannot move the invalid torrent list aside");
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "cannot move the invalid torrent list aside",
                ));
            }
            Ok(StoredState::default())
        }
    }
}

/// Writes `bytes` to `path` through a temporary file and a rename, durably on its own.
pub(crate) fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    write_replacing(path, bytes, fs::File::sync_all)
}

/// [`write_atomic`] for a file in the state directory that the next [`save_state`] makes
/// durable: the data reaches the device, but the drive-cache flush is left to the full flush
/// that `save_state` ends with. A crash in between loses at most this file, which no saved
/// torrent list refers to yet.
pub(crate) fn write_state_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    write_replacing(path, bytes, sync_to_device)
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

pub(crate) fn save_state(dir: &Path, state: &StoredState) -> io::Result<()> {
    let bytes = serde_json::to_vec_pretty(state).map_err(json_err)?;
    if bytes.len() as u64 > MAX_STATE_BYTES || state.torrents.len() > MAX_TORRENTS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "torrent list is too large",
        ));
    }
    // One full flush per save: the directory sync below (`F_FULLFSYNC` on Apple platforms)
    // commits the rename and flushes the drive cache, which also covers the list's data and
    // any `write_state_file` written before it.
    write_state_file(&dir.join(STATE_FILE), &bytes)?;
    #[cfg(unix)]
    fs::File::open(dir)?.sync_all()?;
    Ok(())
}

/// Delete each real output in the same layout used by the session. Parsed metainfo already
/// sanitizes components. Recheck them with the storage layout's validator before joining.
pub(crate) fn delete_content(
    save_path: &Path,
    allowed_root: Option<&Path>,
    meta: &Metainfo,
) -> io::Result<()> {
    if save_path.as_os_str().is_empty() || !is_sanitized_component(&meta.name) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "missing save directory or unsafe torrent name",
        ));
    }
    let root: PathBuf = save_path.components().collect();
    if allowed_root.is_some() {
        match nt_storage::bound::SaveDirectory::open_within(&root, allowed_root, false) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            result => {
                result?;
            }
        }
    }
    match check_directory(&root) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        result => result?,
    }
    let canonical_root = root.canonicalize()?;
    if allowed_root
        .is_some_and(|allowed| canonical_root != root || !canonical_root.starts_with(allowed))
    {
        return Err(outside_save_root(&root));
    }
    let directory = (!meta.is_single_file()).then_some(meta.name.as_str());
    let mut first_error = None;
    // BEP 47 link entries are never unlinked by name: a link at that path may be the
    // user's own. The ones the torrent created are removed through its ownership record
    // (`TorrentHandle::remove_symlinks`); here only the directories they leave empty go.
    for file in meta.files.iter().filter(|file| !file.pad) {
        if let Err(error) = delete_output(
            &root,
            &canonical_root,
            directory,
            &file.path,
            !file.is_symlink(),
        ) {
            first_error.get_or_insert(error);
        }
    }
    first_error.map_or(Ok(()), Err)
}

fn delete_output(
    root: &Path,
    canonical_root: &Path,
    directory: Option<&str>,
    components: &[String],
    unlink: bool,
) -> io::Result<()> {
    let (name, parents) = components
        .split_last()
        .filter(|_| components.iter().all(|part| is_sanitized_component(part)))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "unsafe torrent file path"))?;
    let mut path = root.to_path_buf();
    for part in directory
        .into_iter()
        .chain(parents.iter().map(String::as_str))
    {
        path.push(part);
        match check_directory(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                path.pop();
                return prune_empty_parents(root, canonical_root, path);
            }
            Err(error) => return Err(error),
        }
    }

    if !unlink {
        return prune_empty_parents(root, canonical_root, path);
    }
    check_parent_containment(&path, canonical_root)?;
    path.push(name);
    match unlink_payload(&path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    path.pop();
    prune_empty_parents(root, canonical_root, path)
}

fn check_directory(path: &Path) -> io::Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt as _;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(io::ErrorKind::NotADirectory.into());
        }
    }
    if metadata.is_dir() {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::NotADirectory,
            format!("torrent output parent is not a directory: {path:?}"),
        ))
    }
}

fn unlink_payload(path: &Path) -> io::Result<()> {
    let file_type = fs::symlink_metadata(path)?.file_type();
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileTypeExt as _;
        if file_type.is_symlink_dir() {
            return fs::remove_dir(path);
        }
    }
    if file_type.is_file() || file_type.is_symlink() {
        fs::remove_file(path)
    } else {
        let kind = if file_type.is_dir() {
            io::ErrorKind::IsADirectory
        } else {
            io::ErrorKind::InvalidData
        };
        Err(io::Error::new(
            kind,
            format!("torrent output is not a file or symlink: {path:?}"),
        ))
    }
}

fn outside_save_root(path: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        format!("torrent output parent is outside the save root: {path:?}"),
    )
}

fn check_parent_containment(path: &Path, canonical_root: &Path) -> io::Result<()> {
    let resolved = path.canonicalize()?;
    if !resolved.starts_with(canonical_root) {
        return Err(outside_save_root(path));
    }
    Ok(())
}

fn prune_empty_parents(root: &Path, canonical_root: &Path, mut path: PathBuf) -> io::Result<()> {
    while path != root {
        if let Some(parent) = path.parent() {
            check_parent_containment(parent, canonical_root)?;
        }
        match fs::remove_dir(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::DirectoryNotEmpty => break,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        path.pop();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Seek as _;

    use nt_metainfo::builder::TorrentFormat;
    use nt_storage::create::{
        BuildInput, BuildOptions, CancellationToken, TorrentFile, build_torrent,
    };

    use super::*;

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
            next_id: 7,
            seeding_goals: Some(SeedingGoals {
                ratio_milli: Some(1500),
                ..SeedingGoals::default()
            }),
            torrents: vec![
                StoredTorrent {
                    id: TorrentId(3),
                    source: StoredSource::File {
                        path: "a.torrent".into(),
                    },
                    save_path: "/dl".into(),
                    save_scope: None,
                    paused: true,
                    preallocation: Some(Preallocation::Full),
                    limits: Limits {
                        upload: Some(0),
                        download: Some(1024),
                    },
                    seeding_override: Some(SeedingOverride::Inherited),
                    sequential: true,
                    verified_bytes: 12,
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
                    paused: false,
                    preallocation: None,
                    limits: Limits::default(),
                    seeding_override: Some(SeedingOverride::Custom(SeedingGoals::default())),
                    sequential: false,
                    verified_bytes: 0,
                    totals: StoredTotals::default(),
                    labels: Vec::new(),
                },
            ],
        };
        save_state(dir.path(), &state).unwrap();
        assert_eq!(load_state(dir.path()).unwrap(), state);
        std::fs::write(dir.path().join(STATE_FILE), b"{nope").unwrap();
        assert_eq!(load_state(dir.path()).unwrap(), StoredState::default());
        assert!(dir.path().join("torrents.json.corrupt").exists());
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
    fn valid_json_over_byte_limit_is_quarantined() {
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
        assert_eq!(load_state(dir.path()).unwrap(), StoredState::default());
        assert!(!path.exists());
        assert!(dir.path().join("torrents.json.corrupt").exists());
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
        assert_eq!(load_state(dir.path()).unwrap(), StoredState::default());
        assert!(dir.path().join("torrents.json.corrupt").exists());
    }

    #[test]
    fn old_state_loads_with_default_settings() {
        let dir = tempfile::tempdir().unwrap();
        let state = StoredState {
            version: VERSION,
            next_id: 2,
            seeding_goals: None,
            torrents: vec![StoredTorrent {
                id: TorrentId(1),
                source: StoredSource::Magnet {
                    uri: "magnet:?xt=urn:btih:x".into(),
                },
                save_path: "/dl".into(),
                save_scope: None,
                paused: false,
                preallocation: Some(Preallocation::Full),
                limits: Limits::default(),
                seeding_override: None,
                sequential: false,
                verified_bytes: 0,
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
    fn deletes_nested_payload_and_prunes_empty_parents_in_all_formats() {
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

            delete_content(&root, None, &meta).unwrap();
            assert!(!content.exists(), "{format:?}");
            assert!(root.is_dir());
            delete_content(&root, None, &meta).unwrap();
        }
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

        delete_content(dir.path(), None, &meta).unwrap();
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
        delete_content(dir.path(), None, &meta).unwrap();
        assert!(!payload.exists());

        fs::create_dir(&payload).unwrap();
        assert_eq!(
            delete_content(dir.path(), None, &meta).unwrap_err().kind(),
            io::ErrorKind::IsADirectory
        );
        assert!(payload.is_dir());
        fs::write(payload.join("user"), b"keep").unwrap();
        assert!(delete_content(dir.path(), None, &meta).is_err());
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
                delete_content(&root, None, &bad_name).unwrap_err().kind(),
                io::ErrorKind::InvalidInput,
            );

            let mut bad_path = meta.clone();
            bad_path.files[0].path = vec![hostile.into(), "..".into(), "keep".into()];
            fs::write(content.join("valid"), b"x").unwrap();
            assert_eq!(
                delete_content(&root, None, &bad_path).unwrap_err().kind(),
                io::ErrorKind::InvalidInput,
            );
            assert!(!content.join("valid").exists());
            assert_eq!(fs::read(&sentinel).unwrap(), b"keep");
            fs::create_dir_all(&content).unwrap();
        }
    }

    #[test]
    fn rejects_non_directory_parent_and_continues_deleting_other_files() {
        let dir = tempfile::tempdir().unwrap();
        let content = dir.path().join("torrent");
        fs::create_dir(&content).unwrap();
        fs::write(content.join("blocked"), b"keep").unwrap();
        fs::write(content.join("valid"), b"x").unwrap();
        let meta = multi_file(TorrentFormat::V1, &[&["blocked", "file"], &["valid"]]);
        assert_eq!(
            delete_content(dir.path(), None, &meta).unwrap_err().kind(),
            io::ErrorKind::NotADirectory,
        );
        assert_eq!(fs::read(content.join("blocked")).unwrap(), b"keep");
        assert!(!content.join("valid").exists());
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

        assert!(delete_content(&root, None, &meta).is_err());
        assert_eq!(fs::read_link(content.join("blocked")).unwrap(), outside);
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

        assert!(delete_content(&link.join(""), None, &meta).is_err());
        assert_eq!(fs::read_link(link).unwrap(), dir.path());
        assert_eq!(fs::read(content.join("file")).unwrap(), b"keep");
    }
}
