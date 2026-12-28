//! Paged file browsing and folder selection over verified metainfo.

use std::collections::{HashMap, hash_map::Entry};
use std::num::NonZeroU64;
use std::path::Path;
use std::sync::Arc;

use nt_api::command::{Command, CommandError, CommandErrorCode, FilePriority};
use nt_api::snapshot::{ContentReason, ContentWarning};
use nt_api::{FileIndex, FileStatus, TorrentId};
use nt_engine::Engine;
use nt_metainfo::{FileEntry, Metainfo, display_path};
use nt_storage::{bound::SaveDirectory, partial_file_path};
use serde::Serialize;
use tokio::sync::SemaphorePermit;

use crate::preview::{admit, file_findings, json_string_bytes, on_worker};
use crate::{GetFileChildrenArgs, GetFileStatusArgs, PreviewFolder, SetFolderPriorityArgs};

#[cfg(test)]
#[path = "tests/files.rs"]
mod tests;

const MAX_ROWS: usize = 100;
const MAX_PAGE_BYTES: usize = 256 * 1024;
// Includes field names, quotes and punctuation, a full hybrid hash and maximum-width counters.
const PAGE_OVERHEAD: usize = 256;
const ROW_OVERHEAD: usize = 192;

/// One child of the current folder.
#[derive(Debug, Serialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum FileBrowserEntry {
    /// A folder, including descendant counts across all pages.
    Folder {
        /// Display name of the folder.
        name: String,
        /// First selectable file inside the folder, in metainfo order.
        index: FileIndex,
        /// Number of leading components identifying the folder.
        folder_depth: usize,
        /// Number of selectable descendant files.
        files: usize,
        /// Combined length of the descendant files in bytes.
        size: u64,
    },
    /// A selectable file in the current folder.
    File {
        /// Original metainfo index.
        index: FileIndex,
        /// Display name of the file.
        name: String,
        /// File length in bytes.
        size: u64,
        /// Reason when the content check flagged this file.
        #[serde(skip_serializing_if = "Option::is_none")]
        flag: Option<ContentReason>,
    },
}

/// A bounded page of folder children in first metainfo occurrence order.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FileChildrenReply {
    /// Full verified hash, including both digests for a hybrid.
    pub info_hash: String,
    /// Number of selectable files in the torrent, across all folders.
    pub total_files: usize,
    /// Display components relative to the torrent root.
    pub path: Vec<String>,
    /// The current page of children.
    pub entries: Vec<FileBrowserEntry>,
    /// Opaque continuation, or `None` on the last page.
    pub next_cursor: Option<usize>,
}

/// Indexed progress and priority for the requested files.
#[derive(Debug, Serialize)]
pub struct FileStatusReply {
    /// The statuses in request order.
    pub files: Vec<FileStatus>,
}

type Result<T> = std::result::Result<T, CommandError>;

fn error(code: CommandErrorCode, message: impl Into<String>) -> CommandError {
    CommandError {
        code,
        message: message.into(),
        existing_id: None,
    }
}

fn invalid(message: &'static str) -> CommandError {
    error(CommandErrorCode::InvalidInput, message)
}

fn file_worker() -> Result<SemaphorePermit<'static>> {
    admit().map_err(|e| error(CommandErrorCode::Busy, e.message))
}

async fn project_on_worker<T: Send + 'static>(
    permit: SemaphorePermit<'static>,
    project: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    on_worker(permit, move || Ok(project()))
        .await
        .map_err(|e| error(CommandErrorCode::Internal, e.message))?
}

async fn verified_metainfo(
    engine: &Engine,
    id: TorrentId,
    expected_hash: Option<&str>,
) -> Result<Arc<Metainfo>> {
    let meta = engine
        .metainfo(id)
        .await?
        .ok_or_else(|| error(CommandErrorCode::Busy, "Torrent metadata is pending."))?;
    if expected_hash.is_some_and(|hash| meta.info_hash.to_string() != hash) {
        return Err(invalid("Stale torrent metadata. Reload the file list."));
    }
    Ok(meta)
}

pub(crate) fn selectable_file(meta: &Metainfo, index: FileIndex) -> Option<&FileEntry> {
    meta.files
        .get(usize::try_from(index.0).ok()?)
        .filter(|file| !file.pad)
}

pub(crate) fn folder_prefix<'a>(
    meta: &Metainfo,
    file: &'a FileEntry,
    depth: usize,
) -> Option<&'a [String]> {
    (!meta.is_single_file() && depth < file.path.len()).then(|| &file.path[..depth])
}

fn resolve_folder<'a>(meta: &'a Metainfo, folder: Option<&PreviewFolder>) -> Result<&'a [String]> {
    let Some(folder) = folder else { return Ok(&[]) };
    selectable_file(meta, folder.index)
        .filter(|file| !file.is_symlink())
        .ok_or_else(|| invalid("Invalid torrent folder."))?;
    if folder.folder_depth == 0 {
        return Ok(&[]);
    }
    let path = meta.storage_relative_path(folder.index.0 as usize);
    if folder.folder_depth >= path.len() {
        return Err(invalid("Invalid torrent folder."));
    }
    Ok(&path[..folder.folder_depth])
}

pub(crate) fn fits_priority_batch(count: usize) -> bool {
    const MAX_PRIORITY_BYTES: usize = 16 * 1024 * 1024;
    count <= nt_metainfo::MAX_FILES
        && count <= MAX_PRIORITY_BYTES / size_of::<(FileIndex, FilePriority)>()
}

fn page(
    meta: &Metainfo,
    folder: Option<&PreviewFolder>,
    cursor: usize,
) -> Result<FileChildrenReply> {
    let prefix = resolve_folder(meta, folder)?;
    if cursor != 0 && cursor >= meta.files.len() {
        return Err(invalid("Invalid file page cursor."));
    }
    let path: Vec<_> = prefix
        .iter()
        .map(|part| display_path(part).into_owned())
        .collect();
    let mut budget = MAX_PAGE_BYTES
        .checked_sub(
            PAGE_OVERHEAD
                + path
                    .iter()
                    .map(|part| json_string_bytes(part) + 1)
                    .sum::<usize>(),
        )
        .ok_or_else(|| invalid("The torrent folder path exceeds the page limit."))?;
    let mut total_files = 0;
    let mut entries = Vec::with_capacity(MAX_ROWS);
    let mut next_cursor = None;
    // Retain a slot for folders on this page so later, non-contiguous descendants can
    // contribute to their totals. Other folders only need a marker for their first occurrence.
    let mut folders = HashMap::<&str, Option<usize>>::new();
    for (raw, file) in meta.files.iter().enumerate() {
        if file.pad || file.is_symlink() {
            continue;
        }
        total_files += 1;
        let Some([name, rest @ ..]) = meta.storage_relative_path(raw).strip_prefix(prefix) else {
            continue;
        };
        let folder_slot = if rest.is_empty() {
            None
        } else {
            match folders.entry(name) {
                Entry::Occupied(entry) => {
                    if let Some(slot) = *entry.get()
                        && let FileBrowserEntry::Folder { files, size, .. } = &mut entries[slot]
                    {
                        *files += 1;
                        *size += file.length;
                    }
                    continue;
                }
                Entry::Vacant(entry) => Some(entry.insert(None)),
            }
        };
        if raw < cursor || next_cursor.is_some() {
            continue;
        }
        let name = display_path(name).into_owned();
        let cost = ROW_OVERHEAD + json_string_bytes(&name);
        if entries.len() == MAX_ROWS || cost > budget {
            if entries.is_empty() {
                return Err(invalid("A file entry exceeds the page limit."));
            }
            next_cursor = Some(raw);
            continue;
        }
        budget -= cost;
        let index = FileIndex(raw as u64);
        let size = file.length;
        entries.push(match folder_slot {
            Some(slot) => {
                *slot = Some(entries.len());
                FileBrowserEntry::Folder {
                    name,
                    index,
                    folder_depth: prefix.len() + 1,
                    files: 1,
                    size,
                }
            }
            None => FileBrowserEntry::File {
                index,
                name,
                size,
                flag: None,
            },
        });
    }
    Ok(FileChildrenReply {
        info_hash: meta.info_hash.to_string(),
        total_files,
        path,
        entries,
        next_cursor,
    })
}

fn page_flags(meta: &Metainfo, warning: ContentWarning, entries: &mut [FileBrowserEntry]) {
    if warning.flagged_files as usize <= warning.samples.len() {
        for entry in entries {
            if let FileBrowserEntry::File { index, flag, .. } = entry {
                *flag = warning
                    .samples
                    .iter()
                    .find(|sample| sample.index == *index)
                    .map(|s| s.reason);
            }
        }
        return;
    }
    // Only keep findings for this page. A torrent whose warning fit in the cached samples
    // needs no additional inspection of its filenames.
    let mut visible: HashMap<_, _> = entries
        .iter_mut()
        .filter_map(|entry| match entry {
            FileBrowserEntry::File { index, flag, .. } => Some((*index, flag)),
            FileBrowserEntry::Folder { .. } => None,
        })
        .collect();
    if !visible.is_empty() {
        file_findings(meta, |index, reason| {
            if let Some(flag) = visible.get_mut(&index) {
                **flag = Some(reason);
            }
        });
    }
}

/// Projects the immediate children and aggregates descendant sizes on a bounded worker.
pub async fn get_file_children(
    engine: &Engine,
    args: GetFileChildrenArgs,
) -> Result<FileChildrenReply> {
    let permit = file_worker()?;
    let meta = verified_metainfo(engine, args.id, args.info_hash.as_deref()).await?;
    let (detail, _) = engine.detail_tables(args.id, Default::default(), 0).await?;
    project_on_worker(permit, move || {
        let mut reply = page(&meta, args.folder.as_ref(), args.cursor.unwrap_or(0))?;
        if let Some(warning) = detail.content_warning {
            page_flags(&meta, warning, &mut reply.entries);
        }
        Ok(reply)
    })
    .await
}

/// Checks the catalog identity and samples only the requested file indices.
pub async fn get_file_status(engine: &Engine, args: GetFileStatusArgs) -> Result<FileStatusReply> {
    verified_metainfo(engine, args.id, Some(&args.info_hash)).await?;
    Ok(FileStatusReply {
        files: engine.file_status(args.id, args.indices).await?,
    })
}

fn folder_priorities(
    meta: &Metainfo,
    folder: &PreviewFolder,
    priority: FilePriority,
) -> Result<Vec<(FileIndex, FilePriority)>> {
    let prefix = resolve_folder(meta, Some(folder))?;
    let indices = meta.files.iter().enumerate().filter_map(|(index, file)| {
        let path = meta.storage_relative_path(index);
        (!file.pad && !file.is_symlink() && path.len() > prefix.len() && path.starts_with(prefix))
            .then_some(FileIndex(index as u64))
    });
    let count = indices.clone().count();
    if !fits_priority_batch(count) {
        return Err(invalid(
            "Folder selection exceeds the priority batch limit.",
        ));
    }
    let mut files = Vec::with_capacity(count);
    files.extend(indices.map(|index| (index, priority)));
    Ok(files)
}

/// Expands a folder on a bounded worker and submits one file-priority batch.
pub async fn set_folder_priority(engine: &Engine, args: SetFolderPriorityArgs) -> Result<()> {
    let permit = file_worker()?;
    let meta = verified_metainfo(engine, args.id, Some(&args.info_hash)).await?;
    let files = project_on_worker(permit, move || {
        folder_priorities(&meta, &args.folder, args.priority)
    })
    .await?;
    engine
        .command(Command::SetFilePriorities { id: args.id, files })
        .await?;
    Ok(())
}

/// Returns the physical storage-relative path of a verified file eligible for desktop Open.
/// The desktop must still resolve it against the current save path on disk.
pub async fn file_path_for_open(
    engine: &Engine,
    id: TorrentId,
    index: FileIndex,
    confirmed: bool,
) -> Result<String> {
    let meta = verified_metainfo(engine, id, None).await?;
    let file = selectable_file(&meta, index)
        .filter(|file| !file.is_symlink())
        .ok_or_else(|| invalid("File not found"))?;
    let status = engine.file_status(id, vec![index]).await?;
    if status[0].downloaded < file.length {
        return Err(error(
            CommandErrorCode::InvalidState,
            "The file is not fully downloaded yet",
        ));
    }
    let length = file.length;
    let relative_path = meta.storage_file_path(index.0 as usize).join("/");
    let root = engine
        .snapshot()
        .torrents
        .get(&id)
        .ok_or_else(|| invalid("Torrent not found"))?
        .row
        .save_path
        .clone();
    let permit = file_worker()?;
    project_on_worker(permit, move || {
        if !confirmed {
            let mut flagged = false;
            file_findings(&meta, |candidate, _| flagged |= candidate == index);
            if flagged {
                return Err(invalid("This file was flagged as suspicious"));
            }
        }
        let inspect_error = |cause| {
            error(
                CommandErrorCode::Io,
                format!("Cannot inspect file: {cause}"),
            )
        };
        let directory = SaveDirectory::open_within(&root, None, false).map_err(inspect_error)?;
        let partial = partial_file_path(Path::new(&relative_path));
        let normal_stat = directory
            .stat(Path::new(&relative_path))
            .map_err(inspect_error)?;
        let partial_stat = directory.stat(&partial).map_err(inspect_error)?;
        let (path, stat) = match (normal_stat, partial_stat) {
            (Some(stat), None) => (relative_path, stat),
            (None, Some(stat)) => (partial.to_string_lossy().into_owned(), stat),
            (Some(_), Some(_)) => {
                return Err(error(
                    CommandErrorCode::InvalidState,
                    "Both the normal and partial file exist",
                ));
            }
            (None, None) => return Err(invalid("File not found")),
        };
        if stat.len != length {
            return Err(error(
                CommandErrorCode::InvalidState,
                "The file length changed; verify it again before opening",
            ));
        }
        Ok(path)
    })
    .await
}

/// Supported playback format and its estimated rate for the engine's read-ahead window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MediaType {
    /// Lowercase filename extension, without the dot.
    pub extension: &'static str,
    /// HTTP content type.
    pub mime: &'static str,
    /// Read-ahead estimate in bytes per second.
    pub bytes_per_sec: NonZeroU64,
}

impl MediaType {
    const fn video(extension: &'static str, mime: &'static str) -> Self {
        Self {
            extension,
            mime,
            bytes_per_sec: NonZeroU64::new(4 * 1024 * 1024).expect("positive video rate"),
        }
    }

    const fn audio(extension: &'static str, mime: &'static str) -> Self {
        Self {
            extension,
            mime,
            bytes_per_sec: NonZeroU64::new(256 * 1024).expect("positive audio rate"),
        }
    }
}

/// All supported playback extensions and their associated streaming metadata.
pub const MEDIA_TYPES: &[MediaType] = &[
    MediaType::video("mkv", "video/matroska"),
    MediaType::video("mp4", "video/mp4"),
    MediaType::video("avi", "video/x-msvideo"),
    MediaType::video("mov", "video/quicktime"),
    MediaType::video("wmv", "video/x-ms-wmv"),
    MediaType::video("m4v", "video/mp4"),
    MediaType::video("ts", "video/mp2t"),
    MediaType::video("m2ts", "video/mp2t"),
    MediaType::video("webm", "video/webm"),
    MediaType::video("mpg", "video/mpeg"),
    MediaType::video("mpeg", "video/mpeg"),
    MediaType::video("flv", "video/x-flv"),
    MediaType::audio("mp3", "audio/mpeg"),
    MediaType::audio("flac", "audio/flac"),
    MediaType::audio("m4a", "audio/mp4"),
    MediaType::audio("aac", "audio/aac"),
    MediaType::audio("ogg", "audio/ogg"),
    MediaType::audio("opus", "audio/ogg"),
    MediaType::audio("wav", "audio/wav"),
];

/// Verified metadata and current file selection for a playable file.
#[derive(Debug)]
pub struct PlaybackCandidate {
    /// Metainfo index.
    pub index: FileIndex,
    /// File length in bytes.
    pub length: u64,
    /// Supported playback format.
    pub media: MediaType,
    /// Display path with any invisible characters made visible.
    pub visible_file_path: String,
    /// Finding from the same classifier used by desktop Open.
    pub content_reason: Option<ContentReason>,
    /// The file needs to be selected before reading it.
    pub skipped: bool,
}

/// A selection from the full verified metainfo.
#[derive(Debug)]
pub struct PlaybackCandidates {
    /// Full hash, with both digests for a hybrid.
    pub info_hash: String,
    /// Number of playable files matching the selection.
    pub count: usize,
    /// Candidate details when the selection identifies exactly one file.
    pub candidate: Option<PlaybackCandidate>,
}

fn playable_file(meta: &Metainfo, index: FileIndex) -> Option<(&FileEntry, MediaType)> {
    let file = selectable_file(meta, index).filter(|file| file.length > 0 && !file.is_symlink())?;
    let (stem, extension) = meta
        .storage_relative_path(index.0 as usize)
        .last()?
        .rsplit_once('.')?;
    let media = MEDIA_TYPES
        .iter()
        .find(|media| !stem.is_empty() && extension.eq_ignore_ascii_case(media.extension))?;
    Some((file, *media))
}

/// Checks a file for desktop playback, or counts playable files across the full torrent.
///
/// The returned skip state and content finding are inputs to the caller's confirmation step.
/// A partially downloaded file can be a candidate.
pub async fn playback_candidate(
    engine: &Engine,
    id: TorrentId,
    expected_hash: Option<&str>,
    index: Option<FileIndex>,
) -> Result<PlaybackCandidates> {
    let permit = file_worker()?;
    let meta = verified_metainfo(engine, id, expected_hash).await?;
    let snapshot = engine.snapshot();
    let row = &snapshot
        .torrents
        .get(&id)
        .ok_or_else(|| error(CommandErrorCode::NotFound, "Torrent not found."))?
        .row;
    if row.awaiting_file_selection {
        return Err(error(
            CommandErrorCode::Busy,
            "Torrent file selection is pending.",
        ));
    }
    let (info_hash, count, mut candidate) =
        project_on_worker(permit, move || project_playback(&meta, index)).await?;
    if let Some(file) = &mut candidate {
        let statuses = engine.file_status(id, vec![file.index]).await?;
        let status = statuses.first().ok_or_else(|| invalid("File not found."))?;
        file.skipped = status.priority == FilePriority::Skip;
    }
    Ok(PlaybackCandidates {
        info_hash,
        count,
        candidate,
    })
}

fn project_playback(
    meta: &Metainfo,
    index: Option<FileIndex>,
) -> Result<(String, usize, Option<PlaybackCandidate>)> {
    let info_hash = meta.info_hash.to_string();
    let (count, index) = if let Some(index) = index {
        (1, index)
    } else {
        let mut count = 0;
        let mut only = FileIndex(0);
        for i in 0..meta.files.len() {
            let index = FileIndex(i as u64);
            if playable_file(meta, index).is_some() {
                count += 1;
                only = index;
            }
        }
        if count != 1 {
            return Ok((info_hash, count, None));
        }
        (count, only)
    };
    let (file, media) = playable_file(meta, index)
        .ok_or_else(|| invalid("This file is unavailable for playback."))?;
    let mut content_reason = None;
    file_findings(meta, |candidate, reason| {
        if candidate == index {
            content_reason = Some(reason);
        }
    });
    let relative_path = meta.storage_file_path(index.0 as usize).join("/");
    let candidate = PlaybackCandidate {
        index,
        length: file.length,
        media,
        visible_file_path: display_path(&relative_path).into_owned(),
        content_reason,
        skipped: false,
    };
    Ok((info_hash, count, Some(candidate)))
}
