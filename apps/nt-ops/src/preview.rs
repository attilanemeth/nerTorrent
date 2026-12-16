//! Read-only metainfo previews shared by the desktop and web UI.

use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};

use nt_api::FileIndex;
use nt_api::command::FilePriority;
use nt_api::snapshot::{ContentReason, ContentRisk, FileSnapshot, Progress};
use nt_engine::Engine;
use nt_metainfo::{FileEntry, Metainfo, display_path};
use serde::Serialize;
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::{Error, MagnetFilesArgs, PreviewPageArgs, Result};

mod content;
mod selection;

pub use content::PreviewContentWarning;
use content::{Flag, PreviewContent};

pub use selection::magnet_selection_policy;
pub(crate) use selection::{CompactSelection, magnet_priorities};
pub use selection::{
    PreviewFolderSummary, PreviewSelectionSummary, magnet_selection_summary, prepare_local_torrent,
    prepare_torrent_upload, torrent_selection_summary_bytes, torrent_selection_summary_path,
};

/// The size limit for previewing a local or uploaded .torrent.
pub const MAX_TORRENT_BYTES: usize = 32 * 1024 * 1024;
static PREVIEW_WORKERS: Semaphore = Semaphore::const_new(2);

/// Complete preview in the legacy wire format.
#[derive(Debug, Serialize)]
pub struct TorrentPreview {
    /// Name from the metainfo.
    pub name: String,
    /// Payload size in bytes, excluding padding.
    pub total_size: u64,
    /// Info hash used by the desktop to verify that the local file still matches the preview.
    pub info_hash: String,
    /// Selectable files in metainfo order, excluding padding.
    pub files: Vec<PreviewFile>,
    /// Warning for the entire torrent, when any file is flagged.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_warning: Option<PreviewContentWarning>,
}

/// One selectable metainfo entry.
#[derive(Debug, Serialize)]
pub struct PreviewFile {
    /// Original metainfo index, including any gaps left by padding.
    pub index: FileIndex,
    /// Sanitized path components. Paged rows are relative to the torrent name.
    /// Legacy rows are relative to the save directory.
    pub path: Vec<String>,
    /// Length in bytes.
    pub size: u64,
    /// Original path with spoofing characters made visible, when needed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub display_path: Option<Vec<String>>,
    /// Reason this file was flagged.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flag: Option<ContentReason>,
    /// Severity of the finding.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub risk: Option<ContentRisk>,
}

/// Maximum file rows returned by a preview.
pub const MAX_PREVIEW_ROWS: usize = 120;
/// Maximum serialized JSON bytes returned by a preview.
pub const MAX_PREVIEW_BYTES: usize = 256 * 1024;
// Field names and punctuation, a full hybrid hash, and maximum-width counters and cursor.
const PAGE_ENVELOPE_BYTES: usize = 384;
// Field names and punctuation plus 20 digits each for the quoted index and the size.
const ROW_BYTES: usize = 72;
// Legacy magnet rows also carry downloaded bytes, progress, and priority.
const SNAPSHOT_ROW_BYTES: usize = 160;
const MAX_FILTER_BYTES: usize = 1024;
const CHANGED: &str = "The torrent metadata changed. Reopen it to review the file list.";
const PAGED_REQUIRED: &str = "Paged preview required for this torrent.";

/// A bounded preview with paths relative to the torrent name.
#[derive(Debug, Serialize)]
pub struct TorrentPreviewPage {
    /// Display name, also the leaf label for a single-file torrent.
    pub name: String,
    /// Whether the sole file is stored directly under the destination.
    pub single_file: bool,
    /// Verified info hash, including both digests for a hybrid.
    pub info_hash: String,
    /// Whole-torrent payload bytes, independent of filters.
    pub total_size: u64,
    /// Whole-torrent selectable file count, independent of filters.
    pub files_total: usize,
    /// This page's selectable entries in metainfo order.
    pub files: Vec<PreviewFile>,
    /// Warning for the entire torrent, when any file is flagged.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_warning: Option<PreviewContentWarning>,
    /// First matching raw metainfo index on the next page, if any.
    pub next_cursor: Option<FileIndex>,
}

/// Local and uploaded preview response, selected by the request mode.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum TorrentPreviewReply {
    /// Legacy complete preview, when it fits the budget.
    Legacy(TorrentPreview),
    /// A page of root-relative entries.
    Page(TorrentPreviewPage),
}

/// Held magnet response, selected by the request mode.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum MagnetFilesReply {
    /// Legacy complete detail rows, when they fit the budget.
    Legacy(Vec<FileSnapshot>),
    /// Legacy detail rows with an accompanying whole-torrent warning.
    LegacyWarning {
        /// Full file list in legacy row format.
        files: Vec<FileSnapshot>,
        /// Whole-torrent warning.
        content_warning: PreviewContentWarning,
    },
    /// A page of root-relative entries.
    Page(TorrentPreviewPage),
}

pub(crate) fn json_string_bytes(part: &str) -> usize {
    // Quotes plus a conservative six-byte JSON escape for each input byte.
    part.len().saturating_mul(6).saturating_add(2)
}

pub(crate) fn file_findings(meta: &Metainfo, mut visit: impl FnMut(FileIndex, ContentReason)) {
    content::flags(meta, |index, flag| {
        visit(FileIndex(index as u64), flag.reason)
    });
}

fn component_cost(cost: usize, part: &str) -> Option<usize> {
    cost.checked_add(json_string_bytes(part).checked_add(1)?)
}

fn envelope(meta: &Metainfo) -> Option<usize> {
    component_cost(PAGE_ENVELOPE_BYTES, &meta.name)
}

fn path_cost(path: &[String], base: usize) -> Option<usize> {
    path.iter()
        .try_fold(base, |cost, part| component_cost(cost, part))
}

fn spoofed(flag: Option<Flag>) -> bool {
    flag.is_some_and(|flag| flag.reason == ContentReason::SpoofedName)
}

fn display_components<'a>(
    path: &'a [String],
    root: Option<&'a str>,
) -> impl Iterator<Item = std::borrow::Cow<'a, str>> {
    root.into_iter()
        .chain(path.iter().map(String::as_str))
        .map(display_path)
}

fn row_cost(
    path: &[String],
    root: Option<&str>,
    base: usize,
    flag: Option<Flag>,
    magnet: bool,
) -> Option<usize> {
    let extra = usize::from(flag.is_some()) * 72;
    let base = base.checked_add(extra)?;
    let base = if spoofed(flag) {
        display_components(path, root)
            .try_fold(base + 20, |cost, part| component_cost(cost, &part))?
    } else {
        base
    };
    if magnet && spoofed(flag) {
        return Some(base);
    }
    let base = root.map_or(Some(base), |name| component_cost(base, name))?;
    path_cost(path, base)
}

fn relative_path<'a>(meta: &Metainfo, file: &'a FileEntry) -> &'a [String] {
    if meta.is_single_file() {
        &[]
    } else {
        &file.path
    }
}

fn display_matches(
    path: &[String],
    root: Option<&str>,
    flag: Option<Flag>,
    query: &str,
    scratch: &mut String,
) -> bool {
    if query.is_empty() {
        return true;
    }
    for display in [false, true] {
        if display && !spoofed(flag) {
            break;
        }
        scratch.clear();
        for (i, part) in root
            .into_iter()
            .chain(path.iter().map(String::as_str))
            .enumerate()
        {
            if i != 0 {
                scratch.push('/');
            }
            if display {
                scratch.extend(display_path(part).chars().flat_map(char::to_lowercase));
            } else {
                scratch.extend(part.chars().flat_map(char::to_lowercase));
            }
        }
        if scratch.contains(query) {
            return true;
        }
    }
    false
}

fn verify_hash(meta: &Metainfo, hash: &str) -> Result<()> {
    if meta.info_hash.to_string() != hash {
        return Err(Error::new(CHANGED));
    }
    Ok(())
}

impl TorrentPreviewPage {
    /// Projects a page under the server's row and JSON budgets.
    ///
    /// # Errors
    /// The cursor or filter is invalid, the hash differs, or one row cannot fit.
    pub fn project(meta: &Metainfo, args: PreviewPageArgs) -> Result<Self> {
        Self::project_with(meta, args, MAX_PREVIEW_BYTES, |index, path, size| {
            PreviewFile {
                index,
                path: path.to_vec(),
                size,
                display_path: None,
                flag: None,
                risk: None,
            }
        })
    }

    fn project_with(
        meta: &Metainfo,
        args: PreviewPageArgs,
        budget: usize,
        mut make_row: impl FnMut(FileIndex, &[String], u64) -> PreviewFile,
    ) -> Result<Self> {
        let info_hash = meta.info_hash.to_string();
        if args
            .info_hash
            .as_ref()
            .is_some_and(|hash| *hash != info_hash)
        {
            return Err(Error::new(CHANGED));
        }
        let start = match args.cursor {
            None => 0,
            Some(cursor) => {
                if args.info_hash.is_none() {
                    return Err(Error::new(
                        "A preview cursor requires the first page's info hash.",
                    ));
                }
                cursor
                    .parse::<usize>()
                    .ok()
                    .filter(|&i| i < meta.files.len() && cursor.bytes().all(|b| b.is_ascii_digit()))
                    .ok_or_else(|| Error::new("Invalid preview cursor."))?
            }
        };
        let filter = args.filter.as_deref().unwrap_or_default();
        if filter.len() > MAX_FILTER_BYTES {
            return Err(Error::new("File filter exceeds 1024 bytes."));
        }
        let query = filter
            .trim()
            .chars()
            .flat_map(char::to_lowercase)
            .collect::<String>();
        let content = PreviewContent::new(meta);
        let mut scratch = String::new();
        let mut remaining = envelope(meta)
            .and_then(|bytes| bytes.checked_add(content.warning_bytes()))
            .and_then(|bytes| budget.checked_sub(bytes))
            .ok_or_else(|| Error::new("Torrent preview name exceeds the page budget."))?;
        let mut files = Vec::with_capacity(MAX_PREVIEW_ROWS.min(meta.files.len() - start));
        let mut next_cursor = None;
        for (offset, file) in meta.files[start..].iter().enumerate() {
            if file.pad {
                continue;
            }
            let path = relative_path(meta, file);
            let index = FileIndex((start + offset) as u64);
            let flag = content.flag(index);
            let root = path.is_empty().then_some(meta.name.as_str());
            if !display_matches(path, root, flag, &query, &mut scratch) {
                continue;
            }
            let room = row_cost(path, root, ROW_BYTES, flag, false)
                .and_then(|cost| remaining.checked_sub(cost));
            if let Some(room) = room.filter(|_| files.len() < MAX_PREVIEW_ROWS) {
                remaining = room;
                let mut row = make_row(index, path, file.length);
                if let Some(flag) = flag {
                    row.flag = Some(flag.reason);
                    row.risk = Some(flag.risk);
                    if spoofed(Some(flag)) {
                        row.display_path = Some(
                            display_components(path, root)
                                .map(|part| part.into_owned())
                                .collect(),
                        );
                    }
                }
                files.push(row);
            } else if files.is_empty() {
                return Err(Error::new(
                    "A file path exceeds the torrent preview page budget.",
                ));
            } else {
                next_cursor = Some(index);
                break;
            }
        }
        let (files_total, total_size) = selectable(meta)
            .fold((0, 0), |(count, size), (_, file)| {
                (count + 1, size + file.length)
            });
        Ok(Self {
            name: meta.name.clone(),
            single_file: meta.is_single_file(),
            info_hash,
            total_size,
            files_total,
            files,
            content_warning: content.warning,
            next_cursor,
        })
    }
}

fn selectable(meta: &Metainfo) -> impl Iterator<Item = (FileIndex, &FileEntry)> {
    meta.files
        .iter()
        .enumerate()
        .filter_map(|(i, file)| (!file.pad).then_some((FileIndex(i as u64), file)))
}

// Legacy responses repeat the root in every row. Preflight the complete projection.
fn legacy_count(meta: &Metainfo, content: &PreviewContent, magnet: bool) -> Result<usize> {
    let overflow = || Error::new(PAGED_REQUIRED);
    let mut remaining = envelope(meta)
        .and_then(|bytes| bytes.checked_add(content.warning_bytes()))
        .and_then(|bytes| MAX_PREVIEW_BYTES.checked_sub(bytes))
        .ok_or_else(overflow)?;
    let base = if magnet {
        SNAPSHOT_ROW_BYTES
    } else {
        ROW_BYTES
    };
    let mut count = 0;
    for (index, file) in selectable(meta) {
        if count == MAX_PREVIEW_ROWS {
            return Err(overflow());
        }
        remaining = row_cost(
            relative_path(meta, file),
            Some(&meta.name),
            base,
            content.flag(index),
            magnet,
        )
        .and_then(|bytes| remaining.checked_sub(bytes))
        .ok_or_else(overflow)?;
        count += 1;
    }
    Ok(count)
}

fn torrent_preview(meta: &Metainfo, page: Option<PreviewPageArgs>) -> Result<TorrentPreviewReply> {
    if let Some(args) = page {
        return TorrentPreviewPage::project(meta, args).map(TorrentPreviewReply::Page);
    }
    let content = PreviewContent::new(meta);
    let count = legacy_count(meta, &content, false)?;
    let mut files = Vec::with_capacity(count);
    files.extend(selectable(meta).map(|(index, file)| {
        let path = relative_path(meta, file);
        let flag = content.flag(index);
        PreviewFile {
            index,
            path: std::iter::once(meta.name.clone())
                .chain(path.iter().cloned())
                .collect(),
            size: file.length,
            display_path: spoofed(flag).then(|| {
                display_components(path, Some(&meta.name))
                    .map(|part| part.into_owned())
                    .collect()
            }),
            flag: flag.map(|flag| flag.reason),
            risk: flag.map(|flag| flag.risk),
        }
    }));
    Ok(TorrentPreviewReply::Legacy(TorrentPreview {
        name: meta.name.clone(),
        total_size: meta.content_length(),
        info_hash: meta.info_hash.wire_id().to_hex(),
        files,
        content_warning: content.warning,
    }))
}

fn legacy_magnet(meta: &Metainfo) -> Result<MagnetFilesReply> {
    let content = PreviewContent::new(meta);
    let count = legacy_count(meta, &content, true)?;
    let mut files = Vec::with_capacity(count);
    files.extend(selectable(meta).map(|(index, file)| FileSnapshot {
        index,
        path: if spoofed(content.flag(index)) {
            display_components(relative_path(meta, file), Some(&meta.name))
                .map(|part| part.into_owned())
                .collect::<Vec<_>>()
                .join("/")
        } else if meta.is_single_file() {
            meta.name.clone()
        } else {
            format!("{}/{}", meta.name, file.path.join("/"))
        },
        size: file.length,
        downloaded: 0,
        progress: if file.length == 0 {
            Progress::COMPLETE
        } else {
            Progress::ZERO
        },
        priority: FilePriority::Normal,
        flag: content.flag(index).map(|flag| flag.reason),
    }));
    Ok(match content.warning {
        Some(content_warning) => MagnetFilesReply::LegacyWarning {
            files,
            content_warning,
        },
        None => MagnetFilesReply::Legacy(files),
    })
}

fn too_large() -> Error {
    Error::new("Torrent file exceeds 32 MiB.")
}

fn parse(bytes: &[u8]) -> Result<Metainfo> {
    if bytes.len() > MAX_TORRENT_BYTES {
        return Err(too_large());
    }
    Metainfo::from_bytes(bytes).map_err(|error| Error::new(format!("not a valid torrent: {error}")))
}

fn read(path: &Path) -> Result<Vec<u8>> {
    if !path
        .metadata()
        .map_err(|error| Error::new(error.to_string()))?
        .is_file()
    {
        return Err(Error::new("Select a regular .torrent file."));
    }
    let mut file = open_preview(path, true).map_err(|error| Error::new(error.to_string()))?;
    let metadata = file
        .metadata()
        .map_err(|error| Error::new(error.to_string()))?;
    if !metadata.is_file() {
        return Err(Error::new("Select a regular .torrent file."));
    }
    if metadata.len() > MAX_TORRENT_BYTES as u64 {
        return Err(too_large());
    }
    read_capped(&mut file).map_err(|error| Error::new(error.to_string()))
}

/// Reads at most the metainfo limit plus one byte to detect growth past the limit.
pub(crate) fn read_capped(file: &mut File) -> std::io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    file.take(MAX_TORRENT_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    Ok(bytes)
}

#[cfg(unix)]
pub(crate) fn open_preview(path: &Path, follow_links: bool) -> std::io::Result<File> {
    use rustix::fs::{Mode, OFlags, open};
    // A replacement FIFO between the metadata check and open must never hold a worker.
    let mut flags = OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC;
    if !follow_links {
        flags |= OFlags::NOFOLLOW;
    }
    Ok(open(path, flags, Mode::empty())?.into())
}

#[cfg(windows)]
pub(crate) fn open_preview(path: &Path, follow_links: bool) -> std::io::Result<File> {
    use std::os::windows::fs::OpenOptionsExt;
    // FILE_FLAG_OPEN_REPARSE_POINT opens a link itself, so the regular-file check rejects it.
    const OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    File::options()
        .read(true)
        .custom_flags(if follow_links { 0 } else { OPEN_REPARSE_POINT })
        .open(path)
}

#[cfg(not(any(unix, windows)))]
pub(crate) fn open_preview(path: &Path, _follow_links: bool) -> std::io::Result<File> {
    File::open(path)
}

pub(crate) fn admit() -> Result<SemaphorePermit<'static>> {
    PREVIEW_WORKERS
        .try_acquire()
        .map_err(|_| Error::new("Torrent preview is busy. Try again."))
}

pub(crate) async fn on_worker<T: Send + 'static>(
    permit: SemaphorePermit<'static>,
    task: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    // Keep the worker slot through parsing even if the request disconnects.
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        task()
    })
    .await
    .map_err(|error| Error::new(format!("Could not read torrent metadata: {error}")))?
}

/// Validates uploaded metainfo on a blocking worker, without adding a torrent.
pub async fn preview_torrent_bytes(
    bytes: Vec<u8>,
    page: Option<PreviewPageArgs>,
) -> Result<TorrentPreviewReply> {
    on_worker(admit()?, move || torrent_preview(&parse(&bytes)?, page)).await
}

/// Reads and validates a local .torrent on a blocking worker.
pub async fn preview_torrent_path(
    path: PathBuf,
    page: Option<PreviewPageArgs>,
) -> Result<TorrentPreviewReply> {
    on_worker(admit()?, move || {
        torrent_preview(&parse(&read(&path)?)?, page)
    })
    .await
}

/// Reads the held magnet's published metainfo and projects it on the preview worker.
pub async fn get_magnet_files(engine: &Engine, args: MagnetFilesArgs) -> Result<MagnetFilesReply> {
    let permit = admit()?;
    let Some(meta) = engine.held_magnet_metainfo(args.id).await? else {
        return if args.page.is_none() {
            Ok(MagnetFilesReply::Legacy(Vec::new()))
        } else {
            Err(Error::new("Magnet metadata is still pending."))
        };
    };
    on_worker(permit, move || magnet_preview(&meta, args.page)).await
}

fn magnet_preview(meta: &Metainfo, page: Option<PreviewPageArgs>) -> Result<MagnetFilesReply> {
    match page {
        Some(args) => TorrentPreviewPage::project(meta, args).map(MagnetFilesReply::Page),
        None => legacy_magnet(meta),
    }
}

#[cfg(test)]
mod tests;
