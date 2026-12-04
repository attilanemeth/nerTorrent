//! Read-only metainfo previews shared by the desktop and web UI.

use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};

use nt_api::FileIndex;
use nt_metainfo::Metainfo;
use serde::Serialize;
use tokio::sync::Semaphore;

use crate::{Error, Result};

/// The size limit for previewing a local or uploaded .torrent.
pub const MAX_TORRENT_BYTES: usize = 32 * 1024 * 1024;
static PREVIEW_WORKERS: Semaphore = Semaphore::const_new(2);

/// The file selection shown before adding a torrent.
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
}

/// One selectable metainfo entry.
#[derive(Debug, Serialize)]
pub struct PreviewFile {
    /// Original metainfo index, including any gaps left by padding.
    pub index: FileIndex,
    /// Sanitized path components relative to the save directory.
    pub path: Vec<String>,
    /// Length in bytes.
    pub size: u64,
}

impl From<Metainfo> for TorrentPreview {
    fn from(meta: Metainfo) -> Self {
        let total_size = meta.content_length();
        let multi = !meta.is_single_file();
        let files = meta
            .files
            .into_iter()
            .enumerate()
            .filter(|(_, file)| !file.pad)
            .map(|(index, file)| PreviewFile {
                index: FileIndex(index as u64),
                path: multi
                    .then(|| meta.name.clone())
                    .into_iter()
                    .chain(file.path)
                    .collect(),
                size: file.length,
            })
            .collect();
        Self {
            name: meta.name,
            total_size,
            info_hash: meta.info_hash.wire_id().to_hex(),
            files,
        }
    }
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
    let file = open_preview(path).map_err(|error| Error::new(error.to_string()))?;
    let metadata = file
        .metadata()
        .map_err(|error| Error::new(error.to_string()))?;
    if !metadata.is_file() {
        return Err(Error::new("Select a regular .torrent file."));
    }
    if metadata.len() > MAX_TORRENT_BYTES as u64 {
        return Err(too_large());
    }
    let mut bytes = Vec::new();
    file.take(MAX_TORRENT_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| Error::new(error.to_string()))?;
    Ok(bytes)
}

#[cfg(unix)]
fn open_preview(path: &Path) -> std::io::Result<File> {
    use rustix::fs::{Mode, OFlags, open};
    // A replacement FIFO between the metadata check and open must never hold a worker.
    Ok(open(
        path,
        OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )?
    .into())
}

#[cfg(not(unix))]
fn open_preview(path: &Path) -> std::io::Result<File> {
    File::open(path)
}

async fn on_worker<T: Send + 'static>(
    task: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    // Keep the worker slot through parsing even if the request disconnects.
    let permit = PREVIEW_WORKERS
        .try_acquire()
        .map_err(|_| Error::new("Torrent preview is busy. Try again."))?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        task()
    })
    .await
    .map_err(|error| Error::new(format!("Could not read torrent metadata: {error}")))?
}

/// Validates uploaded metainfo on a blocking worker, without adding a torrent.
pub async fn preview_torrent_bytes(bytes: Vec<u8>) -> Result<TorrentPreview> {
    on_worker(move || parse(&bytes).map(TorrentPreview::from)).await
}

/// Reads and validates a local .torrent on a blocking worker.
pub async fn preview_torrent_path(path: PathBuf) -> Result<TorrentPreview> {
    on_worker(move || parse(&read(&path)?).map(TorrentPreview::from)).await
}

/// Returns the exact input to add, provided its file indices still match the local preview.
pub async fn verified_torrent_bytes(path: PathBuf, info_hash: String) -> Result<Vec<u8>> {
    on_worker(move || {
        let bytes = read(&path)?;
        if parse(&bytes)?.info_hash.wire_id().to_hex() != info_hash {
            return Err(Error::new(
                "The torrent file changed. Reopen it to review the file list.",
            ));
        }
        Ok(bytes)
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn local_preview_validates_metainfo_and_its_size() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("local.torrent");
        let metainfo =
            b"d4:infod6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrstee";
        std::fs::write(&path, metainfo).unwrap();
        let preview = preview_torrent_path(path.clone()).await.unwrap();
        assert_eq!(preview.name, "x");
        assert_eq!(preview.total_size, 1);
        assert_eq!(preview.files[0].index, FileIndex(0));
        assert_eq!(preview.files[0].path, ["x"]);
        assert_eq!(
            verified_torrent_bytes(path.clone(), preview.info_hash)
                .await
                .unwrap(),
            metainfo
        );

        std::fs::write(&path, b"invalid").unwrap();
        let error = preview_torrent_path(path.clone()).await.unwrap_err();
        assert!(error.message.contains("not a valid torrent"));

        let large = File::create(&path).unwrap();
        large.set_len(MAX_TORRENT_BYTES as u64 + 1).unwrap();
        let error = preview_torrent_path(path).await.unwrap_err();
        assert_eq!(error, too_large());
    }

    #[cfg(unix)]
    #[test]
    fn rejects_a_fifo_without_waiting_for_a_writer() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pipe.torrent");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&path)
                .status()
                .unwrap()
                .success()
        );
        let (send, receive) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            // Exercise the nonblocking open used after the path check as well.
            assert!(!open_preview(&path).unwrap().metadata().unwrap().is_file());
            send.send(read(&path)).unwrap();
        });
        let error = receive
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("preview open blocked")
            .unwrap_err();
        assert_eq!(error.message, "Select a regular .torrent file.");
        worker.join().unwrap();
    }
}
