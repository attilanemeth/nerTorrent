use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use nt_engine::Engine;

use crate::{Error, Result, TorrentArgs};

/// Exports a torrent's metainfo as the bytes of a `.torrent` file.
///
/// The engine currently exports to a path. This operation stages the file in a private
/// temporary directory and reads it on a blocking worker. It requires a Tokio runtime.
/// Keep the operation running through completion even if the client disconnects, so its
/// staging directory can be removed after the engine finishes writing.
pub async fn save_torrent_bytes(engine: &Engine, args: TorrentArgs) -> Result<Vec<u8>> {
    let mut scratch = tokio::task::spawn_blocking(ScratchDir::create)
        .await
        .map_err(export_error)?
        .map_err(export_error)?;
    let path = scratch.path().join("export.torrent");
    // After sending the request, dropping the caller cannot cancel the engine's write. Keep
    // the directory private if the caller is dropped before the write has finished.
    scratch.keep = true;
    let result = engine.save_torrent(args.id, path.clone()).await;
    scratch.keep = false;
    tokio::task::spawn_blocking(move || {
        let bytes = result
            .map_err(Error::from)
            .and_then(|()| fs::read(path).map_err(export_error));
        scratch.clean_up();
        bytes
    })
    .await
    .map_err(export_error)?
}

fn export_error(error: impl std::fmt::Display) -> Error {
    Error::new(error.to_string())
}

pub(super) struct ScratchDir {
    path: Option<PathBuf>,
    keep: bool,
}

impl ScratchDir {
    pub(super) fn create() -> io::Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir();
        let builder = fs::DirBuilder::new();
        #[cfg(unix)]
        let builder = {
            use std::os::unix::fs::DirBuilderExt as _;
            let mut builder = builder;
            builder.mode(0o700);
            builder
        };
        for _ in 0..128 {
            let index = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = root.join(format!("ntops-{}-{index}", std::process::id()));
            match builder.create(&path) {
                Ok(()) => {
                    return Ok(Self {
                        path: Some(path),
                        keep: false,
                    });
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "cannot reserve an nt-ops temporary directory",
        ))
    }

    pub(super) fn path(&self) -> &Path {
        self.path
            .as_deref()
            .expect("temporary directory is still in use")
    }

    fn clean_up(mut self) {
        if let Some(path) = self.path.take() {
            let _ = fs::remove_dir_all(path);
        }
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        if self.keep {
            return;
        }
        if let Some(path) = self.path.take() {
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn_blocking(move || {
                    let _ = fs::remove_dir_all(path);
                });
            } else {
                let _ = fs::remove_dir_all(path);
            }
        }
    }
}
