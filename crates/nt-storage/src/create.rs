//! Create a torrent from local files with byte-bounded disk reads and parallel content hashing.
//!
//! Call this synchronous API from a blocking context. Keep the source files stable until it
//! returns. The progress callback runs on the caller's thread.
//!
//! ```no_run
//! use nt_storage::create::{BuildInput, BuildOptions, CancellationToken, build_torrent};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let created = build_torrent(
//!     BuildInput::Path("release".into()),
//!     BuildOptions::default(),
//!     &CancellationToken::default(),
//!     |progress| eprintln!("{}/{} bytes", progress.bytes_hashed, progress.total_bytes),
//! )?;
//! std::fs::write("release.torrent", created.torrent.bytes())?;
//! # Ok(())
//! # }
//! ```

mod input;
mod pipeline;
#[cfg(test)]
mod tests;

use std::io;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use nt_metainfo::builder::{
    BuildError as PlanError, BuildOptions as MetainfoOptions, BuiltTorrent,
};

const DEFAULT_MAX_HASH_WORKERS: usize = 8;
const MAX_HASH_WORKERS: usize = 64;

/// Mapping from a relative, component-wise torrent path to a local file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TorrentFile {
    /// UTF-8 components below the torrent's root directory.
    pub path: Vec<String>,
    /// Local path to read.
    pub source: PathBuf,
}

/// Content to include in the torrent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BuildInput {
    /// A file or recursively scanned directory. Its basename is the default torrent name.
    Path(PathBuf),
    /// An explicitly named multi-file torrent. Entries may be supplied in any order.
    Files {
        /// Default root directory name in the torrent.
        name: String,
        /// Torrent paths and their backing files.
        files: Vec<TorrentFile>,
    },
}

/// Filesystem, hashing and metainfo settings.
#[derive(Debug, Clone, Default)]
pub struct BuildOptions {
    /// Format, piece size, name override, trackers and other metainfo options.
    pub metainfo: MetainfoOptions,
    /// Reject symlinks encountered during traversal or at a supplied path's final component.
    /// By default those entries are skipped. Hidden entries are excluded before this check.
    pub reject_symlinks: bool,
    /// Ignore dot-prefixed torrent components below the selected root.
    pub ignore_hidden: bool,
    /// Worker limit. Defaults to available parallelism capped at eight. At most 64 are allowed.
    pub hash_workers: Option<NonZeroUsize>,
}

/// A progress sample counting real input bytes once, including for hybrid torrents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BuildProgress {
    /// Bytes whose content hashes have finished.
    pub bytes_hashed: u64,
    /// Total bytes of real content.
    pub total_bytes: u64,
}

/// A shared, one-way cancellation signal for torrent creation.
#[derive(Debug, Clone, Default)]
pub struct CancellationToken(Arc<AtomicBool>);

impl CancellationToken {
    /// Request cancellation. Clones refer to the same signal.
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Relaxed);
    }

    /// Whether cancellation was requested.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }

    fn check(&self) -> Result<(), BuildError> {
        if self.is_cancelled() {
            return Err(BuildError::Cancelled);
        }
        Ok(())
    }
}

/// A completed creation job.
#[derive(Debug)]
pub struct CreatedTorrent {
    /// Validated metainfo and its info hashes.
    pub torrent: BuiltTorrent,
    /// Number of hasher workers started (zero for empty content).
    pub hash_workers: usize,
}

/// Errors reported by the creation driver.
#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    /// Invalid metainfo input or failure assembling the generated torrent.
    #[error(transparent)]
    Metainfo(#[from] PlanError),
    /// Local filesystem operation failed.
    #[error("{path:?}: {source}")]
    Io {
        /// Affected local path.
        path: PathBuf,
        /// Underlying filesystem error.
        #[source]
        source: io::Error,
    },
    /// The symlink policy rejected an input.
    #[error("symlink excluded: {0:?}")]
    Symlink(PathBuf),
    /// A selected entry is neither a regular file nor a traversable directory.
    #[error("unsupported source file type: {0:?}")]
    FileType(PathBuf),
    /// The length or modification time changed after scanning.
    #[error("source file changed during build: {0:?}")]
    SourceChanged(PathBuf),
    /// Cancellation was requested.
    #[error("torrent build cancelled")]
    Cancelled,
    /// The worker count was above the supported limit.
    #[error("hash_workers exceeds {MAX_HASH_WORKERS}")]
    HashWorkers,
    /// The disk pool could not complete a read.
    #[error("disk pool unavailable")]
    DiskPool,
    /// The hasher pool could not complete a job.
    #[error("hasher pool unavailable")]
    HashPool,
}

/// Builds and validates a torrent from disk. Progress starts at zero after scanning and advances
/// in piece order. The callback can request cancellation. The driver checks between read chunks,
/// hash submissions and piece results. Submitted work finishes before the call returns.
///
/// Payloads queued for reading or hashing are limited to 64 MiB per build, or one piece for a
/// larger explicit piece size. A source of only empty files produces a zero-piece torrent.
///
/// # Errors
///
/// Returns an error if the inputs or options are invalid, filesystem work or hashing fails,
/// cancellation is requested, or the generated metadata fails validation.
pub fn build_torrent(
    input: BuildInput,
    options: BuildOptions,
    cancellation: &CancellationToken,
    mut progress: impl FnMut(BuildProgress),
) -> Result<CreatedTorrent, BuildError> {
    cancellation.check()?;
    let workers = options.hash_workers.map_or_else(
        || {
            std::thread::available_parallelism()
                .map_or(1, NonZeroUsize::get)
                .min(DEFAULT_MAX_HASH_WORKERS)
        },
        NonZeroUsize::get,
    );
    if workers > MAX_HASH_WORKERS {
        return Err(BuildError::HashWorkers);
    }
    let (plan, files) = input::scan(input, &options, cancellation)?;
    let mut sample = BuildProgress {
        bytes_hashed: 0,
        total_bytes: plan.content_bytes(),
    };
    cancellation.check()?;
    progress(sample);
    cancellation.check()?;

    let mut assembler = plan.assembler();
    let files: Arc<[_]> = files.into();
    let hash_workers = pipeline::hash(
        &plan,
        &files,
        workers,
        cancellation,
        &mut assembler,
        |bytes| {
            sample.bytes_hashed += bytes;
            progress(sample);
            cancellation.check()
        },
    )?;
    for file in files.iter() {
        cancellation.check()?;
        file.check_path()?;
    }
    let torrent = assembler.finish()?;
    cancellation.check()?;
    Ok(CreatedTorrent {
        torrent,
        hash_workers,
    })
}
