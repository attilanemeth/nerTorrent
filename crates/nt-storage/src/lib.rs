//! Storage trait, pread/pwrite backend, store buffer, file handle pool, disk thread pool.
//!
//! Everything here is synchronous and meant to run on dedicated `std::thread`s ([`DiskPool`]);
//! the only async-flavoured piece is [`StoreBuffer::reserve`], which needs just
//! `tokio::sync::Semaphore` (no runtime is required by this crate's logic).
//!
//! On Linux, whole-piece verification jobs request sequential readahead before
//! the first verification read on each payload descriptor. Uploads use the regular
//! read path. Cached descriptors keep their advice until they close. macOS uses OS
//! defaults because rustix 1.1.6 has no safe `F_RDAHEAD` wrapper, and other platforms
//! use OS defaults as well.
//!
//! BEP 47 symlinks are virtual by default. Bound storage can reserve and
//! explicitly create validated links. They occupy no piece data.

#![forbid(unsafe_code)]

#[cfg(not(any(unix, windows)))]
compile_error!("nt-storage supports only unix and windows targets");

#[cfg(feature = "bench-counters")]
pub mod bench_counters;
pub mod bound;
pub mod create;
mod disk_pool;
mod file_pool;
mod file_storage;
mod layout;
mod piece_write;
#[cfg(target_os = "linux")]
mod read_advice;
pub mod read_batch;
mod save_directory;
mod store_buffer;
pub mod v2;

pub use bound::partial_file_path;
pub use bound::{
    FileStat, ObservedMutationScope, OutputMutationEvent, OutputMutationGuard,
    OutputMutationOutcome, OutputMutationPhase, OutputMutationRoot, OutputMutationScope,
    OutputMutationTracker, OutputRecoveryToken, OwnedLinks, OwnedLinksError, Preallocation,
    SymlinkCreation, SymlinkPolicy, SymlinkRemoval,
};
pub use disk_pool::{
    DEFAULT_DISK_THREADS, DEFAULT_QUEUED_READ_BYTES, DiskJob, DiskPool, DiskQueueFull, FileCheck,
    FileCheckJob, IoCallback, ReadCallback, VerifyCallback, VerifyWriteCallback, VerifyWriteResult,
};
pub use file_pool::{DEFAULT_MAX_OPEN_FILES, FilePool};
pub use file_storage::{COALESCE_BYTES, DEFAULT_SYNC_THRESHOLD, FileStorage, Storage};
pub use layout::{FileSlice, LayoutError, LayoutFile, OutputPathKey, Slices, StorageLayout};
pub use store_buffer::{DEFAULT_STORE_BUFFER_BYTES, Permit, StoreBuffer};
