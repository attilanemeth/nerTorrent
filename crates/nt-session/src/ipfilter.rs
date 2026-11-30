//! The session's IP filter: a shared, swappable `nt_net::ipfilter::IpFilter`.
//!
//! Readers (the accept path, every candidate batch, every dial) take a snapshot, an `Arc`
//! clone under a read lock held for the clone only, and then look addresses up lock-free in
//! O(log n). A reload builds the new filter on a blocking thread and swaps the `Arc`, so no
//! lock is held across an `.await` or while parsing. After a swap the session tells every torrent, which closes its connections to addresses the
//! new filter blocks.

use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use nt_net::ipfilter::{IpFilter, ParseReport};

/// Largest filter file read (an eMule `ipfilter.dat` is a few MB).
const MAX_FILE_BYTES: u64 = 256 * 1024 * 1024;

/// Counters of the IP filter.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IpFilterStats {
    /// Merged blocked ranges of the active filter.
    pub ranges: usize,
    /// Addresses refused since the session started (connections not made, connections
    /// dropped on accept, candidates not kept), across reloads.
    pub blocked: u64,
}

pub(crate) struct SharedFilter {
    current: RwLock<Arc<IpFilter>>,
    blocked: AtomicU64,
}

impl SharedFilter {
    pub(crate) fn new(filter: IpFilter) -> Self {
        Self {
            current: RwLock::new(Arc::new(filter)),
            blocked: AtomicU64::new(0),
        }
    }

    pub(crate) fn snapshot(&self) -> Arc<IpFilter> {
        Arc::clone(
            &self
                .current
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    pub(crate) fn set(&self, filter: IpFilter) {
        *self
            .current
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(filter);
    }

    pub(crate) fn note_blocked(&self, n: u64) {
        if n > 0 {
            self.blocked.fetch_add(n, Ordering::Relaxed);
        }
    }

    pub(crate) fn stats(&self) -> IpFilterStats {
        IpFilterStats {
            ranges: self.snapshot().len(),
            blocked: self.blocked.load(Ordering::Relaxed),
        }
    }
}

/// Reads and parses a filter file (blocking). Unreadable or oversized file: an error.
/// Lines that do not parse are skipped (see the report).
pub(crate) fn load(path: &Path) -> io::Result<(IpFilter, ParseReport)> {
    let len = std::fs::metadata(path)?.len();
    if len > MAX_FILE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("IP filter file is {len} bytes (limit {MAX_FILE_BYTES})"),
        ));
    }
    let bytes = std::fs::read(path)?;
    Ok(IpFilter::parse(&bytes))
}
