//! Per-thread filesystem and handle-cache counters for storage benchmarks.
//! Available only with the opt-in `bench-counters` feature.

use std::cell::Cell;

/// Explicit storage operations observed on the calling thread. On Unix, root and
/// relative opens use `open` and `openat`, and handle metadata queries use `fstat`.
/// Library internals such as path canonicalization and creation retries are outside
/// these counts.
#[derive(Clone, Copy, Debug, Default)]
pub struct Counts {
    /// Handle lookups served before trying a payload open.
    pub hits: u64,
    /// Handle lookups that needed an open, including concurrent misses.
    pub misses: u64,
    /// Save root opens.
    pub root_opens: u64,
    /// Relative opens of payload parent directories.
    pub dir_opens: u64,
    /// Relative opens of payload files.
    pub file_opens: u64,
    /// Metadata queries on open handles.
    pub metadata: u64,
    /// Comparisons of an opened payload's identity with its reservation.
    pub identity_checks: u64,
    /// Reads of reservation identities that are still unknown. This detects
    /// admission paths that revisit pending keys instead of using event updates.
    pub pending_identity_reads: u64,
}

thread_local! {
    static COUNTS: Cell<Counts> = Cell::new(Counts::default());
}

/// Returns and resets the counters on the calling thread.
pub fn take() -> Counts {
    COUNTS.with(Cell::take)
}

pub(crate) fn record(field: impl FnOnce(&mut Counts) -> &mut u64) {
    COUNTS.with(|counts| {
        let mut value = counts.get();
        *field(&mut value) += 1;
        counts.set(value);
    });
}
