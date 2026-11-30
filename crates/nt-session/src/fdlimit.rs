//! File-descriptor budget: raising `RLIMIT_NOFILE` and splitting what is left between peer
//! sockets and the file-handle pool, and the classification of "out of descriptors" errors.

use std::io;

/// Descriptors kept for everything that is neither a peer socket nor a cached data file:
/// the listener, the UDP socket, tracker and portmap sockets, resume and state files, logs.
pub(crate) const FD_RESERVE: u64 = 64;
/// The file pool never shrinks below this many handles.
const MIN_OPEN_FILES: usize = 16;
/// Values at or above this mean "no practical limit" (non-Unix platforms report the request).
const UNLIMITED: u64 = 1 << 20;

/// Raises the soft `RLIMIT_NOFILE` toward the hard limit (on macOS also capped at
/// `kern.maxfilesperproc`) and returns the soft limit now in effect, `None` if it is not
/// limited or could not be read. Process-wide and idempotent.
pub(crate) fn raise() -> Option<u64> {
    match rlimit::increase_nofile_limit(u64::MAX) {
        Ok(n) if n >= UNLIMITED => None,
        Ok(n) => Some(n),
        Err(e) => {
            tracing::warn!(error = %e, "cannot raise the file descriptor limit");
            limits().map(|(soft, _)| soft)
        }
    }
}

/// The `(soft, hard)` `RLIMIT_NOFILE` pair; `None` where the platform has no such limit
/// (Windows: the C runtime's stdio cap does not bound sockets or `CreateFile` handles).
fn limits() -> Option<(u64, u64)> {
    #[cfg(unix)]
    {
        rlimit::Resource::NOFILE.get().ok()
    }
    #[cfg(not(unix))]
    {
        None
    }
}

/// The soft `RLIMIT_NOFILE` in effect, `None` if unlimited or unknown.
pub(crate) fn current() -> Option<u64> {
    limits().map(|(soft, _)| soft).filter(|n| *n < UNLIMITED)
}

/// The hard `RLIMIT_NOFILE` (the most [`raise`] can reach), `None` if unlimited or unknown.
/// Reads only; does not change the limit.
pub(crate) fn hard() -> Option<u64> {
    limits().map(|(_, hard)| hard).filter(|n| *n < UNLIMITED)
}

/// Splits the descriptor budget: returns `(max_open_files, max_connections)` no larger than
/// the wanted values and, if `limit` is known, small enough to leave [`FD_RESERVE`] spare.
/// Sockets win when the budget is tight (a quarter, at least a few handles, goes to files).
pub(crate) fn plan(limit: Option<u64>, files: usize, conns: usize) -> (usize, usize) {
    let Some(limit) = limit else {
        return (files, conns);
    };
    let budget = usize::try_from(limit.saturating_sub(FD_RESERVE)).unwrap_or(usize::MAX);
    if files.saturating_add(conns) <= budget {
        return (files, conns);
    }
    let files = (budget / 4).clamp(MIN_OPEN_FILES.min(files), files);
    let conns = conns.min(budget.saturating_sub(files)).max(1);
    (files, conns)
}

/// The process ran out of file descriptors (`EMFILE`, `ENFILE`): a transient condition that
/// resolves itself once other descriptors close, not a fault of the data or the disk.
pub(crate) fn is_fd_exhaustion(e: &io::Error) -> bool {
    #[cfg(unix)]
    const CODES: &[i32] = &[23, 24]; // ENFILE, EMFILE (same values on Linux and the BSDs)
    #[cfg(windows)]
    const CODES: &[i32] = &[4]; // ERROR_TOO_MANY_OPEN_FILES
    #[cfg(not(any(unix, windows)))]
    const CODES: &[i32] = &[];
    e.raw_os_error().is_some_and(|c| CODES.contains(&c))
}

/// A failed disk job, classified where the `io::Error` is still available.
#[derive(Debug, Clone)]
pub(crate) struct DiskErr {
    pub(crate) msg: String,
    /// Out of file descriptors: back off and retry, do not count as a disk fault.
    pub(crate) transient: bool,
}

impl From<io::Error> for DiskErr {
    fn from(e: io::Error) -> Self {
        Self {
            transient: is_fd_exhaustion(&e),
            msg: e.to_string(),
        }
    }
}

impl std::fmt::Display for DiskErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.msg)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn emfile_and_enfile_are_transient() {
        for code in [23, 24] {
            let e = io::Error::from_raw_os_error(code);
            assert!(DiskErr::from(e).transient, "{code}");
        }
        // ENOSPC (28) and EACCES (13) are real faults.
        for code in [28, 13] {
            assert!(!DiskErr::from(io::Error::from_raw_os_error(code)).transient);
        }
        assert!(!DiskErr::from(io::Error::from(io::ErrorKind::NotFound)).transient);
    }

    #[test]
    fn plan_keeps_wanted_values_when_they_fit() {
        assert_eq!(plan(None, 512, 500), (512, 500));
        assert_eq!(plan(Some(10_240), 512, 500), (512, 500));
    }

    #[test]
    fn plan_shrinks_to_the_limit() {
        // 256 descriptors: 192 after the reserve, a quarter (48) for files.
        let (files, conns) = plan(Some(256), 512, 500);
        assert_eq!((files, conns), (48, 144));
        assert!(files as u64 + conns as u64 + FD_RESERVE <= 256);
        // Tiny limits still leave something to work with.
        let (files, conns) = plan(Some(10), 512, 500);
        assert!(files >= 1 && conns >= 1);
    }
}
