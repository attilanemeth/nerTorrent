//! File-descriptor budget: raising `RLIMIT_NOFILE` and splitting what is left between peer
//! sockets and the file-handle pool, and the classification of "out of descriptors" errors.

use std::io;
use std::path::{Path, PathBuf};

use nt_resume::SaveVolume;
use nt_storage::bound::{PrepareFileError, SaveDirectory};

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

/// A native error that can occur when a bound save location goes away.
pub(crate) fn storage_loss_candidate(e: &io::Error, required: bool) -> bool {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    const CODES: &[i32] = &[5, 6, 9, 19, 20, 116]; // EIO, ENXIO, EBADF, ENODEV, ENOTDIR, ESTALE
    #[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
    const CODES: &[i32] = &[5, 6, 9, 19, 20, 70]; // ESTALE is 70 on macOS and the BSDs
    #[cfg(windows)]
    const CODES: &[i32] = &[
        21,   // ERROR_NOT_READY
        6,    // ERROR_INVALID_HANDLE
        53, // ERROR_BAD_NETPATH: SMB share unreachable (also NotFound, but writes are not required)
        55, // ERROR_DEV_NOT_EXIST
        64, // ERROR_NETNAME_DELETED: handle on an SMB share that went away
        433, // ERROR_NO_SUCH_DEVICE
        1006, // ERROR_FILE_INVALID
        1167, // ERROR_DEVICE_NOT_CONNECTED
    ];
    #[cfg(not(any(unix, windows)))]
    const CODES: &[i32] = &[];
    e.raw_os_error().is_some_and(|c| CODES.contains(&c))
        || e.kind() == io::ErrorKind::NotADirectory
        || (required && e.kind() == io::ErrorKind::NotFound)
}

/// The root and volume of the storage that issued a disk job.
pub(crate) struct StorageCheck {
    root: SaveDirectory,
    path: PathBuf,
    allowed: Option<PathBuf>,
    volume: SaveVolume,
    #[cfg(test)]
    pub(crate) fault: std::sync::atomic::AtomicI32,
}

impl StorageCheck {
    pub(crate) fn new(
        root: &SaveDirectory,
        path: &Path,
        allowed: Option<&Path>,
        volume: &SaveVolume,
    ) -> Self {
        Self {
            root: root.clone(),
            path: crate::resume::absolute(path),
            allowed: allowed.map(Path::to_path_buf),
            volume: volume.clone(),
            #[cfg(test)]
            fault: std::sync::atomic::AtomicI32::new(0),
        }
    }

    pub(crate) fn verify(&self) -> io::Result<()> {
        #[cfg(test)]
        {
            let code = self.fault.load(std::sync::atomic::Ordering::Relaxed);
            if code != 0 {
                return Err(io::Error::from_raw_os_error(code));
            }
        }
        self.root.verify_root(&self.path, self.allowed.as_deref())?;
        if crate::resume::save_volume(&self.root, &self.path)? != self.volume {
            return Err(io::Error::other("save volume changed"));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct StorageDecision {
    operation: &'static str,
    path: Option<PathBuf>,
    os_error: Option<i32>,
    root: io::Result<()>,
}

/// A failed disk job. The root verdict is computed on the issuing worker.
#[derive(Debug)]
pub(crate) struct DiskErr {
    pub(crate) msg: String,
    pub(crate) kind: io::ErrorKind,
    pub(crate) parts_store: bool,
    /// Out of file descriptors: back off and retry, do not count as a disk fault.
    pub(crate) transient: bool,
    decision: Option<Box<StorageDecision>>,
}

impl DiskErr {
    pub(crate) fn payload(
        check: Option<&StorageCheck>,
        operation: &'static str,
        path: Option<&Path>,
        error: &io::Error,
        required: bool,
    ) -> Self {
        let prepared = error
            .get_ref()
            .and_then(|e| e.downcast_ref::<PrepareFileError>());
        let parts = error
            .get_ref()
            .and_then(|e| e.downcast_ref::<crate::select::PartsIoError>());
        let cause = prepared.map_or(error, PrepareFileError::io_error);
        let cause = parts.map_or(cause, |e| &e.0);
        let relative = prepared.map(PrepareFileError::path).or(path);
        let mut result = Self::new(error, cause);
        result.parts_store = parts.is_some();
        if prepared.is_none()
            && let Some(path) = path
        {
            result.msg = format!("output {path:?}: {error}");
        }
        if let Some(check) = check
            && parts.is_none()
            && storage_loss_candidate(cause, required)
        {
            result =
                result.with_root_verdict(operation, relative, cause.raw_os_error(), check.verify());
        }
        result
    }

    pub(crate) fn inspect_payload(
        check: &StorageCheck,
        operation: &'static str,
        path: &Path,
        error: &io::Error,
    ) -> Self {
        Self::payload(None, operation, Some(path), error, true).with_root_verdict(
            operation,
            Some(path),
            error.raw_os_error(),
            check.verify(),
        )
    }

    pub(crate) fn root_error(operation: &'static str, error: io::Error) -> Self {
        let verdict = Self::new(&error, &error);
        verdict.with_root_verdict(operation, None, error.raw_os_error(), Err(error))
    }

    fn with_root_verdict(
        mut self,
        operation: &'static str,
        path: Option<&Path>,
        os_error: Option<i32>,
        root: io::Result<()>,
    ) -> Self {
        self.transient |= root.as_ref().is_err_and(is_fd_exhaustion);
        self.decision = Some(Box::new(StorageDecision {
            operation,
            path: path.map(Path::to_path_buf),
            os_error,
            root,
        }));
        self
    }

    fn new(error: &io::Error, cause: &io::Error) -> Self {
        Self {
            msg: error.to_string(),
            kind: cause.kind(),
            parts_store: false,
            transient: is_fd_exhaustion(cause),
            decision: None,
        }
    }

    pub(crate) fn unavailable(&self) -> bool {
        !self.transient && self.decision.as_ref().is_some_and(|d| d.root.is_err())
    }

    pub(crate) fn checked_root(&self) -> bool {
        self.decision.is_some()
    }

    /// Called only when the torrent accepts the loss of its save location.
    pub(crate) fn log_storage_loss(&self, name: &str, path: &str) {
        let Some(decision) = &self.decision else {
            return;
        };
        tracing::warn!(
            target: "nt_session::storage_loss",
            name = %name,
            operation = decision.operation,
            error = %self.msg,
            raw_os_error = decision.os_error,
            relative_path = ?decision.path,
            root_error = ?decision.root.as_ref().err(),
            path = %path,
            "the save location is unavailable"
        );
    }

    pub(crate) fn log_decision(&self, name: &str) {
        let Some(decision) = &self.decision else {
            return;
        };
        let outcome = match &decision.root {
            Ok(()) => "root_verified",
            Err(_) if self.transient => "root_check_deferred",
            Err(_) => "root_unavailable",
        };
        tracing::warn!(
            name,
            operation = decision.operation,
            relative_path = ?decision.path,
            error = %self.msg,
            error_kind = ?self.kind,
            os_error = ?decision.os_error,
            root_error = ?decision.root.as_ref().err(),
            outcome,
            "payload storage error"
        );
    }
}

impl From<io::Error> for DiskErr {
    fn from(error: io::Error) -> Self {
        Self::new(&error, &error)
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

    #[cfg(any(unix, windows))]
    #[test]
    fn candidate_errors_require_a_failed_binding_check() {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        let candidates = [5, 6, 9, 19, 20, 116];
        #[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
        let candidates = [5, 6, 9, 19, 20, 70];
        #[cfg(windows)]
        let candidates = [21, 6, 53, 55, 64, 433, 1006, 1167];
        let exhausted = if cfg!(unix) { 24 } else { 4 };
        let dir = tempfile::tempdir().unwrap();
        let root = SaveDirectory::open(dir.path()).unwrap();
        let volume = crate::resume::save_volume(&root, dir.path()).unwrap();
        let check = StorageCheck::new(&root, dir.path(), None, &volume);

        for code in candidates {
            let classify = || {
                DiskErr::payload(
                    Some(&check),
                    "stat checkpoint payload",
                    Some(Path::new("pay/a")),
                    &io::Error::from_raw_os_error(code),
                    true,
                )
            };
            check.fault.store(0, std::sync::atomic::Ordering::Relaxed);
            let healthy = classify();
            assert!(healthy.checked_root());
            assert!(!healthy.unavailable());
            assert_eq!(healthy.decision.unwrap().os_error, Some(code));

            check
                .fault
                .store(exhausted, std::sync::atomic::Ordering::Relaxed);
            let deferred = classify();
            assert!(deferred.transient);
            assert!(!deferred.unavailable());

            check
                .fault
                .store(candidates[0], std::sync::atomic::Ordering::Relaxed);
            assert!(classify().unavailable());
            let state_error = DiskErr::from(io::Error::from_raw_os_error(code));
            assert!(!state_error.checked_root());
            let parts = io::Error::other(crate::select::PartsIoError(
                io::Error::from_raw_os_error(code),
            ));
            let parts = DiskErr::payload(Some(&check), "sync checkpoint", None, &parts, true);
            assert!(parts.parts_store);
            assert!(!parts.checked_root());
        }
        let missing = io::Error::from(io::ErrorKind::NotFound);
        assert!(DiskErr::payload(Some(&check), "read upload", None, &missing, true).unavailable());
        assert!(
            !DiskErr::payload(Some(&check), "check read", None, &missing, false).checked_root()
        );
        let ordinary = io::Error::from(io::ErrorKind::StorageFull);
        assert!(
            !DiskErr::payload(Some(&check), "write piece", None, &ordinary, true).checked_root()
        );
        #[cfg(unix)]
        for code in [13, 28] {
            let ordinary = io::Error::from_raw_os_error(code);
            assert!(!storage_loss_candidate(&ordinary, true), "{code}");
        }
        #[cfg(windows)]
        assert!(!storage_loss_candidate(
            &io::Error::from_raw_os_error(5),
            true
        ));
        let exhausted = io::Error::from_raw_os_error(exhausted);
        let exhausted = DiskErr::payload(Some(&check), "write piece", None, &exhausted, true);
        assert!(exhausted.transient);
        assert!(!exhausted.checked_root());
    }

    #[test]
    #[cfg(windows)]
    fn lost_share_on_write_with_failed_root_check_is_unavailable() {
        let dir = tempfile::tempdir().unwrap();
        let root = SaveDirectory::open(dir.path()).unwrap();
        let volume = crate::resume::save_volume(&root, dir.path()).unwrap();
        let check = StorageCheck::new(&root, dir.path(), None, &volume);
        check.fault.store(53, std::sync::atomic::Ordering::Relaxed);

        // A write is not "required": without the code in the list, 53 (mapped to NotFound)
        // and 64 would count as disk faults instead of a lost share.
        for code in [53, 64] {
            let error = io::Error::from_raw_os_error(code);
            assert!(
                DiskErr::payload(Some(&check), "write piece", None, &error, false).unavailable(),
                "{code}"
            );
        }
    }

    #[test]
    #[cfg(windows)]
    fn no_such_device_on_write_with_failed_root_check_is_unavailable() {
        let dir = tempfile::tempdir().unwrap();
        let root = SaveDirectory::open(dir.path()).unwrap();
        let volume = crate::resume::save_volume(&root, dir.path()).unwrap();
        let check = StorageCheck::new(&root, dir.path(), None, &volume);
        check.fault.store(433, std::sync::atomic::Ordering::Relaxed);

        let error = io::Error::from_raw_os_error(433);
        assert!(DiskErr::payload(Some(&check), "write piece", None, &error, false).unavailable());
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
