//! Keeps a torrent's output reservation alive until its last disk job is done.
//!
//! Every disk job (write, read, check, flush) holds an `Arc<dyn Storage>`. Wrapping the
//! torrent's storage in [`GuardedStorage`] makes the storage `Arc` the reference count of
//! "work that may still touch the files": the [`OutputGuard`] inside drops, and runs its
//! release action, only when the actor, the peer tasks and every submitted or queued job
//! have dropped their clone. That covers the shutdown timeout, aborted tasks and panics
//! without any bookkeeping on the job paths.

use std::io;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use nt_core::PieceIndex;
use nt_storage::read_batch::ReadBatch;
use nt_storage::{Storage, StorageLayout};
use tokio::sync::oneshot;

type ReleaseFn = Box<dyn FnOnce() + Send>;

/// Runs `release` when dropped (so, when the last clone of the owning `Arc` goes away), then
/// signals the receiver returned by [`OutputGuard::new`].
pub(crate) struct OutputGuard {
    release: Mutex<Option<ReleaseFn>>,
    done: Mutex<Option<oneshot::Sender<()>>>,
}

impl OutputGuard {
    pub(crate) fn new(
        release: impl FnOnce() + Send + 'static,
    ) -> (Arc<Self>, oneshot::Receiver<()>) {
        let (tx, rx) = oneshot::channel();
        let guard = Arc::new(Self {
            release: Mutex::new(Some(Box::new(release))),
            done: Mutex::new(Some(tx)),
        });
        (guard, rx)
    }
}

impl Drop for OutputGuard {
    fn drop(&mut self) {
        let release = self
            .release
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(f) = release {
            f();
        }
        let done = self
            .done
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(tx) = done {
            let _ = tx.send(());
        }
    }
}

/// Storage that carries an [`OutputGuard`]: all calls go to `inner`.
pub(crate) struct GuardedStorage<S: ?Sized> {
    inner: Arc<S>,
    _guard: Arc<OutputGuard>,
}

impl<S: ?Sized> GuardedStorage<S> {
    pub(crate) fn new(inner: Arc<S>, guard: Arc<OutputGuard>) -> Self {
        Self {
            inner,
            _guard: guard,
        }
    }
}

impl<S: Storage + ?Sized> Storage for GuardedStorage<S> {
    fn layout(&self) -> &StorageLayout {
        self.inner.layout()
    }

    fn write(&self, piece: PieceIndex, offset: u32, blocks: &[Bytes]) -> io::Result<()> {
        self.inner.write(piece, offset, blocks)
    }

    fn read(&self, piece: PieceIndex, offset: u32, len: u32) -> io::Result<Bytes> {
        self.inner.read(piece, offset, len)
    }

    fn read_blocks(&self, batch: &ReadBatch) -> io::Result<Vec<Bytes>> {
        self.inner.read_blocks(batch)
    }

    fn invalidate_piece(&self, piece: PieceIndex) {
        self.inner.invalidate_piece(piece);
    }

    fn read_piece(&self, piece: PieceIndex) -> io::Result<Bytes> {
        self.inner.read_piece(piece)
    }

    fn flush(&self) -> io::Result<()> {
        self.inner.flush()
    }

    fn partial_file_indices(&self) -> Vec<usize> {
        self.inner.partial_file_indices()
    }

    fn publish_verified_files(&self, files: &[usize]) -> io::Result<()> {
        self.inner.publish_verified_files(files)
    }

    fn create_empty_files(&self) -> io::Result<()> {
        self.inner.create_empty_files()
    }

    fn prepare_files(&self) -> io::Result<()> {
        self.inner.prepare_files()
    }

    fn verify_file_lengths(&self) -> io::Result<()> {
        self.inner.verify_file_lengths()
    }

    fn process_symlinks(&self) -> io::Result<()> {
        self.inner.process_symlinks()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    struct Null(StorageLayout);

    impl Storage for Null {
        fn layout(&self) -> &StorageLayout {
            &self.0
        }
        fn write(&self, _: PieceIndex, _: u32, _: &[Bytes]) -> io::Result<()> {
            Ok(())
        }
        fn read(&self, _: PieceIndex, _: u32, _: u32) -> io::Result<Bytes> {
            Ok(Bytes::new())
        }
        fn flush(&self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn released_only_after_the_last_clone_drops() {
        let released = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&released);
        let (guard, mut rx) = OutputGuard::new(move || flag.store(true, Ordering::SeqCst));
        let storage: Arc<dyn Storage> = Arc::new(GuardedStorage::new(
            Arc::new(Null(StorageLayout::new(Vec::new(), 1).unwrap())),
            guard,
        ));
        // A queued job, a running job and the actor each hold a clone.
        let (job_a, job_b) = (Arc::clone(&storage), Arc::clone(&storage));
        drop(storage); // the actor stops
        assert!(!released.load(Ordering::SeqCst));
        assert!(rx.try_recv().is_err());
        drop(job_a);
        assert!(!released.load(Ordering::SeqCst));
        // The remaining job still works through the wrapper, then finishes.
        job_b.write(PieceIndex(0), 0, &[]).unwrap();
        drop(job_b);
        assert!(released.load(Ordering::SeqCst));
        assert!(rx.try_recv().is_ok());
    }
}
