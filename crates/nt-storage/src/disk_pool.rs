use std::fmt;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::JoinHandle;

use bytes::Bytes;
use crossbeam_channel::{Receiver, Sender, bounded};
use nt_core::PieceIndex;

use crate::read_batch::{ReadBlocksJob, ReadBlocksQueueFull};
use crate::{Permit, Storage};

/// Completion callback for jobs that return no data.
pub type IoCallback = Box<dyn FnOnce(io::Result<()>) + Send + 'static>;
/// Completion callback for jobs that return data.
pub type ReadCallback = Box<dyn FnOnce(io::Result<Bytes>) + Send + 'static>;

/// Filesystem work needed before checking a torrent or declaring it complete.
#[derive(Clone, Copy, Debug)]
pub enum FileCheck {
    /// Create missing zero-length payload files.
    CreateEmptyFiles,
    /// Prepare payload files, including any requested disk space reservation.
    PrepareFiles,
    /// Check that every payload file exists and has its exact declared length.
    VerifyLengths,
    /// Run the storage's BEP 47 link work (create, persist or remove links) on a
    /// disk worker. See [`Storage::process_symlinks`].
    Symlinks,
}

/// A file check run on a disk worker.
pub struct FileCheckJob {
    /// Storage whose filesystem layout should be checked.
    pub storage: Arc<dyn Storage>,
    /// Operation to run.
    pub check: FileCheck,
    /// Receives the filesystem result on the disk worker.
    pub on_done: IoCallback,
}

impl fmt::Debug for FileCheckJob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileCheckJob")
            .field("check", &self.check)
            .finish_non_exhaustive()
    }
}

/// A disk job. Callbacks run on the disk thread: keep them short (send into a channel).
pub enum DiskJob {
    /// Write blocks at `offset` of `piece`. The optional store-buffer `permit` is released
    /// as soon as the write finished (before `on_done`).
    Write {
        /// Target storage.
        storage: Arc<dyn Storage>,
        /// Piece.
        piece: PieceIndex,
        /// Byte offset in the piece.
        offset: u32,
        /// Block data (zero-copy).
        blocks: Vec<Bytes>,
        /// Store-buffer reservation to release after the write.
        permit: Option<Permit>,
        /// Completion.
        on_done: IoCallback,
    },
    /// Read a range.
    Read {
        /// Source storage.
        storage: Arc<dyn Storage>,
        /// Piece.
        piece: PieceIndex,
        /// Byte offset in the piece.
        offset: u32,
        /// Length.
        len: u32,
        /// Completion.
        on_done: ReadCallback,
    },
    /// Read a range as part of checking a piece, with sequential I/O advice where supported.
    VerifyRead {
        /// Source storage.
        storage: Arc<dyn Storage>,
        /// Piece.
        piece: PieceIndex,
        /// Byte offset in the piece.
        offset: u32,
        /// Length.
        len: u32,
        /// Completion.
        on_done: ReadCallback,
    },
    /// Read a whole piece (hashing / recheck).
    ReadPiece {
        /// Source storage.
        storage: Arc<dyn Storage>,
        /// Piece.
        piece: PieceIndex,
        /// Completion.
        on_done: ReadCallback,
    },
    /// Make written data durable.
    Flush {
        /// Storage to flush.
        storage: Arc<dyn Storage>,
        /// Completion.
        on_done: IoCallback,
    },
}

impl fmt::Debug for DiskJob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Write {
                piece,
                offset,
                blocks,
                ..
            } => f
                .debug_struct("Write")
                .field("piece", piece)
                .field("offset", offset)
                .field("blocks", &blocks.len())
                .finish_non_exhaustive(),
            Self::Read {
                piece, offset, len, ..
            }
            | Self::VerifyRead {
                piece, offset, len, ..
            } => f
                .debug_struct("Read")
                .field("piece", piece)
                .field("offset", offset)
                .field("len", len)
                .finish_non_exhaustive(),
            Self::ReadPiece { piece, .. } => f
                .debug_struct("ReadPiece")
                .field("piece", piece)
                .finish_non_exhaustive(),
            Self::Flush { .. } => f.debug_struct("Flush").finish_non_exhaustive(),
        }
    }
}

/// The queue is full (or the pool is unusable); the job is handed back.
#[derive(Debug)]
pub struct DiskQueueFull(pub DiskJob);

impl fmt::Display for DiskQueueFull {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("disk queue is full")
    }
}

impl std::error::Error for DiskQueueFull {}

/// Dedicated `std::thread`s consuming a bounded job queue. Joined on drop after the
/// remaining queued jobs have been executed.
#[derive(Debug)]
pub struct DiskPool {
    tx: Option<Sender<QueueEntry>>,
    read_budget: Arc<ReadBudget>,
    threads: Vec<JoinHandle<()>>,
}

struct QueueEntry {
    job: QueuedJob,
    read_permit: Option<ReadPermit>,
}

// Keep the public DiskJob variants available for exhaustive matching by callers.
enum QueuedJob {
    Disk(DiskJob),
    ReadBlocks(ReadBlocksJob),
    FileCheck(FileCheckJob),
    CreateRead {
        bytes: usize,
        read: Box<dyn FnOnce() + Send>,
    },
}

impl QueuedJob {
    fn read_bytes(&self) -> usize {
        match self {
            Self::ReadBlocks(job) => job.batch.requested_bytes(),
            Self::CreateRead { bytes, .. } => *bytes,
            Self::Disk(DiskJob::Read { len, .. } | DiskJob::VerifyRead { len, .. }) => {
                *len as usize
            }
            Self::Disk(DiskJob::ReadPiece { storage, piece, .. }) => {
                storage.layout().piece_len(*piece).unwrap_or(0) as usize
            }
            Self::Disk(DiskJob::Write { .. } | DiskJob::Flush { .. }) | Self::FileCheck(_) => 0,
        }
    }

    fn run(self) {
        match self {
            Self::Disk(job) => run(job),
            Self::CreateRead { read, .. } => read(),
            Self::FileCheck(FileCheckJob {
                storage,
                check,
                on_done,
            }) => on_done(match check {
                FileCheck::CreateEmptyFiles => storage.create_empty_files(),
                FileCheck::PrepareFiles => storage.prepare_files(),
                FileCheck::VerifyLengths => storage.verify_file_lengths(),
                FileCheck::Symlinks => storage.process_symlinks(),
            }),
            Self::ReadBlocks(ReadBlocksJob {
                storage,
                batch,
                on_done,
            }) => {
                on_done(storage.read_blocks(&batch));
            }
        }
    }

    fn into_disk_job(self) -> DiskJob {
        match self {
            Self::Disk(job) => job,
            _ => unreachable!("the sender returns the submitted job"),
        }
    }
}

#[derive(Debug)]
struct ReadBudget {
    capacity: usize,
    used: Mutex<usize>,
    available: Condvar,
}

impl ReadBudget {
    fn reserve(self: &Arc<Self>, bytes: usize, blocking: bool) -> Option<ReadPermit> {
        let remaining = self.capacity.checked_sub(bytes)?;
        let mut used = self.used.lock().unwrap_or_else(PoisonError::into_inner);
        if blocking {
            used = self
                .available
                .wait_while(used, |used| *used > remaining)
                .unwrap_or_else(PoisonError::into_inner);
        } else if *used > remaining {
            return None;
        }
        *used += bytes;
        Some(ReadPermit {
            budget: Arc::clone(self),
            bytes,
        })
    }
}

#[derive(Debug)]
struct ReadPermit {
    budget: Arc<ReadBudget>,
    bytes: usize,
}

impl Drop for ReadPermit {
    fn drop(&mut self) {
        let mut used = self
            .budget
            .used
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *used -= self.bytes;
        drop(used);
        self.budget.available.notify_all();
    }
}

/// Default number of disk threads (SSD).
pub const DEFAULT_DISK_THREADS: usize = 4;

/// Default read queue budget, large enough for the maximum supported metainfo piece.
pub const DEFAULT_QUEUED_READ_BYTES: usize = 256 * 1024 * 1024;

impl DiskPool {
    /// Uses [`DEFAULT_QUEUED_READ_BYTES`]. `threads` and `queue_cap` are clamped to >= 1.
    #[must_use]
    pub fn new(threads: usize, queue_cap: usize) -> Self {
        Self::with_read_queue_bytes(threads, queue_cap, DEFAULT_QUEUED_READ_BYTES)
    }

    /// Limits queued read payload bytes in addition to the queue's job count.
    /// Jobs exceeding the full budget must be split by the caller. A zero budget
    /// admits only jobs with no read payload. Workers release bytes on dequeue.
    #[must_use]
    pub fn with_read_queue_bytes(
        threads: usize,
        queue_cap: usize,
        read_queue_bytes: usize,
    ) -> Self {
        let (tx, rx): (Sender<QueueEntry>, Receiver<QueueEntry>) = bounded(queue_cap.max(1));
        let threads = (0..threads.max(1))
            .filter_map(|i| {
                let rx = rx.clone();
                std::thread::Builder::new()
                    .name(format!("nt-disk-{i}"))
                    .spawn(move || {
                        while let Ok(QueueEntry { job, read_permit }) = rx.recv() {
                            drop(read_permit);
                            // A panicking callback must not kill the worker.
                            let _ = catch_unwind(AssertUnwindSafe(|| job.run()));
                        }
                    })
                    .ok()
            })
            .collect();
        Self {
            tx: Some(tx),
            read_budget: Arc::new(ReadBudget {
                capacity: read_queue_bytes,
                used: Mutex::new(0),
                available: Condvar::new(),
            }),
            threads,
        }
    }

    /// Non-blocking submit.
    ///
    /// # Errors
    /// [`DiskQueueFull`] carrying the job back if either queue limit is reached or there
    /// are no workers.
    pub fn try_submit(&self, job: DiskJob) -> Result<(), DiskQueueFull> {
        self.enqueue(QueuedJob::Disk(job), false)
            .map_err(|job| DiskQueueFull(job.into_disk_job()))
    }

    /// Non-blocking submit of an upload batch on the same queue as other disk jobs.
    ///
    /// # Errors
    /// [`ReadBlocksQueueFull`] carrying the batch back if either queue limit is reached
    /// or there are no workers.
    pub fn try_submit_read_blocks(&self, job: ReadBlocksJob) -> Result<(), ReadBlocksQueueFull> {
        self.enqueue(QueuedJob::ReadBlocks(job), false)
            .map_err(|job| {
                let QueuedJob::ReadBlocks(job) = job else {
                    unreachable!("the sender returns the submitted job");
                };
                ReadBlocksQueueFull(job)
            })
    }

    /// Non-blocking submission of a filesystem layout check to the disk pool.
    ///
    /// # Errors
    /// Returns the submitted job if the queue is full or the pool has no workers.
    pub fn try_submit_file_check(&self, job: FileCheckJob) -> Result<(), FileCheckJob> {
        self.enqueue(QueuedJob::FileCheck(job), false)
            .map_err(|job| {
                let QueuedJob::FileCheck(job) = job else {
                    unreachable!("the sender returns the submitted job");
                };
                job
            })
    }

    /// Blocking submit, for non-async threads only.
    ///
    /// # Errors
    /// [`DiskQueueFull`] if the pool has no running threads or the job exceeds the
    /// entire read budget.
    pub fn submit_blocking(&self, job: DiskJob) -> Result<(), DiskQueueFull> {
        self.enqueue(QueuedJob::Disk(job), true)
            .map_err(|job| DiskQueueFull(job.into_disk_job()))
    }

    pub(crate) fn submit_create_read(
        &self,
        bytes: usize,
        read: impl FnOnce() + Send + 'static,
    ) -> bool {
        self.enqueue(
            QueuedJob::CreateRead {
                bytes,
                read: Box::new(read),
            },
            true,
        )
        .is_ok()
    }

    fn enqueue(&self, job: QueuedJob, blocking: bool) -> Result<(), QueuedJob> {
        let Some(tx) = self.sender() else {
            return Err(job);
        };
        let bytes = job.read_bytes();
        let read_permit = if bytes == 0 {
            None
        } else {
            let Some(permit) = self.read_budget.reserve(bytes, blocking) else {
                return Err(job);
            };
            Some(permit)
        };
        let entry = QueueEntry { job, read_permit };
        if blocking {
            tx.send(entry).map_err(|error| error.into_inner().job)
        } else {
            tx.try_send(entry).map_err(|error| error.into_inner().job)
        }
    }

    fn sender(&self) -> Option<&Sender<QueueEntry>> {
        if self.threads.is_empty() {
            None
        } else {
            self.tx.as_ref()
        }
    }

    /// Jobs currently queued.
    #[must_use]
    pub fn queued(&self) -> usize {
        self.tx.as_ref().map_or(0, Sender::len)
    }

    /// Number of worker threads.
    #[must_use]
    pub fn threads(&self) -> usize {
        self.threads.len()
    }
}

impl Drop for DiskPool {
    fn drop(&mut self) {
        self.tx.take();
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
    }
}

fn run(job: DiskJob) {
    match job {
        DiskJob::Write {
            storage,
            piece,
            offset,
            blocks,
            permit,
            on_done,
        } => {
            let r = storage.write(piece, offset, &blocks);
            drop(blocks);
            drop(permit);
            on_done(r);
        }
        DiskJob::Read {
            storage,
            piece,
            offset,
            len,
            on_done,
        } => on_done(storage.read(piece, offset, len)),
        DiskJob::VerifyRead {
            storage,
            piece,
            offset,
            len,
            on_done,
        } => {
            let read = || storage.read(piece, offset, len);
            #[cfg(target_os = "linux")]
            let read = || crate::read_advice::verifying(read);
            on_done(read());
        }
        DiskJob::ReadPiece {
            storage,
            piece,
            on_done,
        } => {
            let read = || storage.read_piece(piece);
            #[cfg(target_os = "linux")]
            let read = || crate::read_advice::verifying(read);
            on_done(read());
        }
        DiskJob::Flush { storage, on_done } => on_done(storage.flush()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use super::*;
    use crate::{FilePool, FileStorage, LayoutFile, StorageLayout, StoreBuffer};

    fn make(dir: &std::path::Path) -> Arc<dyn Storage> {
        let files = vec![
            LayoutFile {
                path: "a".into(),
                length: 100_000,
                pad: false,
            },
            LayoutFile {
                path: "b/c".into(),
                length: 100_000,
                pad: false,
            },
            LayoutFile {
                path: "d".into(),
                length: 33_333,
                pad: false,
            },
        ];
        let layout = StorageLayout::new(files, 40_000).unwrap();
        Arc::new(FileStorage::new(dir, layout, Arc::new(FilePool::new(2))))
    }

    fn data(n: usize) -> Vec<u8> {
        (0..n)
            .map(|i| (i.wrapping_mul(2654435761) >> 7) as u8)
            .collect()
    }

    #[test]
    fn creation_reads_use_the_disk_worker_and_read_budget() {
        let disk = DiskPool::with_read_queue_bytes(1, 1, 16);
        assert!(!disk.submit_create_read(17, || panic!("oversized read accepted")));
        let (tx, rx) = mpsc::sync_channel(1);
        assert!(disk.submit_create_read(16, move || {
            let _ = tx.send(std::thread::current().id());
        }));
        let worker = rx.recv_timeout(std::time::Duration::from_secs(2)).unwrap();
        assert_ne!(worker, std::thread::current().id());
    }

    #[test]
    fn filesystem_checks_report_results_on_the_disk_queue() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(
            vec![LayoutFile {
                path: "empty".into(),
                length: 0,
                pad: false,
            }],
            16,
        )
        .unwrap();
        let storage: Arc<dyn Storage> = Arc::new(FileStorage::new(
            dir.path(),
            layout,
            Arc::new(FilePool::default()),
        ));
        let disk = DiskPool::new(1, 1);
        for (check, expected) in [
            (FileCheck::VerifyLengths, Some(io::ErrorKind::NotFound)),
            (FileCheck::CreateEmptyFiles, None),
            (FileCheck::VerifyLengths, None),
        ] {
            let (tx, rx) = mpsc::sync_channel(1);
            disk.try_submit_file_check(FileCheckJob {
                storage: Arc::clone(&storage),
                check,
                on_done: Box::new(move |result| {
                    tx.send(result.err().map(|error| error.kind())).unwrap();
                }),
            })
            .unwrap();
            assert_eq!(
                rx.recv_timeout(std::time::Duration::from_secs(2)).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn concurrent_jobs_round_trip_with_store_buffer() {
        let dir = tempfile::tempdir().unwrap();
        let st = make(dir.path());
        let total = st.layout().total_length() as usize;
        let src = Arc::new(data(total));
        let pool = Arc::new(DiskPool::new(4, 4));
        let sb = StoreBuffer::new(80_000);
        let n = st.layout().num_pieces();
        let (tx, rx) = mpsc::channel();

        // Several submitter threads, each taking a subset of pieces; bounded queue + store
        // buffer force them to wait.
        let mut hs = Vec::new();
        for t in 0..3u32 {
            let (st, src, pool, sb, tx) = (
                st.clone(),
                src.clone(),
                pool.clone(),
                sb.clone(),
                tx.clone(),
            );
            hs.push(std::thread::spawn(move || {
                for p in (t..n).step_by(3) {
                    let plen = st.layout().piece_len(PieceIndex(p)).unwrap() as usize;
                    let start = p as usize * 40_000;
                    let blocks: Vec<Bytes> = src[start..start + plen]
                        .chunks(16 * 1024)
                        .map(Bytes::copy_from_slice)
                        .collect();
                    // Emulate the async side with a spin on try_reserve.
                    let permit = loop {
                        if let Some(pm) = sb.try_reserve(plen) {
                            break pm;
                        }
                        std::thread::yield_now();
                    };
                    let tx = tx.clone();
                    let mut job = DiskJob::Write {
                        storage: st.clone(),
                        piece: PieceIndex(p),
                        offset: 0,
                        blocks,
                        permit: Some(permit),
                        on_done: Box::new(move |r| {
                            let _ = tx.send((p, r));
                        }),
                    };
                    loop {
                        match pool.try_submit(job) {
                            Ok(()) => break,
                            Err(DiskQueueFull(j)) => {
                                job = j;
                                std::thread::yield_now();
                            }
                        }
                    }
                }
            }));
        }
        drop(tx);
        for h in hs {
            h.join().unwrap();
        }
        let done: Vec<_> = rx.iter().collect();
        assert_eq!(done.len(), n as usize);
        for (piece, result) in done {
            assert!(result.is_ok(), "piece {piece}: {result:?}");
        }
        assert_eq!(sb.available(), sb.capacity(), "all permits released");

        let (ftx, frx) = mpsc::channel();
        pool.submit_blocking(DiskJob::Flush {
            storage: st.clone(),
            on_done: Box::new(move |r| {
                let _ = ftx.send(r.is_ok());
            }),
        })
        .unwrap();
        assert!(frx.recv().unwrap());

        let (rtx, rrx) = mpsc::channel();
        for p in 0..n {
            let rtx = rtx.clone();
            pool.submit_blocking(DiskJob::ReadPiece {
                storage: st.clone(),
                piece: PieceIndex(p),
                on_done: Box::new(move |r| {
                    let _ = rtx.send((p, r));
                }),
            })
            .unwrap();
        }
        drop(rtx);
        let mut got = 0;
        for (p, r) in rrx.iter() {
            let start = p as usize * 40_000;
            let b = r.unwrap();
            assert_eq!(&b[..], &src[start..start + b.len()]);
            got += 1;
        }
        assert_eq!(got, n);
    }

    #[test]
    fn queue_full_returns_job() {
        let dir = tempfile::tempdir().unwrap();
        let st = make(dir.path());
        let pool = DiskPool::new(1, 1);
        let (gate_tx, gate_rx) = mpsc::channel::<()>();
        let gate = std::sync::Mutex::new(gate_rx);
        // Block the only thread.
        pool.submit_blocking(DiskJob::Flush {
            storage: st.clone(),
            on_done: Box::new(move |_| {
                let _ = gate.lock().map(|g| g.recv());
            }),
        })
        .unwrap();
        let mut rejected = false;
        for _ in 0..100 {
            let r = pool.try_submit(DiskJob::Flush {
                storage: st.clone(),
                on_done: Box::new(|_| {}),
            });
            if r.is_err() {
                rejected = true;
                break;
            }
        }
        assert!(rejected);
        let _ = gate_tx.send(());
    }
}
