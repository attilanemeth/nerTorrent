use std::num::NonZeroU64;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use bytes::Bytes;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};

use super::{ChunkRequest, FileSpan, ReadRequest, ReaderCmd};
use crate::torrent::TorrentMsg;

/// Largest allocation returned by a verified reader.
pub const MAX_READ_CHUNK: usize = 256 * 1024;

/// Failure reported by the session side of a verified read.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReaderError {
    NoMetadata,
    InvalidFile,
    InvalidRange,
    Skipped,
    Paused,
    Queued,
    Busy,
    StorageUnavailable,
    Io,
    Superseded,
    Stopped,
}

/// The engine's capability for reading a single file through the original torrent actor.
#[doc(hidden)]
#[derive(Debug)]
pub struct SessionReader {
    tx: mpsc::Sender<TorrentMsg>,
    span: FileSpan,
    playback: Option<Arc<Playback>>,
    budget: Arc<Budget>,
}

#[derive(Debug)]
struct Budget {
    _admission: [OwnedSemaphorePermit; 2],
    slots: Arc<Semaphore>,
    payload: Arc<Semaphore>,
}

#[derive(Debug)]
pub(in super::super) struct ChunkCredit {
    _slot: OwnedSemaphorePermit,
    _payload: OwnedSemaphorePermit,
    _reader: Arc<Budget>,
}

pub(super) struct CreditedBytes {
    pub(super) bytes: Bytes,
    pub(super) _credit: ChunkCredit,
}

impl AsRef<[u8]> for CreditedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

#[derive(Debug)]
pub(crate) struct Playback {
    pub(super) rate: NonZeroU64,
    pub(super) order: watch::Sender<u64>,
    status: Arc<PlaybackStatus>,
    entry_removed: Option<watch::Receiver<bool>>,
}

#[derive(Debug, Default)]
struct PlaybackStatus {
    revoked: AtomicU64,
    finished: AtomicU64,
}

/// Observes the final seek even if the capability drops before the actor sees the notification.
pub(super) struct PlaybackLease {
    order: watch::Receiver<u64>,
    status: Arc<PlaybackStatus>,
    entry_removed: Option<watch::Receiver<bool>>,
}

impl Playback {
    pub(super) fn superseded(&self, order: u64) -> bool {
        self.status.revoked.load(Ordering::Acquire) == order
    }

    pub(super) fn lease(&self) -> PlaybackLease {
        PlaybackLease {
            order: self.order.subscribe(),
            status: Arc::clone(&self.status),
            entry_removed: self.entry_removed.clone(),
        }
    }
}

impl PlaybackLease {
    pub(super) fn order(&self) -> u64 {
        *self.order.borrow()
    }

    pub(super) fn closed(&self) -> bool {
        self.order.has_changed().is_err()
            || self
                .entry_removed
                .as_ref()
                .is_some_and(|removed| *removed.borrow())
    }

    pub(super) fn active(&self, order: u64) -> bool {
        !self.closed()
            && self.status.revoked.load(Ordering::Acquire) != order
            && self.status.finished.load(Ordering::Acquire) != order
    }

    pub(super) fn revoke(&self, order: u64) {
        self.status.revoked.store(order, Ordering::Release);
    }
}

impl SessionReader {
    pub(crate) async fn open(
        tx: mpsc::Sender<TorrentMsg>,
        file: usize,
        playback: Option<(NonZeroU64, u64)>,
        admission: [OwnedSemaphorePermit; 2],
        payload: Arc<Semaphore>,
        slots: usize,
        entry_removed: Option<watch::Receiver<bool>>,
    ) -> Result<Self, ReaderError> {
        let playback = playback.map(|(rate, order)| {
            Arc::new(Playback {
                rate,
                order: watch::channel(order).0,
                status: Arc::default(),
                entry_removed,
            })
        });
        let (reply, result) = oneshot::channel();
        tx.send(TorrentMsg::Reader(ReaderCmd::Open {
            file,
            playback: playback.as_ref().map(Arc::downgrade),
            reply,
        }))
        .await
        .map_err(|_| ReaderError::Stopped)?;
        let span = result.await.map_err(|_| ReaderError::Stopped)??;
        Ok(Self {
            tx,
            span,
            playback,
            budget: Arc::new(Budget {
                _admission: admission,
                slots: Arc::new(Semaphore::new(slots)),
                payload,
            }),
        })
    }

    /// The length of the selected file.
    #[must_use]
    pub const fn file_len(&self) -> u64 {
        self.span.len
    }

    /// Publish a new playback origin. The next pull starts scheduling from that origin.
    pub fn seek(&self, order: u64) {
        if let Some(playback) = &self.playback {
            playback.order.send_replace(order);
            let _ = self.tx.try_send(TorrentMsg::Reader(ReaderCmd::Refresh));
        }
    }

    /// Release the automatic window at EOF. The capability can still seek afterwards.
    pub fn finish_range(&self) {
        if let Some(playback) = &self.playback {
            playback
                .status
                .finished
                .store(*playback.order.borrow(), Ordering::Release);
            let _ = self.tx.try_send(TorrentMsg::Reader(ReaderCmd::Refresh));
        }
    }

    /// Wait for one verified piece extent and return a buffer that owns its credit.
    ///
    /// # Errors
    /// The actor has stopped, the file is unavailable, or the disk read failed.
    pub async fn pull(&self, cursor: u64, end: u64) -> Result<Bytes, ReaderError> {
        let slot = Arc::clone(&self.budget.slots)
            .acquire_owned()
            .await
            .map_err(|_| ReaderError::Stopped)?;
        // Charge a full allocation slot even when a piece boundary shortens the chunk.
        let payload = Arc::clone(&self.budget.payload)
            .acquire_many_owned(MAX_READ_CHUNK as u32)
            .await
            .map_err(|_| ReaderError::Stopped)?;
        let (reply, result) = oneshot::channel();
        let request = ChunkRequest {
            read: ReadRequest {
                span: self.span,
                cursor,
                end,
                playback: self
                    .playback
                    .as_ref()
                    .map(|p| (Arc::downgrade(p), *p.order.borrow())),
                reply,
            },
            credit: ChunkCredit {
                _slot: slot,
                _payload: payload,
                _reader: Arc::clone(&self.budget),
            },
        };
        self.tx
            .send(TorrentMsg::Reader(ReaderCmd::Pull(request)))
            .await
            .map_err(|_| ReaderError::Stopped)?;
        result.await.map_err(|_| ReaderError::Stopped)?
    }
}

impl Drop for SessionReader {
    fn drop(&mut self) {
        // A full mailbox cannot hide the drop: the actor also expires weak leases on tick.
        if self.playback.take().is_some() {
            let _ = self.tx.try_send(TorrentMsg::Reader(ReaderCmd::Refresh));
        }
    }
}

pub(super) type PlaybackRef = Weak<Playback>;
