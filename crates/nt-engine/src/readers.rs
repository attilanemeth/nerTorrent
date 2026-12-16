use std::fmt;
use std::future::Future;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use nt_api::command::StreamingRange;
use nt_api::read::{ReadError, ReadMode};
use nt_api::{FileIndex, TorrentId};
use nt_session::{ReaderError, SessionReader, TorrentHandle};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};

use crate::{Engine, Msg, Query, QueuedMsg};

pub use nt_session::MAX_READ_CHUNK;

/// Maximum number of admitted readers across one engine.
pub const MAX_READERS_PER_ENGINE: usize = 16;
/// Maximum number of admitted readers for one torrent.
pub const MAX_READERS_PER_TORRENT: usize = 4;
/// Maximum number of outstanding chunk allocations per reader.
pub const MAX_READER_CHUNKS: usize = 2;
/// Maximum payload retained by one reader, including cloned or sliced chunks.
pub const MAX_READER_BYTES: usize = MAX_READ_CHUNK * MAX_READER_CHUNKS;
/// Maximum payload retained across all readers of one engine.
pub const MAX_READER_PAYLOAD_BYTES: usize = MAX_READER_BYTES * MAX_READERS_PER_ENGINE;

pub(crate) struct ReadBounds {
    pub(crate) readers: Arc<Semaphore>,
    pub(crate) payload: Arc<Semaphore>,
    pub(crate) order: Arc<AtomicU64>,
    pub(crate) shutdown: watch::Sender<bool>,
}

impl Default for ReadBounds {
    fn default() -> Self {
        Self {
            readers: Arc::new(Semaphore::new(MAX_READERS_PER_ENGINE)),
            payload: Arc::new(Semaphore::new(MAX_READER_PAYLOAD_BYTES)),
            order: Arc::new(AtomicU64::new(1)),
            shutdown: watch::channel(false).0,
        }
    }
}

pub(crate) fn next_order(order: &AtomicU64) -> u64 {
    order.fetch_add(1, Ordering::Relaxed)
}

pub(crate) struct OpenReader {
    pub(crate) torrent: Option<TorrentHandle>,
    pub(crate) file: usize,
    pub(crate) paused: bool,
    pub(crate) lease: [OwnedSemaphorePermit; 2],
    pub(crate) payload: Arc<Semaphore>,
    pub(crate) order: Arc<AtomicU64>,
    pub(crate) playback: Option<(NonZeroU64, u64)>,
    pub(crate) lifetime: ReaderLifetime,
}

#[derive(Clone)]
pub(crate) struct ResumeReader {
    pub(crate) id: TorrentId,
    pub(crate) entry: watch::Receiver<bool>,
    pub(crate) actor: Option<TorrentHandle>,
    pub(crate) order: u64,
    pub(crate) opening: bool,
}

pub(crate) struct ReaderLifetime {
    pub(crate) shutdown: watch::Receiver<bool>,
    pub(crate) removed: watch::Receiver<bool>,
}

impl ReaderLifetime {
    fn check(&self) -> Result<(), ReadError> {
        if *self.shutdown.borrow() || self.shutdown.has_changed().is_err() {
            Err(ReadError::EngineStopped)
        } else if *self.removed.borrow() {
            Err(ReadError::Stopped)
        } else {
            Ok(())
        }
    }

    async fn run<T>(
        &self,
        work: impl Future<Output = Result<T, ReadError>>,
    ) -> Result<T, ReadError> {
        self.check()?;
        let mut shutdown = self.shutdown.clone();
        let mut removed = self.removed.clone();
        tokio::select! {
            biased;
            _ = shutdown.changed() => Err(ReadError::EngineStopped),
            _ = removed.changed() => {
                self.check()?;
                Err(ReadError::Stopped)
            }
            result = work => {
                self.check()?;
                result
            }
        }
    }
}

/// A seekable, single-file reader bound to the torrent actor that opened it.
///
/// Chunks stop at a piece boundary, the selected range end or [`MAX_READ_CHUNK`]. Data is
/// trusted according to the actor's current verified piece set, including accepted resume
/// records. Reading does not rehash the file. The reader can be moved to another thread or
/// runtime. Clones and slices of its chunks retain the allocation's credits until dropped.
pub struct VerifiedReader {
    session: SessionReader,
    lifetime: ReaderLifetime,
    playback: Option<PlaybackControl>,
    position: u64,
    end: u64,
}

struct PlaybackControl {
    id: TorrentId,
    actor: TorrentHandle,
    commands: mpsc::Sender<QueuedMsg>,
    order: Arc<AtomicU64>,
    resume: Option<ResumeSeek>,
}

type ResumeReply = oneshot::Receiver<Result<TorrentHandle, ReadError>>;

enum ResumeSeek {
    Queued(ResumeReply),
    Pending(ResumeReader),
}

impl Engine {
    /// Opens a capability for one payload file without reading its contents.
    ///
    /// The initial range is the entire file. Playback mode resumes a user-paused torrent
    /// through the ordinary persistent resume path, subject to the download queue.
    ///
    /// # Errors
    /// The torrent or file is unavailable, the file is skipped, or reader admission is full.
    /// See [`ReadError`] for lifecycle and storage errors.
    pub async fn open_reader(
        &self,
        id: TorrentId,
        file: FileIndex,
        mode: ReadMode,
    ) -> Result<VerifiedReader, ReadError> {
        let open = Self::ask(&self.queries, |reply| {
            Query::OpenReader(id, file, mode, reply)
        })
        .await
        .ok_or(ReadError::EngineStopped)??;
        let OpenReader {
            torrent,
            file,
            paused,
            lease,
            payload,
            order,
            playback,
            lifetime,
        } = open;
        let removed = lifetime.removed.clone();
        let open_session = |torrent: TorrentHandle| async move {
            let session = torrent
                .open_verified_read(
                    file,
                    playback,
                    lease,
                    payload,
                    MAX_READER_CHUNKS,
                    Some(removed),
                )
                .await
                .map_err(read_error)?;
            Ok((torrent, session))
        };
        let resume = |actor| ResumeReader {
            id,
            entry: lifetime.removed.clone(),
            actor,
            order: playback.map_or(0, |(_, order)| order),
            opening: true,
        };
        let (actor, session) = match torrent {
            Some(torrent) => {
                let (actor, session) = lifetime.run(open_session(torrent)).await?;
                if paused && playback.is_some() {
                    lifetime
                        .run(resume_reader(&self.tx, resume(Some(actor.clone()))))
                        .await?;
                }
                (actor, session)
            }
            None => {
                let actor = lifetime.run(resume_reader(&self.tx, resume(None))).await?;
                lifetime.run(open_session(actor)).await?
            }
        };
        let end = session.file_len();
        let reader = VerifiedReader {
            session,
            lifetime,
            playback: playback.map(|_| PlaybackControl {
                id,
                actor,
                commands: self.tx.clone(),
                order,
                resume: None,
            }),
            position: 0,
            end,
        };
        if end == 0 {
            reader.session.finish_range();
        }
        Ok(reader)
    }
}

impl fmt::Debug for VerifiedReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VerifiedReader")
            .field("file_len", &self.file_len())
            .field("position", &self.position)
            .field("end", &self.end)
            .finish_non_exhaustive()
    }
}

impl PlaybackControl {
    fn seek(&mut self, entry: watch::Receiver<bool>, order: u64) {
        let request = ResumeReader {
            id: self.id,
            entry,
            actor: Some(self.actor.clone()),
            order,
            opening: false,
        };
        let (reply, result) = oneshot::channel();
        self.resume = match self
            .commands
            .try_send(Msg::ResumeReader(request.clone(), reply).into())
        {
            Ok(()) => Some(ResumeSeek::Queued(result)),
            Err(mpsc::error::TrySendError::Full(_)) => Some(ResumeSeek::Pending(request)),
            Err(mpsc::error::TrySendError::Closed(_)) => None,
        };
    }

    async fn finish_seek(&mut self, lifetime: &ReaderLifetime) -> Result<(), ReadError> {
        if let Some(ResumeSeek::Pending(request)) = &self.resume {
            let slot = lifetime
                .run(async {
                    self.commands
                        .reserve()
                        .await
                        .map_err(|_| ReadError::EngineStopped)
                })
                .await?;
            let (reply, result) = oneshot::channel();
            slot.send(Msg::ResumeReader(request.clone(), reply).into());
            self.resume = Some(ResumeSeek::Queued(result));
        }
        if let Some(ResumeSeek::Queued(reply)) = &mut self.resume {
            let result = lifetime
                .run(async { reply.await.map_err(|_| ReadError::EngineStopped)? })
                .await;
            self.resume = None;
            result?;
        }
        Ok(())
    }
}

impl VerifiedReader {
    /// Total file length in bytes, independent of the selected range.
    #[must_use]
    pub const fn file_len(&self) -> u64 {
        self.session.file_len()
    }

    /// File-relative position of the next byte.
    #[must_use]
    pub const fn position(&self) -> u64 {
        self.position
    }

    /// Replaces the selected range and resets the cursor to its first byte.
    ///
    /// Empty intervals are valid. A playback seek takes ownership of the automatic
    /// window and can resume a paused torrent for a nonempty interval. The next pull uses the new origin.
    ///
    /// # Errors
    /// The range lies outside the file, the torrent was removed, or the engine stopped.
    pub fn seek_range(&mut self, range: StreamingRange) -> Result<(), ReadError> {
        if range.offset > self.file_len() || range.len > self.file_len() - range.offset {
            return Err(ReadError::InvalidRange);
        }
        self.lifetime.check()?;
        self.position = range.offset;
        self.end = range.offset + range.len;
        if let Some(playback) = &mut self.playback {
            let order = next_order(&playback.order);
            self.session.seek(order);
            if range.len == 0 {
                playback.resume = None;
            } else {
                playback.seek(self.lifetime.removed.clone(), order);
            }
        }
        if self.position == self.end {
            self.session.finish_range();
        }
        Ok(())
    }

    /// Returns the next verified chunk, or None at the selected range's end.
    ///
    /// This method is cancel-safe. Dropping its future leaves the cursor unchanged and
    /// releases the cancelled pull's credits after any issued disk job drains. Hold at
    /// most two chunks (including their clones and slices). Further pulls wait for a credit.
    ///
    /// # Errors
    /// The torrent or file can no longer be read, a required piece cannot progress, or
    /// the disk read failed. An error leaves the cursor unchanged.
    pub async fn next_chunk(&mut self) -> Result<Option<Bytes>, ReadError> {
        self.lifetime.check()?;
        if let Some(playback) = &mut self.playback {
            playback.finish_seek(&self.lifetime).await?;
        }
        if self.position == self.end {
            return Ok(None);
        }
        let bytes = self
            .lifetime
            .run(async {
                self.session
                    .pull(self.position, self.end)
                    .await
                    .map_err(read_error)
            })
            .await?;
        self.position += bytes.len() as u64;
        if self.position == self.end {
            self.session.finish_range();
        }
        Ok(Some(bytes))
    }
}

async fn resume_reader(
    commands: &mpsc::Sender<QueuedMsg>,
    request: ResumeReader,
) -> Result<TorrentHandle, ReadError> {
    Engine::ask(commands, |reply| Msg::ResumeReader(request, reply))
        .await
        .ok_or(ReadError::EngineStopped)?
}

fn read_error(error: ReaderError) -> ReadError {
    match error {
        ReaderError::NoMetadata => ReadError::NoMetadata,
        ReaderError::InvalidFile => ReadError::InvalidFile,
        ReaderError::InvalidRange => ReadError::InvalidRange,
        ReaderError::Skipped => ReadError::Skipped,
        ReaderError::Paused => ReadError::Paused,
        ReaderError::Queued => ReadError::Queued,
        ReaderError::Busy => ReadError::Busy,
        ReaderError::StorageUnavailable => ReadError::StorageUnavailable,
        ReaderError::Io => ReadError::Io,
        ReaderError::Superseded => ReadError::Superseded,
        ReaderError::Stopped => ReadError::Stopped,
    }
}
