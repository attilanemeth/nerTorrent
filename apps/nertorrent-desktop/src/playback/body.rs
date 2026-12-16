//! Streams verified chunks with a one-frame handoff and cancelable pulls.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use hyper::body::{Body, Bytes, Frame};
use nt_api::read::ReadError;
use nt_api::snapshot::TorrentState;
use nt_engine::VerifiedReader;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, sleep_until};

use super::registry::{GetPermit, Handle, Stream};
use super::{FlowStatus, PlaybackError};

pub(super) const FIRST_BYTE: Duration = Duration::from_secs(25);
const NEXT_BYTE: Duration = Duration::from_secs(30);
const BUFFERING_DELAY: Duration = Duration::from_secs(1);

type Item = Result<Frame<Bytes>, PlaybackError>;

pub(super) struct PlaybackBody {
    frames: Option<mpsc::Receiver<Item>>,
    producer: Option<JoinHandle<()>>,
    _permit: Option<GetPermit>,
}

impl PlaybackBody {
    pub fn empty() -> Self {
        Self {
            frames: None,
            producer: None,
            _permit: None,
        }
    }

    pub async fn start(
        mut reader: impl ChunkReader + Send + 'static,
        length: u64,
        permit: GetPermit,
        progress: Progress,
        deadline: Instant,
    ) -> Result<Self, PlaybackError> {
        let (sender, receiver) = mpsc::channel(1);
        let slot = sender
            .reserve()
            .await
            .map_err(|_| PlaybackError::Unavailable)?;
        let first = progress.pull(&mut reader, length, deadline).await?;
        let remaining = length - first.len() as u64;
        slot.send(Ok(Frame::data(first)));
        progress.report(FlowStatus::Streaming).await;
        let producer = tokio::spawn(pump(sender, reader, remaining, progress));
        Ok(Self {
            frames: Some(receiver),
            producer: Some(producer),
            _permit: Some(permit),
        })
    }
}

impl Drop for PlaybackBody {
    fn drop(&mut self) {
        if let Some(producer) = &self.producer {
            producer.abort();
        }
    }
}

impl Body for PlaybackBody {
    type Data = Bytes;
    type Error = PlaybackError;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Item>> {
        match &mut self.frames {
            Some(receiver) => receiver.poll_recv(cx),
            None => Poll::Ready(None),
        }
    }

    fn is_end_stream(&self) -> bool {
        self.frames.is_none()
    }
}

pub(super) trait ChunkReader {
    fn next_chunk(&mut self) -> impl Future<Output = Result<Option<Bytes>, ReadError>> + Send;
}

impl ChunkReader for VerifiedReader {
    async fn next_chunk(&mut self) -> Result<Option<Bytes>, ReadError> {
        Self::next_chunk(self).await
    }
}

async fn pump(
    sender: mpsc::Sender<Item>,
    mut reader: impl ChunkReader,
    mut remaining: u64,
    progress: Progress,
) {
    let mut stopped = progress.stream.stopped.clone();
    while remaining > 0 {
        // Never start a disk read while the previous frame owns the only slot.
        let slot = tokio::select! {
            biased;
            _ = stopped.wait_for(|stopped| *stopped) => return,
            slot = sender.reserve() => match slot {
                Ok(slot) => slot,
                Err(_) => return,
            },
        };
        let result = tokio::select! {
            biased;
            () = sender.closed() => return,
            result = progress.pull(&mut reader, remaining, Instant::now() + NEXT_BYTE) => result,
        };
        match result {
            Ok(bytes) => {
                remaining -= bytes.len() as u64;
                slot.send(Ok(Frame::data(bytes)));
            }
            Err(error) => {
                progress.report(FlowStatus::Error(error)).await;
                slot.send(Err(error));
                return;
            }
        }
    }
}

#[derive(Clone)]
pub(super) struct Progress {
    pub stream: Arc<Stream>,
    pub registry: Handle,
    pub attempt: u64,
}

impl Progress {
    pub async fn report(&self, status: FlowStatus) {
        self.registry
            .report(self.stream.stream_id, self.attempt, status)
            .await;
    }

    async fn pull(
        &self,
        reader: &mut impl ChunkReader,
        remaining: u64,
        deadline: Instant,
    ) -> Result<Bytes, PlaybackError> {
        let mut stopped = self.stream.stopped.clone();
        let pull = reader.next_chunk();
        let timeout = sleep_until(deadline);
        let buffering = sleep(BUFFERING_DELAY);
        tokio::pin!(pull, timeout, buffering);
        let mut waiting = None;
        loop {
            tokio::select! {
                biased;
                () = super::canceled(&mut stopped) => return Err(PlaybackError::Read(ReadError::Stopped)),
                () = &mut timeout => return Err(PlaybackError::PieceTimeout),
                result = &mut pull => {
                    let bytes = result.map_err(PlaybackError::Read)?
                        .filter(|chunk| !chunk.is_empty() && chunk.len() as u64 <= remaining)
                        .ok_or(PlaybackError::Read(ReadError::Io))?;
                    if waiting.is_some() {
                        self.report(FlowStatus::Streaming).await;
                    }
                    return Ok(bytes);
                }
                () = &mut buffering => {
                    let snapshot = self.stream.engine.snapshot();
                    let queued = snapshot.torrents.get(&self.stream.key.id)
                        .is_some_and(|torrent| torrent.row.state == TorrentState::Queued);
                    let status = if queued { FlowStatus::WaitingForDownloadSlot } else { FlowStatus::Buffering };
                    if waiting != Some(status) {
                        self.report(status).await;
                        waiting = Some(status);
                    }
                    buffering.as_mut().reset(Instant::now() + BUFFERING_DELAY);
                }
            }
        }
    }
}
