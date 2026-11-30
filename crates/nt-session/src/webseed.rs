//! The download task of one web seed (BEP 19), a peer-like block source.
//!
//! The task asks the torrent actor for blocks in batches (like a peer task's `WantBlocks`),
//! maps them to HTTP ranges with [`nt_webseed::planner::Planner`], fetches the ranges with the
//! session's shared [`Fetcher`] (at most [`LANES`] requests at a time) and hands the blocks
//! back through the same path as peer blocks, [`WebEvent::Blocks`]. The actor does the rest
//! (picker claim, in-memory or write-through pieces, hashing, blame). Nothing a web seed
//! sends is trusted before the piece hash matches.
//!
//! Memory is accounted from the start: every range request reserves its length from the
//! session's store buffer *before* the request is sent (holding nothing else while it
//! waits), and the bytes travel with the blocks to the actor, which releases them as the
//! pieces are written. A full buffer therefore stops new requests, like it stops a peer
//! socket's reads.
//!
//! The task ends on the first failure and reports it; backoff and bans are the actor's.

use std::collections::{BTreeMap, VecDeque};
use std::error::Error as _;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use nt_core::{BLOCK_SIZE, BlockRef};
use nt_metainfo::Metainfo;
use nt_storage::Permit;
use nt_webseed::fetch::Seed;
use nt_webseed::planner::{Planner, RangeRequest};
use nt_webseed::url::TorrentPaths;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::torrent::{TorrentCtx, TorrentMsg};

pub(crate) use nt_webseed::fetch::{BlockChunk, FetchConfig, FetchError, Fetcher};

/// Payload of one HTTP range request, at most (also capped by the store buffer's chunk
/// limit). Adjacent blocks, also across pieces, share a request up to this size.
const REQUEST_BYTES: u32 = 1024 * 1024;
/// Range requests of one web seed in flight: the limit on concurrent requests per seed.
const LANES: usize = 2;
/// Pause before asking again after the actor had nothing to give.
const IDLE_POLL: Duration = Duration::from_millis(500);

/// What the tasks of one torrent share.
pub(crate) struct WebCtx {
    pub(crate) meta: Arc<Metainfo>,
    pub(crate) paths: TorrentPaths,
    pub(crate) fetcher: Arc<Fetcher>,
}

impl std::fmt::Debug for WebCtx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebCtx").finish_non_exhaustive()
    }
}

/// Commands from the torrent actor.
#[derive(Debug)]
pub(crate) enum WebCmd {
    /// The answer to [`WebEvent::WantBlocks`]; empty when nothing is left to request.
    Blocks(Vec<BlockRef>),
    /// Stop now (the torrent is complete, stopping, or the seed was banned).
    Close,
}

/// How a web seed task ended.
#[derive(Debug)]
pub(crate) enum WebEnd {
    /// It was told to close (or the torrent actor is gone).
    Closed,
    /// It failed. A permanent failure (refused destination, 404, bad mapping) is not worth a
    /// quick retry.
    Failed { why: String, permanent: bool },
}

/// Events from a web seed task.
#[derive(Debug)]
pub(crate) enum WebEvent {
    /// The task can take this many more blocks.
    WantBlocks(usize),
    /// Blocks fetched over HTTP, with the store-buffer space they occupy.
    Blocks {
        blocks: Vec<(BlockRef, Bytes)>,
        permit: Permit,
    },
    /// The task is over. Always the last event.
    Ended(WebEnd),
}

/// A block being assembled from range responses (it can span several: file boundaries).
struct Slot {
    len: u32,
    filled: u32,
    /// The block arrived whole in one chunk: no copy.
    whole: Option<Bytes>,
    buf: Option<Vec<u8>>,
    /// The store-buffer bytes of what arrived.
    permit: Permit,
}

impl Slot {
    fn new(len: u32) -> Self {
        Self {
            len,
            filled: 0,
            whole: None,
            buf: None,
            permit: Permit::empty(),
        }
    }

    /// Adds a fragment; false if it does not fit the block (a broken mapping).
    fn add(&mut self, offset: u32, data: Bytes, permit: Permit) -> bool {
        let n = data.len() as u32;
        let Some(end) = offset.checked_add(n) else {
            return false;
        };
        if end > self.len || self.filled + n > self.len {
            return false;
        }
        if offset == 0 && n == self.len {
            self.whole = Some(data);
        } else {
            let len = self.len as usize;
            let buf = self.buf.get_or_insert_with(|| vec![0; len]);
            let start = offset as usize;
            match buf.get_mut(start..start + data.len()) {
                Some(dst) => dst.copy_from_slice(&data),
                None => return false,
            }
        }
        self.filled += n;
        self.permit.merge(permit);
        true
    }

    /// BEP 47 pad bytes are zeros: the buffer starts zeroed, only the count matters.
    fn add_zeros(&mut self, len: u32) {
        let total = self.len as usize;
        self.buf.get_or_insert_with(|| vec![0; total]);
        self.filled = (self.filled + len).min(self.len);
    }

    fn is_complete(&self) -> bool {
        self.filled == self.len
    }

    fn into_parts(self) -> (Bytes, Permit) {
        let bytes = self
            .whole
            .or_else(|| self.buf.map(Bytes::from))
            .unwrap_or_default();
        (bytes, self.permit)
    }
}

/// Runs one web seed until it is closed or fails, then reports [`WebEvent::Ended`].
pub(crate) async fn run(
    ctx: Arc<TorrentCtx>,
    web: Arc<WebCtx>,
    key: u32,
    seed: Arc<Seed>,
    mut rx: mpsc::UnboundedReceiver<WebCmd>,
) {
    let end = match drive(&ctx, &web, key, &seed, &mut rx).await {
        Ok(()) => WebEnd::Closed,
        Err(end) => end,
    };
    let _ = ctx
        .events
        .send(TorrentMsg::Web(key, WebEvent::Ended(end)))
        .await;
}

/// The torrent actor is gone.
struct ActorGone;

async fn emit(ctx: &TorrentCtx, key: u32, ev: WebEvent) -> Result<(), ActorGone> {
    ctx.events
        .send(TorrentMsg::Web(key, ev))
        .await
        .map_err(|_| ActorGone)
}

fn failed(why: String, permanent: bool) -> WebEnd {
    WebEnd::Failed { why, permanent }
}

type LaneResult = Result<(Vec<BlockChunk>, Permit), FetchError>;

async fn drive(
    ctx: &Arc<TorrentCtx>,
    web: &Arc<WebCtx>,
    key: u32,
    seed: &Arc<Seed>,
    rx: &mut mpsc::UnboundedReceiver<WebCmd>,
) -> Result<(), WebEnd> {
    // A request never exceeds what a peer task may reserve at once: its reservation is
    // always eventually admitted.
    let request_bytes = REQUEST_BYTES
        .min(u32::try_from(ctx.shared.chunk_limit).unwrap_or(u32::MAX))
        .max(BLOCK_SIZE);
    let Some(max_request) = NonZeroU32::new(request_bytes) else {
        return Ok(());
    };
    let batch_blocks = (request_bytes / BLOCK_SIZE) as usize;
    let mut lanes: JoinSet<LaneResult> = JoinSet::new();
    let mut queue: VecDeque<RangeRequest> = VecDeque::new();
    let mut slots: BTreeMap<BlockRef, Slot> = BTreeMap::new();
    let mut want_pending = false;
    let mut idle_until = Instant::now();
    loop {
        while lanes.len() < LANES
            && let Some(req) = queue.pop_front()
        {
            let web = Arc::clone(web);
            let store = ctx.shared.store.clone();
            let seed = Arc::clone(seed);
            lanes.spawn(async move {
                // Reserve first, holding nothing while waiting: memory is accounted before
                // a byte is requested.
                let permit = store.reserve(req.range().byte_len() as usize).await;
                // Keep redirects across requests and task restarts. The actor owns backoff.
                let chunks = web.fetcher.fetch_range(&seed, &web.paths, &req).await?;
                Ok((chunks, permit))
            });
        }
        let idle = idle_until > Instant::now();
        if !want_pending && !idle && queue.len() + lanes.len() < LANES {
            want_pending = true;
            if emit(ctx, key, WebEvent::WantBlocks(batch_blocks))
                .await
                .is_err()
            {
                return Ok(());
            }
        }
        tokio::select! {
            cmd = rx.recv() => match cmd {
                None | Some(WebCmd::Close) => return Ok(()),
                Some(WebCmd::Blocks(blocks)) => {
                    want_pending = false;
                    if blocks.is_empty() {
                        idle_until = Instant::now() + IDLE_POLL;
                        continue;
                    }
                    let plan = Planner::new(&web.meta, max_request)
                        .plan_blocks(&blocks)
                        .map_err(|e| failed(format!("cannot plan the request: {e}"), true))?;
                    for b in &blocks {
                        slots.insert(*b, Slot::new(b.len));
                    }
                    for span in &plan.padding {
                        if let Some(slot) = slots.get_mut(&span.block) {
                            slot.add_zeros(span.len);
                        }
                    }
                    queue.extend(plan.requests);
                    if deliver(ctx, key, &mut slots).await.is_err() {
                        return Ok(());
                    }
                }
            },
            Some(done) = lanes.join_next(), if !lanes.is_empty() => {
                let (chunks, mut permit) = match done {
                    Ok(Ok(ok)) => ok,
                    Ok(Err(e)) => return Err(failed(describe(&e), !e.is_retryable())),
                    Err(e) => return Err(failed(format!("request task failed: {e}"), false)),
                };
                let bytes: u64 = chunks.iter().map(|c| c.bytes.len() as u64).sum();
                ctx.downloaded.fetch_add(bytes, Ordering::Relaxed);
                ctx.webseed_downloaded.fetch_add(bytes, Ordering::Relaxed);
                for c in chunks {
                    let part = permit.split(c.bytes.len());
                    let added = slots
                        .get_mut(&c.span.block)
                        .is_some_and(|slot| slot.add(c.span.offset, c.bytes, part));
                    if !added {
                        return Err(failed("response does not fit the requested blocks".to_owned(), true));
                    }
                }
                if deliver(ctx, key, &mut slots).await.is_err() {
                    return Ok(());
                }
            }
            () = tokio::time::sleep_until(idle_until), if idle => {}
        }
        if !want_pending && queue.is_empty() && lanes.is_empty() && !slots.is_empty() {
            // Every range finished and a block is still short: the mapping is broken.
            return Err(failed(
                "web seed responses do not cover the requested blocks".to_owned(),
                true,
            ));
        }
    }
}

/// Hands the completed blocks to the actor, in groups of at most `chunk_limit` bytes. Their
/// store-buffer space was reserved with the requests, so nothing waits for the buffer here.
async fn deliver(
    ctx: &TorrentCtx,
    key: u32,
    slots: &mut BTreeMap<BlockRef, Slot>,
) -> Result<(), ActorGone> {
    let ready: Vec<BlockRef> = slots
        .iter()
        .filter(|(_, s)| s.is_complete())
        .map(|(b, _)| *b)
        .collect();
    let limit = ctx.shared.chunk_limit;
    let mut ready = ready.into_iter().peekable();
    while ready.peek().is_some() {
        let mut blocks = Vec::new();
        let mut bytes = 0usize;
        let mut permit = Permit::empty();
        while let Some(b) = ready.peek() {
            let len = b.len as usize;
            if !blocks.is_empty() && bytes + len > limit {
                break;
            }
            bytes += len;
            if let Some(b) = ready.next()
                && let Some(slot) = slots.remove(&b)
            {
                let (data, part) = slot.into_parts();
                permit.merge(part);
                blocks.push((b, data));
            }
        }
        emit(ctx, key, WebEvent::Blocks { blocks, permit }).await?;
    }
    Ok(())
}

/// The error and its causes, for the log.
fn describe(e: &FetchError) -> String {
    let mut out = e.to_string();
    let mut source = e.source();
    while let Some(s) = source {
        out.push_str(": ");
        out.push_str(&s.to_string());
        source = s.source();
    }
    out
}
