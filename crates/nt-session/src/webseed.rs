//! The download task of one web seed (BEP 19), a peer-like block source.
//!
//! The task asks the torrent actor for blocks in batches (like a peer task's `WantBlocks`),
//! maps them to HTTP ranges with [`nt_webseed::planner::Planner`], fetches the ranges with the
//! session's shared [`Fetcher`] (at most [`LANES`] requests at a time) and hands the blocks
//! back through the same path as peer blocks, [`WebEvent::Blocks`]. The actor does the rest
//! (picker claim, in-memory or write-through pieces, hashing, blame). Nothing a web seed
//! sends is trusted before the piece hash matches.
//!
//! Blocks connected by HTTP ranges share a byte reservation. Unlimited downloads take it
//! from the store before issuing requests. Limited downloads assemble blocks in a separate
//! staging budget and take the store reservation when the whole group is ready. The actor
//! receives the blocks with their store permits and releases them as pieces are written.
//!
//! The task ends on the first failure and reports it; backoff and bans are the actor's.

use std::collections::{BTreeMap, VecDeque};
use std::error::Error as _;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use nt_core::{BLOCK_SIZE, BlockRef};
use nt_metainfo::Metainfo;
use nt_storage::Permit;
use nt_webseed::fetch::Seed;
use nt_webseed::planner::{Plan, Planner, RangeRequest};
use nt_webseed::url::TorrentPaths;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::bandwidth::WebDownload;
use crate::session::network::TaskGuard;
use crate::torrent::{TorrentCtx, TorrentMsg};

pub(crate) use nt_webseed::fetch::{BlockChunk, FetchConfig, FetchError, Fetcher};

#[cfg(test)]
mod tests;

/// Maximum total block size for one HTTP range request, also capped by the store's chunk limit.
const REQUEST_BYTES: u32 = 1024 * 1024;
/// Session-wide byte budget for rate-limited groups outside the store.
pub(crate) const STAGING_BYTES: usize = 8 * REQUEST_BYTES as usize;
/// Range requests of one web seed in flight: the limit on concurrent requests per seed.
const LANES: usize = 2;
/// Most url-list entries used by a torrent.
pub(crate) const MAX_WEB_URLS: usize = 16;
/// Pause before asking again after the actor had nothing to give.
const IDLE_POLL: Duration = Duration::from_millis(500);

pub(crate) fn max_bandwidth_lanes(max_webseeds: usize) -> usize {
    max_webseeds.min(MAX_WEB_URLS) * LANES
}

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
    /// Store permit for the block, including padding, held until handoff.
    permit: Permit,
    /// Bytes that came over the wire; the rest of the block is local padding zeros.
    fetched: usize,
}

impl Slot {
    fn new(len: u32, permit: Permit) -> Self {
        Self {
            len,
            filled: 0,
            whole: None,
            buf: None,
            permit,
            fetched: 0,
        }
    }

    /// Adds a fragment; false if it does not fit the block (a broken mapping).
    fn add(&mut self, offset: u32, data: Bytes) -> bool {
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
        self.fetched += n as usize;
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

    /// Transfers the fetched-byte permit and releases the reservation for local zeros.
    fn into_parts(mut self) -> (Bytes, Permit) {
        let bytes = self
            .whole
            .or_else(|| self.buf.map(Bytes::from))
            .unwrap_or_default();
        let permit = if self.fetched == self.permit.bytes() {
            self.permit
        } else {
            self.permit.split(self.fetched)
        };
        (bytes, permit)
    }
}

/// Blocks connected by the original HTTP ranges, admitted in a single reservation.
#[derive(Default)]
struct Download {
    blocks: Vec<BlockRef>,
    bytes: usize,
    plan: Plan,
}

impl Download {
    /// Assigns the reservation to its blocks before making their requests runnable.
    fn admit(self, mut permit: Permit, slots: &mut BTreeMap<BlockRef, Slot>) -> Vec<RangeRequest> {
        for block in self.blocks {
            slots.insert(
                block,
                Slot::new(block.len, permit.split(block.len as usize)),
            );
        }
        for span in self.plan.padding {
            if let Some(slot) = slots.get_mut(&span.block) {
                slot.add_zeros(span.len);
            }
        }
        self.plan.requests
    }
}

/// Partitions the original plan into independently reservable groups. Because requests
/// and spans are in piece-space order, a group ends at the first block boundary that
/// no request crosses. Local padding belongs to the group containing its block.
fn plan_downloads(
    meta: &Metainfo,
    mut blocks: Vec<BlockRef>,
    limit: NonZeroU32,
) -> Result<Vec<Download>, WebEnd> {
    let bytes: u64 = blocks.iter().map(|b| u64::from(b.len)).sum();
    if bytes > u64::from(limit.get()) {
        return Err(failed(
            "a web seed batch exceeds the store reservation limit".to_owned(),
            true,
        ));
    }

    if !blocks.is_sorted() {
        blocks.sort_unstable();
    }
    let plan = Planner::new(meta, limit)
        .plan_blocks(&blocks)
        .map_err(|e| failed(format!("cannot plan the request: {e}"), true))?;
    if blocks.len() == 1 || (plan.requests.len() == 1 && plan.padding.is_empty()) {
        return Ok(vec![Download {
            blocks,
            bytes: bytes as usize,
            plan,
        }]);
    }

    let mut requests = plan.requests.into_iter().peekable();
    let mut padding = plan.padding.into_iter().peekable();
    let mut groups = Vec::new();
    let mut group = Download::default();
    for block in blocks {
        group.bytes += block.len as usize;
        group.blocks.push(block);
        while let Some(span) = padding.next_if(|span| span.block == block) {
            group.plan.padding.push(span);
        }
        while let Some(request) =
            requests.next_if(|r| r.spans().first().is_some_and(|s| s.block == block))
        {
            group.plan.requests.push(request);
        }
        let last_span = group.plan.requests.last().and_then(|r| r.spans().last());
        if last_span.is_none_or(|span| span.block == block) {
            groups.push(std::mem::take(&mut group));
        }
    }
    Ok(groups)
}

/// Runs one web seed until it is closed or fails, then reports [`WebEvent::Ended`].
pub(crate) async fn run(
    task: TaskGuard,
    ctx: Arc<TorrentCtx>,
    web: Arc<WebCtx>,
    key: u32,
    seed: Arc<Seed>,
    rx: mpsc::UnboundedReceiver<WebCmd>,
    cancel: tokio_util::sync::CancellationToken,
) {
    let end = task.run(run_lanes(&ctx, web, key, seed, rx, cancel)).await;
    // Ended returns the picker claims. A full actor inbox must not hold up rebinding.
    let _ = emit(&ctx, key, WebEvent::Ended(end)).await;
}

async fn run_lanes(
    ctx: &Arc<TorrentCtx>,
    web: Arc<WebCtx>,
    key: u32,
    seed: Arc<Seed>,
    mut rx: mpsc::UnboundedReceiver<WebCmd>,
    cancel: tokio_util::sync::CancellationToken,
) -> WebEnd {
    let mut slots = BTreeMap::new();
    let mut lanes = JoinSet::new();
    let hub = &ctx.shared.bandwidth;
    let epoch = tokio::select! {
        biased;
        () = cancel.cancelled() => None,
        _ = rx.recv() => None,
        epoch = hub.wait_download_running(&ctx.info_hash) => Some(epoch),
    };
    let result = if let Some(epoch) = epoch {
        tokio::select! {
            biased;
            () = cancel.cancelled() => Ok(()),
            () = hub.wait_download_interrupted(&ctx.info_hash, epoch) => Ok(()),
            result = drive(ctx, &web, key, &seed, &mut rx, &mut lanes, &mut slots) => result,
        }
    } else {
        Ok(())
    };
    // Drop any in-flight response bytes before releasing the reservations that cover them.
    lanes.shutdown().await;
    drop(slots);
    match result {
        Ok(()) => WebEnd::Closed,
        Err(end) => end,
    }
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

/// A lane either waits for admission or fetches a range whose blocks have been admitted.
enum LaneResult {
    Admitted(Download, Permit),
    Fetched(Result<Vec<BlockChunk>, FetchError>),
    Staged(Result<BTreeMap<BlockRef, Slot>, WebEnd>),
}

/// Drives the HTTP lanes and hands off completed blocks as they become available.
async fn drive(
    ctx: &Arc<TorrentCtx>,
    web: &Arc<WebCtx>,
    key: u32,
    seed: &Arc<Seed>,
    rx: &mut mpsc::UnboundedReceiver<WebCmd>,
    lanes: &mut JoinSet<LaneResult>,
    slots: &mut BTreeMap<BlockRef, Slot>,
) -> Result<(), WebEnd> {
    // Size the picker batch in whole blocks, so even a coalesced request with two
    // partial ends stays within the peer reservation limit after rounding.
    // A sub-block store requests one block per batch, charged at min(block length, capacity).
    let request_bytes = ctx
        .shared
        .chunk_limit
        .clamp(BLOCK_SIZE as usize, REQUEST_BYTES as usize) as u32;
    let max_request = NonZeroU32::new(request_bytes).expect("a block is nonempty");
    let batch_blocks = (request_bytes / BLOCK_SIZE) as usize;
    let mut pending: VecDeque<Download> = VecDeque::new();
    let mut ready: VecDeque<RangeRequest> = VecDeque::new();
    let mut want_pending = false;
    let mut idle_until = Instant::now();
    loop {
        while lanes.len() < LANES {
            // Give admitted blocks every lane they still need before starting new
            // admissions. A lane waiting in the FIFO can never strand a continuation.
            if let Some(req) = ready.pop_front() {
                let ctx = Arc::clone(ctx);
                let web = Arc::clone(web);
                let seed = Arc::clone(seed);
                lanes.spawn(
                    async move { LaneResult::Fetched(fetch(&ctx, &web, &seed, &req).await) },
                );
            } else if let Some(download) = pending.pop_front() {
                if !download.plan.requests.is_empty()
                    && ctx.shared.bandwidth.download_limited(&ctx.info_hash)
                {
                    let ctx = Arc::clone(ctx);
                    let web = Arc::clone(web);
                    let seed = Arc::clone(seed);
                    lanes.spawn(async move {
                        LaneResult::Staged(fetch_staged(&ctx, &web, &seed, download).await)
                    });
                } else if let Some(permit) = ctx.shared.store.try_reserve(download.bytes) {
                    let has_padding = !download.plan.padding.is_empty();
                    ready.extend(download.admit(permit, slots));
                    if has_padding && deliver(ctx, key, slots).await.is_err() {
                        return Ok(());
                    }
                } else {
                    let store = ctx.shared.store.clone();
                    lanes.spawn(async move {
                        let permit = store.reserve(download.bytes).await;
                        LaneResult::Admitted(download, permit)
                    });
                }
            } else {
                break;
            }
        }
        let idle = idle_until > Instant::now();
        if !want_pending && !idle && pending.len() + ready.len() + lanes.len() < LANES {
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
                    pending.extend(plan_downloads(&web.meta, blocks, max_request)?);
                }
            },
            Some(done) = lanes.join_next(), if !lanes.is_empty() => {
                match done {
                    Ok(LaneResult::Admitted(download, permit)) => {
                        ready.extend(download.admit(permit, slots));
                    }
                    Ok(LaneResult::Fetched(result)) => {
                        receive(slots, result.map_err(fetch_failure)?)?;
                    }
                    Ok(LaneResult::Staged(result)) => slots.extend(result?),
                    Err(e) => return Err(failed(format!("request task failed: {e}"), false)),
                }
                if deliver(ctx, key, slots).await.is_err() {
                    return Ok(());
                }
            }
            () = tokio::time::sleep_until(idle_until), if idle => {}
        }
        if !want_pending
            && pending.is_empty()
            && ready.is_empty()
            && lanes.is_empty()
            && !slots.is_empty()
        {
            // Every range finished and a block is still short: the mapping is broken.
            return Err(failed(
                "web seed responses do not cover the requested blocks".to_owned(),
                true,
            ));
        }
    }
}

async fn fetch(
    ctx: &TorrentCtx,
    web: &WebCtx,
    seed: &Seed,
    request: &RangeRequest,
) -> Result<Vec<BlockChunk>, FetchError> {
    let quota = WebDownload::new(&ctx.shared.bandwidth, ctx.info_hash)
        .with_counters(&ctx.downloaded, &ctx.webseed_downloaded);
    web.fetcher
        .fetch_range_throttled(seed, &web.paths, request, quota)
        .await
}

fn fetch_failure(error: FetchError) -> WebEnd {
    if matches!(error, FetchError::NetworkClosed) {
        return WebEnd::Closed;
    }
    failed(describe(&error), !error.is_retryable())
}

/// Completes the connected group under a separate byte budget. The transition to the
/// store needs no further network reads or quota, even for blocks spanning files.
async fn fetch_staged(
    ctx: &TorrentCtx,
    web: &WebCtx,
    seed: &Seed,
    download: Download,
) -> Result<BTreeMap<BlockRef, Slot>, WebEnd> {
    let bytes = download.bytes;
    let staging = ctx.shared.webseed_staging.reserve(bytes).await;
    let mut slots = BTreeMap::new();
    for request in download.admit(staging, &mut slots) {
        let chunks = fetch(ctx, web, seed, &request)
            .await
            .map_err(fetch_failure)?;
        receive(&mut slots, chunks)?;
    }
    if slots.values().any(|slot| !slot.is_complete()) {
        return Err(failed(
            "web seed responses do not cover the requested blocks".to_owned(),
            true,
        ));
    }
    let mut store = ctx.shared.store.reserve(bytes).await;
    for (&block, slot) in &mut slots {
        slot.permit = store.split(block.len as usize);
    }
    Ok(slots)
}

/// Places each fragment in its already reserved block.
fn receive(slots: &mut BTreeMap<BlockRef, Slot>, chunks: Vec<BlockChunk>) -> Result<(), WebEnd> {
    for c in chunks {
        if !slots
            .get_mut(&c.span.block)
            .is_some_and(|slot| slot.add(c.span.offset, c.bytes))
        {
            return Err(failed(
                "response does not fit the requested blocks".to_owned(),
                true,
            ));
        }
    }
    Ok(())
}

/// Hands completed blocks to the actor, in groups of at most `chunk_limit` payload bytes.
/// A block with a shorter permit (padding or a sub-block store) ends its group so the
/// actor's length-based split assigns the correct permit to each block.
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
                let short_permit = part.bytes() < data.len();
                permit.merge(part);
                blocks.push((b, data));
                if short_permit {
                    break;
                }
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
