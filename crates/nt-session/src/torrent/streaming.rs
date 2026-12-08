//! Sequential download and streaming ("watch while downloading") in the torrent actor.
//!
//! * **Sequential** is a flag on the picker (`Picker::set_sequential`): pieces are requested in
//!   ascending order within each priority, so a `Skip` piece is still never requested and a
//!   `High` file still goes first. The flag is part of the resume record.
//! * **Streaming** gives a read-ahead window of one file a playback schedule. The window is
//!   sized by playback rate and estimated fetch latency, bounded by the caller's range. Its
//!   pieces get deadlines from [`DeadlineScheduler::byte_range_deadlines`] (the first covering
//!   piece is due now, later ones after the byte distance at the playback rate). The scheduler
//!   is a second, parallel owner of the *requests* of those pieces: a peer's `WantBlocks` is
//!   first answered from [`DeadlineScheduler::pick_time_critical_with_actions`] (the peer predicted to be
//!   fastest wins each block; a duplicate request goes to a second peer only while that peer can
//!   still beat the deadline; the slower request is cancelled when the block arrives) and the
//!   rest of the batch from the regular picker with the deadline pieces masked out of the
//!   peer's availability. The regular picker stays the owner of block *arrival*, hashing and
//!   parole, and sees every accepted block, so clearing the window hands the pieces back
//!   without a seam.
//! * Moving the window (a seek) is another `set_streaming_range`: pieces that left the window
//!   go back to the regular picker (their requests are cancelled), new ones take over the
//!   blocks already received and the requests already in flight.
//! * Streaming ranges are transient (not in the resume record); sequential mode persists.
//! * [`TorrentHandle::read_range`](crate::TorrentHandle::read_range) waits until the pieces
//!   covering a range are verified and returns the bytes read through the disk pool.
//!
//! The actor supplies monotonic time to the sans-IO scheduler. Matched streaming requests
//! provide latency samples, and the actor reuses the peer's existing download rate.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use nt_core::{BLOCK_SIZE, Bitfield, BlockRef, PieceIndex, blocks_in_piece};
use nt_picker::deadline::{ByteRangeDeadlines, DeadlineScheduler, PeerEstimate, PickActions};
use nt_picker::{PeerKey, Picker};
use nt_storage::DiskJob;
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, info, warn};

use super::{Actor, IoEvent, PeerEntry, PieceState, send_cancels_for};
use crate::peer::PeerCmd;
use crate::select;
use crate::stats::TorrentState;

/// Longest window of one streaming request; a longer request is clamped.
pub(crate) const MAX_WINDOW_BYTES: u64 = 128 << 20;
/// Largest `read_range` request.
pub const MAX_READ_RANGE: u64 = 8 << 20;
/// `read_range` calls one torrent keeps waiting; further ones are refused.
const MAX_PENDING_READS: usize = 64;
/// Initial estimate until a peer answers a streaming request.
const DEFAULT_RTT: Duration = Duration::from_millis(150);
const DEFAULT_RATE: u64 = 64 << 10;
const MIN_RATE: u64 = 4 << 10;
const INITIAL_LIMIT: usize = 32;
const MIN_READ_AHEAD: Duration = Duration::from_secs(2);
const POLL_INTERVAL: Duration = Duration::from_millis(250);
/// Bounds of one latency sample. A reply older than the clock resolution is a measurement
/// artifact; one slower than this says nothing about the path (a stall, not a latency).
const MIN_RTT_SAMPLE: Duration = Duration::from_millis(1);
const MAX_RTT_SAMPLE: Duration = Duration::from_secs(10);
/// One sample can raise the smoothed estimate to at most this multiple of its prior value, so
/// a single outlier cannot swing the scheduler's predictions.
const MAX_RTT_STEP: u32 = 4;

/// Why a streaming or read request failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StreamError {
    /// The torrent was shut down before the request could be applied.
    #[error("the torrent has stopped")]
    Stopped,
    /// A magnet torrent has no file list before its metadata arrives.
    #[error("the torrent has no metadata yet")]
    NoMetadata,
    /// The file index is not in the torrent.
    #[error("no such file")]
    BadIndex,
    /// The range is empty or ends past the end of the file.
    #[error("the byte range is empty or outside the file")]
    BadRange,
    /// The playback rate must be positive.
    #[error("the playback rate must be positive")]
    BadRate,
    /// The read is larger than [`MAX_READ_RANGE`].
    #[error("the read is larger than {MAX_READ_RANGE} bytes")]
    TooLarge,
    /// The range lies in a skipped file, so its pieces will not be downloaded.
    #[error("the range is in a skipped file")]
    Skipped,
    /// Too many `read_range` calls are already waiting on this torrent.
    #[error("too many reads are waiting")]
    Busy,
    /// Reading the data failed.
    #[error("read failed: {0}")]
    Io(String),
}

/// What [`TorrentHandle`](crate::TorrentHandle) asks of the actor for streaming.
#[derive(Debug)]
pub(crate) enum StreamCmd {
    Sequential(bool),
    Range {
        file: usize,
        offset: u64,
        len: u64,
        bytes_per_sec: u64,
    },
    Clear,
    Read {
        file: usize,
        offset: u64,
        len: u64,
        reply: oneshot::Sender<Result<Bytes, StreamError>>,
    },
}

pub(crate) type StreamReply = oneshot::Sender<Result<(), StreamError>>;

#[derive(Default)]
struct StreamPeer {
    srtt: Option<Duration>,
    target: usize,
    other_slots: usize,
}

impl StreamPeer {
    fn rtt(&self) -> Duration {
        self.srtt.unwrap_or(DEFAULT_RTT)
    }

    /// Folds one sample into the estimate: clamped to [`MIN_RTT_SAMPLE`]..=[`MAX_RTT_SAMPLE`],
    /// and counted as at most [`MAX_RTT_STEP`] times the prior estimate.
    fn observe_rtt(&mut self, sample: Duration) -> Duration {
        let sample = sample.clamp(MIN_RTT_SAMPLE, MAX_RTT_SAMPLE);
        let srtt = self.srtt.map_or(sample, |prior| {
            let sample = sample.min(prior.saturating_mul(MAX_RTT_STEP));
            if sample >= prior {
                prior + (sample - prior) / 8
            } else {
                prior - (prior - sample) / 8
            }
        });
        self.srtt = Some(srtt);
        srtt
    }

    fn estimate(&self, peer: &PeerEntry) -> PeerEstimate {
        PeerEstimate {
            bytes_per_sec: download_rate(peer.rate.down),
            rtt: self.rtt(),
            other_queued_bytes: self.other_slots as u64 * u64::from(BLOCK_SIZE),
            request_limit: if open(peer) {
                self.target.saturating_sub(self.other_slots)
            } else {
                0
            },
        }
    }
}

/// The request latency a reply shows: the time from sending the request to the socket read
/// that delivered the block, without `queued`, the serialization time of the bytes that were
/// queued on the wire at that moment (the scheduler adds those separately, so counting them
/// here would charge the queue twice). `None` when the reply predates the request: it answered
/// an earlier, cancelled request for the same block and says nothing about this one.
fn rtt_sample(sent: Instant, received: Instant, queued: Duration) -> Option<Duration> {
    let elapsed = received.checked_duration_since(sent)?;
    Some(elapsed.saturating_sub(queued))
}

fn download_rate(measured: u64) -> u64 {
    if measured == 0 {
        DEFAULT_RATE
    } else {
        measured.max(MIN_RATE)
    }
}

fn open(peer: &PeerEntry) -> bool {
    peer.registered && peer.connected && !peer.closing && peer.remote_unchoked && !peer.snubbed
}

/// `peers` are (latency, measured download rate); a rate of zero means not measured yet. The
/// p90 is taken over the measured peers, so the placeholder rate of a fresh connection does not
/// inflate the window at stream start; with none measured every peer counts at that rate.
fn read_ahead_bytes(
    piece_len: u32,
    playback_rate: u64,
    peers: impl Iterator<Item = (Duration, u64)>,
) -> u64 {
    let fetch_time = |rtt: Duration, rate| rtt.as_secs_f64() + f64::from(piece_len) / rate as f64;
    let peers: Vec<_> = peers.collect();
    let any_measured = peers.iter().any(|&(_, rate)| rate > 0);
    let mut fetches: Vec<_> = peers
        .into_iter()
        .filter(|&(_, rate)| rate > 0 || !any_measured)
        .map(|(rtt, rate)| fetch_time(rtt, download_rate(rate)))
        .collect();
    let index = (fetches.len() * 9).div_ceil(10).saturating_sub(1);
    let seconds = if fetches.is_empty() {
        fetch_time(DEFAULT_RTT, DEFAULT_RATE)
    } else {
        *fetches.select_nth_unstable_by(index, f64::total_cmp).1
    };
    ((playback_rate as f64 * seconds.max(MIN_READ_AHEAD.as_secs_f64())).ceil() as u64)
        .max(2 * u64::from(piece_len))
        .min(MAX_WINDOW_BYTES)
}

/// The streaming state of one torrent: the deadline scheduler and what feeds it.
pub(super) struct Streaming {
    sched: DeadlineScheduler,
    scheduled: HashSet<u32>,
    /// The same pieces as `scheduled`, as a mask for cheap intersection with peer bitfields.
    scheduled_mask: Bitfield,
    peers: HashMap<u32, StreamPeer>,
    range: Option<ReadAhead>,
    next_poll: Instant,
}

/// Read-ahead can grow within this range without changing the playback time origin.
#[derive(Clone, Copy)]
struct ReadAhead {
    start: u64,
    len: u64,
    rate: u64,
    at: Instant,
    end_piece: u32,
}

/// A streaming window request, kept while the torrent cannot download (paused or queued).
#[derive(Debug, Clone, Copy)]
pub(super) struct Window {
    file: usize,
    offset: u64,
    len: u64,
    bytes_per_sec: u64,
}

/// A `read_range` waiting for its pieces.
pub(super) struct Reader {
    file: usize,
    /// Torrent byte offset of the range and its length.
    start: u64,
    len: u64,
    pieces: std::ops::RangeInclusive<u32>,
    reply: oneshot::Sender<Result<Bytes, StreamError>>,
}

/// What a peer event did to the peer's piece set, as far as the scheduler cares.
#[derive(Clone, Copy)]
pub(super) enum PeerPieces {
    Base,
    Have(u32),
    /// `lt_donthave`: the peer no longer has the piece.
    Lost,
    Connected,
}

impl Streaming {
    pub(super) fn scheduler(&self) -> &DeadlineScheduler {
        &self.sched
    }

    fn new(ctx: &super::TorrentCtx, now: Instant) -> Self {
        let nominal = u64::from(ctx.num_pieces) * u64::from(ctx.piece_length);
        Self {
            sched: DeadlineScheduler::new(ctx.num_pieces, ctx.piece_length, nominal)
                .with_short_pieces(Arc::clone(&ctx.short)),
            scheduled: Default::default(),
            scheduled_mask: Bitfield::new(ctx.num_pieces),
            peers: HashMap::new(),
            range: None,
            next_poll: now,
        }
    }

    fn schedule(&mut self, piece: u32) -> bool {
        self.scheduled_mask.set(piece);
        self.scheduled.insert(piece)
    }

    fn unschedule(&mut self, piece: u32) {
        self.scheduled_mask.clear(piece);
        self.scheduled.remove(&piece);
    }

    /// Whether `peer_pieces` has any piece of the window: one pass over the bytes.
    fn wants_any(&self, peer_pieces: &Bitfield) -> bool {
        peer_pieces
            .as_bytes()
            .iter()
            .zip(self.scheduled_mask.as_bytes())
            .any(|(a, b)| a & b != 0)
    }

    fn add_peer(&mut self, key: u32, peer: &PeerEntry) {
        let state = StreamPeer {
            target: INITIAL_LIMIT,
            other_slots: peer.outstanding.load(Ordering::Relaxed),
            ..StreamPeer::default()
        };
        if self
            .sched
            .add_peer(PeerKey(key), peer.bitfield.clone(), state.estimate(peer))
        {
            self.peers.insert(key, state);
        }
    }

    pub(super) fn peer_gone(&mut self, key: u32) {
        if self.peers.remove(&key).is_some() {
            self.sched.on_peer_gone(PeerKey(key));
        }
    }

    pub(super) fn update_peer(&mut self, key: u32, peer: &PeerEntry) {
        if let Some(state) = self.peers.get(&key) {
            self.sched.update_peer(PeerKey(key), state.estimate(peer));
        }
    }

    pub(super) fn request_dropped(&mut self, peer: u32, block: BlockRef) {
        self.sched.on_request_timeout(PeerKey(peer), block);
    }

    pub(super) fn pick(
        &mut self,
        picker: &mut Picker,
        key: u32,
        peer: &PeerEntry,
        pull: super::BlockPull,
        now: Instant,
    ) -> PickActions {
        let n = pull.remaining();
        let key = PeerKey(key);
        let mut actions = PickActions::default();
        let state = self.peers.get_mut(&key.0);
        if let Some(state) = state {
            state.target = pull.target;
            state.other_slots = pull
                .outstanding
                .saturating_sub(self.sched.peer_queue_len(key));
            self.sched.update_peer(key, state.estimate(peer));
            if !self.scheduled.is_empty() {
                actions = self
                    .sched
                    .pick_time_critical_with_actions(picker, key, now, n.max(1));
            }
        }

        let rest = n.saturating_sub(actions.requests.len());
        if rest > 0 && !pull.stream_only {
            let before = actions.requests.len();
            if self.scheduled.is_empty() {
                picker.pick(key, &peer.bitfield, rest, &mut actions.requests);
            } else {
                let mut masked = peer.bitfield.clone();
                self.sched.exclude_deadline_pieces(&mut masked);
                picker.pick(key, &masked, rest, &mut actions.requests);
            }
            if let Some(state) = self.peers.get_mut(&key.0) {
                state.other_slots += actions.requests.len() - before;
                self.sched.update_peer(key, state.estimate(peer));
            }
        }
        actions
    }

    /// An accepted block: learn from the matching request and cancel the losing copy.
    fn block(
        &mut self,
        peer: u32,
        block: BlockRef,
        received: Option<Instant>,
    ) -> [Option<PeerKey>; 2] {
        // `received` is `None` when no trustworthy timestamp exists (a web seed, or a socket
        // our download limiter held back during or since the request).
        if !self.scheduled.contains(&block.piece.0) {
            return [None; 2];
        }
        let key = PeerKey(peer);
        let arrival = self.sched.on_block_received(key, block);
        if let Some(sent) = arrival.request_sent
            && let Some(now) = received
            && let Some(sample) = rtt_sample(sent, now, arrival.request_queue_delay)
            && let Some(state) = self.peers.get_mut(&peer)
        {
            let rtt = state.observe_rtt(sample);
            self.sched.set_peer_rtt(key, rtt);
        }
        arrival.cancel
    }

    fn poll_missed(&mut self, now: Instant) {
        while let Some(m) = self.sched.poll_missed_deadline(now) {
            debug!(piece = m.piece.0, "streaming deadline missed");
        }
    }
}

/// Runs only for accepted blocks while a stream is active.
pub(super) fn on_block(
    stream: &mut Option<Streaming>,
    peers: &HashMap<u32, PeerEntry>,
    peer: u32,
    block: BlockRef,
    received: Option<Instant>,
) {
    if let Some(st) = stream {
        send_cancels_for(
            peers,
            st.block(peer, block, received).into_iter().flatten(),
            block,
        );
    }
}

fn block_at(piece: u32, plen: u32, index: u32) -> BlockRef {
    let offset = index * BLOCK_SIZE;
    BlockRef {
        piece: PieceIndex(piece),
        offset,
        len: BLOCK_SIZE.min(plen - offset),
    }
}

impl Actor {
    /// Applies a streaming command from the handle.
    pub(super) fn on_stream(&mut self, cmd: StreamCmd, reply: StreamReply) {
        let result = match cmd {
            StreamCmd::Sequential(on) => {
                self.set_sequential(on);
                Ok(())
            }
            StreamCmd::Range {
                file,
                offset,
                len,
                bytes_per_sec,
            } => self.set_streaming_range(file, offset, len, bytes_per_sec),
            StreamCmd::Clear => {
                self.clear_streaming();
                Ok(())
            }
            StreamCmd::Read {
                file,
                offset,
                len,
                reply: data,
            } => {
                // The caller waits on `data`; `reply` only confirms the request was queued.
                self.queue_read(file, offset, len, data);
                Ok(())
            }
        };
        let _ = reply.send(result);
    }

    fn set_sequential(&mut self, on: bool) {
        self.sequential_decided = true;
        if self.sequential != on {
            self.sequential = on;
            self.picker.set_sequential(on);
            self.ckpt.dirty = true;
            info!(name = %self.name(), sequential = on, "sequential mode");
            // The order of requests changed: idle peers may have something else to ask for.
            self.wake_idle_where(|q| q.need.any());
        }
        self.publish();
    }

    /// The picker was replaced: bring the modes back (sequential is kept, a window is not).
    pub(super) fn reset_picker_modes(&mut self) {
        self.picker.set_sequential(self.sequential);
        self.stream = None;
    }

    /// Layout index, torrent byte offset and length of metainfo file `file`.
    fn file_span(&self, file: usize) -> Result<(usize, u64, u64), StreamError> {
        let meta = self.meta.as_ref().ok_or(StreamError::NoMetadata)?;
        let layout = self.ctx.storage.layout();
        let map = select::meta_to_layout(meta, layout);
        let &l = map.get(file).ok_or(StreamError::BadIndex)?;
        let start: u64 = layout.files()[..l].iter().map(|f| f.length).sum();
        Ok((l, start, layout.files()[l].length))
    }

    fn set_streaming_range(
        &mut self,
        file: usize,
        offset: u64,
        len: u64,
        bytes_per_sec: u64,
    ) -> Result<(), StreamError> {
        let (_, start, file_len) = self.file_span(file)?;
        if bytes_per_sec == 0 {
            return Err(StreamError::BadRate);
        }
        if len == 0 || offset >= file_len {
            return Err(StreamError::BadRange);
        }
        let len = len.min(file_len - offset).min(MAX_WINDOW_BYTES);
        if self.paused || self.state == TorrentState::Checking {
            // Checking and queue holds can outlast the playback deadlines. Keep the
            // request and start its clock when the torrent can transfer data.
            self.deferred_window = Some(Window {
                file,
                offset,
                len,
                bytes_per_sec,
            });
            self.publish();
            return Ok(());
        }
        self.deferred_window = None;
        let now = super::maintenance::now();
        let mut st = self.stream.take().unwrap_or_else(|| {
            let mut st = Streaming::new(&self.ctx, now);
            for (&key, peer) in &self.peers {
                if peer.registered && peer.connected {
                    st.add_peer(key, peer);
                }
            }
            st
        });
        st.poll_missed(now);
        let mut range = ReadAhead {
            start: start + offset,
            len,
            rate: bytes_per_sec,
            at: now,
            end_piece: 0,
        };
        let coverage = self.read_ahead(&st, range);
        let plan = match st
            .sched
            .byte_range_deadlines(range.start, coverage, now, range.rate)
        {
            Ok(plan) => plan,
            Err(e) => {
                warn!(error = %e, "streaming range rejected");
                self.stream = Some(st).filter(|s| s.range.is_some());
                return Err(StreamError::BadRange);
            }
        };
        // Pieces that left the window go back to the regular picker.
        let keep = plan.pieces();
        let gone: Vec<u32> = st
            .scheduled
            .iter()
            .copied()
            .filter(|p| !keep.contains(p))
            .collect();
        for &p in &gone {
            self.unschedule(&mut st, p);
        }
        self.schedule_ahead(&mut st, &mut range, plan, now);
        st.range = Some(range);
        debug!(
            file,
            offset,
            len = coverage,
            pieces = st.scheduled.len(),
            "streaming window set"
        );
        self.stream = Some(st);
        self.publish();
        if !gone.is_empty() {
            self.wake_idle_peers(&gone);
        }
        self.poll_stream_peers(now);
        Ok(())
    }

    fn read_ahead(&self, st: &Streaming, range: ReadAhead) -> u64 {
        let peers = st.peers.iter().filter_map(|(key, state)| {
            let peer = self.peers.get(key).filter(|p| open(p) && p.need.any())?;
            Some((state.rtt(), peer.rate.down))
        });
        read_ahead_bytes(self.ctx.piece_length, range.rate, peers).min(range.len)
    }

    fn schedule_ahead(
        &mut self,
        st: &mut Streaming,
        range: &mut ReadAhead,
        plan: ByteRangeDeadlines,
        now: Instant,
    ) {
        let pieces = plan.pieces();
        let skip = range.end_piece.saturating_sub(pieces.start) as usize;
        for (index, deadline) in plan.iter().skip(skip) {
            if self.picker.have(index)
                || self.picker.parole_suspects(index).is_some()
                || matches!(
                    self.pieces.get(&index.0),
                    Some(PieceState::Hashing { .. } | PieceState::Writing)
                )
            {
                continue;
            }
            st.sched.set_deadline(index, deadline);
            if st.schedule(index.0) {
                self.take_over_piece(st, index.0, now);
            }
        }
        range.end_piece = pieces.end;
    }

    /// Re-evaluate the reach once per regular tick, keeping the original deadlines.
    fn grow_stream_window(&mut self, st: &mut Streaming, now: Instant) {
        let Some(mut range) = st.range else { return };
        let coverage = self.read_ahead(st, range);
        if let Ok(plan) = st
            .sched
            .byte_range_deadlines(range.start, coverage, range.at, range.rate)
            && plan.pieces().end > range.end_piece
        {
            self.schedule_ahead(st, &mut range, plan, now);
            st.range = Some(range);
        }
    }

    /// Moves the received blocks and the in-flight requests of `piece` from the regular picker
    /// to the scheduler.
    fn take_over_piece(&mut self, st: &mut Streaming, piece: u32, now: Instant) {
        let index = PieceIndex(piece);
        if let Some(bits) = self.picker.partial_blocks(index)
            && let Err(e) = st.sched.restore_partial(index, &bits)
        {
            debug!(piece, error = %e, "cannot hand received blocks to the scheduler");
        }
        let plen = self.ctx.piece_len(piece);
        for b in 0..blocks_in_piece(plen) {
            let block = block_at(piece, plen, b);
            let holders: Vec<PeerKey> = self.picker.block_requesters_all(block).collect();
            for peer in holders {
                if let Some(entry) = self.peers.get(&peer.0) {
                    let adopted = if let Some(state) = st.peers.get_mut(&peer.0) {
                        // An adopted request already occupies a wire slot, even when
                        // this peer is closed to new requests or its target has shrunk.
                        let prior_slots = state.other_slots;
                        state.other_slots = state.other_slots.saturating_sub(1);
                        let mut estimate = state.estimate(entry);
                        estimate.request_limit = estimate
                            .request_limit
                            .max(st.sched.peer_queue_len(peer) + 1);
                        st.sched.update_peer(peer, estimate);
                        let adopted = st.sched.adopt_request(peer, block, now);
                        if !adopted {
                            state.other_slots = prior_slots;
                        }
                        st.sched.update_peer(peer, state.estimate(entry));
                        adopted
                    } else {
                        false
                    };
                    if adopted || entry.tx.send(PeerCmd::Cancel(block)) {
                        self.picker.abort_request(peer, block);
                    }
                }
            }
        }
    }

    /// Takes `piece` out of the window and cancels the scheduler's requests for it.
    fn unschedule(&mut self, st: &mut Streaming, piece: u32) {
        st.unschedule(piece);
        for (peer, block) in st.sched.clear_deadline(PieceIndex(piece)) {
            if let Some(p) = self.peers.get(&peer.0) {
                let _ = p.tx.send(PeerCmd::Cancel(block));
            }
            // The regular picker never held this request. A reply that crossed the cancel is
            // dropped by the peer task in `on_piece` (the block is no longer outstanding) and
            // counted as unrequested bytes, which the peer's `unrequested_excess` slack covers.
        }
    }

    fn clear_streaming(&mut self) {
        if self.deferred_window.take().is_some() {
            self.publish();
        }
        let Some(mut st) = self.stream.take() else {
            return;
        };
        let pieces: Vec<u32> = st.scheduled.iter().copied().collect();
        for &p in &pieces {
            self.unschedule(&mut st, p);
        }
        debug!("streaming window cleared");
        self.wake_idle_peers(&pieces);
        self.publish();
    }

    /// The outcome of a scheduled piece's hash, or its write.
    pub(super) fn stream_piece_result(&mut self, piece: u32, ok: bool) {
        let Some(mut st) = self.stream.take() else {
            return;
        };
        let now = super::maintenance::now();
        st.poll_missed(now);
        let index = PieceIndex(piece);
        if ok {
            // Drop whatever the scheduler still tracks first: it ignores a verdict for a
            // piece that is not fully received in its own books.
            self.unschedule(&mut st, piece);
            st.sched.on_piece_hashed(index, true);
        } else if st.scheduled.contains(&piece) {
            if self.picker.parole_suspects(index).is_some() {
                // A parole retry belongs to the regular picker.
                self.unschedule(&mut st, piece);
            } else {
                st.sched.on_piece_hashed(index, false);
            }
        }
        self.stream = Some(st);
    }

    /// After the initial check: pieces found complete leave the window, and the partial
    /// pieces restored into the regular picker move over.
    pub(super) fn stream_resync(&mut self) {
        let Some(mut st) = self.stream.take() else {
            return;
        };
        let now = super::maintenance::now();
        let scheduled: Vec<u32> = st.scheduled.iter().copied().collect();
        for p in scheduled {
            if self.picker.have(PieceIndex(p)) {
                self.unschedule(&mut st, p);
                st.sched.on_piece_hashed(PieceIndex(p), true);
            } else {
                self.take_over_piece(&mut st, p, now);
            }
        }
        self.stream = Some(st);
    }

    /// Registers a peer event's effect on its piece set with the scheduler.
    pub(super) fn stream_peer_pieces(&mut self, key: u32, what: PeerPieces) {
        let Some(st) = &mut self.stream else {
            return;
        };
        let Some(p) = self.peers.get(&key) else {
            return;
        };
        if !p.registered || !p.connected {
            return;
        }
        if !st.peers.contains_key(&key) {
            st.add_peer(key, p);
            return;
        }
        match what {
            PeerPieces::Have(i) => st.sched.peer_has(PeerKey(key), PieceIndex(i)),
            PeerPieces::Lost | PeerPieces::Base => {
                let released = st.sched.set_peer_bitfield(PeerKey(key), &p.bitfield);
                let pieces: Vec<u32> = released.iter().map(|(_, block)| block.piece.0).collect();
                for (_, block) in released {
                    let _ = p.tx.send(PeerCmd::Cancel(block));
                }
                if !pieces.is_empty() {
                    self.wake_idle_peers(&pieces);
                }
            }
            PeerPieces::Connected => {}
        }
    }

    pub(super) fn stream_poll_at(&self) -> Option<Instant> {
        self.stream
            .as_ref()
            .filter(|st| {
                !self.paused && self.state == TorrentState::Downloading && !st.scheduled.is_empty()
            })
            .map(|st| st.next_poll)
    }

    pub(super) fn poll_stream_peers(&mut self, now: Instant) {
        if self.stream_poll_at().is_none() {
            return;
        }
        if let Some(st) = &mut self.stream {
            st.next_poll = now + POLL_INTERVAL;
            for (&key, peer) in &self.peers {
                st.update_peer(key, peer);
                if open(peer) && peer.am_interested && st.wants_any(&peer.bitfield) {
                    let _ = peer.tx.send(PeerCmd::StreamPoll);
                }
            }
        }
    }

    /// A block request that will not be answered (refused, aborted, timed out).
    pub(super) fn release_block(&mut self, peer: u32, block: BlockRef) {
        self.picker.abort_request(PeerKey(peer), block);
        if let Some(st) = &mut self.stream {
            st.request_dropped(peer, block);
        }
    }

    /// Start deferred deadlines before peers can request blocks after a check or pause.
    pub(super) fn activate_deferred_window(&mut self) {
        if !self.paused
            && self.state != TorrentState::Checking
            && let Some(w) = self.deferred_window.take()
            && let Err(e) = self.set_streaming_range(w.file, w.offset, w.len, w.bytes_per_sec)
        {
            debug!(error = %e, "deferred streaming window dropped");
        }
    }

    pub(super) fn stream_tick(&mut self, now: Instant) {
        if let Some(mut st) = self.stream.take() {
            st.poll_missed(now);
            self.grow_stream_window(&mut st, now);
            self.stream = Some(st);
        }
        self.pump_readers();
    }

    // ---- read_range -----------------------------------------------------------------------

    pub(super) fn fail_queued_reads(&mut self, reason: &str) {
        for reader in self.readers.drain(..) {
            let _ = reader.reply.send(Err(StreamError::Io(reason.into())));
        }
    }

    fn queue_read(
        &mut self,
        file: usize,
        offset: u64,
        len: u64,
        reply: oneshot::Sender<Result<Bytes, StreamError>>,
    ) {
        self.readers.retain(|r| !r.reply.is_closed());
        let checked = (|| {
            if self.readers.len() >= MAX_PENDING_READS {
                return Err(StreamError::Busy);
            }
            let (layout_file, start, file_len) = self.file_span(file)?;
            if len > MAX_READ_RANGE {
                return Err(StreamError::TooLarge);
            }
            if len == 0 || offset >= file_len || len > file_len - offset {
                return Err(StreamError::BadRange);
            }
            let first = start + offset;
            let pl = u64::from(self.ctx.piece_length);
            let pieces = (first / pl) as u32..=((first + len - 1) / pl) as u32;
            if pieces.clone().any(|p| self.skip_mask.get(p)) {
                return Err(StreamError::Skipped);
            }
            Ok((layout_file, first, pieces))
        })();
        match checked {
            Ok((layout_file, start, pieces)) => {
                self.readers.push(Reader {
                    file: layout_file,
                    start,
                    len,
                    pieces,
                    reply,
                });
                self.pump_readers();
            }
            Err(e) => {
                let _ = reply.send(Err(e));
            }
        }
    }

    /// Starts the reads of every waiting range whose pieces are verified and whose bytes the
    /// store buffer admits; drops ranges whose caller went away.
    pub(super) fn pump_readers(&mut self) {
        // Wait for storage to settle after a move or prepared removal. While storage is
        // lost, answer with an error without submitting any read. Recheck also drains these
        // reads before replacing the picker or reopening storage.
        let storage_lost = self.storage_lost.is_some();
        if self.readers.is_empty()
            || self.removal.is_some()
            || self.recheck_drain
            || (self.mv.is_some() && !storage_lost)
        {
            return;
        }
        let waiting = std::mem::take(&mut self.readers);
        for r in waiting {
            if r.reply.is_closed() {
                continue;
            }
            if storage_lost || !r.pieces.clone().all(|p| self.picker.have(PieceIndex(p))) {
                // Missing pieces that will never be downloaded (the selection changed) or a
                // torrent that cannot continue: answer now instead of waiting forever.
                if storage_lost || self.state == TorrentState::Error {
                    let _ = r.reply.send(Err(StreamError::Io(
                        "the torrent stopped with an error".into(),
                    )));
                } else if r
                    .pieces
                    .clone()
                    .any(|p| self.skip_mask.get(p) && !self.picker.have(PieceIndex(p)))
                {
                    let _ = r.reply.send(Err(StreamError::Skipped));
                } else {
                    self.readers.push(r);
                }
                continue;
            }
            let Some(permit) = self.shared.store.try_reserve(r.len as usize) else {
                self.readers.push(r);
                continue;
            };
            self.start_read(r, permit);
        }
    }

    fn start_read(&mut self, r: Reader, permit: nt_storage::Permit) {
        let pl = u64::from(self.ctx.piece_length);
        let (tx, rx) = mpsc::unbounded_channel();
        let mut segments = 0usize;
        let file = r.file;
        let mut at = r.start;
        let end = r.start + r.len;
        while at < end {
            let piece = (at / pl) as u32;
            let off = (at - u64::from(piece) * pl) as u32;
            let plen = self.ctx.piece_len(piece);
            let take = u64::from(plen.saturating_sub(off)).min(end - at) as u32;
            if take == 0 {
                break;
            }
            let tx = tx.clone();
            let payload = self.ctx.disk_payload();
            let io = self.ctx.io.clone();
            let generation = self.storage_generation;
            let index = segments;
            let job = DiskJob::Read {
                storage: Arc::clone(&self.ctx.storage),
                piece: PieceIndex(piece),
                offset: off,
                len: take,
                on_done: Box::new(move |res| {
                    let error = res
                        .as_ref()
                        .err()
                        .map(|e| {
                            payload.error(
                                "read range",
                                Some(&payload.storage.layout().files()[file].path),
                                e,
                                true,
                            )
                        })
                        .filter(super::DiskErr::checked_root);
                    let _ = tx.send((index, res));
                    let _ = io.send(IoEvent::RangeReadDone { generation, error });
                }),
            };
            self.range_reads += 1;
            self.submit_disk(job);
            segments += 1;
            at += u64::from(take);
        }
        drop(tx);
        let reply = r.reply;
        let want = r.len as usize;
        tokio::spawn(async move {
            let _permit = permit;
            let mut rx = rx;
            let mut parts: Vec<Option<Bytes>> = vec![None; segments];
            let mut failed = None;
            while let Some((i, res)) = rx.recv().await {
                match res {
                    Ok(b) => parts[i] = Some(b),
                    Err(e) => failed = Some(e.to_string()),
                }
            }
            let out = if let Some(e) = failed {
                Err(StreamError::Io(e))
            } else if parts.iter().any(Option::is_none) {
                Err(StreamError::Io("the read was dropped".into()))
            } else if parts.len() == 1 {
                Ok(parts.remove(0).unwrap_or_default())
            } else {
                let mut buf = BytesMut::with_capacity(want);
                for p in parts.into_iter().flatten() {
                    buf.extend_from_slice(&p);
                }
                Ok(buf.freeze())
            };
            let out = out.and_then(|b| {
                if b.len() == want {
                    Ok(b)
                } else {
                    Err(StreamError::Io("short read".into()))
                }
            });
            let _ = reply.send(out);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::torrent::tests::{actor_with_metainfo, session_config};
    use nt_bencode::OwnedValue;
    use nt_core::Bitfield;

    #[tokio::test(start_paused = true)]
    async fn a_checking_magnet_keeps_its_window_until_the_download_grant() {
        assert_window_on_download_grant(true).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_queued_download_activates_its_window_on_the_grant() {
        assert_window_on_download_grant(false).await;
    }

    async fn assert_window_on_download_grant(magnet: bool) {
        let session = crate::Session::new(session_config())
            .await
            .expect("session without listeners");
        let dir = tempfile::tempdir().expect("save directory");
        let piece_len = u64::from(BLOCK_SIZE);
        let info = OwnedValue::dict()
            .with("name", "movie")
            .with("length", i64::from(BLOCK_SIZE) * 4)
            .with("piece length", i64::from(BLOCK_SIZE))
            .with("pieces", vec![0_u8; 20 * 4]);
        let bytes = OwnedValue::dict().with("info", info).to_bytes();
        let meta = Arc::new(nt_metainfo::Metainfo::from_bytes(&bytes).expect("test metainfo"));
        let (mut actor, _rx, _io, stats) = actor_with_metainfo(&session, dir.path(), meta);
        if magnet {
            // Model a magnet with installed metadata and an active checking grant.
            actor.slot_pending = false;
            actor.upgrade_peers = true;
            actor.set_queued(false);
            assert_eq!(actor.state, TorrentState::Checking);
            assert!(!actor.paused);
        } else {
            actor.finish_check();
            assert_eq!(actor.state, TorrentState::Downloading);
            assert!(actor.queued && actor.paused);
        }

        actor
            .set_streaming_range(0, piece_len, 2 * piece_len, piece_len)
            .expect("streaming request");
        assert!(stats.borrow().streaming);
        if magnet {
            actor.finish_check();
            assert_eq!(actor.state, TorrentState::Downloading);
            assert!(actor.queued && actor.paused);
            assert!(stats.borrow().streaming, "the check discarded the window");
        }
        assert!(actor.stream.is_none(), "deadlines started before the grant");
        tokio::time::advance(Duration::from_secs(10)).await;

        let granted_at = crate::torrent::maintenance::now();
        let (reply, ack) = oneshot::channel();
        actor
            .on_msg(crate::torrent::TorrentMsg::Control(
                crate::torrent::Ctl::Queue {
                    held: false,
                    generation: actor.queue_generation,
                },
                reply,
            ))
            .await;
        ack.await.expect("download grant acknowledged");
        assert!(!actor.queued && !actor.paused);
        let stream = actor.stream.as_mut().expect("window active on grant");
        assert_eq!(stream.scheduled, [1, 2].into());
        let after_window = granted_at + Duration::from_secs(2);
        for (piece, delay) in [(1, 0), (2, 1)] {
            let missed = stream
                .sched
                .poll_missed_deadline(after_window)
                .expect("streaming deadline");
            assert_eq!(missed.piece, PieceIndex(piece));
            assert_eq!(missed.deadline, granted_at + Duration::from_secs(delay));
        }
        assert_eq!(stream.sched.poll_missed_deadline(after_window), None);
    }

    #[test]
    fn latency_estimate_uses_the_first_sample_and_smooths_at_one_eighth() {
        let mut peer = StreamPeer::default();
        assert_eq!(peer.rtt(), DEFAULT_RTT);
        assert_eq!(peer.observe_rtt(Duration::from_millis(80)).as_millis(), 80);
        assert_eq!(
            peer.observe_rtt(Duration::from_millis(240)).as_millis(),
            100
        );
        assert_eq!(peer.observe_rtt(Duration::from_millis(20)).as_millis(), 90);
    }

    #[test]
    fn a_measured_arrival_changes_the_next_streaming_assignment() {
        let now = Instant::now();
        let size = u64::from(BLOCK_SIZE) * 2;
        let picker = Picker::new(2, BLOCK_SIZE, size);
        let mut st = Streaming {
            sched: DeadlineScheduler::new(2, BLOCK_SIZE, size),
            scheduled: [0, 1].into(),
            scheduled_mask: Bitfield::full(2),
            peers: [(0, StreamPeer::default()), (1, StreamPeer::default())].into(),
            range: None,
            next_poll: now,
        };
        let estimate = PeerEstimate {
            bytes_per_sec: DEFAULT_RATE,
            rtt: DEFAULT_RTT,
            other_queued_bytes: 0,
            request_limit: 1,
        };
        assert!(st.sched.add_peer(PeerKey(0), Bitfield::full(2), estimate));
        let mut fast = Bitfield::new(2);
        fast.set(1);
        assert!(st.sched.add_peer(PeerKey(1), fast, estimate));
        let sample = block_at(0, BLOCK_SIZE, 0);
        st.sched.set_deadline(sample.piece, now);
        assert_eq!(
            st.sched
                .pick_time_critical_with_actions(&picker, PeerKey(0), now, 1)
                .requests,
            [sample]
        );
        let later = now + Duration::from_millis(800);
        assert_eq!(st.block(0, sample, Some(later)), [None; 2]);

        let target = block_at(1, BLOCK_SIZE, 0);
        st.sched
            .set_deadline(target.piece, later + Duration::from_millis(600));
        assert!(
            st.sched
                .pick_time_critical_with_actions(&picker, PeerKey(0), later, 1)
                .requests
                .is_empty()
        );
        assert_eq!(
            st.sched
                .pick_time_critical_with_actions(&picker, PeerKey(1), later, 1)
                .requests,
            [target]
        );
    }

    #[test]
    fn read_ahead_grows_with_p90_fetch_latency_and_respects_the_byte_cap() {
        let rate = 256 << 10;
        let piece = 1 << 20;
        let peers = |rtt| {
            std::iter::repeat_n((Duration::from_millis(20), rate), 8).chain([
                (Duration::from_millis(rtt), rate),
                (Duration::from_secs(60), rate),
            ])
        };
        let short = read_ahead_bytes(piece, rate * 4, peers(100));
        let long = read_ahead_bytes(piece, rate * 4, peers(600));
        // The window grows by two seconds of playback; float rounding may move it by a byte.
        assert!((long - short).abs_diff(rate * 2) <= 1);
        assert_eq!(
            read_ahead_bytes(piece, u64::MAX, peers(600)),
            MAX_WINDOW_BYTES
        );
        assert_eq!(
            read_ahead_bytes(piece, 1, std::iter::empty()),
            u64::from(piece) * 2
        );
    }

    #[test]
    fn read_ahead_ignores_peers_without_a_measured_rate() {
        let piece = 1 << 20;
        let fast = (Duration::from_millis(20), 4 << 20);
        let fresh = (Duration::from_millis(20), 0);
        // A new connection does not stretch the window while a measured peer exists...
        assert_eq!(
            read_ahead_bytes(piece, 1 << 20, [fast, fresh, fresh].into_iter()),
            read_ahead_bytes(piece, 1 << 20, [fast].into_iter())
        );
        // ...and with nobody measured, every peer counts at the placeholder rate.
        assert_eq!(
            read_ahead_bytes(piece, 1 << 20, [fresh].into_iter()),
            read_ahead_bytes(
                piece,
                1 << 20,
                [(Duration::from_millis(20), DEFAULT_RATE)].into_iter()
            )
        );
        assert!(
            read_ahead_bytes(piece, 1 << 20, [fresh].into_iter())
                > read_ahead_bytes(piece, 1 << 20, [fast].into_iter())
        );
    }

    #[test]
    fn an_outlier_sample_is_clamped_and_moves_the_estimate_by_a_bounded_step() {
        let mut peer = StreamPeer::default();
        assert_eq!(peer.observe_rtt(Duration::from_secs(60)), MAX_RTT_SAMPLE);
        let mut peer = StreamPeer::default();
        assert_eq!(peer.observe_rtt(Duration::ZERO), MIN_RTT_SAMPLE);

        let mut peer = StreamPeer::default();
        peer.observe_rtt(Duration::from_millis(100));
        // 5 s counts as 400 ms: 100 + (400 - 100) / 8.
        assert_eq!(
            peer.observe_rtt(Duration::from_secs(5)),
            Duration::from_micros(137_500)
        );
    }

    #[test]
    fn the_queue_ahead_and_a_stale_reply_are_not_latency() {
        let t0 = Instant::now();
        let ms = Duration::from_millis;
        // 1 s elapsed, of which 750 ms is the queue ahead.
        assert_eq!(rtt_sample(t0, t0 + ms(1000), ms(750)), Some(ms(250)));
        // More queue than elapsed time saturates instead of underflowing.
        assert_eq!(rtt_sample(t0, t0 + ms(100), ms(750)), Some(Duration::ZERO));
        // A reply from before the request belongs to an earlier, cancelled one.
        assert_eq!(rtt_sample(t0 + ms(5), t0, Duration::ZERO), None);
    }

    /// A scheduler with `n` one-block pieces due now, and one peer holding all of them.
    fn pipelined(n: u32, now: Instant) -> (Streaming, Picker, Vec<BlockRef>) {
        let size = u64::from(BLOCK_SIZE) * u64::from(n);
        let picker = Picker::new(n, BLOCK_SIZE, size);
        let mut st = Streaming {
            sched: DeadlineScheduler::new(n, BLOCK_SIZE, size),
            scheduled: (0..n).collect(),
            scheduled_mask: Bitfield::full(n),
            peers: [(0, StreamPeer::default())].into(),
            range: None,
            next_poll: now,
        };
        let estimate = PeerEstimate {
            bytes_per_sec: DEFAULT_RATE,
            rtt: DEFAULT_RTT,
            other_queued_bytes: 0,
            request_limit: n as usize,
        };
        assert!(st.sched.add_peer(PeerKey(0), Bitfield::full(n), estimate));
        for piece in 0..n {
            st.sched
                .set_deadline(PieceIndex(piece), now + Duration::from_secs(60));
        }
        let requests = st
            .sched
            .pick_time_critical_with_actions(&picker, PeerKey(0), now, n as usize)
            .requests;
        assert_eq!(requests.len(), n as usize);
        (st, picker, requests)
    }

    #[test]
    fn a_pipelined_request_does_not_charge_its_queue_to_the_latency() {
        let now = Instant::now();
        let (mut st, _picker, requests) = pipelined(4, now);
        // At the default rate each block takes 250 ms; the fourth sits behind three others.
        let wire = Duration::from_secs_f64(4.0 * f64::from(BLOCK_SIZE) / DEFAULT_RATE as f64);
        let latency = Duration::from_millis(40);
        assert_eq!(
            st.block(0, requests[3], Some(now + wire + latency)),
            [None; 2]
        );
        let srtt = st.peers[&0].srtt.expect("sampled");
        assert!(
            srtt.abs_diff(latency) < Duration::from_millis(1),
            "{srtt:?}"
        );
    }

    #[test]
    fn a_reply_older_than_its_request_gives_no_sample() {
        let now = Instant::now();
        let (mut st, _picker, requests) = pipelined(1, now + Duration::from_secs(1));
        // The request went out at `now + 1 s`; the timestamp is from before that.
        assert_eq!(st.block(0, requests[0], Some(now)), [None; 2]);
        assert_eq!(st.peers[&0].srtt, None);
    }

    #[test]
    fn a_reply_without_a_trustworthy_timestamp_gives_no_sample() {
        let now = Instant::now();
        let (mut st, _picker, requests) = pipelined(1, now);
        assert_eq!(st.block(0, requests[0], None), [None; 2]);
        assert_eq!(st.peers[&0].srtt, None);
    }

    #[test]
    fn the_window_mask_tracks_the_scheduled_pieces() {
        let now = Instant::now();
        let (mut st, ..) = pipelined(10, now);
        let mut peer = Bitfield::new(10);
        peer.set(3);
        assert!(st.wants_any(&peer));
        st.unschedule(3);
        assert!(!st.wants_any(&peer));
        assert!(st.schedule(3));
        assert!(st.wants_any(&peer));
        assert!(!st.wants_any(&Bitfield::new(10)));
    }
}
