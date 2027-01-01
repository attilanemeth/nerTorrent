//! The torrent actor's mailbox to one peer task, bounded in bytes.
//!
//! An unbounded channel lets a peer that never reads (a stalled socket, a full write
//! buffer) make the actor queue commands forever: one `Have` per verified piece per peer,
//! blocks, cancels. This mailbox keeps the memory per peer bounded instead:
//!
//! - `Have`s are not queued: they are merged into a bitset (at most one bit per piece) that
//!   the peer drains before writing its next urgent frame or at the first HAVE's deadline.
//! - `Interested`, `Choke` and `Retry` replace an earlier queued command of the same kind.
//! - `Close` preempts queued work. A pending magnet snapshot precedes it when needed to
//!   announce pieces verified after the snapshot.
//! - `Cancel`s keep their order relative to the `Blocks` they cancel and are always
//!   accepted, up to a hard byte cap.
//! - `Blocks` (one reply per `WantBlocks`, so bounded by protocol) and `MetadataReady` are
//!   always accepted up to the hard cap; a refused `Blocks` is handed back so the actor can
//!   release its picker reservations.
//! - Everything else (metadata requests, PEX, ...) is refused when the queue is
//!   over its soft byte cap. The refusal starts a clock; the actor disconnects a peer whose
//!   queue stays full for [`STALL_AFTER`] (see [`PeerTx::stalled`]).

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use nt_core::PieceIndex;
use tokio::sync::Notify;
use tokio::time::{Instant as TokioInstant, sleep_until};

use crate::memory::{ByteCharge, Gauge, MemoryCounters};
use crate::peer::PeerCmd;

/// Queued bytes above which ordinary commands are refused.
const SOFT_BYTES: usize = 64 * 1024;
/// Queued bytes above which even cancels are refused (the peer is then surely stalled).
const HARD_BYTES: usize = 256 * 1024;
/// A peer whose mailbox has been full for this long is disconnected.
pub(crate) const STALL_AFTER: Duration = Duration::from_secs(30);

/// At 140 verified pieces/s this groups about 14 announcements per otherwise idle peer.
pub(super) const HAVE_WINDOW: Duration = Duration::from_millis(100);

/// Fixed cost charged for a command that carries no payload.
const BASE_COST: usize = 32;

fn cost(cmd: &PeerCmd) -> usize {
    match cmd {
        PeerCmd::Blocks(b) => BASE_COST + b.len() * size_of::<nt_core::BlockRef>(),
        PeerCmd::StreamBlocks { requests, .. } => {
            BASE_COST + requests.len() * size_of::<nt_core::BlockRef>()
        }
        PeerCmd::Pex(p) => BASE_COST + p.len(),
        _ => BASE_COST,
    }
}

struct Inner {
    queue: VecDeque<(PeerCmd, usize)>,
    bytes: usize,
    pex_bytes: ByteCharge,
    /// Pending `Have`s, one bit per piece.
    haves: Vec<u64>,
    /// Only inspect the words touched since the last drain.
    dirty_words: Range<usize>,
    /// Stays armed while HAVEs are staged in the peer's write buffer, too.
    have_deadline: Option<TokioInstant>,
    close: bool,
    /// Start of graceful shutdown, shared by all writes racing close.
    closed_at: Option<TokioInstant>,
    rx_gone: bool,
    /// Since when commands are being refused.
    full_since: Option<Instant>,
}

impl Inner {
    fn new(memory: &Arc<MemoryCounters>) -> Self {
        Self {
            queue: VecDeque::new(),
            bytes: 0,
            pex_bytes: memory.charge(Gauge::Pex, 0),
            haves: Vec::new(),
            dirty_words: 0..0,
            have_deadline: None,
            close: false,
            closed_at: None,
            rx_gone: false,
            full_since: None,
        }
    }

    fn set_have(&mut self, piece: u32) {
        let word = (piece / 64) as usize;
        if self.haves.len() <= word {
            self.haves.resize(word + 1, 0);
        }
        self.haves[word] |= 1 << (piece % 64);
        if self.dirty_words.is_empty() {
            self.dirty_words = word..word + 1;
        } else {
            self.dirty_words.start = self.dirty_words.start.min(word);
            self.dirty_words.end = self.dirty_words.end.max(word + 1);
        }
    }

    fn pop_ordered(&mut self) -> Option<PeerCmd> {
        let next = if self.close {
            // A magnet peer cannot encode pending HAVEs until it has the piece count.
            if self.dirty_words.is_empty() {
                return Some(PeerCmd::Close);
            }
            let Some(index) = self
                .queue
                .iter()
                .position(|(cmd, _)| matches!(cmd, PeerCmd::MetadataReady { .. }))
            else {
                return Some(PeerCmd::Close);
            };
            self.queue.remove(index)
        } else {
            self.queue.pop_front()
        };
        if let Some((cmd, c)) = next {
            self.bytes -= c;
            if let PeerCmd::Pex(payload) = &cmd {
                self.pex_bytes.subtract(payload.len());
            }
            if self.bytes < SOFT_BYTES {
                self.full_since = None;
            }
            return Some(cmd);
        }
        self.closed_at.map(|_| PeerCmd::Close)
    }
}

struct Shared {
    inner: Mutex<Inner>,
    notify: Notify,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        // The critical sections never panic; a poisoned lock still holds consistent data.
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Creates a mailbox.
pub(crate) fn channel(memory: &Arc<MemoryCounters>) -> (PeerTx, PeerRx) {
    let shared = Arc::new(Shared {
        inner: Mutex::new(Inner::new(memory)),
        notify: Notify::new(),
    });
    (
        PeerTx {
            shared: Arc::clone(&shared),
        },
        PeerRx {
            shared,
            batch: Vec::new(),
        },
    )
}

/// The actor's end.
#[derive(Debug)]
pub(crate) struct PeerTx {
    shared: Arc<Shared>,
}

impl std::fmt::Debug for Shared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Shared")
    }
}

impl PeerTx {
    /// Hands a command to the peer task. Returns `false` if it was refused because the
    /// mailbox is full (never for `Close`, `Have`, `Interested`, `Choke`, `Retry`, `UploadOnly`).
    pub(crate) fn send(&self, cmd: PeerCmd) -> bool {
        self.try_send(cmd).is_ok()
    }

    /// Like [`Self::send`], but a refused command is handed back so the caller can undo
    /// what it reserved for it (e.g. picker reservations of a `Blocks` command).
    pub(crate) fn try_send(&self, cmd: PeerCmd) -> Result<(), PeerCmd> {
        let mut g = self.shared.lock();
        if g.rx_gone || (g.close && !matches!(cmd, PeerCmd::Close)) {
            return Err(cmd);
        }
        let mut refused = None;
        match cmd {
            PeerCmd::Close => {
                g.close = true;
                g.closed_at.get_or_insert_with(TokioInstant::now);
            }
            PeerCmd::Have(p) => {
                g.set_have(p.0);
                if g.have_deadline.is_some() {
                    return Ok(());
                }
                g.have_deadline = Some(TokioInstant::now() + HAVE_WINDOW);
            }
            PeerCmd::Interested(_)
            | PeerCmd::Choke(_)
            | PeerCmd::Retry
            | PeerCmd::StreamPoll
            | PeerCmd::SuspendUploads(_)
            | PeerCmd::UploadOnly(_) => {
                let kind = std::mem::discriminant(&cmd);
                let before = g.queue.len();
                let mut freed = 0;
                g.queue.retain(|(c, n)| {
                    let same = std::mem::discriminant(c) == kind;
                    if same {
                        freed += n;
                    }
                    !same
                });
                debug_assert!(g.queue.len() <= before);
                g.bytes -= freed;
                g.bytes += BASE_COST;
                g.queue.push_back((cmd, BASE_COST));
            }
            // Cancels, and the one `Blocks` reply to each `WantBlocks` (the peer task keeps a
            // single request outstanding, so these are bounded by protocol), may use the
            // whole hard cap. `MetadataReady` is sent once per peer and a refusal would
            // leave the peer without the torrent context for good.
            PeerCmd::Cancel(_)
            | PeerCmd::Blocks(_)
            | PeerCmd::StreamBlocks { .. }
            | PeerCmd::MetadataReady { .. } => {
                let c = cost(&cmd);
                if g.bytes + c > HARD_BYTES && !matches!(cmd, PeerCmd::MetadataReady { .. }) {
                    refused = Some(cmd);
                } else {
                    g.bytes += c;
                    g.queue.push_back((cmd, c));
                }
            }
            cmd => {
                let c = cost(&cmd);
                if g.bytes + c > SOFT_BYTES && !g.queue.is_empty() {
                    refused = Some(cmd);
                } else {
                    if let PeerCmd::Pex(payload) = &cmd {
                        g.pex_bytes.add(payload.len());
                    }
                    g.bytes += c;
                    g.queue.push_back((cmd, c));
                }
            }
        }
        if refused.is_some() {
            g.full_since.get_or_insert_with(Instant::now);
        }
        drop(g);
        self.shared.notify.notify_one();
        refused.map_or(Ok(()), Err)
    }

    /// True if commands have been refused continuously for `after`.
    pub(crate) fn stalled(&self, after: Duration) -> bool {
        self.shared
            .lock()
            .full_since
            .is_some_and(|t| t.elapsed() >= after)
    }

    /// Bytes currently queued (excluding the coalesced `Have` bitset).
    #[cfg(test)]
    fn queued_bytes(&self) -> usize {
        self.shared.lock().bytes
    }
}

impl Drop for PeerTx {
    fn drop(&mut self) {
        self.shared
            .lock()
            .closed_at
            .get_or_insert_with(TokioInstant::now);
        self.shared.notify.notify_one();
    }
}

/// The peer task's end.
#[derive(Debug)]
pub(crate) struct PeerRx {
    shared: Arc<Shared>,
    /// Scratch space for the nonempty words in one snapshot, reused between writes.
    batch: Vec<(u32, u64)>,
}

impl PeerRx {
    /// An ordered command (including close), or None when the HAVE batch is due. Cancel safe:
    /// socket reads can win the select repeatedly without moving the original deadline.
    pub(crate) async fn recv(&self) -> Option<PeerCmd> {
        loop {
            let deadline = {
                let mut g = self.shared.lock();
                if let Some(cmd) = g.pop_ordered() {
                    return Some(cmd);
                }
                g.have_deadline
            };
            if let Some(deadline) = deadline {
                tokio::select! {
                    () = sleep_until(deadline) => return None,
                    () = self.shared.notify.notified() => {}
                }
            } else {
                self.shared.notify.notified().await;
            }
        }
    }

    /// Detach the pending bits before processing a peer event. Encoding and socket writes
    /// run outside the lock. Concurrent arrivals cannot extend the work ahead of this event.
    pub(crate) fn take_haves(
        &mut self,
    ) -> (Option<TokioInstant>, impl Iterator<Item = PieceIndex> + '_) {
        let mut g = self.shared.lock();
        for i in std::mem::take(&mut g.dirty_words) {
            let bits = std::mem::take(&mut g.haves[i]);
            if bits != 0 {
                self.batch.push((i as u32 * 64, bits));
            }
        }
        let deadline = g.have_deadline;
        drop(g);
        let pieces = self.batch.drain(..).flat_map(|(base, mut bits)| {
            std::iter::from_fn(move || {
                if bits == 0 {
                    return None;
                }
                let piece = PieceIndex(base + bits.trailing_zeros());
                bits &= bits - 1;
                Some(piece)
            })
        });
        (deadline, pieces)
    }

    /// A HAVE may have arrived after staging. Its bit and timer must survive this flush.
    pub(crate) fn finish_have_batch(&self) {
        let mut g = self.shared.lock();
        if g.dirty_words.is_empty() {
            g.have_deadline = None;
        }
    }
}

/// A handle that only watches for the close of a mailbox, for code that cannot own the
/// receiver (an I/O call inside the peer task that must not outlive a `Close`).
#[derive(Debug, Clone)]
pub(crate) struct CloseWatch {
    shared: Arc<Shared>,
}

impl CloseWatch {
    /// Resolves once a `Close` was sent or the actor dropped its end. Cancel safe.
    pub(crate) async fn closed_at(&self) -> TokioInstant {
        wait_closed(&self.shared).await
    }
}

async fn wait_closed(shared: &Shared) -> TokioInstant {
    loop {
        {
            let g = shared.lock();
            if let Some(at) = g.closed_at {
                return at;
            }
        }
        shared.notify.notified().await;
    }
}

impl PeerRx {
    /// A watcher that resolves when this mailbox is closed.
    pub(crate) fn close_watch(&self) -> CloseWatch {
        CloseWatch {
            shared: Arc::clone(&self.shared),
        }
    }

    /// Resolves once a `Close` was sent or the actor dropped its end. Consumes nothing from
    /// the queue; cancel safe.
    pub(crate) async fn closed(&self) {
        wait_closed(&self.shared).await;
    }
}

impl Drop for PeerRx {
    fn drop(&mut self) {
        let mut g = self.shared.lock();
        g.rx_gone = true;
        g.queue.clear();
        g.bytes = 0;
        g.pex_bytes.set(0);
        g.haves = Vec::new();
    }
}

/// Benchmark entry point: `peers` mailboxes each receive `pieces` HAVEs and are drained.
/// Returns the number of commands delivered.
#[doc(hidden)]
#[must_use]
pub fn bench_have_fanout(peers: usize, pieces: u32) -> usize {
    let pex = Arc::default();
    let mut boxes: Vec<_> = (0..peers).map(|_| channel(&pex)).collect();
    for p in 0..pieces {
        for (tx, _) in &boxes {
            tx.send(PeerCmd::Have(PieceIndex(p)));
        }
    }
    boxes
        .iter_mut()
        .map(|(_, rx)| rx.take_haves().1.count())
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use nt_core::BlockRef;

    #[tokio::test]
    async fn pex_bytes_follow_accepted_messages_and_peer_close() {
        let memory = Arc::<MemoryCounters>::default();
        let pex = || memory.get(Gauge::Pex);
        let (tx, rx) = channel(&memory);
        assert!(tx.send(PeerCmd::Pex(Bytes::from_static(b"pex"))));
        assert_eq!(pex(), 3);
        assert!(!tx.send(PeerCmd::Pex(Bytes::from(vec![0; SOFT_BYTES]))));
        assert_eq!(pex(), 3);
        assert!(matches!(rx.recv().await, Some(PeerCmd::Pex(_))));
        assert_eq!(pex(), 0);
        assert!(tx.send(PeerCmd::Pex(Bytes::from_static(b"pex"))));
        drop(rx);
        assert_eq!(pex(), 0);
    }

    fn block(i: u32) -> BlockRef {
        BlockRef {
            piece: PieceIndex(i),
            offset: 0,
            len: 16384,
        }
    }

    #[tokio::test]
    async fn haves_are_coalesced_and_deduplicated() {
        let (tx, mut rx) = channel(&Arc::default());
        for _ in 0..3 {
            for p in [5, 1, 100_000, 64] {
                assert!(tx.send(PeerCmd::Have(PieceIndex(p))));
            }
        }
        assert_eq!(tx.queued_bytes(), 0, "HAVEs take no queue space");
        let got: Vec<_> = rx.take_haves().1.map(|p| p.0).collect();
        assert_eq!(got, vec![1, 5, 64, 100_000]);
    }

    #[tokio::test(start_paused = true)]
    async fn only_the_first_have_notifies_even_after_staging() {
        let (tx, mut rx) = channel(&Arc::default());
        assert!(tx.send(PeerCmd::Have(PieceIndex(99))));
        rx.shared.notify.notified().await;
        assert_eq!(rx.take_haves().1.count(), 1);
        for i in 0..14 {
            assert!(tx.send(PeerCmd::Have(PieceIndex(i))));
        }
        // A producer raced the previous batch's flush. Keep its timer armed.
        rx.finish_have_batch();
        assert!(
            tokio::time::timeout(Duration::ZERO, rx.shared.notify.notified())
                .await
                .is_err()
        );
        assert!(rx.recv().await.is_none());
        assert_eq!(rx.take_haves().1.count(), 14);
        rx.finish_have_batch();
        assert!(tx.send(PeerCmd::Have(PieceIndex(100))));
        assert!(
            tokio::time::timeout(Duration::ZERO, rx.shared.notify.notified())
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn full_queue_refuses_but_close_and_cancel_get_through() {
        let (tx, rx) = channel(&Arc::default());
        let mut refused = 0;
        for i in 0..10_000 {
            if !tx.send(PeerCmd::Pex(Bytes::from(vec![0u8; 1000]))) {
                refused += 1;
            }
            let _ = i;
        }
        assert!(refused > 9_000, "refused {refused}");
        assert!(tx.queued_bytes() <= SOFT_BYTES + 1100);
        assert!(!tx.stalled(Duration::from_secs(60)));
        assert!(tx.stalled(Duration::ZERO));
        assert!(tx.send(PeerCmd::Cancel(block(1))));
        assert!(tx.send(PeerCmd::Close));
        assert!(matches!(rx.recv().await, Some(PeerCmd::Close)));
    }

    #[tokio::test]
    async fn cancels_keep_their_order_and_state_commands_collapse() {
        let (tx, rx) = channel(&Arc::default());
        assert!(tx.send(PeerCmd::Interested(true)));
        assert!(tx.send(PeerCmd::Blocks(vec![block(1)])));
        assert!(tx.send(PeerCmd::Interested(false)));
        assert!(tx.send(PeerCmd::Cancel(block(1))));
        assert!(tx.send(PeerCmd::Choke(true)));
        assert!(tx.send(PeerCmd::Choke(false)));
        assert!(matches!(rx.recv().await, Some(PeerCmd::Blocks(_))));
        assert!(matches!(rx.recv().await, Some(PeerCmd::Interested(false))));
        assert!(matches!(rx.recv().await, Some(PeerCmd::Cancel(_))));
        assert!(matches!(rx.recv().await, Some(PeerCmd::Choke(false))));
        drop(tx);
        assert!(matches!(rx.recv().await, Some(PeerCmd::Close)));
    }

    #[tokio::test]
    async fn blocks_pass_the_soft_cap_and_a_refusal_is_handed_back() {
        let (tx, _rx) = channel(&Arc::default());
        while tx.send(PeerCmd::Pex(Bytes::from(vec![0u8; 4000]))) {}
        assert!(tx.try_send(PeerCmd::Blocks(vec![block(1)])).is_ok());
        while tx.try_send(PeerCmd::Cancel(block(2))).is_ok() {}
        match tx.try_send(PeerCmd::Blocks(vec![block(3)])) {
            Err(PeerCmd::Blocks(b)) => assert_eq!(b, vec![block(3)]),
            other => panic!("expected the blocks back, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn draining_clears_the_stall() {
        let (tx, rx) = channel(&Arc::default());
        while tx.send(PeerCmd::Pex(Bytes::from(vec![0u8; 4000]))) {}
        assert!(tx.stalled(Duration::ZERO));
        while rx.shared.lock().bytes > 0 {
            rx.recv().await;
        }
        assert!(!tx.stalled(Duration::ZERO));
        assert!(tx.send(PeerCmd::Pex(Bytes::new())));
    }

    #[tokio::test]
    async fn recv_wakes_on_send() {
        let (tx, rx) = channel(&Arc::default());
        let h = tokio::spawn(async move { rx.recv().await });
        tokio::task::yield_now().await;
        tx.send(PeerCmd::Choke(true));
        assert!(matches!(h.await.unwrap(), Some(PeerCmd::Choke(true))));
    }
}
