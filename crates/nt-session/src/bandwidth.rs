//! Session-wide rate limits: glue between the sans-IO [`nt_net::bandwidth::Bandwidth`]
//! manager and the peer tasks.
//!
//! # Ownership
//!
//! The manager lives behind one short `std` mutex inside [`BandwidthHub`]. Every call into it
//! is synchronous, O(1) amortized and never holds the lock across an `.await`. A ticker task
//! (spawned when a limit is set, gone again once nothing is limited and nobody waits)
//! refills the buckets every 100 ms and hands queued grants to the waiting peers through a
//! per-peer [`Slot`] (an atomic counter plus a `Notify`).
//!
//! # Accounting (DECISIONS.md)
//!
//! Limits count every byte a peer task reads from or writes to its socket after the
//! handshake: piece payload and protocol messages alike (libtorrent's default also counts
//! protocol overhead; only the IP/TCP/uTP headers are not counted). Web seed traffic and
//! DHT/tracker traffic are not charged to the peer limits.
//!
//! The charge is **post-hoc**: a peer reads (or writes) first, adds the byte count to its
//! `debt`, and does not read (or pump more uploads) until the debt is paid by grants. Holding
//! no tokens while idle means a silent peer can never starve its siblings; the price is a
//! burst of at most one socket read (or the bounded in-flight upload reads) per peer.
//! While a peer waits it keeps handling commands, so only the socket read stops (the kernel
//! buffer fills and TCP/uTP flow control throttle the remote).
//!
//! **Churn:** unpaid debt is not shed by disconnecting. A departing peer adds its debt to a
//! session-wide pool per direction (at most 4 MiB), and each newly registered peer takes over up
//! to 256 KiB of it, so a reconnecting peer's first socket operation waits for a grant and the
//! first burst of every connection is not free bandwidth. A swarm with no unpaid debt behaves as
//! before (one burst per peer, then paid).
//!
//! # Unlimited
//!
//! `limited(dir)` is one relaxed atomic load. With no limit at any scope in that direction,
//! a peer does nothing else: no lock, no request.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Instant;

use nt_core::Id20;
use nt_net::bandwidth::{
    Bandwidth, Config, Consumer, ConsumerLimits, Direction, Grant, LimitTarget, Limits, MAX_GRANT,
    PeerId, REFILL_INTERVAL, TorrentId,
};
use tokio::sync::Notify;

/// Most unpaid debt (per direction) kept from disconnected peers, and the most one new peer
/// takes over. Both bound the memory-free carry to a few socket reads.
const ORPHAN_MAX: u64 = 4 * 1024 * 1024;
const ADOPT_MAX: u64 = 256 * 1024;

/// Grants delivered to one peer task and the wake-up for it.
#[derive(Debug, Default)]
struct Slot {
    granted: [AtomicU32; 2],
    notify: [Notify; 2],
}

impl Slot {
    fn deliver(&self, dir: Direction, bytes: u32) {
        let d = dir as usize;
        self.granted[d].fetch_add(bytes, Ordering::Relaxed);
        self.notify[d].notify_one();
    }
}

#[derive(Debug)]
struct TorrentEntry {
    id: TorrentId,
    limits: Limits,
    peers: usize,
}

#[derive(Debug)]
struct Inner {
    bw: Bandwidth,
    global: Limits,
    torrents: HashMap<Id20, TorrentEntry>,
    slots: HashMap<PeerId, Arc<Slot>>,
    ticker: bool,
    /// Debt of peers that disconnected before paying it, per direction (session scope). The
    /// next peers to register inherit it, so reconnecting does not shed what was read or sent.
    orphan: [u64; 2],
}

impl Inner {
    /// Hands every grant that is ready to its peer.
    fn drain(&mut self) {
        while let Some((consumer, dir, bytes)) = self.bw.poll_grant() {
            if let Consumer::Peer(id) = consumer
                && let Some(slot) = self.slots.get(&id)
            {
                slot.deliver(dir, bytes);
            }
        }
    }

    fn queued(&self) -> u64 {
        let s = self.bw.stats();
        s.upload.queued_bytes + s.download.queued_bytes
    }

    fn limited(&self, dir: Direction) -> bool {
        let pick = |l: &Limits| match dir {
            Direction::Upload => l.upload,
            Direction::Download => l.download,
        };
        pick(&self.global).is_some() || self.torrents.values().any(|t| pick(&t.limits).is_some())
    }
}

/// The session's bandwidth owner.
#[derive(Debug)]
pub(crate) struct BandwidthHub {
    inner: Mutex<Inner>,
    /// Whether any scope has a limit in this direction (index = [`Direction`]).
    limited: [AtomicBool; 2],
}

impl BandwidthHub {
    pub(crate) fn new(global: Limits, max_peers: usize, max_torrents: usize) -> Arc<Self> {
        let consumers = ConsumerLimits {
            torrents: max_torrents,
            peers: max_peers,
            peers_per_torrent: max_peers,
        };
        let config = Config {
            global,
            ..Config::default()
        };
        let hub = Arc::new(Self {
            inner: Mutex::new(Inner {
                bw: Bandwidth::new_with_consumer_limits(config, consumers),
                global,
                torrents: HashMap::new(),
                slots: HashMap::new(),
                ticker: false,
                orphan: [0; 2],
            }),
            limited: [AtomicBool::new(false), AtomicBool::new(false)],
        });
        hub.refresh(&mut hub.lock());
        hub
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[inline]
    pub(crate) fn limited(&self, dir: Direction) -> bool {
        self.limited[dir as usize].load(Ordering::Relaxed)
    }

    /// Configured ceiling for a torrent. Live grants still share the session bucket.
    pub(crate) fn upload_limit(&self, ih: &Id20) -> Option<u64> {
        if !self.limited(Direction::Upload) {
            return None;
        }
        let inner = self.lock();
        let torrent = inner.torrents.get(ih).and_then(|t| t.limits.upload);
        inner.global.upload.into_iter().chain(torrent).min()
    }

    /// Recomputes the fast-path flags and makes sure the ticker runs while it is needed.
    fn refresh(self: &Arc<Self>, inner: &mut Inner) {
        let mut any = false;
        for dir in [Direction::Upload, Direction::Download] {
            let l = inner.limited(dir);
            any |= l;
            self.limited[dir as usize].store(l, Ordering::Relaxed);
        }
        if (any || inner.queued() > 0)
            && !inner.ticker
            && let Ok(rt) = tokio::runtime::Handle::try_current()
        {
            inner.ticker = true;
            let weak: Weak<Self> = Arc::downgrade(self);
            rt.spawn(async move {
                loop {
                    tokio::time::sleep(REFILL_INTERVAL).await;
                    let Some(hub) = weak.upgrade() else { return };
                    if !hub.tick() {
                        return;
                    }
                }
            });
        }
    }

    /// One ticker step; `false` once nothing is limited and nobody waits.
    fn tick(&self) -> bool {
        let mut inner = self.lock();
        inner.bw.refill(Instant::now());
        inner.drain();
        let keep = inner.limited(Direction::Upload)
            || inner.limited(Direction::Download)
            || inner.queued() > 0;
        if !keep {
            inner.ticker = false;
        }
        keep
    }

    /// Applies a changed limit and releases whatever it unblocks.
    fn apply(self: &Arc<Self>, inner: &mut Inner, target: LimitTarget, limits: Limits) {
        inner.bw.refill(Instant::now());
        inner.bw.set_limits(target, limits);
        inner.drain();
        self.refresh(inner);
    }

    /// Session-wide limits (bytes per second; `None` unlimited, `Some(0)` stops the direction).
    pub(crate) fn set_global(self: &Arc<Self>, limits: Limits) {
        let mut inner = self.lock();
        inner.global = limits;
        self.apply(&mut inner, LimitTarget::Global, limits);
    }

    /// Limits of one torrent. Kept even while it has no peers.
    pub(crate) fn set_torrent(self: &Arc<Self>, ih: Id20, limits: Limits) {
        let mut inner = self.lock();
        let Some(id) = Self::torrent_id(&mut inner, ih) else {
            return;
        };
        if let Some(e) = inner.torrents.get_mut(&ih) {
            e.limits = limits;
        }
        self.apply(&mut inner, LimitTarget::Torrent(id), limits);
        Self::prune(&mut inner, ih);
    }

    /// Drops the torrent's group when the torrent leaves the session.
    pub(crate) fn forget_torrent(self: &Arc<Self>, ih: &Id20) {
        let mut inner = self.lock();
        if let Some(e) = inner.torrents.remove(ih) {
            inner.bw.remove_torrent(e.id);
            self.refresh(&mut inner);
        }
    }

    fn torrent_id(inner: &mut Inner, ih: Id20) -> Option<TorrentId> {
        if let Some(e) = inner.torrents.get(&ih) {
            return Some(e.id);
        }
        let id = inner.bw.try_add_torrent(Limits::UNLIMITED)?;
        inner.torrents.insert(
            ih,
            TorrentEntry {
                id,
                limits: Limits::UNLIMITED,
                peers: 0,
            },
        );
        Some(id)
    }

    /// Removes an unlimited torrent group nobody uses.
    fn prune(inner: &mut Inner, ih: Id20) {
        if let Some(e) = inner.torrents.get(&ih)
            && e.peers == 0
            && e.limits == Limits::UNLIMITED
        {
            inner.bw.remove_torrent(e.id);
            inner.torrents.remove(&ih);
        }
    }

    fn request(&self, id: PeerId, dir: Direction, bytes: u32) -> Grant {
        self.lock().bw.request(id, dir, bytes, Instant::now())
    }

    fn release(&self, id: PeerId, dir: Direction, bytes: u32) {
        self.lock().bw.release(id, dir, bytes);
    }
}

/// A peer task's registration and its unpaid bytes per direction.
#[derive(Debug)]
pub(crate) struct PeerBw {
    reg: Option<Registered>,
    debt: [u64; 2],
    waiting: [bool; 2],
}

#[derive(Debug)]
struct Registered {
    hub: Arc<BandwidthHub>,
    ih: Id20,
    id: PeerId,
    slot: Arc<Slot>,
}

impl PeerBw {
    /// Registers a peer of torrent `ih`. A full manager leaves the peer unlimited.
    pub(crate) fn register(hub: &Arc<BandwidthHub>, ih: Id20) -> Self {
        let reg = (|| {
            let mut inner = hub.lock();
            let torrent = BandwidthHub::torrent_id(&mut inner, ih)?;
            let id = inner.bw.add_peer(torrent, 1)?;
            let slot = Arc::new(Slot::default());
            inner.slots.insert(id, Arc::clone(&slot));
            if let Some(e) = inner.torrents.get_mut(&ih) {
                e.peers += 1;
            }
            Some(Registered {
                hub: Arc::clone(hub),
                ih,
                id,
                slot,
            })
        })();
        let mut me = Self {
            reg,
            debt: [0; 2],
            waiting: [false; 2],
        };
        // Inherit unpaid debt of departed peers: the new peer's first socket operation then
        // comes after a grant, and churn cannot turn the first burst of every connection into
        // free bandwidth. At most `ADOPT_MAX` per direction per peer, so one newcomer is
        // never parked behind a whole backlog.
        if me.reg.is_some() {
            for dir in [Direction::Upload, Direction::Download] {
                let d = dir as usize;
                let mut inner = hub.lock();
                if !inner.limited(dir) {
                    inner.orphan[d] = 0;
                    continue;
                }
                let take = inner.orphan[d].min(ADOPT_MAX);
                inner.orphan[d] -= take;
                drop(inner);
                if take > 0 {
                    me.debt[d] = take;
                    me.settle(dir);
                }
            }
        }
        me
    }

    /// Whether any limit applies to `dir` right now.
    #[inline]
    pub(crate) fn limited(&self, dir: Direction) -> bool {
        self.reg.as_ref().is_some_and(|r| r.hub.limited(dir))
    }

    /// The direction owes bytes: do not read (or send more piece data) yet.
    #[inline]
    pub(crate) fn blocked(&self, dir: Direction) -> bool {
        self.debt[dir as usize] != 0
    }

    #[inline]
    pub(crate) fn waiting(&self, dir: Direction) -> bool {
        self.waiting[dir as usize]
    }

    /// Accounts `bytes` that just crossed the socket. Free when nothing is limited.
    #[inline]
    pub(crate) fn charge(&mut self, dir: Direction, bytes: usize) {
        if !self.limited(dir) {
            return;
        }
        self.debt[dir as usize] += bytes as u64;
        if !self.waiting[dir as usize] {
            self.settle(dir);
        }
    }

    /// Pays as much debt as the manager grants right now; queues one request otherwise.
    fn settle(&mut self, dir: Direction) {
        let d = dir as usize;
        let Some(reg) = &self.reg else {
            self.debt[d] = 0;
            return;
        };
        while self.debt[d] != 0 {
            if !reg.hub.limited(dir) {
                self.debt[d] = 0;
                return;
            }
            let want = u32::try_from(self.debt[d].min(u64::from(MAX_GRANT))).unwrap_or(MAX_GRANT);
            match reg.hub.request(reg.id, dir, want) {
                Grant::Granted(0) => self.debt[d] = 0,
                Grant::Granted(n) => self.debt[d] = self.debt[d].saturating_sub(u64::from(n)),
                Grant::Queued => {
                    self.waiting[d] = true;
                    return;
                }
            }
        }
    }

    /// Resolves when a queued grant was delivered. Never resolves unless [`Self::waiting`].
    pub(crate) fn granted(&self, dir: Direction) -> impl Future<Output = ()> + '_ {
        let slot = self.reg.as_ref().map(|r| &r.slot);
        async move {
            match slot {
                Some(s) => s.notify[dir as usize].notified().await,
                None => std::future::pending().await,
            }
        }
    }

    /// Applies the delivered grant, then keeps paying.
    pub(crate) fn on_grant(&mut self, dir: Direction) {
        let d = dir as usize;
        let Some(reg) = &self.reg else {
            return;
        };
        let got = reg.slot.granted[d].swap(0, Ordering::Relaxed);
        if got == 0 {
            return;
        }
        self.waiting[d] = false;
        let paid = u64::from(got).min(self.debt[d]);
        self.debt[d] -= paid;
        if let Ok(extra) = u32::try_from(u64::from(got) - paid)
            && extra > 0
        {
            reg.hub.release(reg.id, dir, extra);
        }
        self.settle(dir);
    }
}

impl Drop for PeerBw {
    fn drop(&mut self) {
        if let Some(r) = self.reg.take() {
            let mut inner = r.hub.lock();
            // Unpaid debt outlives the connection (bounded), see `Inner::orphan`.
            for dir in [Direction::Upload, Direction::Download] {
                let d = dir as usize;
                if self.debt[d] > 0 && inner.limited(dir) {
                    inner.orphan[d] = (inner.orphan[d] + self.debt[d]).min(ORPHAN_MAX);
                }
            }
            inner.bw.remove_peer(r.id);
            inner.slots.remove(&r.id);
            if let Some(e) = inner.torrents.get_mut(&r.ih) {
                e.peers = e.peers.saturating_sub(1);
            }
            BandwidthHub::prune(&mut inner, r.ih);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hub(download: Option<u64>) -> Arc<BandwidthHub> {
        BandwidthHub::new(Limits::new(None, download), 16, 16)
    }

    #[tokio::test]
    async fn unpaid_debt_outlives_the_connection() {
        let hub = hub(Some(1000));
        let ih = Id20([1; 20]);
        let mut a = PeerBw::register(&hub, ih);
        // Drain the bucket, then read a lot more than it holds: the rest stays owed.
        a.charge(Direction::Download, 1 << 20);
        assert!(a.blocked(Direction::Download));
        drop(a);

        // A reconnecting peer starts behind the debt: its first read waits for a grant.
        let b = PeerBw::register(&hub, ih);
        assert!(
            b.blocked(Direction::Download),
            "a fresh connection got a free first burst"
        );
        assert!(!b.blocked(Direction::Upload));
    }

    #[tokio::test]
    async fn debt_is_not_invented_and_not_carried_without_limit() {
        let hub = hub(Some(1000));
        let ih = Id20([2; 20]);
        let a = PeerBw::register(&hub, ih);
        drop(a); // owed nothing
        let b = PeerBw::register(&hub, ih);
        assert!(!b.blocked(Direction::Download));
        drop(b);

        let off = hub_unlimited_after_debt();
        assert!(!off.blocked(Direction::Download));
    }

    fn hub_unlimited_after_debt() -> PeerBw {
        let hub = hub(Some(1000));
        let ih = Id20([3; 20]);
        let mut a = PeerBw::register(&hub, ih);
        a.charge(Direction::Download, 1 << 20);
        drop(a);
        hub.set_global(Limits::UNLIMITED);
        PeerBw::register(&hub, ih)
    }
}
