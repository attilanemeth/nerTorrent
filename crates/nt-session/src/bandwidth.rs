//! Session-wide rate limits: glue between the sans-IO [`nt_net::bandwidth::Bandwidth`]
//! manager and the peer tasks.
//!
//! # Ownership
//!
//! The manager lives behind a `std` mutex inside [`BandwidthHub`]. Calls are synchronous
//! and never hold the lock across an `.await`. A ticker task
//! (spawned when a limit is set, gone again once nothing is limited and nobody waits)
//! refills the buckets every 100 ms and hands queued grants to the waiting peers through a
//! per-consumer [`Slot`] (an atomic counter plus a `Notify`).
//!
//! # Accounting (DECISIONS.md)
//!
//! Limits count every byte a peer task reads from or writes to its socket after the
//! handshake: piece payload and protocol messages alike (libtorrent's default also counts
//! protocol overhead; only the IP/TCP/uTP headers are not counted). Web seed response bodies
//! share the same download buckets. DHT and tracker traffic are outside these limits.
//!
//! The peer charge is **post-hoc**: a peer reads (or writes) first, adds the byte count to its
//! `debt`, and does not read (or pump more uploads) until the debt is paid by grants. Holding
//! no tokens while idle means a silent peer can never starve its siblings; the price is a
//! burst of at most one socket read (or the bounded in-flight upload reads) per peer.
//! While a peer waits it keeps handling commands, so only the socket read stops (the kernel
//! buffer fills and TCP/uTP flow control throttle the remote).
//!
//! A limited web seed requests credit before each HTTP body read (up to 16 KiB). When
//! a whole HTTP frame exceeds its grant, the excess is charged to the same buckets
//! before another read can start. At a zero rate it drops its active downloads.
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
//! a peer does nothing else: no lock, no request. Web lanes check the effective rate once per
//! planned range. Unlimited ranges use the plain HTTP fetch path.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use nt_core::Id20;
use nt_net::bandwidth::{
    Bandwidth, Config, Consumer, ConsumerLimits, Direction, DownloadShareDebt, Grant, LimitTarget,
    Limits, MAX_GRANT, PeerId, REFILL_INTERVAL, TorrentId,
};
use nt_webseed::fetch::{FetchError, RangeThrottle};
use tokio::sync::Notify;
use tokio::time::Instant;

/// Most unpaid debt (per direction) kept from disconnected peers, and the most one new peer
/// takes over. Both bound the memory-free carry to a few socket reads.
const ORPHAN_MAX: u64 = 4 * 1024 * 1024;
const ADOPT_MAX: u64 = 256 * 1024;

/// Grants delivered to one consumer and the wake-up for it.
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

#[derive(Debug, Default)]
struct TorrentEntry {
    id: Option<TorrentId>,
    limits: Limits,
    consumers: usize,
    download_epoch: u64,
    download_share_debt: Option<DownloadShareDebt>,
}

impl TorrentEntry {
    /// Releases an idle unlimited group, retaining web seed share debt and the interrupt epoch.
    fn prune(&mut self, bw: &mut Bandwidth) -> bool {
        if self.consumers != 0 || self.limits != Limits::UNLIMITED {
            return false;
        }
        if let Some(id) = self.id.take() {
            self.download_share_debt = bw.take_download_share_debt(id);
            bw.remove_torrent(id);
        }
        self.download_share_debt.is_none() && self.download_epoch == 0
    }
}

/// Scope-specific revisions that also detect a pause followed by an immediate resume.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct DownloadEpoch {
    global: u64,
    torrent: u64,
}

#[derive(Debug)]
struct Inner {
    bw: Bandwidth,
    global: Limits,
    global_download_epoch: u64,
    torrents: HashMap<Id20, TorrentEntry>,
    slots: HashMap<PeerId, Arc<Slot>>,
    ticker: bool,
    /// Debt of peers that disconnected before paying it, per direction (session scope). The
    /// next peers to register inherit it, so reconnecting does not shed what was read or sent.
    orphan: [u64; 2],
}

impl Inner {
    fn download_state(&self, ih: &Id20) -> (Option<u64>, DownloadEpoch) {
        let torrent = self.torrents.get(ih);
        let limit = self
            .global
            .download
            .into_iter()
            .chain(torrent.and_then(|t| t.limits.download))
            .min();
        let epoch = DownloadEpoch {
            global: self.global_download_epoch,
            torrent: torrent.map_or(0, |t| t.download_epoch),
        };
        (limit, epoch)
    }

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
    download_limits_changed: Notify,
}

impl BandwidthHub {
    pub(crate) fn new(
        global: Limits,
        max_peers: usize,
        max_torrents: usize,
        web_lanes_per_torrent: usize,
    ) -> Arc<Self> {
        let consumers = ConsumerLimits {
            torrents: max_torrents,
            peers: max_peers.saturating_add(max_torrents.saturating_mul(web_lanes_per_torrent)),
            peers_per_torrent: max_peers.saturating_add(web_lanes_per_torrent),
        };
        let config = Config {
            global,
            ..Config::default()
        };
        let hub = Arc::new(Self {
            inner: Mutex::new(Inner {
                bw: Bandwidth::new_with_consumer_limits(config, consumers),
                global,
                global_download_epoch: 0,
                torrents: HashMap::new(),
                slots: HashMap::new(),
                ticker: false,
                orphan: [0; 2],
            }),
            limited: [AtomicBool::new(false), AtomicBool::new(false)],
            download_limits_changed: Notify::new(),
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

    pub(crate) fn download_limited(&self, ih: &Id20) -> bool {
        self.limited(Direction::Download) && self.lock().download_state(ih).0.is_some()
    }

    /// Waits until a web seed can start claiming blocks.
    pub(crate) async fn wait_download_running(&self, ih: &Id20) -> DownloadEpoch {
        loop {
            let changed = self.download_limits_changed.notified();
            let (limit, epoch) = self.lock().download_state(ih);
            if limit != Some(0) {
                return epoch;
            }
            changed.await;
        }
    }

    /// Interrupts a web seed's admissions and fetches when a scope pauses or adds a cap.
    pub(crate) async fn wait_download_interrupted(&self, ih: &Id20, epoch: DownloadEpoch) {
        loop {
            let changed = self.download_limits_changed.notified();
            if self.lock().download_state(ih).1 != epoch {
                return;
            }
            changed.await;
        }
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
        inner.bw.refill(Instant::now().into_std());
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
        inner.bw.refill(Instant::now().into_std());
        inner.bw.set_limits(target, limits);
        inner.drain();
        self.refresh(inner);
    }

    pub(crate) fn global_limits(&self) -> Limits {
        self.lock().global
    }

    /// Session-wide limits (bytes per second; `None` unlimited, `Some(0)` stops the direction).
    pub(crate) fn set_global(self: &Arc<Self>, limits: Limits) {
        let mut inner = self.lock();
        let old = inner.global.download;
        if interrupts_download(old, limits.download) {
            inner.global_download_epoch = inner.global_download_epoch.wrapping_add(1);
        }
        inner.global = limits;
        self.apply(&mut inner, LimitTarget::Global, limits);
        if old != limits.download {
            if limits.download.is_none() {
                let Inner { bw, torrents, .. } = &mut *inner;
                torrents.retain(|_, entry| {
                    entry.download_share_debt = None;
                    !entry.prune(bw)
                });
            }
            self.download_limits_changed.notify_waiters();
        }
    }

    /// Keeps the requested limits even when the bandwidth tree is full.
    pub(crate) fn set_torrent(self: &Arc<Self>, ih: Id20, limits: Limits) {
        let mut inner = self.lock();
        if limits == Limits::UNLIMITED && !inner.torrents.contains_key(&ih) {
            return;
        }
        let entry = inner.torrents.entry(ih).or_default();
        let old = entry.limits.download;
        if interrupts_download(old, limits.download) {
            entry.download_epoch = entry.download_epoch.wrapping_add(1);
        }
        entry.limits = limits;
        let id = entry.id;
        if let Some(id) = id {
            self.apply(&mut inner, LimitTarget::Torrent(id), limits);
        } else {
            if limits != Limits::UNLIMITED {
                Self::torrent_id(&mut inner, ih);
            }
            self.refresh(&mut inner);
        }
        Self::prune(&mut inner, ih);
        if old != limits.download {
            self.download_limits_changed.notify_waiters();
        }
    }

    /// Drops the torrent's limits and group when the torrent leaves the session.
    pub(crate) fn forget_torrent(self: &Arc<Self>, ih: &Id20) {
        let mut inner = self.lock();
        if let Some(e) = inner.torrents.remove(ih) {
            if let Some(id) = e.id {
                inner.bw.remove_torrent(id);
                inner.drain();
            }
            self.refresh(&mut inner);
            if e.limits.download.is_some() || e.download_epoch != 0 {
                self.download_limits_changed.notify_waiters();
            }
        }
    }

    fn torrent_id(inner: &mut Inner, ih: Id20) -> Option<TorrentId> {
        if let Some(id) = inner.torrents.get(&ih).and_then(|e| e.id) {
            return Some(id);
        }
        let id = inner.bw.try_add_torrent(Limits::UNLIMITED)?;
        let entry = inner.torrents.entry(ih).or_default();
        entry.id = Some(id);
        if entry.limits != Limits::UNLIMITED {
            inner.bw.refill(Instant::now().into_std());
            inner.bw.set_limits(LimitTarget::Torrent(id), entry.limits);
        }
        if let Some(debt) = entry.download_share_debt.take() {
            inner.bw.restore_download_share_debt(id, debt);
        }
        Some(id)
    }

    fn prune(inner: &mut Inner, ih: Id20) {
        if let Some(e) = inner.torrents.get_mut(&ih)
            && e.prune(&mut inner.bw)
        {
            inner.torrents.remove(&ih);
        }
    }

    fn request(self: &Arc<Self>, id: PeerId, dir: Direction, bytes: u32) -> Grant {
        let mut inner = self.lock();
        let grant = inner.bw.request(id, dir, bytes, Instant::now().into_std());
        if grant == Grant::Queued && !inner.ticker {
            // Limits may have been set from a thread outside the Tokio runtime.
            self.refresh(&mut inner);
        }
        grant
    }

    fn release(&self, id: PeerId, dir: Direction, bytes: u32) {
        self.lock().bw.release(id, dir, bytes);
    }
}

fn interrupts_download(old: Option<u64>, new: Option<u64>) -> bool {
    old != new && (new == Some(0) || (old.is_none() && new.is_some()))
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

impl Registered {
    fn new(hub: &Arc<BandwidthHub>, ih: Id20) -> Option<Self> {
        let mut inner = hub.lock();
        let torrent = BandwidthHub::torrent_id(&mut inner, ih)?;
        let Some(id) = inner.bw.add_peer(torrent, 1) else {
            BandwidthHub::prune(&mut inner, ih);
            return None;
        };
        let slot = Arc::new(Slot::default());
        inner.slots.insert(id, Arc::clone(&slot));
        if let Some(e) = inner.torrents.get_mut(&ih) {
            e.consumers += 1;
        }
        Some(Self {
            hub: Arc::clone(hub),
            ih,
            id,
            slot,
        })
    }

    fn remove(&self, inner: &mut Inner) {
        if inner.bw.remove_peer(self.id)
            && let Some(e) = inner.torrents.get_mut(&self.ih)
        {
            e.consumers -= 1;
        }
        inner.slots.remove(&self.id);
        BandwidthHub::prune(inner, self.ih);
        inner.drain();
    }
}

/// One web seed range's registration, allocated only when a download limit is active.
pub(crate) struct WebDownload<'a> {
    hub: Arc<BandwidthHub>,
    ih: Id20,
    reg: Option<Registered>,
    limited: bool,
    counters: Option<(&'a AtomicU64, &'a AtomicU64)>,
}

impl<'a> WebDownload<'a> {
    pub(crate) fn new(hub: &Arc<BandwidthHub>, ih: Id20) -> Self {
        Self {
            hub: Arc::clone(hub),
            ih,
            reg: None,
            limited: hub.download_limited(&ih),
            counters: None,
        }
    }

    pub(crate) fn with_counters(
        mut self,
        downloaded: &'a AtomicU64,
        webseed: &'a AtomicU64,
    ) -> Self {
        self.counters = Some((downloaded, webseed));
        self
    }
}

impl RangeThrottle for WebDownload<'_> {
    fn limited(&self) -> bool {
        self.limited
    }

    async fn acquire(&mut self, bytes: u32) -> Result<u32, FetchError> {
        if self.reg.is_none() {
            self.reg = Registered::new(&self.hub, self.ih);
        }
        let reg = self.reg.as_ref().ok_or(FetchError::QuotaUnavailable)?;
        let d = Direction::Download as usize;
        match self.hub.request(reg.id, Direction::Download, bytes) {
            Grant::Granted(0) => Err(FetchError::QuotaUnavailable),
            Grant::Granted(n) => Ok(n),
            Grant::Queued => loop {
                let n = reg.slot.granted[d].swap(0, Ordering::Relaxed);
                if n > 0 {
                    break Ok(n);
                }
                reg.slot.notify[d].notified().await;
            },
        }
    }

    fn refund(&mut self, bytes: u32) {
        if let Some(reg) = &self.reg {
            let mut inner = self.hub.lock();
            inner.bw.release(reg.id, Direction::Download, bytes);
            inner.drain();
        }
    }

    fn received(&mut self, granted: u32, bytes: usize) {
        if let Some((downloaded, webseed)) = self.counters {
            downloaded.fetch_add(bytes as u64, Ordering::Relaxed);
            webseed.fetch_add(bytes as u64, Ordering::Relaxed);
        }
        let Some(reg) = &self.reg else {
            return;
        };
        match (bytes as u64).cmp(&u64::from(granted)) {
            std::cmp::Ordering::Less => self.refund(granted - bytes as u32),
            std::cmp::Ordering::Equal => {}
            std::cmp::Ordering::Greater => self.hub.lock().bw.charge_download_overage(
                reg.id,
                bytes as u64 - u64::from(granted),
                Instant::now().into_std(),
            ),
        }
    }
}

impl Drop for WebDownload<'_> {
    fn drop(&mut self) {
        if let Some(reg) = &self.reg {
            let mut inner = self.hub.lock();
            // The lane may have been cancelled after the ticker delivered a grant but
            // before acquire returned it to the HTTP reader.
            let unclaimed = reg.slot.granted[Direction::Download as usize].load(Ordering::Relaxed);
            inner.bw.release(reg.id, Direction::Download, unclaimed);
            reg.remove(&mut inner);
        }
    }
}

impl PeerBw {
    /// Registers a peer of torrent `ih`. A full manager leaves the peer unlimited.
    pub(crate) fn register(hub: &Arc<BandwidthHub>, ih: Id20) -> Self {
        let mut me = Self {
            reg: Registered::new(hub, ih),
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
            r.remove(&mut inner);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nt_net::bandwidth::BLOCK_GRANT;
    use std::future::poll_fn;
    use std::task::Poll;
    use std::time::Duration;
    use tokio::time::{advance, timeout};

    fn hub(download: Option<u64>) -> Arc<BandwidthHub> {
        BandwidthHub::new(Limits::new(None, download), 16, 16, 2)
    }

    #[tokio::test(start_paused = true)]
    async fn web_body_reads_share_global_peer_quota_tick_by_tick() {
        assert_web_body_reads_share_peer_quota(false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn web_body_reads_share_torrent_peer_quota_tick_by_tick() {
        assert_web_body_reads_share_peer_quota(true).await;
    }

    #[tokio::test(start_paused = true)]
    async fn oversized_web_chunks_preserve_weighted_torrent_throughput() {
        for (reopen_range, other_request) in [(false, BLOCK_GRANT), (true, 4 * 1024)] {
            assert_oversized_web_chunks_share_download_quota(reopen_range, other_request).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn web_share_debt_survives_reusing_an_idle_torrent_slot() {
        const HALF_TICK: u32 = BLOCK_GRANT / 2;
        let hub = BandwidthHub::new(Limits::new(None, Some(0)), 2, 2, 1);
        let [a, b, c] = [1, 2, 3].map(|i| Id20([i; 20]));
        let mut web = WebDownload::new(&hub, a);
        let mut other = Saturating::new(&hub, b, Direction::Download);
        other.run();
        {
            let mut grant = std::pin::pin!(web.acquire(BLOCK_GRANT));
            assert!(
                poll_fn(|cx| Poll::Ready(grant.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            hub.set_global(Limits::new(
                None,
                Some(u64::from(BLOCK_GRANT) * TICKS_PER_SEC),
            ));
            advance(REFILL_INTERVAL).await;
            hub.tick();
            assert!(matches!(
                poll_fn(|cx| Poll::Ready(grant.as_mut().poll(cx))).await,
                Poll::Ready(Ok(HALF_TICK))
            ));
        }
        other.run();
        assert_eq!(
            other.bw.debt[Direction::Download as usize],
            u64::from(HALF_TICK)
        );
        web.received(HALF_TICK, 24 * 1024);
        drop(web);

        let newcomer = PeerBw::register(&hub, c);
        assert!(
            newcomer.limited(Direction::Download),
            "the idle torrent held the last bandwidth slot"
        );
        drop(newcomer);

        let mut returned = WebDownload::new(&hub, a);
        let mut grant = std::pin::pin!(returned.acquire(BLOCK_GRANT));
        assert!(
            poll_fn(|cx| Poll::Ready(grant.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        // The first refill pays the global bucket debt. At the second, A's share
        // still goes to B while A pays its own overage against its entitlement.
        for _ in 0..2 {
            step(&hub, &mut [&mut other], 0).await;
            assert!(
                poll_fn(|cx| Poll::Ready(grant.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
        }
        step(&hub, &mut [&mut other], 0).await;
        assert!(matches!(
            poll_fn(|cx| Poll::Ready(grant.as_mut().poll(cx))).await,
            Poll::Ready(Ok(HALF_TICK))
        ));
    }

    async fn assert_oversized_web_chunks_share_download_quota(
        reopen_range: bool,
        other_request: u32,
    ) {
        const KIB: u64 = 1024;
        const RATE: u64 = 16 * KIB * 10;
        const TICKS: u64 = 60;
        let hub = hub(Some(0));
        let moved = [AtomicU64::new(0), AtomicU64::new(0)];
        let webseed = AtomicU64::new(0);
        let (hub, moved, webseed) = (&hub, &moved, &webseed);
        let fetch = |i: usize| {
            let open = move || {
                WebDownload::new(hub, Id20([i as u8; 20])).with_counters(&moved[i], webseed)
            };
            async move {
                let mut web = open();
                let request = if i == 0 { BLOCK_GRANT } else { other_request };
                loop {
                    let granted = web.acquire(request).await.unwrap();
                    let bytes = if i == 0 { 24 * 1024 } else { granted as usize };
                    web.received(granted, bytes);
                    if reopen_range && i == 0 {
                        drop(web);
                        web = open();
                    }
                }
            }
        };
        let mut both = std::pin::pin!(async { tokio::join!(biased; fetch(0), fetch(1)) });
        for tick in 0..=TICKS {
            if tick > 0 {
                advance(REFILL_INTERVAL).await;
                hub.tick();
            }
            assert!(
                poll_fn(|cx| Poll::Ready(both.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            if tick == 0 {
                hub.set_global(Limits::new(None, Some(RATE)));
            }
        }
        let totals = moved.each_ref().map(|bytes| bytes.load(Ordering::Relaxed));
        let expected = TICKS * RATE / TICKS_PER_SEC / 2;
        assert_eq!(totals, [expected; 2], "reopen_range={reopen_range}");
    }

    async fn assert_web_body_reads_share_peer_quota(per_torrent: bool) {
        const RATE: u64 = 10 * 1024;
        const TICK_BYTES: usize = RATE as usize / 10;
        const FRAME_BYTES: usize = 2 * TICK_BYTES;
        const BODY_BYTES: usize = 32 * 1024;
        let hub = hub((!per_torrent).then_some(RATE));
        let ih = Id20([1; 20]);
        if per_torrent {
            hub.set_torrent(ih, Limits::new(None, Some(RATE)));
        }
        hub.tick();
        advance(REFILL_INTERVAL).await;
        hub.tick();

        let mut peer = PeerBw::register(&hub, ih);
        // Exhaust the opening balance with peer traffic.
        peer.charge(
            Direction::Download,
            if per_torrent {
                TICK_BYTES
            } else {
                2 * TICK_BYTES
            },
        );
        assert!(!peer.blocked(Direction::Download));

        let downloaded = AtomicU64::new(0);
        let webseed = AtomicU64::new(0);
        let mut fetch = std::pin::pin!(async {
            let read = || async {
                let mut web = WebDownload::new(&hub, ih).with_counters(&downloaded, &webseed);
                assert!(web.limited());
                for _ in 0..BODY_BYTES / FRAME_BYTES {
                    let granted = web.acquire(BLOCK_GRANT).await.unwrap();
                    assert_eq!(granted as usize, TICK_BYTES);
                    web.received(granted, FRAME_BYTES);
                }
            };
            tokio::join!(read(), read())
        });
        assert_eq!(
            WebDownload::new(&hub, Id20([2; 20])).limited(),
            !per_torrent
        );

        // Each read has a one-tick overage. No other lane can get a grant
        // until that same bucket has paid for it.
        let last_read_tick = 2 * BODY_BYTES / TICK_BYTES - 1;
        for tick in 0..last_read_tick {
            assert!(
                poll_fn(|cx| Poll::Ready(fetch.as_mut().poll(cx)))
                    .await
                    .is_pending(),
                "completed before tick {tick} (per_torrent={per_torrent})",
            );
            let expected = (tick.div_ceil(2) * FRAME_BYTES) as u64;
            assert_eq!(downloaded.load(Ordering::Relaxed), expected, "tick {tick}");
            assert_eq!(webseed.load(Ordering::Relaxed), expected, "tick {tick}");
            advance(REFILL_INTERVAL).await;
            hub.tick();
        }
        assert!(
            poll_fn(|cx| Poll::Ready(fetch.as_mut().poll(cx)))
                .await
                .is_ready()
        );
        assert_eq!(downloaded.load(Ordering::Relaxed), 2 * BODY_BYTES as u64);
        assert_eq!(webseed.load(Ordering::Relaxed), 2 * BODY_BYTES as u64);
    }

    #[tokio::test(start_paused = true)]
    async fn web_range_refunds_unused_quota_on_short_response() {
        let hub = hub(Some(40960));
        let ih = Id20([1; 20]);
        let mut web = WebDownload::new(&hub, ih);
        let granted = web.acquire(4096).await.unwrap();
        assert_eq!(granted, 4096);
        web.received(granted, 1024);
        drop(web);

        assert_eq!(hub.lock().bw.stats().download.released_bytes, 3072);
        let mut next = WebDownload::new(&hub, ih);
        assert_eq!(next.acquire(4096).await.unwrap(), 3072);
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_web_lane_refunds_grant_delivered_before_it_was_polled() {
        let hub = hub(Some(10240));
        let ih = Id20([1; 20]);
        let mut web = WebDownload::new(&hub, ih);
        assert_eq!(web.acquire(BLOCK_GRANT).await.unwrap(), 1024);
        {
            let mut pending = std::pin::pin!(web.acquire(BLOCK_GRANT));
            assert!(
                poll_fn(|cx| Poll::Ready(pending.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            advance(REFILL_INTERVAL).await;
            hub.tick();
        }
        drop(web);
        assert_eq!(hub.lock().bw.stats().download.released_bytes, 1024);
        let mut next = WebDownload::new(&hub, ih);
        assert_eq!(next.acquire(BLOCK_GRANT).await.unwrap(), 1024);
    }

    #[tokio::test(start_paused = true)]
    async fn web_download_starts_ticker_for_a_limit_set_off_runtime() {
        let hub = hub(None);
        std::thread::scope(|scope| {
            scope.spawn(|| hub.set_global(Limits::new(None, Some(16 * 1024))));
        });
        let mut web = WebDownload::new(&hub, Id20([1; 20]));
        assert!(web.limited());
        let credit = timeout(Duration::from_secs(3), web.acquire(BLOCK_GRANT))
            .await
            .unwrap()
            .unwrap();
        assert!(credit > 0);
    }

    #[tokio::test(start_paused = true)]
    async fn web_download_waits_for_both_paused_scopes() {
        let paused = Limits::new(None, Some(0));
        let hub = hub(paused.download);
        let ih = Id20([1; 20]);
        hub.set_torrent(ih, paused);
        assert!(
            timeout(REFILL_INTERVAL, hub.wait_download_running(&ih))
                .await
                .is_err()
        );
        hub.set_global(Limits::UNLIMITED);
        assert!(
            timeout(REFILL_INTERVAL, hub.wait_download_running(&ih))
                .await
                .is_err()
        );
        hub.set_torrent(ih, Limits::UNLIMITED);
        let epoch = timeout(REFILL_INTERVAL, hub.wait_download_running(&ih))
            .await
            .unwrap();

        // A pause followed by an immediate resume still interrupts in-flight work.
        let other = Id20([2; 20]);
        let other_epoch = hub.wait_download_running(&other).await;
        hub.set_torrent(ih, paused);
        hub.set_torrent(ih, Limits::UNLIMITED);
        timeout(REFILL_INTERVAL, hub.wait_download_interrupted(&ih, epoch))
            .await
            .unwrap();
        assert!(
            timeout(
                REFILL_INTERVAL,
                hub.wait_download_interrupted(&other, other_epoch)
            )
            .await
            .is_err()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn full_bandwidth_tree_preserves_web_download_limits() {
        let hub = BandwidthHub::new(Limits::UNLIMITED, 1, 1, 2);
        let first = Id20([1; 20]);
        let ih = Id20([2; 20]);
        let _occupant = PeerBw::register(&hub, first);
        assert!(hub.lock().torrents[&first].id.is_some());

        hub.set_torrent(ih, Limits::new(None, Some(0)));
        assert!(WebDownload::new(&hub, ih).limited());
        assert!(
            timeout(REFILL_INTERVAL, hub.wait_download_running(&ih))
                .await
                .is_err()
        );

        hub.set_torrent(ih, Limits::new(None, Some(10240)));
        hub.wait_download_running(&ih).await;
        let mut web = WebDownload::new(&hub, ih);
        assert!(web.limited());
        assert!(matches!(
            web.acquire(BLOCK_GRANT).await,
            Err(FetchError::QuotaUnavailable)
        ));
        hub.forget_torrent(&first);
        let mut grant = std::pin::pin!(web.acquire(BLOCK_GRANT));
        assert!(
            poll_fn(|cx| Poll::Ready(grant.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        assert_eq!(
            timeout(Duration::from_secs(1), grant)
                .await
                .unwrap()
                .unwrap(),
            1024
        );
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

    // ---- Deterministic counterparts of tests/rate_limits.rs (simulated clock) ----

    const FRAME: usize = 16 * 1024;
    const TICKS_PER_SEC: u64 = 10;

    /// A peer that always has data: charges one frame whenever it is not blocked.
    struct Saturating {
        bw: PeerBw,
        dir: Direction,
        bytes: u64,
    }

    impl Saturating {
        fn new(hub: &Arc<BandwidthHub>, ih: Id20, dir: Direction) -> Self {
            Self {
                bw: PeerBw::register(hub, ih),
                dir,
                bytes: 0,
            }
        }

        /// What the peer task does between two ticks: apply a delivered grant, then keep
        /// moving frames while the manager lets it. The cap only guards an unlimited peer.
        fn run(&mut self) {
            if self.bw.waiting(self.dir) {
                self.bw.on_grant(self.dir);
            }
            for _ in 0..4096 {
                if self.bw.blocked(self.dir) {
                    return;
                }
                self.bw.charge(self.dir, FRAME);
                self.bytes += FRAME as u64;
            }
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum RunOrder {
        Fixed(usize),
        Rotating,
    }

    /// One simulated tick: refill and hand out grants, then let every peer run.
    async fn step(hub: &Arc<BandwidthHub>, peers: &mut [&mut Saturating], first: usize) {
        advance(REFILL_INTERVAL).await;
        hub.tick();
        let n = peers.len();
        for i in 0..n {
            peers[(i + first) % n].run();
        }
    }

    /// Runs `secs` simulated seconds and returns the bytes each peer moved in that window.
    async fn window(hub: &Arc<BandwidthHub>, peers: &mut [&mut Saturating], secs: u64) -> Vec<u64> {
        window_in_order(hub, peers, secs, RunOrder::Rotating).await
    }

    async fn window_in_order(
        hub: &Arc<BandwidthHub>,
        peers: &mut [&mut Saturating],
        secs: u64,
        order: RunOrder,
    ) -> Vec<u64> {
        let before: Vec<u64> = peers.iter().map(|p| p.bytes).collect();
        for turn in 0..secs * TICKS_PER_SEC {
            let first = match order {
                RunOrder::Fixed(first) => first,
                RunOrder::Rotating => turn as usize,
            };
            step(hub, peers, first).await;
        }
        peers.iter().zip(before).map(|(p, b)| p.bytes - b).collect()
    }

    /// `got` is within `rate * secs` plus or minus `slack` bytes.
    #[track_caller]
    fn assert_paced(got: u64, rate: u64, secs: u64, slack: u64) {
        let want = rate * secs;
        assert!(
            got.abs_diff(want) <= slack,
            "moved {got} B in {secs} s at {rate} B/s (want {want} +- {slack})"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn global_download_limit_paces_a_peer() {
        const RATE: u64 = 512 * 1024;
        let hub = hub(Some(RATE));
        let mut peer = Saturating::new(&hub, Id20([1; 20]), Direction::Download);
        peer.run();
        window(&hub, &mut [&mut peer], 2).await; // warm-up: opening burst and queue
        let moved = window(&hub, &mut [&mut peer], 5).await;
        // Post-hoc charging lets a peer overshoot by at most one frame at the window edges.
        assert_paced(moved[0], RATE, 5, FRAME as u64);
        assert!(peer.bw.blocked(Direction::Download));
    }

    #[tokio::test(start_paused = true)]
    async fn torrent_upload_limit_paces_a_peer() {
        const RATE: u64 = 256 * 1024;
        let hub = hub(None);
        let (limited, free) = (Id20([1; 20]), Id20([2; 20]));
        hub.set_torrent(limited, Limits::new(Some(RATE), None));
        let mut peer = Saturating::new(&hub, limited, Direction::Upload);
        let mut other = Saturating::new(&hub, free, Direction::Upload);
        peer.run();
        other.run();
        window(&hub, &mut [&mut peer, &mut other], 2).await;
        let moved = window(&hub, &mut [&mut peer, &mut other], 5).await;
        assert_paced(moved[0], RATE, 5, FRAME as u64);
        // The other torrent has no limit: it never blocks and is only bounded by the
        // per-tick loop cap of the simulation.
        assert!(!other.bw.blocked(Direction::Upload));
        assert_eq!(moved[1], 5 * TICKS_PER_SEC * 4096 * FRAME as u64);
    }

    #[tokio::test(start_paused = true)]
    async fn runtime_limit_change_takes_effect_within_a_tick() {
        const SLOW: u64 = 256 * 1024;
        const FAST: u64 = 2 * 1024 * 1024;
        const MID: u64 = 512 * 1024;
        let hub = hub(Some(SLOW));
        let mut peer = Saturating::new(&hub, Id20([1; 20]), Direction::Download);
        peer.run();
        window(&hub, &mut [&mut peer], 2).await;
        let moved = window(&hub, &mut [&mut peer], 4).await;
        assert_paced(moved[0], SLOW, 4, FRAME as u64);

        let before = peer.bytes;
        hub.set_global(Limits::new(None, Some(FAST)));
        // The very next tick already runs at the new rate (one tick of credit).
        step(&hub, &mut [&mut peer], 0).await;
        let tick = peer.bytes - before;
        assert!(
            tick.abs_diff(FAST / TICKS_PER_SEC) <= FRAME as u64,
            "first tick after raising the limit moved {tick} B"
        );
        window(&hub, &mut [&mut peer], 2).await;
        let moved = window(&hub, &mut [&mut peer], 4).await;
        assert_paced(moved[0], FAST, 4, FRAME as u64);

        hub.set_global(Limits::new(None, Some(MID)));
        // Allow the burst accumulated at the fast rate to drain, then measure.
        let before = peer.bytes;
        step(&hub, &mut [&mut peer], 0).await;
        assert!(
            (peer.bytes - before) <= MID / TICKS_PER_SEC + 2 * FRAME as u64,
            "first tick after lowering the limit still ran at the old rate"
        );
        window(&hub, &mut [&mut peer], 2).await;
        let moved = window(&hub, &mut [&mut peer], 4).await;
        assert_paced(moved[0], MID, 4, FRAME as u64);
    }

    #[tokio::test(start_paused = true)]
    async fn two_torrents_share_a_global_limit_fairly() {
        const RATE: u64 = 2 * 1024 * 1024;
        for order in [RunOrder::Fixed(0), RunOrder::Fixed(1), RunOrder::Rotating] {
            let hub = hub(Some(RATE));
            let mut a = Saturating::new(&hub, Id20([1; 20]), Direction::Download);
            let mut b = Saturating::new(&hub, Id20([2; 20]), Direction::Download);
            a.run();
            b.run();
            window_in_order(&hub, &mut [&mut a, &mut b], 2, order).await;
            let moved = window_in_order(&hub, &mut [&mut a, &mut b], 5, order).await;
            eprintln!(
                "{order:?}, bytes in 5 s: A {}, B {}, total {}",
                moved[0],
                moved[1],
                moved[0] + moved[1]
            );
            assert_paced(moved[0] + moved[1], RATE, 5, 2 * FRAME as u64);
            assert_paced(moved[0], RATE / 2, 5, FRAME as u64);
            assert_paced(moved[1], RATE / 2, 5, FRAME as u64);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn fixed_peer_wake_order_stays_fair_during_positive_limit_changes() {
        const INITIAL: u64 = 192 * 1024 * TICKS_PER_SEC;
        for (rate, expected_frames) in [(2 * INITIAL, 6), (320 * 1024, 4)] {
            let hub = hub(Some(0));
            let mut peers =
                [1, 2].map(|i| Saturating::new(&hub, Id20([i; 20]), Direction::Download));
            for peer in &mut peers {
                peer.run();
            }
            hub.set_global(Limits::new(None, Some(INITIAL)));

            advance(REFILL_INTERVAL).await;
            hub.tick();
            assert_eq!(hub.lock().bw.stats().download.queued_bytes, 0);
            hub.set_global(Limits::new(None, Some(rate)));
            let actual = peers.each_mut().map(|peer| {
                let before = peer.bytes;
                peer.run();
                peer.bytes - before
            });
            assert_eq!(actual, [expected_frames * FRAME as u64; 2], "cap {rate}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn removing_a_torrent_wakes_an_existing_download_without_a_tick() {
        let hub = hub(Some(0));
        let [a, b] = [1, 2].map(|i| Registered::new(&hub, Id20([i; 20])).unwrap());
        let dir = Direction::Download;
        for peer in [&a, &b] {
            assert_eq!(hub.request(peer.id, dir, BLOCK_GRANT), Grant::Queued);
        }
        hub.set_global(Limits::new(None, Some(128 * 1024 * TICKS_PER_SEC)));
        advance(REFILL_INTERVAL).await;
        hub.tick();
        let slot = &a.slot.granted[dir as usize];
        assert_eq!(slot.swap(0, Ordering::Relaxed), BLOCK_GRANT);
        assert_eq!(hub.request(a.id, dir, MAX_GRANT), Grant::Granted(48 * 1024));
        assert_eq!(hub.request(a.id, dir, MAX_GRANT), Grant::Queued);
        assert_eq!(slot.load(Ordering::Relaxed), 0);

        hub.forget_torrent(&b.ih);
        assert_eq!(slot.load(Ordering::Relaxed), 48 * 1024);
    }
}
