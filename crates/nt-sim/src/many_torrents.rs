//! Concurrent torrents on a single simulated client.
//!
//! The real engine components are the `nt-picker` piece picker, `nt-core` bitfields,
//! and `nt-wire` encoding and decoding. This scenario reuses the simulator's clock,
//! per-link serialization and synthetic content/checksums. Each piece is one 16 KiB
//! block. The real picker handles endgame, disconnects and hash failure recovery.
//!
//! The topology is a star per torrent, with one local downloader and remote seeds
//! and partial leechers. Remote leechers both supply pieces and request local verified
//! pieces; their own downloads are outside the completion metric. The shared download
//! and disk budgets use simulated round-robin service, with a disk stall to exercise
//! receive backpressure. Piece headers and bodies arrive separately over lossless links.
//! Uploads model queued response work. Churn, upload admission,
//! frame deadlines and bans are policies of this harness. Session actors, the production
//! schedulers, TCP/uTP and physical storage are outside this model.
//!
//! `cargo test -p nt-sim` includes the smoke profile. Run
//! `cargo test -p nt-sim --release -- --ignored many_torrents --nocapture`
//! for the stress profile and its per-torrent table.

mod torrent;

use std::mem::size_of;
use std::time::Duration;

use nt_core::BLOCK_SIZE;

use crate::{EventQueue, SimInstant};
use torrent::Torrent;

/// Number of one-block pieces in each torrent.
pub const PIECES: u32 = 64;
/// Interval between the first and subsequent progress samples.
pub const TICK: Duration = Duration::from_millis(100);
/// Time limit for both profiles.
pub const BUDGET: Duration = Duration::from_secs(25);
const BLOCK_BYTES: usize = BLOCK_SIZE as usize;
const LAST_TICK: u32 = (BUDGET.as_millis() / TICK.as_millis()) as u32;
// EventQueue stores time and insertion order alongside the event payload.
const CLOCK_EVENT_BYTES: usize = size_of::<(SimInstant, u64, u32)>();

/// Fixed workloads with the same simulated resource budget per torrent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Profile {
    /// Three torrents, twenty remote peers per torrent, one hostile peer per torrent.
    Smoke,
    /// Fifty torrents, two hundred remote peers per torrent, one hostile peer per five torrents.
    Stress,
}

/// Evidence used by the simulated client's ban policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BanReason {
    /// A requested piece failed its checksum.
    CorruptPiece,
    /// A message failed wire decoding or validation.
    InvalidMessage,
    /// A burst of requests exhausted the upload queue.
    RequestFlood,
    /// A partial frame exceeded its absolute assembly deadline.
    FrameTimeout,
}

/// A peer removed from the simulated swarm.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ban {
    /// Remote peer index within the torrent.
    pub peer: usize,
    /// Evidence for the ban.
    pub reason: BanReason,
    /// Virtual time of disconnection.
    pub at: Duration,
}

/// Peak and limit for a simulated queue, accounting for live bytes at admission.
///
/// Receive and disk bytes include wire headers because the decoded payload shares the
/// original frame allocation. Upload bytes reserve the payload that would be sent in
/// response to pending requests. The clock queue accounts for its tick events. These
/// are logical queue charges, excluding allocator overhead and fixed peer state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueueUsage {
    /// Configured byte limit.
    pub limit_bytes: usize,
    /// Largest observed live byte count, including transient enqueues within a tick.
    pub peak_bytes: usize,
    current_bytes: usize,
    invalid_sample: Option<(usize, usize)>,
}

impl QueueUsage {
    const fn new(limit_bytes: usize) -> Self {
        Self {
            limit_bytes,
            peak_bytes: 0,
            current_bytes: 0,
            invalid_sample: None,
        }
    }

    fn reserve(&mut self, bytes: usize) -> bool {
        if !self.has_space(bytes) {
            return false;
        }
        self.current_bytes += bytes;
        true
    }

    fn has_space(&self, bytes: usize) -> bool {
        bytes <= self.limit_bytes - self.current_bytes
    }

    fn release(&mut self, bytes: usize) {
        self.current_bytes -= bytes;
    }

    fn observe(&mut self, live_bytes: usize) {
        self.peak_bytes = self.peak_bytes.max(live_bytes);
        if live_bytes > self.limit_bytes || live_bytes != self.current_bytes {
            self.invalid_sample
                .get_or_insert((self.current_bytes, live_bytes));
        }
    }

    fn check_live_bytes(&self, name: &str, live_bytes: usize) -> Result<(), String> {
        let (charged, actual) = self
            .invalid_sample
            .unwrap_or((self.current_bytes, live_bytes));
        if actual > self.limit_bytes || actual != charged {
            return Err(format!(
                "{name} queue held {actual} live bytes with {charged} charged and a {} byte limit",
                self.limit_bytes
            ));
        }
        Ok(())
    }
}

/// Results for a single local download, in torrent order.
#[derive(Debug, PartialEq, Eq)]
pub struct TorrentReport {
    /// Virtual time the client verified the last piece.
    pub completed_at: Option<Duration>,
    /// Verified piece counts, from time zero at intervals of [`TICK`].
    pub verified_pieces: Vec<u32>,
    /// Maximum simultaneously connected remote peers.
    pub peak_peers: usize,
    /// Number of peers with 5 KiB/s upload links.
    pub slow_peers: usize,
    /// Blocks received from slow peers, including duplicates.
    pub slow_blocks: u32,
    /// Blocks received from remote leechers, including duplicates.
    pub leecher_blocks: u32,
    /// Honest upload requests serviced.
    pub uploads_serviced: u32,
    /// Ordinary churn disconnects, excluding bans.
    pub disconnects: u32,
    /// Reconnects following ordinary churn.
    pub reconnects: u32,
    /// Outstanding requests discarded during ordinary churn.
    pub aborted_by_churn: u32,
    /// Ticks where a ready inbound block had to wait for disk queue capacity.
    pub disk_backpressure_ticks: u32,
    /// Peak inbound frame bytes, including scheduled deliveries.
    pub receive_queue: QueueUsage,
    /// Peak bytes waiting for checksum and simulated disk service.
    pub disk_queue: QueueUsage,
    /// Peak reserved response bytes for pending upload requests.
    pub upload_queue: QueueUsage,
    /// All bans, in order of disconnection.
    pub bans: Vec<Ban>,
    /// Checks of picker and peer state at shutdown and live queue bytes at enqueue and shutdown.
    pub invariants: Result<(), String>,
}

/// Deterministic result of a complete or time-limited run.
#[derive(Debug, PartialEq, Eq)]
pub struct Report {
    /// Time of the last simulated tick.
    pub elapsed: Duration,
    /// Accounting for the clock's single pending event.
    pub clock_queue: QueueUsage,
    /// One report for each local download.
    pub torrents: Vec<TorrentReport>,
}

/// Run a workload on the virtual clock. The seed controls picker ordering and the
/// rotation of hostile behaviors among torrents. Equal inputs give equal reports.
#[must_use]
pub fn run(profile: Profile, seed: u64) -> Report {
    let (torrent_count, peers, hostile_spacing) = match profile {
        Profile::Smoke => (3, 20, 1),
        Profile::Stress => (50, 200, 5),
    };
    let behaviors = [
        BanReason::CorruptPiece,
        BanReason::InvalidMessage,
        BanReason::RequestFlood,
        BanReason::FrameTimeout,
    ];
    let mut torrents: Vec<_> = (0..torrent_count)
        .map(|id| {
            let hostile = (id % hostile_spacing == 0)
                .then(|| behaviors[(id / hostile_spacing + (seed % 4) as usize) % behaviors.len()]);
            Torrent::new(id, peers, hostile, seed.wrapping_add(id as u64))
        })
        .collect();

    let mut clock = EventQueue::new();
    let mut clock_usage = QueueUsage::new(CLOCK_EVENT_BYTES);
    let mut download_cursor = 0;
    let mut disk_cursor = 0;
    let mut elapsed = Duration::ZERO;
    schedule_tick(&mut clock, &mut clock_usage, Duration::ZERO, 0);
    while let Some((now, tick)) = clock.pop() {
        clock_usage.release(CLOCK_EVENT_BYTES);
        elapsed = now.duration_since(SimInstant::ZERO);
        // Odd-sized swarms get the same average of one grant per two ticks per torrent.
        let grants = (torrent_count + (tick % 2) as usize) / 2;
        for torrent in &mut torrents {
            torrent.poll(now, tick);
        }
        // Pause the shared disk after the pipelines have filled.
        if !(10..17).contains(&tick) {
            serve(&mut torrents, &mut disk_cursor, grants, |t| t.write(now));
        }
        serve(&mut torrents, &mut download_cursor, grants, |t| {
            t.request(now)
        });
        for torrent in &mut torrents {
            torrent.sample();
        }
        if tick == LAST_TICK || torrents.iter().all(Torrent::is_complete) {
            break;
        }
        schedule_tick(&mut clock, &mut clock_usage, TICK, tick + 1);
    }
    Report {
        elapsed,
        clock_queue: clock_usage,
        torrents: torrents.into_iter().map(Torrent::report).collect(),
    }
}

fn schedule_tick(clock: &mut EventQueue<u32>, usage: &mut QueueUsage, delay: Duration, tick: u32) {
    if usage.reserve(CLOCK_EVENT_BYTES) {
        clock.schedule_in(delay, tick);
        usage.observe(clock.len() * CLOCK_EVENT_BYTES);
    }
}

/// Give at most one grant per torrent in this tick; skip torrents without eligible work.
fn serve(
    torrents: &mut [Torrent],
    cursor: &mut usize,
    mut grants: usize,
    mut use_grant: impl FnMut(&mut Torrent) -> bool,
) {
    let count = torrents.len();
    for _ in 0..count {
        if grants == 0 {
            break;
        }
        let torrent = &mut torrents[*cursor];
        *cursor = (*cursor + 1) % count;
        if use_grant(torrent) {
            grants -= 1;
        }
    }
}
