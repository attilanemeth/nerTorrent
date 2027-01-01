use std::time::{Duration, Instant};

/// Lifecycle of a torrent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TorrentState {
    /// Started from a magnet link: fetching the `info` dictionary from peers (BEP 9).
    FetchingMetadata,
    /// Verifying existing data on disk.
    Checking,
    /// Paused by the user ([`crate::TorrentHandle::pause`]) or by a reached seeding goal:
    /// registered, but no peers or announces. The state it returns to on resume is not published.
    Paused,
    /// Downloading.
    Downloading,
    /// Every piece verified. See [`TorrentStats::durable`] for the final disk flush.
    Seeding,
    /// Every piece the user selected is verified, with some files skipped
    /// (libtorrent's `finished`): nothing more is downloaded and the torrent uploads what it
    /// has. It turns `Seeding` if every piece is there after all, and `Downloading` again as
    /// soon as a skipped file is wanted. See [`TorrentStats::durable`] for the final disk flush.
    Finished,
    /// Stopped after an error (see [`TorrentStats::error`]). The actor can recover
    /// automatically while [`TorrentStats::waiting_for_storage`] is set.
    Error,
}

/// Verification activity independent of the torrent's pause and transfer-queue state.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum VerificationState {
    /// No verification is requested or running.
    #[default]
    Idle,
    /// A check is waiting for admission, resources or earlier work to drain.
    Queued,
    /// Verification work has been admitted; no piece need have completed yet.
    Checking,
}

/// Lifetime elapsed time for one transfer phase, with a monotonic anchor while running.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TransferClock {
    /// Time accumulated before the current interval.
    pub elapsed: Duration,
    /// Start of the current interval, or none while this phase is inactive.
    pub started_at: Option<Instant>,
}

impl TransferClock {
    /// Elapsed time at the supplied monotonic instant.
    #[must_use]
    pub fn elapsed_at(self, now: Instant) -> Duration {
        self.elapsed.saturating_add(
            self.started_at
                .map_or(Duration::ZERO, |start| now.saturating_duration_since(start)),
        )
    }

    pub(crate) fn set_running(&mut self, running: bool, now: Instant) {
        if running {
            self.started_at.get_or_insert(now);
        } else {
            self.elapsed = self.elapsed_at(now);
            self.started_at = None;
        }
    }

    pub(crate) fn with_base(self, secs: u64) -> Self {
        Self {
            elapsed: self.elapsed.saturating_add(Duration::from_secs(secs)),
            ..self
        }
    }
}

/// A snapshot of a torrent's progress. Active torrents publish about once a second.
/// Settled, peerless torrents publish on changes and at least every ten seconds.
/// Elapsed active and seeding times advance with these snapshots.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TorrentStats {
    /// Current state.
    pub state: TorrentState,
    /// Actual verification phase, including checks that run while user-paused.
    pub verification: VerificationState,
    /// Verified pieces.
    pub pieces_have: u32,
    /// Total pieces.
    pub pieces_total: u32,
    /// Wanted pieces (not skipped by the file selection) that are not verified yet.
    pub pieces_remaining: u32,
    /// Bytes of verified pieces (pad files included).
    pub verified_bytes: u64,
    /// Total size of the piece space.
    pub total_bytes: u64,
    /// Full lengths of pieces wanted by the file selection, including boundary pieces.
    pub wanted_bytes: u64,
    /// Verified bytes in wanted pieces.
    pub wanted_verified_bytes: u64,
    /// Missing wanted bytes offered by connected BitTorrent peers in the latest stats publication.
    pub desired_available: u64,
    /// The queue paused this torrent because a seeding goal was reached in this registration.
    pub seeding_goal_reached: bool,
    /// Payload bytes received from peers (including discarded duplicates).
    pub downloaded: u64,
    /// Payload bytes sent to peers.
    pub uploaded: u64,
    /// Download rate in bytes per second over the latest elapsed sampling interval.
    pub download_rate: u64,
    /// Upload rate in bytes per second over the latest elapsed sampling interval.
    pub upload_rate: u64,
    /// Connected peers.
    pub peers: usize,
    /// Connected peers that have every piece in the torrent.
    pub seeds: usize,
    /// Connected peers that currently unchoke us (they serve our block requests).
    pub unchoked_by_remote: usize,
    /// Connected peers we currently receive payload from (nonzero per-peer download rate).
    pub peers_sending_to_us: usize,
    /// Connected peers we currently send payload to (nonzero per-peer upload rate).
    pub peers_getting_from_us: usize,
    /// Block requests we sent that are not answered yet, summed over the connected peers.
    /// Peer tasks report the count about once a second, so it can lag by that much.
    pub requests_outstanding: usize,
    /// Connected peers whose stream is RC4-encrypted (MSE/PE).
    pub peers_encrypted: usize,
    /// Connected peers on a plaintext stream.
    pub peers_plaintext: usize,
    /// Connected peers on a TCP stream.
    pub peers_tcp: usize,
    /// Connected peers on a uTP stream.
    pub peers_utp: usize,
    /// Outgoing connections that only worked over the second transport of the plan (for
    /// example uTP timed out and TCP connected).
    pub transport_fallbacks: u64,
    /// Outgoing connection attempts in progress.
    pub connecting: usize,
    /// Raw number of entries in the pending dial queue.
    /// May include stale entries and excludes addresses waiting for retry.
    pub candidates: usize,
    /// Distinct retained, non-dead peer addresses, including active addresses
    /// and addresses waiting for retry.
    pub known_peers: usize,
    /// Payload bytes received but not needed (duplicate or late blocks), part of `downloaded`.
    pub wasted_bytes: u64,
    /// Pieces that failed the hash check.
    pub hash_failures: u64,
    /// Piece attempts granted a full-piece reservation by the partial-piece budget this run.
    pub pieces_admitted_memory: u64,
    /// Piece attempts assigned to write-through storage this run, including restored partials.
    pub pieces_spilled: u64,
    /// Logical piece bytes per terminal spill read-back attempt, including failed reads and
    /// virtual padding. Ranges retried after descriptor exhaustion are counted once.
    pub spill_readback_bytes: u64,
    /// In-memory partial pieces currently waiting for more blocks.
    pub partials_memory: usize,
    /// Write-through partial pieces currently waiting for more blocks.
    pub partials_spill: usize,
    /// Payload write jobs this run, including write errors. Combined verify/write jobs count
    /// on completion if they reached the write.
    pub write_jobs: u64,
    /// Logical payload bytes in those jobs, including any virtual padding.
    pub write_bytes: u64,
    /// Positioned payload write calls made by bound storage this run, including failed calls.
    /// Writes still running while a storage move takes its snapshot may be missed.
    pub write_calls: u64,
    /// Bytes reported written by those calls, including short writes.
    pub write_call_bytes: u64,
    /// Pieces taken from a resume record without reading them (until the initial check ends).
    pub pieces_resumed: u32,
    /// Pieces submitted by the checker, including relocation verification.
    /// An explicit recheck resets this count.
    pub pieces_rechecked: u32,
    /// Settled check decisions, including failed, trusted, and skipped pieces.
    pub pieces_checked: u32,
    /// Piece space covered by the current check, or zero when not checking.
    pub pieces_check_total: u32,
    /// High-water mark of this torrent's simultaneously held verification range permits,
    /// including the full slot charge with a zero-byte store.
    pub read_bytes_peak: u64,
    /// Peer addresses the DHT has handed this torrent so far.
    pub dht_peers: u64,
    /// Web seeds (BEP 19) with a running download task.
    pub webseeds_active: usize,
    /// Payload bytes received from web seeds (a subset of `downloaded`).
    pub webseed_downloaded: u64,
    /// Last error, if any.
    pub error: Option<String>,
    /// The actor is waiting for the save location to return and will retry it automatically.
    pub waiting_for_storage: bool,
    /// An initial priority index rejected after magnet metadata arrived.
    pub invalid_file_index: Option<usize>,
    /// Every verified piece was `fdatasync`ed (a resume checkpoint is only part of it). A
    /// torrent completed in this run turns `Seeding` first and durable once the completion
    /// flush finished.
    pub durable: bool,
    /// A storage move ([`crate::TorrentHandle::move_storage`]) is running: the torrent is
    /// paused for it, whatever `state` says.
    pub moving: bool,
    /// The queue is holding this torrent back from joining the swarm. Its `state` is the
    /// one it will return to and its data can already be durable. Never set while
    /// `state` is [`TorrentState::Paused`] by the user, who is outside the queue.
    /// Discoverable standby seeds report false even without a payload transfer grant.
    pub queued: bool,
    /// Payload bytes sent over the torrent's whole life (earlier runs included, from the
    /// resume record, when there is a state directory).
    pub total_uploaded: u64,
    /// Payload bytes received over the torrent's whole life (see `total_uploaded`).
    pub total_downloaded: u64,
    /// Combined whole seconds spent downloading and seeding, including earlier runs.
    pub active_secs: u64,
    /// Seconds spent finished (seeding) over the torrent's whole life, counted like
    /// `active_secs`.
    pub seeding_secs: u64,
    /// Downloading clock, excluding verification, queue holds and pauses.
    pub downloading_clock: TransferClock,
    /// Seeding clock at publication, including partial and discoverable standby seeds,
    /// excluding pauses and storage moves. The active anchor reflects capped time at
    /// publication. For a live sample that also accounts for subsequent observation gaps, use
    /// [`crate::TorrentHandle::transfer_seconds_at`].
    pub seeding_clock: TransferClock,
    /// Unix seconds when the torrent was first added. An older checkpoint without
    /// an add time gets one when its first check finishes.
    pub added_at: Option<i64>,
    /// Unix seconds when the torrent first completed, if it did.
    pub completed_at: Option<i64>,
    /// Unix seconds of the most recently sampled payload transfer, if any.
    /// Sampled from run-scoped byte counters; not persisted across restarts.
    pub last_activity: Option<i64>,
    /// Pieces are requested in ascending order ([`crate::TorrentHandle::set_sequential`]).
    pub sequential: bool,
    /// A streaming window is set ([`crate::TorrentHandle::set_streaming_range`]).
    pub streaming: bool,
    /// BEP 47 symlinks this run created (always 0 unless
    /// [`SessionConfig::symlinks`](crate::SessionConfig::symlinks) is `Create`).
    pub symlinks_created: u32,
    /// Links the last creation pass left alone: already present, neutralised by the
    /// metainfo, or (Windows) refused for lack of the symlink privilege.
    pub symlinks_skipped: u32,
    /// Failed link creations, removals and ownership record writes in this run.
    pub symlink_errors: u32,
}

impl TorrentStats {
    pub(crate) fn new(state: TorrentState, pieces_total: u32, total_bytes: u64) -> Self {
        Self {
            state,
            verification: if state == TorrentState::Checking {
                VerificationState::Queued
            } else {
                VerificationState::Idle
            },
            pieces_have: 0,
            pieces_total,
            pieces_remaining: pieces_total,
            verified_bytes: 0,
            total_bytes,
            wanted_bytes: total_bytes,
            wanted_verified_bytes: 0,
            desired_available: 0,
            seeding_goal_reached: false,
            downloaded: 0,
            uploaded: 0,
            download_rate: 0,
            upload_rate: 0,
            peers: 0,
            seeds: 0,
            unchoked_by_remote: 0,
            peers_sending_to_us: 0,
            peers_getting_from_us: 0,
            requests_outstanding: 0,
            peers_encrypted: 0,
            peers_plaintext: 0,
            peers_tcp: 0,
            peers_utp: 0,
            transport_fallbacks: 0,
            connecting: 0,
            candidates: 0,
            known_peers: 0,
            hash_failures: 0,
            pieces_admitted_memory: 0,
            pieces_spilled: 0,
            spill_readback_bytes: 0,
            partials_memory: 0,
            partials_spill: 0,
            write_jobs: 0,
            write_bytes: 0,
            write_calls: 0,
            write_call_bytes: 0,
            wasted_bytes: 0,
            pieces_resumed: 0,
            pieces_rechecked: 0,
            pieces_checked: 0,
            pieces_check_total: 0,
            read_bytes_peak: 0,
            dht_peers: 0,
            webseeds_active: 0,
            webseed_downloaded: 0,
            error: None,
            waiting_for_storage: false,
            invalid_file_index: None,
            durable: false,
            moving: false,
            queued: false,
            total_uploaded: 0,
            total_downloaded: 0,
            active_secs: 0,
            seeding_secs: 0,
            downloading_clock: TransferClock::default(),
            seeding_clock: TransferClock::default(),
            added_at: None,
            completed_at: None,
            last_activity: None,
            sequential: false,
            streaming: false,
            symlinks_created: 0,
            symlinks_skipped: 0,
            symlink_errors: 0,
        }
    }

    /// Whether the torrent stopped with an error that has no automatic recovery.
    /// An explicit recheck may still repair some file errors.
    #[must_use]
    pub fn is_terminal_error(&self) -> bool {
        self.state == TorrentState::Error && !self.waiting_for_storage
    }

    /// Fraction verified, `0.0..=1.0`.
    #[must_use]
    pub fn progress(&self) -> f64 {
        if self.state == TorrentState::FetchingMetadata {
            0.0
        } else if self.total_bytes == 0 {
            1.0
        } else {
            self.verified_bytes as f64 / self.total_bytes as f64
        }
    }

    /// Complete and on disk: every piece verified and the final flush finished. This is what
    /// "downloaded" means to a user; [`Self::is_complete`] alone only says the pieces verified.
    #[must_use]
    pub fn is_durable_complete(&self) -> bool {
        self.is_complete() && self.durable
    }

    /// Everything the user selected is verified and flushed: like
    /// [`is_durable_complete`](Self::is_durable_complete), but skipped files do not count.
    /// This is what [`TorrentHandle::wait_complete`](crate::TorrentHandle::wait_complete)
    /// waits for.
    #[must_use]
    pub fn is_durable_finished(&self) -> bool {
        self.state != TorrentState::FetchingMetadata && self.pieces_remaining == 0 && self.durable
    }

    /// All wanted pieces are durable and the torrent is available for seeding.
    /// Includes discoverable standby seeds awaiting payload transfer admission.
    #[must_use]
    pub fn is_active_seeding(&self) -> bool {
        matches!(self.state, TorrentState::Seeding | TorrentState::Finished)
            && self.is_durable_finished()
            && !self.queued
            && !self.moving
    }

    /// True once every piece is verified.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.state != TorrentState::FetchingMetadata && self.pieces_have == self.pieces_total
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_error_uses_storage_state_not_message() {
        let mut stats = TorrentStats::new(TorrentState::Error, 1, 1);
        stats.error = Some("Save location unavailable".to_owned());
        assert!(stats.is_terminal_error());
        stats.waiting_for_storage = true;
        assert!(!stats.is_terminal_error());
        stats.waiting_for_storage = false;
        assert!(stats.is_terminal_error());
        stats.state = TorrentState::Checking;
        assert!(!stats.is_terminal_error());
    }
}
