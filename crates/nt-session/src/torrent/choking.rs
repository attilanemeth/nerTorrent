use std::sync::atomic::Ordering;
use std::time::Instant;

use nt_core::BLOCK_SIZE;

use super::maintenance::now;
use super::{Actor, PeerCmd, PeerEntry, TorrentState};
use crate::choker::{
    Choker, Config, PeerId, PeerStats, ROUND_INTERVAL, TorrentId, TorrentState as Mode,
};
use crate::util::random_u64;

pub(super) const TORRENT: TorrentId = TorrentId(0);

pub(super) fn new(slots: usize) -> Choker {
    let mut choker = Choker::for_torrent(Config {
        slots,
        rng_seed: random_u64(),
        ..Config::default()
    });
    choker.add_torrent(TORRENT, Mode::Leeching);
    choker
}

fn upload_mode(state: TorrentState, paused: bool, have_data: bool) -> Option<Mode> {
    if paused || !have_data {
        return None;
    }
    match state {
        TorrentState::Downloading => Some(Mode::Leeching),
        TorrentState::Seeding | TorrentState::Finished => Some(Mode::Seeding),
        _ => None,
    }
}

fn slot_capacity(mode: Option<Mode>, upload_limit: Option<u64>) -> usize {
    if mode.is_none() {
        return 0;
    }
    match upload_limit {
        None => usize::MAX,
        Some(0) => 0,
        // Budget one block per concurrent peer per regular round. A positive rate can
        // always make progress with a single peer. The limiter meters the actual writes.
        Some(rate) => {
            usize::try_from(rate.saturating_mul(ROUND_INTERVAL.as_secs()) / u64::from(BLOCK_SIZE))
                .unwrap_or(usize::MAX)
                .max(1)
        }
    }
}

fn upload_interest(interested: bool, closing: bool, upload_only: bool) -> bool {
    interested && !closing && !upload_only
}

fn peer_stats(peer: &PeerEntry, piece_length: u32) -> PeerStats {
    let uploaded = peer.counters.up.load(Ordering::Relaxed);
    let piece_equivalents =
        uploaded.saturating_sub(peer.unchoke_upload_start) / u64::from(piece_length.max(1));
    PeerStats {
        interested: upload_interest(peer.peer_interested, peer.closing, peer.upload_only),
        is_seed: peer.has_every_piece(),
        uploaded_to_us_bytes: peer.counters.down.load(Ordering::Relaxed),
        downloaded_from_us_bytes: uploaded,
        pieces_sent_since_unchoke: u32::try_from(piece_equivalents).unwrap_or(u32::MAX),
        last_piece_received_at: peer.rate.last_download,
        snubbed: peer.snubbed,
    }
}

/// Why the choker runs.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Pass {
    /// The periodic wake.
    Scheduled,
    /// A state change that needs every snapshot fresh.
    Forced,
    /// One peer's interest changed and its snapshot is already published.
    Event,
}

/// Whether every connected peer's snapshot is refreshed before the tick. That costs
/// O(peers), so an event pass does it only when a scheduled round is due and ranks peers.
fn refreshes_all(pass: Pass, round_due: bool) -> bool {
    pass != Pass::Event || round_due
}

impl Actor {
    pub(super) fn peer_upload_only(&mut self, key: u32, on: bool) {
        if let Some(p) = self.peers.get_mut(&key)
            && p.upload_only != on
        {
            p.upload_only = on;
            if p.peer_interested && !p.closing {
                self.choker_interest_changed(key, now());
            }
        }
    }

    pub(super) fn choker_interest_changed(&mut self, key: u32, now: Instant) {
        if let Some(peer) = self.peers.get(&key).filter(|peer| peer.connected) {
            // Publish the change before checking the deadline so a vacancy or a released
            // grant can be handled on this event. The choker owns the rotation schedule.
            self.choker
                .update_peer(PeerId(key), peer_stats(peer, self.ctx.piece_length));
            self.run_choker(now, Pass::Event);
            self.publish_seed_demand();
        }
    }

    pub(super) fn rechoke_now(&mut self, now: Instant) {
        self.run_choker(now, Pass::Forced);
    }

    pub(super) fn choker_tick(&mut self, now: Instant) {
        self.run_choker(now, Pass::Scheduled);
    }

    fn run_choker(&mut self, now: Instant, pass: Pass) {
        let mode = upload_mode(
            self.state,
            !self.payload_upload_allowed(),
            !self.picker.we_have().none(),
        );
        let ceiling = mode.and_then(|_| self.shared.bandwidth.upload_limit(&self.ctx.info_hash));
        let capacity = slot_capacity(mode, ceiling);
        if let Some(mode) = mode {
            self.choker.set_torrent_state(TORRENT, mode);
        }
        self.choker.set_slot_capacity(capacity);
        if pass != Pass::Forced
            && self
                .choker
                .next_deadline()
                .is_some_and(|deadline| now < deadline)
        {
            return;
        }
        if refreshes_all(pass, self.choker.scheduled_due(now)) {
            for (&key, p) in self.peers.iter().filter(|(_, p)| p.connected) {
                self.choker
                    .update_peer(PeerId(key), peer_stats(p, self.ctx.piece_length));
            }
        }
        for decision in self.choker.tick(now) {
            if let Some(p) = self.peers.get_mut(&decision.peer.0) {
                let sent = p.tx.send(PeerCmd::Choke(decision.choke));
                p.unchoked = !decision.choke && sent;
                if p.unchoked {
                    p.was_useful = true;
                    p.unchoke_upload_start = p.counters.up.load(Ordering::Relaxed);
                } else if !sent {
                    self.choker.remove_peer(decision.peer);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
