use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use proptest::prelude::*;

use super::{Choker, Config, PeerId, PeerStats, TorrentId, TorrentState};

proptest! {
    #[test]
    fn decisions_preserve_the_wire_state(
        slots in 0..15usize,
        fill_free_slots in any::<bool>(),
        seed in any::<u64>(),
        torrents in prop::collection::vec(any::<bool>(), 1..7),
        initial_interest in prop::collection::vec(any::<bool>(), 0..40),
        steps in prop::collection::vec(
            (0..40u32, 0..6u8, any::<bool>(), any::<bool>(), any::<u64>(), 0..25u32, 0..35u64),
            1..180,
        ),
    ) {
        let mut choker = Choker::new(Config {
            slots,
            fill_free_slots,
            rng_seed: seed,
        });
        let mut states: Vec<_> = torrents.into_iter().map(|seeding| {
            if seeding { TorrentState::Seeding } else { TorrentState::Leeching }
        }).collect();
        for (id, &state) in states.iter().enumerate() {
            prop_assert!(choker.add_torrent(TorrentId(id as u32), state));
        }

        let mut snapshots = [None; 40];
        let mut active = BTreeSet::new();
        let mut now = Instant::now();
        for (index, interested) in initial_interest.into_iter().enumerate() {
            let peer = PeerId(index as u32);
            let stats = PeerStats { interested, ..PeerStats::default() };
            prop_assert!(choker.add_peer(TorrentId((index % states.len()) as u32), peer, now));
            prop_assert!(choker.update_peer(peer, stats));
            snapshots[index] = Some(stats);
        }
        for (id, op, interested, is_seed, bytes, pieces, seconds) in steps {
            let peer = PeerId(id);
            let index = id as usize;
            let torrent = index % states.len();
            match op {
                0 => {
                    let added = choker.add_peer(TorrentId(torrent as u32), peer, now);
                    prop_assert_eq!(added, snapshots[index].is_none());
                    if added {
                        snapshots[index] = Some(PeerStats::default());
                    }
                }
                1 => {
                    let removed = choker.remove_peer(peer);
                    prop_assert_eq!(removed, snapshots[index].take().is_some());
                    active.remove(&peer);
                }
                2 => {
                    states[torrent] = if is_seed { TorrentState::Seeding } else { TorrentState::Leeching };
                    prop_assert!(choker.set_torrent_state(TorrentId(torrent as u32), states[torrent]));
                }
                _ => {
                    let stats = PeerStats {
                        interested,
                        is_seed,
                        uploaded_to_us_bytes: bytes,
                        pieces_sent_since_unchoke: pieces,
                        last_piece_received_at: Some(now),
                        ..PeerStats::default()
                    };
                    let updated = choker.update_peer(peer, stats);
                    prop_assert_eq!(updated, snapshots[index].is_some());
                    if updated {
                        snapshots[index] = Some(stats);
                    }
                }
            }
            now += Duration::from_secs(seconds);
            let mut changed = BTreeSet::new();
            for decision in choker.tick(now) {
                prop_assert!(changed.insert(decision.peer), "multiple decisions for one connection");
                let stats = snapshots[decision.peer.0 as usize];
                prop_assert!(stats.is_some(), "decision for a disconnected peer");
                if decision.choke {
                    prop_assert!(active.remove(&decision.peer), "duplicate choke");
                } else {
                    prop_assert!(active.insert(decision.peer), "duplicate unchoke");
                }
                prop_assert!(active.len() <= slots, "limit exceeded while applying a decision");
            }
            for peer in &active {
                let index = peer.0 as usize;
                prop_assert!(snapshots[index].is_some_and(|stats| {
                    stats.interested && (states[index % states.len()] == TorrentState::Leeching || !stats.is_seed)
                }), "ineligible peer remains unchoked");
            }
            if fill_free_slots {
                let eligible = snapshots.iter().enumerate().filter(|(index, stats)| {
                    stats.is_some_and(|stats| {
                        stats.interested
                            && (states[index % states.len()] == TorrentState::Leeching || !stats.is_seed)
                    })
                }).count();
                prop_assert_eq!(active.len(), slots.min(eligible));
            }
            prop_assert_eq!(choker.tick(now).count(), 0);
        }
    }
}
