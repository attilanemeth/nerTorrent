//! Mixed download and seed scheduling with 5,000 peers across 50 torrents.
//! Run with `cargo bench -p nt-bench --bench choker`.

use std::collections::HashMap;
use std::hint::black_box;
use std::time::{Duration, Instant};

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use nt_session::choker::{
    Choker, Config, PeerId, PeerStats, ROUND_INTERVAL, TorrentId, TorrentState,
};

const TORRENTS: u32 = 50;
const PEERS_PER_TORRENT: u32 = 100;
const PEERS: u32 = TORRENTS * PEERS_PER_TORRENT;

fn swarm(torrents: u32, slots: usize, now: Instant) -> Choker {
    let mut choker = Choker::new(Config {
        slots,
        ..Config::default()
    });
    for torrent in 0..torrents {
        let id = TorrentId(torrent);
        let state = if torrent % 2 == 0 {
            TorrentState::Leeching
        } else {
            TorrentState::Seeding
        };
        assert!(choker.add_torrent(id, state));
        for peer in 0..PEERS_PER_TORRENT {
            assert!(choker.add_peer(id, PeerId(torrent * PEERS_PER_TORRENT + peer), now));
        }
    }
    choker
}

fn choker(c: &mut Criterion) {
    let mut group = c.benchmark_group("choker_5000_peers_50_torrents");
    group.throughput(Throughput::Elements(u64::from(PEERS)));
    for slots in [Config::default().slots, 8 * TORRENTS as usize] {
        group.bench_with_input(BenchmarkId::new("tick", slots), &slots, |b, &slots| {
            let mut now = Instant::now();
            let mut choker = swarm(TORRENTS, slots, now);
            let mut round = 0;
            b.iter_custom(|iterations| {
                let mut elapsed = Duration::ZERO;
                for _ in 0..iterations {
                    for id in 0..PEERS {
                        choker.update_peer(
                            PeerId(id),
                            PeerStats {
                                interested: true,
                                uploaded_to_us_bytes: round * (1 + u64::from(id % 79)),
                                last_piece_received_at: Some(now),
                                ..PeerStats::default()
                            },
                        );
                    }
                    let start = Instant::now();
                    for decision in choker.tick(black_box(now)) {
                        black_box(decision);
                    }
                    elapsed += start.elapsed();
                    round += 1;
                    now += ROUND_INTERVAL;
                }
                elapsed
            });
        });
    }
    group.finish();
}

fn vacancy_refill(c: &mut Criterion) {
    let mut group = c.benchmark_group("choker_vacancy_refill");
    for torrents in [5, TORRENTS] {
        let peers = torrents * PEERS_PER_TORRENT;
        group.bench_with_input(
            BenchmarkId::new("disconnect", peers),
            &torrents,
            |b, &torrents| {
                let now = Instant::now();
                let mut choker = swarm(torrents, Config::default().slots, now);
                let stats = PeerStats {
                    interested: true,
                    ..PeerStats::default()
                };
                for id in 0..peers {
                    assert!(choker.update_peer(PeerId(id), stats));
                }
                let mut active = choker.tick(now).next().expect("initial unchoke").peer;
                let between = now + Duration::from_secs(1);
                b.iter_custom(|iterations| {
                    let mut elapsed = Duration::ZERO;
                    for _ in 0..iterations {
                        let removed = active;
                        assert!(choker.remove_peer(removed));
                        let start = Instant::now();
                        let mut decisions = choker.tick(black_box(between));
                        elapsed += start.elapsed();
                        let replacement = decisions.next().expect("vacancy refill");
                        assert!(!replacement.choke && decisions.next().is_none());
                        active = replacement.peer;
                        assert!(choker.add_peer(
                            TorrentId(removed.0 / PEERS_PER_TORRENT),
                            removed,
                            between
                        ));
                        assert!(choker.update_peer(removed, stats));
                    }
                    elapsed
                });
            },
        );
    }
    group.finish();
}

#[derive(Default)]
struct TorrentPeer {
    interested: bool,
    uploaded_per_round: u64,
    unchoked: bool,
}

// The old actor's two passes, with verified data available and every connection live.
// Both cases apply decisions to the same peer table and exclude mailbox and socket I/O.
fn fcfs(peers: &mut HashMap<PeerId, TorrentPeer>, slots: usize) {
    let mut unchoked = 0;
    for peer in peers.values_mut() {
        if peer.unchoked && !peer.interested {
            peer.unchoked = false;
        }
        unchoked += usize::from(peer.unchoked);
    }
    for peer in peers.values_mut() {
        if unchoked >= slots {
            break;
        }
        if peer.interested && !peer.unchoked {
            peer.unchoked = true;
            unchoked += 1;
        }
    }
}

fn run_choker(c: &mut Criterion) {
    const PEERS: u32 = 200;
    const SLOTS: usize = 8;
    let peers = || {
        (0..PEERS)
            .map(|id| {
                (
                    PeerId(id),
                    TorrentPeer {
                        interested: id % 4 != 0,
                        uploaded_per_round: 16_384 * u64::from(1 + id % 79),
                        ..TorrentPeer::default()
                    },
                )
            })
            .collect::<HashMap<_, _>>()
    };
    let mut group = c.benchmark_group("run_choker_200_peers");
    group.bench_function("fcfs", |b| {
        let mut peers = peers();
        fcfs(&mut peers, SLOTS);
        b.iter(|| fcfs(black_box(&mut peers), SLOTS));
    });
    group.bench_function("rate_based", |b| {
        let mut peers = peers();
        let mut now = Instant::now();
        let torrent = TorrentId(0);
        let mut choker = Choker::for_torrent(Config {
            slots: SLOTS,
            ..Config::default()
        });
        assert!(choker.add_torrent(torrent, TorrentState::Leeching));
        for &peer in peers.keys() {
            assert!(choker.add_peer(torrent, peer, now));
        }
        let mut round = 1;
        b.iter(|| {
            for (&id, peer) in black_box(&peers) {
                choker.update_peer(
                    id,
                    PeerStats {
                        interested: peer.interested,
                        uploaded_to_us_bytes: round * peer.uploaded_per_round,
                        last_piece_received_at: Some(now),
                        ..PeerStats::default()
                    },
                );
            }
            for decision in choker.tick(now) {
                peers
                    .get_mut(&decision.peer)
                    .expect("registered peer")
                    .unchoked = !decision.choke;
            }
            black_box(&peers);
            round += 1;
            now += ROUND_INTERVAL;
        });
    });
    group.finish();
}

criterion_group!(benches, choker, vacancy_refill, run_choker);
criterion_main!(benches);
