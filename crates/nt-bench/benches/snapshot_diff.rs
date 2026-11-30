//! Snapshot diff and idle publication costs.

use std::hint::black_box;
use std::sync::Arc;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use nt_api::diff::diff;
use nt_api::snapshot::{
    PeerEncryption, PeerFlags, PeerRow, PeerTransport, Snapshot, TorrentRow, TorrentSnapshot,
    TorrentState,
};
use nt_api::{PeerId, TorrentId};

const TORRENTS: u64 = 2_000;
const PEERS_PER_TORRENT: u64 = 50;
const CHANGE_EVERY: u64 = 20;

fn snapshots() -> (Snapshot, Snapshot) {
    let mut prev = Snapshot::default();
    prev.session.torrent_count = TORRENTS;
    prev.session.active_torrents = TORRENTS;
    prev.session.peer_count = TORRENTS * PEERS_PER_TORRENT;
    for torrent_index in 0..TORRENTS {
        let id = TorrentId(torrent_index);
        let mut torrent = TorrentSnapshot::new(TorrentRow::new(
            id,
            format!("torrent-{torrent_index}"),
            "downloads".into(),
            TorrentState::Downloading,
        ));
        torrent.row.peers = PEERS_PER_TORRENT;
        for peer_index in 0..PEERS_PER_TORRENT {
            torrent.peers.insert(
                PeerId(peer_index),
                PeerRow {
                    addr: ([192, 0, 2, 1], 10_000 + peer_index as u16).into(),
                    client: Some("nertorrent".into()),
                    flags: PeerFlags::default(),
                    download_rate: 64 * 1024,
                    upload_rate: 16 * 1024,
                    progress: None,
                    transport: PeerTransport::Tcp,
                    encryption: PeerEncryption::Plaintext,
                },
            );
        }
        prev.torrents.insert(id, torrent);
    }
    let mut next = prev.clone();
    next.version = 1;
    for (&TorrentId(torrent_index), torrent) in &mut next.torrents {
        if torrent_index.is_multiple_of(CHANGE_EVERY) {
            torrent.row.download_rate += 1024;
            next.session.download_rate += 1024;
        }
        for (&PeerId(peer_index), peer) in &mut torrent.peers {
            let row_index = torrent_index * PEERS_PER_TORRENT + peer_index;
            if row_index.is_multiple_of(CHANGE_EVERY) {
                peer.download_rate += 1024;
            }
        }
    }

    (prev, next)
}

fn snapshot_diff(c: &mut Criterion) {
    let (prev, next) = snapshots();
    let mut group = c.benchmark_group("snapshot_diff_5_percent");
    group.throughput(Throughput::Elements(TORRENTS * (1 + PEERS_PER_TORRENT)));
    group.bench_function("2000_torrents_50_peers", |b| {
        b.iter(|| diff(black_box(&prev), black_box(&next)).expect("monotonic snapshot versions"));
    });
    group.finish();
}

/// Isolates the owned map materialization skipped by an idle engine tick. Row and
/// session sampling still runs in both cases and is outside this measurement.
fn idle_publication(c: &mut Criterion) {
    let mut group = c.benchmark_group("idle_snapshot_publication");
    for count in [100, 1000] {
        let cached_rows: Vec<_> = (0..count)
            .map(|index| {
                let id = TorrentId(index);
                let mut row = TorrentRow::new(
                    id,
                    format!("torrent-{index}"),
                    "/downloads".into(),
                    TorrentState::Seeding,
                );
                row.info_hash = format!("{index:040x}");
                (id, TorrentSnapshot::new(row))
            })
            .collect();
        let previous = Arc::new(Snapshot {
            version: 1,
            torrents: cached_rows.iter().cloned().collect(),
            ..Snapshot::default()
        });
        group.bench_function(BenchmarkId::new("materialize", count), |b| {
            b.iter(|| {
                let mut snapshot = Snapshot {
                    version: black_box(previous.version) + 1,
                    session: previous.session.clone(),
                    ..Snapshot::default()
                };
                for (id, row) in black_box(&cached_rows) {
                    snapshot.torrents.insert(*id, row.clone());
                }
                Arc::new(snapshot)
            });
        });
        group.bench_function(BenchmarkId::new("reuse", count), |b| {
            b.iter(|| Arc::clone(black_box(&previous)));
        });
    }
    group.finish();
}

criterion_group!(benches, snapshot_diff, idle_publication);
criterion_main!(benches);
