#![allow(clippy::unwrap_used)]

use std::fs;
use std::path::{Path, PathBuf};

use nt_api::command::FilePriority;
use nt_api::diff::{self, Changes};
use nt_api::snapshot::{
    FileRow, PeerEncryption, PeerFlags, PeerRow, PeerTransport, Progress, Snapshot, TorrentRow,
    TorrentSnapshot, TorrentState, TrackerIssue,
};
use nt_api::{FileIndex, PeerId, TorrentId};
use serde::Serialize;

#[derive(Serialize)]
struct Fixture {
    prev: Snapshot,
    changes: Changes,
    next: Snapshot,
}

fn write_or_check(name: &str, prev: Snapshot, next: Snapshot) {
    let changes = diff::diff(&prev, &next).unwrap();
    assert_eq!(diff::apply(&prev, &changes).unwrap(), next);
    let json = serde_json::to_string_pretty(&Fixture {
        prev,
        changes,
        next,
    })
    .unwrap()
        + "\n";
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../ui/tests/fixtures");
    let path = dir.join(format!("diff-{name}.json"));
    if std::env::var("UPDATE_FIXTURES").as_deref() == Ok("1") {
        fs::create_dir_all(dir).unwrap();
        fs::write(&path, &json).unwrap();
    }
    let checked_in = fs::read_to_string(&path).unwrap_or_else(|err| {
        panic!(
            "{}: {err}; regenerate with UPDATE_FIXTURES=1",
            path.display()
        )
    });
    assert_eq!(checked_in, json, "fixture differs: {}", path.display());
}

fn torrent(id: TorrentId, name: &str) -> TorrentSnapshot {
    TorrentSnapshot::new(TorrentRow::new(
        id,
        name.into(),
        PathBuf::from("/downloads"),
        TorrentState::Downloading,
    ))
}

#[test]
fn snapshot_diff_fixtures() {
    let retained = TorrentId(9_007_199_254_740_993);
    let removed = TorrentId(2);
    let added = TorrentId(3);
    let mut prev = Snapshot {
        version: 9_007_199_254_740_993,
        ..Snapshot::default()
    };
    prev.session.torrent_count = 2;
    prev.session.download_rate = 4_096;
    prev.torrents.insert(removed, torrent(removed, "Removed"));
    let mut row = torrent(retained, "Updated");
    row.row.pieces_total = 2;
    row.row.pieces_have = 1;
    row.row.progress = Progress::try_from(500_000).unwrap();
    row.row.wanted_bytes = 16_384;
    row.row.total_bytes = 32_768;
    row.row.verified_bytes = 16_384;
    row.row.error = Some("Storage error".into());
    row.row.tracker_issues.push(TrackerIssue {
        key: u64::MAX,
        origin: "https://tracker.example:443".into(),
        reason: "passkey invalid".into(),
    });
    prev.torrents.insert(retained, row);

    let mut next = prev.clone();
    next.version += 1;
    next.session.download_rate = 0;
    next.session.paused_torrents = 1;
    next.torrents.remove(&removed);
    next.torrents.insert(added, torrent(added, "Added"));
    let row = &mut next.torrents.get_mut(&retained).unwrap().row;
    row.state = TorrentState::Paused;
    row.error = None;
    row.eta_secs = Some(0);
    row.tracker_issues.clear();
    row.labels.push("Linux".into());
    row.wanted_bytes = 32_768;
    row.wanted_verified_bytes = 16_384;
    write_or_check("torrents-session", prev, next);

    let mut prev = Snapshot {
        version: 7,
        ..Snapshot::default()
    };
    let mut row = torrent(retained, "Details");
    let peer = PeerRow {
        addr: "192.0.2.1:6881".parse().unwrap(),
        flags: PeerFlags::default(),
        download_rate: 8_192,
        upload_rate: 0,
        transport: PeerTransport::Tcp,
        encryption: PeerEncryption::Plaintext,
        client: Some("nertorrent".into()),
        progress: Some(Progress::COMPLETE),
    };
    let file = FileRow {
        path: "image.iso".into(),
        size: 16_384,
        progress: Progress::ZERO,
        priority: FilePriority::Normal,
    };
    row.peers.insert(PeerId(1), peer.clone());
    row.peers.insert(PeerId(2), peer.clone());
    row.files.insert(FileIndex(0), file.clone());
    row.files.insert(FileIndex(1), file.clone());
    prev.torrents.insert(retained, row);
    let mut next = prev.clone();
    next.version += 1;
    let row = next.torrents.get_mut(&retained).unwrap();
    row.peers.remove(&PeerId(2));
    row.peers.insert(
        PeerId(3),
        PeerRow {
            addr: "[2001:db8::1]:6881".parse().unwrap(),
            ..peer
        },
    );
    let peer = row.peers.get_mut(&PeerId(1)).unwrap();
    peer.client = None;
    peer.download_rate = 0;
    peer.flags.seed = true;
    row.files.remove(&FileIndex(1));
    row.files.insert(
        FileIndex(2),
        FileRow {
            path: "readme.txt".into(),
            ..file
        },
    );
    let file = row.files.get_mut(&FileIndex(0)).unwrap();
    file.priority = FilePriority::High;
    file.progress = Progress::COMPLETE;
    write_or_check("peer-file-tables", prev, next);

    let prev = Snapshot::default();
    let next = Snapshot {
        version: 1,
        ..Snapshot::default()
    };
    write_or_check("version-only", prev, next);
}
