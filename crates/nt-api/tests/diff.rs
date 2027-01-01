use std::collections::BTreeMap;

use nt_api::diff::{DiffError, RowChange, RowId, apply, diff};
use nt_api::snapshot::{
    ContentRisk, FileRow, PeerEncryption, PeerFlags, PeerRow, PeerTransport, Progress,
    SessionMemoryStats, SessionPatch, SessionSnapshot, Snapshot, TorrentPatch, TorrentRow,
    TorrentSnapshot, TorrentState, TrackerIssue, VerificationState,
};
use nt_api::{FileIndex, PeerId, TorrentId};
use proptest::prelude::*;
use serde_json::json;

#[test]
fn session_memory_round_trips_through_snapshots_and_patches() {
    let previous = Snapshot::default();
    let mut legacy = serde_json::to_value(&previous).unwrap();
    legacy["session"].as_object_mut().unwrap().remove("memory");
    let legacy: Snapshot = serde_json::from_value(legacy).unwrap();
    assert_eq!(legacy.session.memory, SessionMemoryStats::default());

    let mut next = previous.clone();
    next.version += 1;
    next.session.memory = SessionMemoryStats {
        store_reserved_bytes: 1,
        store_limit_bytes: 2,
        piece_buffer_bytes: 3,
        spill_buffer_bytes: 4,
        hash_job_bytes: 5,
        peer_read_capacity_bytes: 6,
        peer_write_pending_bytes: 7,
        dht_table_bytes: 8,
        pex_queue_bytes: 9,
        upload_read_cache_bytes: 10,
        udp_receive_slab_bytes: 11,
        alert_queue_len: 12,
        alert_queue_bytes: 13,
    };
    let round_trip: Snapshot = serde_json::from_slice(&serde_json::to_vec(&next).unwrap()).unwrap();
    assert_eq!(round_trip, next);
    let changes = diff(&previous, &next).unwrap();
    let patch = serde_json::from_slice(&serde_json::to_vec(&changes).unwrap()).unwrap();
    assert_eq!(apply(&previous, &patch).unwrap(), next);
    let partial: SessionMemoryStats =
        serde_json::from_value(json!({"hash_job_bytes": 42})).unwrap();
    assert_eq!(
        partial,
        SessionMemoryStats {
            hash_job_bytes: 42,
            ..SessionMemoryStats::default()
        }
    );
}

fn torrent(id: TorrentId) -> TorrentSnapshot {
    TorrentSnapshot::new(TorrentRow::new(
        id,
        "example".into(),
        "downloads".into(),
        TorrentState::Downloading,
    ))
}

#[test]
fn content_size_round_trips_through_snapshots_and_patches() {
    let id = TorrentId(1);
    let mut previous = Snapshot {
        torrents: BTreeMap::from([(id, torrent(id))]),
        ..Snapshot::default()
    };
    let legacy = serde_json::to_value(&previous).unwrap();
    assert!(legacy["torrents"]["1"]["row"].get("content_size").is_none());
    assert_eq!(
        serde_json::from_value::<Snapshot>(legacy).unwrap(),
        previous
    );
    let legacy_patch: TorrentPatch = serde_json::from_value(json!({"name": "updated"})).unwrap();
    assert_eq!(legacy_patch.content_size, None);

    for (size, wire) in [
        (Some(4_608_003), json!(4_608_003)),
        (Some(0), json!(0)),
        (None, json!(null)),
    ] {
        let mut next = previous.clone();
        next.version += 1;
        next.torrents.get_mut(&id).unwrap().row.content_size = size;
        let snapshot = serde_json::to_value(&next).unwrap();
        assert_eq!(serde_json::from_value::<Snapshot>(snapshot).unwrap(), next);
        let patch = serde_json::to_value(diff(&previous, &next).unwrap()).unwrap();
        assert_eq!(
            patch["torrents"]["1"]["changed"]["row"].get("content_size"),
            Some(&wire)
        );
        assert_eq!(
            apply(&previous, &serde_json::from_value(patch).unwrap()).unwrap(),
            next
        );
        previous = next;
    }
}

#[test]
fn content_risk_defaults_and_round_trips_through_snapshot_patches() {
    let id = TorrentId(1);
    let before = Snapshot {
        torrents: BTreeMap::from([(id, torrent(id))]),
        ..Snapshot::default()
    };
    let legacy = serde_json::to_value(&before).unwrap();
    assert!(legacy["torrents"]["1"]["row"].get("content_risk").is_none());
    assert_eq!(serde_json::from_value::<Snapshot>(legacy).unwrap(), before);
    let legacy_patch: TorrentPatch = serde_json::from_value(json!({"name": "updated"})).unwrap();
    assert_eq!(legacy_patch.content_risk, None);

    let mut previous = before;
    for (risk, wire) in [(ContentRisk::Danger, "danger"), (ContentRisk::None, "none")] {
        let mut next = previous.clone();
        next.version += 1;
        next.torrents.get_mut(&id).unwrap().row.content_risk = risk;
        let snapshot = serde_json::to_value(&next).unwrap();
        assert_eq!(serde_json::from_value::<Snapshot>(snapshot).unwrap(), next);
        let patch = diff(&previous, &next).unwrap();
        let patch = serde_json::to_value(&patch).unwrap();
        assert_eq!(
            patch["torrents"]["1"]["changed"]["row"]["content_risk"],
            wire
        );
        assert_eq!(
            apply(&previous, &serde_json::from_value(patch).unwrap()).unwrap(),
            next
        );
        previous = next;
    }
}

#[test]
fn verification_defaults_and_round_trips_through_paused_row_patches() {
    let id = TorrentId(1);
    let mut before = Snapshot {
        torrents: BTreeMap::from([(id, torrent(id))]),
        ..Snapshot::default()
    };
    before.torrents.get_mut(&id).unwrap().row.state = TorrentState::Paused;
    let legacy = serde_json::to_value(&before).unwrap();
    assert!(legacy["torrents"]["1"]["row"].get("verification").is_none());
    assert_eq!(serde_json::from_value::<Snapshot>(legacy).unwrap(), before);
    let old_patch: TorrentPatch = serde_json::from_value(json!({"name": "updated"})).unwrap();
    assert_eq!(old_patch.verification, None);

    for (phase, wire) in [
        (VerificationState::Queued, "queued"),
        (VerificationState::Checking, "checking"),
        (VerificationState::Idle, "idle"),
    ] {
        let mut next = before.clone();
        next.version += 1;
        next.torrents.get_mut(&id).unwrap().row.verification = phase;
        let snapshot = serde_json::to_value(&next).unwrap();
        assert_eq!(serde_json::from_value::<Snapshot>(snapshot).unwrap(), next);
        let patch = serde_json::to_value(diff(&before, &next).unwrap()).unwrap();
        assert_eq!(
            patch["torrents"]["1"]["changed"]["row"]["verification"],
            wire
        );
        assert!(
            patch["torrents"]["1"]["changed"]["row"]
                .get("state")
                .is_none()
        );
        assert_eq!(
            apply(&before, &serde_json::from_value(patch).unwrap()).unwrap(),
            next
        );
        before = next;
    }
}

#[test]
fn completion_fields_clear_in_the_same_patch_as_the_save_path_changes() {
    let id = TorrentId(1);
    let unchanged = torrent(id);
    let wire = serde_json::to_value(&unchanged.row).unwrap();
    assert!(wire.get("complete_path").is_none());
    assert!(wire.get("move_error").is_none());
    let mut before = Snapshot {
        torrents: BTreeMap::from([(id, unchanged)]),
        ..Snapshot::default()
    };
    let row = &mut before.torrents.get_mut(&id).unwrap().row;
    row.complete_path = Some("final".into());
    row.move_error = Some("volume unavailable".into());
    let mut after = before.clone();
    after.version += 1;
    let row = &mut after.torrents.get_mut(&id).unwrap().row;
    row.save_path = row.complete_path.take().unwrap();
    row.move_error = None;
    let patch = diff(&before, &after).unwrap();
    let patch = serde_json::from_slice(&serde_json::to_vec(&patch).unwrap()).unwrap();
    assert_eq!(apply(&before, &patch).unwrap(), after);
}

#[test]
fn tracker_issues_round_trip_and_can_be_cleared_by_a_patch() {
    let id = TorrentId(1);
    let previous = Snapshot {
        torrents: BTreeMap::from([(id, torrent(id))]),
        ..Snapshot::default()
    };
    let legacy = serde_json::to_value(&previous).unwrap();
    assert!(
        legacy["torrents"]["1"]["row"]
            .get("tracker_issues")
            .is_none()
    );
    assert_eq!(
        serde_json::from_value::<Snapshot>(legacy).unwrap(),
        previous
    );
    let mut rejected = previous.clone();
    rejected.version += 1;
    rejected
        .torrents
        .get_mut(&id)
        .unwrap()
        .row
        .tracker_issues
        .push(TrackerIssue {
            key: u64::MAX,
            origin: "https://tracker.example:443".into(),
            reason: "torrent not found".into(),
        });
    let mut recovered = previous.clone();
    recovered.version = rejected.version + 1;
    for (before, after) in [(&previous, &rejected), (&rejected, &recovered)] {
        let patch = diff(before, after).unwrap();
        let patch = serde_json::from_slice(&serde_json::to_vec(&patch).unwrap()).unwrap();
        assert_eq!(&apply(before, &patch).unwrap(), after);
    }
}

fn peer(port: u16) -> PeerRow {
    PeerRow {
        addr: ([192, 0, 2, 1], port).into(),
        client: Some("example client".into()),
        flags: PeerFlags::default(),
        download_rate: 65_536,
        upload_rate: 32_768,
        progress: None,
        transport: PeerTransport::Tcp,
        encryption: PeerEncryption::Plaintext,
    }
}

fn file() -> FileRow {
    FileRow {
        path: "example.bin".into(),
        size: 1024,
        progress: Progress::ZERO,
        priority: Default::default(),
    }
}

#[test]
fn empty_snapshots_only_change_the_version() {
    let prev = Snapshot::default();
    let next = Snapshot {
        version: 1,
        ..Snapshot::default()
    };
    let changes = diff(&prev, &next).expect("valid versions");
    assert_eq!(
        serde_json::to_value(&changes).expect("serializable changes"),
        json!({"base_version": "0", "version": "1"})
    );
    assert_eq!(apply(&prev, &changes), Ok(next));
}

#[test]
fn all_torrents_removed_require_only_their_ids() {
    let prev = Snapshot {
        torrents: BTreeMap::from_iter([0, 1].map(|id| {
            let mut torrent = torrent(TorrentId(id));
            torrent.peers.insert(PeerId(10), peer(6881));
            torrent.files.insert(FileIndex(0), file());
            (TorrentId(id), torrent)
        })),
        ..Snapshot::default()
    };
    let next = Snapshot {
        version: 1,
        ..Snapshot::default()
    };
    let changes = diff(&prev, &next).expect("valid versions");
    assert_eq!(
        changes.torrents,
        BTreeMap::from([
            (TorrentId(0), RowChange::Removed),
            (TorrentId(1), RowChange::Removed),
        ])
    );
    assert_eq!(apply(&prev, &changes), Ok(next));
}

#[test]
fn changes_include_only_updated_fields_and_distinguish_null_from_absence() {
    let id = TorrentId(u64::MAX);
    let mut old = torrent(id);
    old.row.error = Some("transient error".into());
    old.row.eta_secs = Some(42);
    old.row.auto_managed = true;
    old.row.sequential = true;
    old.row.queue_position = Some(0);
    old.peers.insert(PeerId(1), peer(6881));
    old.peers.insert(PeerId(2), peer(6882));
    old.files.insert(FileIndex(0), file());
    old.files.insert(FileIndex(1), file());
    let mut updated = old.clone();
    updated.row.error = None;
    updated.row.download_rate = 2048;
    updated.row.auto_managed = false;
    updated.row.sequential = false;
    updated.row.queue_position = None;
    updated.peers.remove(&PeerId(1));
    updated
        .peers
        .get_mut(&PeerId(2))
        .expect("peer exists")
        .client = None;
    updated.peers.insert(PeerId(3), peer(6883));
    updated
        .files
        .get_mut(&FileIndex(0))
        .expect("file exists")
        .progress = Progress::COMPLETE;
    updated.files.remove(&FileIndex(1));

    let prev = Snapshot {
        version: 2,
        torrents: BTreeMap::from([(id, old)]),
        ..Snapshot::default()
    };
    let next = Snapshot {
        version: 5,
        session: SessionSnapshot {
            alerts_dropped: 1,
            ..SessionSnapshot::default()
        },
        torrents: BTreeMap::from([(id, updated)]),
    };

    let changes = diff(&prev, &next).expect("valid versions");
    assert_eq!(
        changes.session,
        Some(SessionPatch {
            alerts_dropped: Some(1),
            ..SessionPatch::default()
        })
    );
    let RowChange::Changed(torrent) = &changes.torrents[&id] else {
        panic!("expected patch for existing torrent")
    };
    assert_eq!(torrent.peers.len(), 3);
    assert_eq!(torrent.files.len(), 2);
    assert_eq!(
        torrent.row,
        Some(TorrentPatch {
            download_rate: Some(2048),
            auto_managed: Some(false),
            sequential: Some(false),
            error: Some(None),
            queue_position: Some(None),
            ..TorrentPatch::default()
        })
    );

    let encoded = serde_json::to_value(&changes).expect("serializable changes");
    let torrent_wire = &encoded["torrents"][id.0.to_string()]["changed"];
    assert_eq!(
        torrent_wire["row"],
        json!({
            "download_rate": 2048, "auto_managed": false, "sequential": false,
            "error": null, "queue_position": null
        })
    );
    assert_eq!(torrent_wire["peers"]["1"], "removed");
    assert_eq!(
        torrent_wire["peers"]["2"],
        json!({"changed": {"client": null}})
    );
    assert_eq!(
        torrent_wire["files"]["0"],
        json!({"changed": {"progress": 1_000_000}})
    );
    assert_eq!(torrent_wire["files"]["1"], "removed");
    let decoded = serde_json::from_value(encoded).expect("valid changes JSON");
    assert_eq!(decoded, changes);
    assert_eq!(apply(&prev, &decoded), Ok(next));
}

#[test]
fn rejects_version_regressions_equal_versions_and_incorrect_bases() {
    let prev = Snapshot {
        version: 7,
        ..Snapshot::default()
    };
    let older = Snapshot {
        version: 6,
        ..Snapshot::default()
    };
    assert_eq!(
        diff(&prev, &older),
        Err(DiffError::NonIncreasingVersion {
            previous: 7,
            next: 6
        })
    );
    assert_eq!(
        diff(&prev, &prev),
        Err(DiffError::NonIncreasingVersion {
            previous: 7,
            next: 7
        })
    );
    let mut changes = diff(&older, &prev).expect("valid versions");
    assert_eq!(
        apply(&prev, &changes),
        Err(DiffError::BaseVersionMismatch {
            expected: 6,
            actual: 7
        })
    );
    for version in [5, older.version] {
        changes.version = version;
        assert_eq!(
            apply(&older, &changes),
            Err(DiffError::NonIncreasingVersion {
                previous: 6,
                next: version
            })
        );
    }
}

#[test]
fn rejects_ops_for_wrong_row_membership_or_identity() {
    let id = TorrentId(1);
    let prev = Snapshot::default();
    let mut next = Snapshot {
        version: 1,
        torrents: BTreeMap::from([(id, torrent(id))]),
        ..Snapshot::default()
    };
    let mut changes = diff(&prev, &next).expect("valid versions");
    changes.torrents.insert(id, RowChange::Removed);
    assert_eq!(
        apply(&prev, &changes),
        Err(DiffError::InvalidRowChange {
            row: RowId::Torrent(id)
        })
    );

    let wrong_id = TorrentId(2);
    changes
        .torrents
        .insert(id, RowChange::Added(torrent(wrong_id)));
    next.torrents.insert(id, torrent(wrong_id));
    let error = DiffError::TorrentIdMismatch {
        key: id,
        row: wrong_id,
    };
    assert_eq!(diff(&prev, &next), Err(error.clone()));
    assert_eq!(apply(&prev, &changes), Err(error));
}

fn snapshot() -> impl Strategy<Value = Snapshot> {
    let peers =
        prop::collection::btree_map(0..8u64, (any::<u16>(), any::<u64>(), any::<bool>()), 0..5);
    let files = prop::collection::btree_map(0..8u64, (any::<u64>(), any::<bool>()), 0..5);
    let torrent_data = (any::<u64>(), prop::option::of(any::<u32>()), peers, files);
    (
        any::<u64>(),
        prop::collection::btree_map(0..8u64, torrent_data, 0..7),
    )
        .prop_map(|(alerts_dropped, data)| Snapshot {
            version: 0,
            session: SessionSnapshot {
                alerts_dropped,
                torrent_count: data.len() as u64,
                ..SessionSnapshot::default()
            },
            torrents: data
                .into_iter()
                .map(|(index, (rate, queue_position, peers, files))| {
                    let id = TorrentId(index);
                    let mut value = torrent(id);
                    value.row.queue_position = queue_position;
                    value.row.download_rate = rate;
                    value.peers = peers
                        .into_iter()
                        .map(|(index, (port, rate, incoming))| {
                            let mut row = peer(port);
                            row.download_rate = rate;
                            row.flags.incoming = incoming;
                            (PeerId(index), row)
                        })
                        .collect();
                    value.files = files
                        .into_iter()
                        .map(|(index, (size, complete))| {
                            let mut row = file();
                            row.size = size;
                            if complete {
                                row.progress = Progress::COMPLETE;
                            }
                            (FileIndex(index), row)
                        })
                        .collect();
                    (id, value)
                })
                .collect(),
        })
}

proptest! {
    #[test]
    fn diff_apply_reconstructs_next_after_serde(prev in snapshot(), mut next in snapshot()) {
        next.version = 1;
        let changes = diff(&prev, &next).expect("valid snapshots");
        let encoded = serde_json::to_vec(&changes).expect("serializable changes");
        let decoded = serde_json::from_slice(&encoded).expect("valid changes JSON");
        prop_assert_eq!(&decoded, &changes);
        prop_assert_eq!(apply(&prev, &decoded), Ok(next));
    }
}
