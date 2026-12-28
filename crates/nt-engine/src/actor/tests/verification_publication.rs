use nt_api::diff::{Changes, RowChange, apply, diff};
use nt_api::snapshot::{TorrentState, VerificationState};
use nt_session::VerificationState as SessionVerificationState;
use serde_json::json;

use super::*;

#[tokio::test]
async fn paused_verification_phase_changes_publish_and_round_trip_without_other_changes() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let source = work.path().join("source");
    fs::create_dir_all(&source).unwrap();
    let built = data::build(
        &source,
        "verification",
        &Layout::uniform(1, 32),
        16 * 1024,
        137,
    )
    .unwrap();
    let CommandOutcome::Added { id } = actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent),
            incomplete_path: None,
            save_path: source,
            paused: false,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    let i = actor.find(id).unwrap();
    let handle = actor.entries[i].handle.as_mut().unwrap();
    let complete = tokio::time::timeout(Duration::from_secs(20), handle.wait_complete())
        .await
        .unwrap();
    assert!(complete.is_durable_complete());
    actor.command(Command::Pause { id }).await.unwrap();

    // Freeze the producer before injecting samples, as this tests publication rather
    // than session admission. No real session observation can overwrite a test phase.
    actor.entries[i].stop().await;
    assert!(actor.entries[i].handle.is_none());
    assert!(actor.entries[i].observer.is_none());
    let mut stats = actor.entries[i].last.clone().unwrap();
    stats.state = nt_session::TorrentState::Paused;
    stats.verification = SessionVerificationState::Queued;
    stats.queued = false;
    stats.pieces_have = 0;
    stats.pieces_remaining = stats.pieces_total;
    stats.verified_bytes = 0;
    stats.wanted_verified_bytes = 0;
    stats.pieces_resumed = 0;
    stats.pieces_rechecked = 0;
    stats.durable = false;
    stats.completed_at = None;
    actor.entries[i].apply_stats(stats.clone(), &mut actor.alerts);
    actor.publish();
    let mut previous = actor.shared.snapshot();
    assert_eq!(previous.torrents[&id].row.state, TorrentState::Paused);
    assert_eq!(
        previous.torrents[&id].row.verification,
        VerificationState::Queued
    );
    assert_eq!(previous.torrents[&id].row.verified_bytes, 0);
    assert_eq!(previous.session.active_torrents, 0);
    assert_eq!(previous.session.paused_torrents, 1);

    for (phase, expected, wire) in [
        (
            SessionVerificationState::Queued,
            VerificationState::Queued,
            "queued",
        ),
        (
            SessionVerificationState::Checking,
            VerificationState::Checking,
            "checking",
        ),
        (
            SessionVerificationState::Idle,
            VerificationState::Idle,
            "idle",
        ),
    ] {
        let changed = stats.verification != phase;
        stats.verification = phase;
        let rebuilds = actor.sampling.rows_rebuilt;
        let publications = actor.sampling.snapshots_materialized;
        assert!(actor.entries[i].cached_row.is_some());
        actor.entries[i].apply_stats(stats.clone(), &mut actor.alerts);
        assert_eq!(actor.entries[i].cached_row.is_none(), changed);
        actor.publish();
        let current = actor.shared.snapshot();
        assert_eq!(current.torrents[&id].row.state, TorrentState::Paused);
        assert_eq!(current.torrents[&id].row.verification, expected);
        assert_eq!(current.session, previous.session);
        assert_eq!(
            current.torrents[&id],
            actor.entries[i].build_row(actor.entries[i].row_queue_fields(&actor.session))
        );

        if changed {
            assert!(!Arc::ptr_eq(&previous, &current));
            assert_eq!(current.version, previous.version + 1);
            assert_eq!(actor.sampling.rows_rebuilt, rebuilds + 1);
            assert_eq!(actor.sampling.snapshots_materialized, publications + 1);
            let mut expected_torrent = previous.torrents[&id].clone();
            expected_torrent.row.verification = expected;
            assert_eq!(current.torrents[&id], expected_torrent);

            let changes = diff(&previous, &current).unwrap();
            assert!(changes.session.is_none());
            assert_eq!(changes.torrents.len(), 1);
            let RowChange::Changed(torrent) = &changes.torrents[&id] else {
                panic!("expected a patch for the existing torrent");
            };
            assert!(torrent.files.is_empty());
            assert!(torrent.peers.is_empty());
            let row = torrent.row.as_ref().unwrap();
            assert_eq!(row.verification, Some(expected));
            // Idle must be present in a reset patch even though full rows omit it.
            assert_eq!(
                serde_json::to_value(row).unwrap(),
                json!({ "verification": wire })
            );
            let encoded = serde_json::to_vec(&changes).unwrap();
            let decoded: Changes = serde_json::from_slice(&encoded).unwrap();
            assert_eq!(decoded, changes);
            assert_eq!(apply(&previous, &decoded).unwrap(), *current);
        } else {
            assert!(Arc::ptr_eq(&previous, &current));
            assert_eq!(actor.sampling.rows_rebuilt, rebuilds);
            assert_eq!(actor.sampling.snapshots_materialized, publications);
        }

        let encoded = serde_json::to_value(&current.torrents[&id].row).unwrap();
        if expected == VerificationState::Idle {
            assert!(encoded.get("verification").is_none());
        } else {
            assert_eq!(encoded["verification"], wire);
        }
        let round_trip: Snapshot =
            serde_json::from_slice(&serde_json::to_vec(&*current).unwrap()).unwrap();
        assert_eq!(round_trip, *current);

        let rebuilds = actor.sampling.rows_rebuilt;
        let publications = actor.sampling.snapshots_materialized;
        for _ in 0..2 {
            actor.entries[i].apply_stats(stats.clone(), &mut actor.alerts);
            assert!(actor.entries[i].cached_row.is_some());
            actor.publish();
            assert!(Arc::ptr_eq(&current, &actor.shared.snapshot()));
            assert_eq!(actor.sampling.rows_rebuilt, rebuilds);
            assert_eq!(actor.sampling.snapshots_materialized, publications);
        }
        previous = current;
    }

    actor.stop().await;
}
