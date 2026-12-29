use nt_api::snapshot::TorrentState;

use super::*;

fn snapshot(actor: &Actor) -> Arc<Snapshot> {
    actor.shared.snapshot()
}

fn assert_matches_full_rebuild(actor: &Actor) {
    let snap = snapshot(actor);
    let rebuilt: Vec<_> = actor
        .entries
        .iter()
        .map(|entry| {
            (
                entry,
                entry.build_row(entry.row_queue_fields(&actor.session)),
            )
        })
        .collect();
    assert_eq!(snap.torrents.len(), rebuilt.len());
    for (entry, rebuilt) in &rebuilt {
        assert_eq!(&snap.torrents[&entry.id], rebuilt);
    }
    let active = || rebuilt.iter().filter(|(entry, _)| !entry.paused);
    let session = &snap.session;
    assert_eq!(session.torrent_count, rebuilt.len() as u64);
    assert_eq!(session.active_torrents, active().count() as u64);
    assert_eq!(
        session.paused_torrents,
        rebuilt.iter().filter(|(entry, _)| entry.paused).count() as u64
    );
    assert_eq!(
        session.download_rate,
        active().map(|(_, s)| s.row.download_rate).sum::<u64>()
    );
    assert_eq!(
        session.upload_rate,
        active().map(|(_, s)| s.row.upload_rate).sum::<u64>()
    );
    assert_eq!(
        session.peer_count,
        active().map(|(_, s)| s.row.peers).sum::<u64>()
    );
    assert_eq!(
        session.downloaded,
        rebuilt.iter().map(|(_, s)| s.row.downloaded).sum::<u64>()
    );
    assert_eq!(
        session.uploaded,
        rebuilt.iter().map(|(_, s)| s.row.uploaded).sum::<u64>()
    );
}

#[tokio::test]
async fn known_peer_stats_serialize_in_detail_and_accept_legacy_json() {
    use crate::StatsDetail;

    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let (id, _) = add_seeding(&mut actor, work.path(), 121).await;
    let entry = &actor.entries[actor.find(id).unwrap()];
    let mut stats = entry.handle.as_ref().unwrap().stats();
    stats.candidates = 7;
    for known in [0, 1] {
        stats.known_peers = known;
        let detail = StatsDetail::from(&stats);
        assert_eq!(detail.known_peers, Some(known as u64));
        assert_eq!(detail.candidates, 7);

        let json = serde_json::to_value(&detail).unwrap();
        assert_eq!(json["known_peers"], known);
        assert_eq!(json["candidates"], 7);
        assert_eq!(serde_json::from_value::<StatsDetail>(json).unwrap(), detail);
    }

    let mut json = serde_json::to_value(StatsDetail::from(&stats)).unwrap();
    json.as_object_mut().unwrap().remove("known_peers");
    let legacy: StatsDetail = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(legacy.known_peers, None);
    assert_eq!(legacy.candidates, 7);
    assert!(
        serde_json::to_value(&legacy)
            .unwrap()
            .get("known_peers")
            .is_none()
    );

    json["known_peers"] = serde_json::Value::Null;
    assert_eq!(serde_json::from_value::<StatsDetail>(json).unwrap(), legacy);

    actor.sample_entries();
    let (engine, task) = run_actor(actor);
    let summary = engine.detail_summary(id).await.unwrap();
    assert!(summary.files.is_empty());
    assert_eq!(
        serde_json::to_value(summary).unwrap()["stats"]["known_peers"],
        0
    );
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn torrent_rate_history_is_opt_in_and_dropped_on_removal() {
    use nt_api::snapshot::{RateHistory, RateSample};

    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let (active, _) = add_seeding(&mut actor, work.path(), 121).await;
    let (idle, _) = add_seeding(&mut actor, &work.path().join("idle"), 122).await;
    let i = actor.find(active).unwrap();
    let mut stats = actor.entries[i].handle.as_ref().unwrap().stats();
    stats.queued = false;
    stats.download_rate = 123 * 1024;
    stats.upload_rate = 456 * 1024;
    actor.entries[i].apply_stats(stats, &mut actor.alerts);
    actor.publish();
    let publication = snapshot(&actor);
    actor.sample_rate_history(1);
    assert!(Arc::ptr_eq(&publication, &snapshot(&actor)));

    let include = nt_api::command::DetailParts {
        rate_history: true,
        ..Default::default()
    };
    let active_history = actor.torrent_detail(active, include, 0).await.unwrap().0;
    let history = active_history.rate_history.unwrap();
    assert_eq!(
        history.one_second,
        [RateSample {
            download: 123 * 1024,
            upload: 456 * 1024,
        }]
    );
    assert_eq!(
        actor.entries[actor.find(idle).unwrap()]
            .rate_history
            .snapshot(),
        RateHistory::default()
    );
    assert_eq!(
        actor
            .torrent_detail(active, Default::default(), 0)
            .await
            .unwrap()
            .0
            .rate_history,
        None
    );
    assert_eq!(actor.rate_history.snapshot(), history);

    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    actor.removal_gate = Some(Arc::clone(&gate));
    actor.publish_removal(i, None).await.unwrap();
    assert!(actor.find(active).is_none());
    assert!(actor.torrent_detail(active, include, 0).await.is_err());
    assert_eq!(actor.removing.len(), 1);
    actor.sample_rate_history(2);
    assert_eq!(
        actor.rate_history.snapshot().one_second,
        [
            RateSample {
                download: 123 * 1024,
                upload: 456 * 1024,
            },
            RateSample::default()
        ]
    );
    gate.add_permits(1);
    settle_removals(&mut actor).await;
    actor.stop().await;
}

#[tokio::test]
async fn torrent_settings_batches_selected_torrents_without_publishing() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let (active, _) = add_seeding(&mut actor, work.path(), 124).await;
    let (paused, _) = add_seeding(&mut actor, &work.path().join("paused"), 125).await;
    actor.command(Command::Pause { id: paused }).await.unwrap();
    let limits = Limits {
        download: Some(0),
        upload: Some(52_000),
    };
    actor
        .command(Command::SetLimits {
            scope: LimitScope::Torrent { id: paused },
            limits,
        })
        .await
        .unwrap();
    actor
        .command(Command::SetSeedingGoals {
            id: active,
            goals: SeedingGoals {
                ratio_milli: Some(1500),
                ..SeedingGoals::default()
            },
        })
        .await
        .unwrap();
    actor.publish();
    let before = snapshot(&actor);

    let (reply, result) = oneshot::channel();
    actor
        .handle_query(
            Query::TorrentSettings(
                Box::new([paused, active, active, TorrentId(u64::MAX)]),
                reply,
            )
            .into(),
        )
        .await;
    let result = result.await.unwrap();
    assert_eq!(
        result.peer_limit_per_torrent,
        SessionConfig::default().max_peers_per_torrent
    );
    assert_eq!(result.torrents.len(), 2);
    assert_eq!(result.torrents[&paused].limits, limits);
    assert_eq!(result.torrents[&active].limits, Limits::default());
    assert_eq!(
        result.torrents[&active].seeding_goals.ratio_milli,
        Some(1500)
    );
    assert_eq!(
        result.torrents[&paused].seeding_goals.source,
        SeedingGoalsSource::Inherited
    );
    assert!(Arc::ptr_eq(&before, &snapshot(&actor)));
    actor.stop().await;
}

#[tokio::test]
async fn session_rate_history_reads_skip_snapshot_publication() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let (id, _) = add_seeding(&mut actor, work.path(), 123).await;
    actor.publish();
    let i = actor.find(id).unwrap();
    actor.entries[i].cached_row = None;
    actor.rate_history.record(1, 4_096, 8_192);
    let expected = actor.rate_history.snapshot();
    let before = snapshot(&actor);

    let (tx, _) = mpsc::channel(1);
    let (queries, mut rx) = mpsc::channel(1);
    let (_stop_on_drop, _) = oneshot::channel();
    let (_stopped, stopped) = tokio::sync::watch::channel(());
    let engine = crate::Engine {
        _stop_on_drop,
        stopped,
        tx,
        queries,
        mailbox_payload: Arc::new(tokio::sync::Semaphore::new(crate::MAILBOX_PAYLOAD_BYTES)),
        shared: Arc::clone(&actor.shared),
        state_dir: actor.state_dir.clone(),
        runtime: tokio::runtime::Handle::current(),
    };
    // Drive messages through the real dispatch without a racing sampling tick.
    let task = tokio::spawn(async move {
        let mut row_rebuilds = [false; 2];
        for rebuilt in &mut row_rebuilds {
            let queued = rx.recv().await.unwrap();
            actor.handle_query(queued).await;
            *rebuilt = actor.entries[i].cached_row.is_some();
        }
        actor.stop().await;
        row_rebuilds
    });
    assert_eq!(engine.session_rate_history().await.unwrap(), expected);
    assert_eq!(
        engine
            .command(Command::GetSessionRateHistory)
            .await
            .unwrap(),
        CommandOutcome::RateHistory(expected)
    );
    assert_eq!(task.await.unwrap(), [false; 2]);
    assert!(Arc::ptr_eq(&before, &engine.snapshot()));
}

#[tokio::test]
async fn idle_tick_retains_the_arc_but_a_session_only_change_publishes() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let (id, _) = add_seeding(&mut actor, work.path(), 67).await;
    actor.command(Command::Pause { id }).await.unwrap();
    actor.on_tick().await;
    assert_eq!(actor.sampling.stats_cloned, 1);
    assert_eq!(actor.sampling.rows_rebuilt, 1);
    let old = snapshot(&actor);
    let materialized = actor.sampling.snapshots_materialized;

    actor.on_tick().await;
    assert!(Arc::ptr_eq(&old, &snapshot(&actor)));
    assert_eq!(actor.sampling.snapshots_materialized, materialized);
    while actor.alerts.pop().is_some() {}

    // No actor or queue task can run between these two synchronous sampling passes.
    actor.on_tick().await;
    assert_eq!(actor.sampling.stats_cloned, 1);
    assert_eq!(actor.sampling.rows_rebuilt, 1);
    let new = snapshot(&actor);
    assert_eq!(new.version, old.version + 1);
    assert_eq!(actor.sampling.snapshots_materialized, materialized + 1);
    assert_eq!(new.torrents, old.torrents);
    assert!(old.session.memory.alert_queue_len > 0);
    assert_eq!(new.session.memory.alert_queue_len, 0);
    actor.on_tick().await;
    assert!(Arc::ptr_eq(&new, &snapshot(&actor)));
    assert_matches_full_rebuild(&actor);

    actor.entries[0].cached_row = None;
    actor.on_tick().await;
    assert_eq!(actor.sampling.rows_rebuilt, 2);
    assert!(Arc::ptr_eq(&new, &snapshot(&actor)));

    let entry = &mut actor.entries[0];
    entry.attach(entry.handle.as_ref().unwrap().clone());
    actor.on_tick().await;
    assert_eq!(actor.sampling.stats_cloned, 2);
    assert_eq!(actor.sampling.rows_rebuilt, 3);
    assert_eq!(snapshot(&actor).torrents, new.torrents);
    actor.stop().await;
}

#[tokio::test]
async fn status_only_changes_publish_an_empty_patch() {
    use nt_api::diff::{apply, diff};

    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    actor.on_tick().await;
    let (initial, status) = actor.shared.snapshot_with_status();
    assert_eq!(initial.version, 1);
    assert_eq!(status, EngineStatus::default());

    for old_status in [
        EngineStatus {
            mapped_port: Some(51413),
            mapped_via: Some("UPnP".into()),
            ..status.clone()
        },
        EngineStatus {
            portmap_searching: true,
            ..status.clone()
        },
        EngineStatus {
            utp_connections: 1,
            ..status.clone()
        },
    ] {
        // Simulate a previously observed network status in the socketless session.
        actor.shared.publication.lock().unwrap().1 = old_status;
        let before = snapshot(&actor);
        actor.on_tick().await;
        let (after, published_status) = actor.shared.snapshot_with_status();
        assert_eq!(published_status, status);
        assert_eq!(after.version, before.version + 1);
        let patch = diff(&before, &after).unwrap();
        assert!(patch.session.is_none());
        assert!(patch.torrents.is_empty());
        let reconstructed = apply(&before, &patch).unwrap();
        assert_eq!(reconstructed, *after);
        actor.on_tick().await;
        assert!(Arc::ptr_eq(&after, &snapshot(&actor)));
    }
    actor.stop().await;
}

#[tokio::test]
async fn command_reply_observes_the_effect_and_no_op_commands_keep_the_arc() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddMagnet {
            uri: format!("magnet:?xt=urn:btih:{:040x}", 3),
            incomplete_path: None,
            save_path: work.path().join("downloads"),
            paused: true,
            preallocation: None,
            select_files_before_download: false,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    actor.on_tick().await;
    let shared = Arc::clone(&actor.shared);
    let before = shared.snapshot();
    let (tx, rx) = mpsc::channel(1);
    let task = tokio::spawn(actor.run(rx));
    let set_labels = |id| Command::SetLabels {
        id,
        labels: vec!["archived".into()],
    };
    let send = async |cmd| {
        let (reply, result) = oneshot::channel();
        tx.send(Msg::Command(cmd, reply).into()).await.unwrap();
        result.await.unwrap()
    };

    send(set_labels(id)).await.unwrap();
    let after = shared.snapshot();
    assert_eq!(after.version, before.version + 1);
    assert_eq!(after.torrents[&id].row.labels, ["archived"]);
    assert!(before.torrents[&id].row.labels.is_empty());
    send(set_labels(id)).await.unwrap();
    assert!(Arc::ptr_eq(&after, &shared.snapshot()));
    let error = send(set_labels(TorrentId(id.0 + 1))).await.unwrap_err();
    assert_eq!(error.code, CommandErrorCode::NotFound);
    assert!(Arc::ptr_eq(&after, &shared.snapshot()));

    drop(tx);
    task.await.unwrap();
}

#[tokio::test]
async fn recheck_publishes_the_session_observation_before_replying() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let (id, _) = add_seeding(&mut actor, work.path(), 78).await;
    actor.on_tick().await;
    let before = snapshot(&actor);
    assert_eq!(before.torrents[&id].row.state, TorrentState::Seeding);

    let (reply, result) = oneshot::channel();
    actor
        .handle(Msg::Command(Command::Recheck { id }, reply))
        .await;
    let prepared = actor.rechecks.jobs.join_next_with_id().await.unwrap();
    actor.on_recheck_done(prepared).await;
    result.await.unwrap().unwrap();
    let after = snapshot(&actor);
    // Admission publishes queued intent; completion publishes the session state.
    assert_eq!(after.version, before.version + 2);
    assert_eq!(after.torrents[&id].row.state, TorrentState::Checking);
    actor.stop().await;
}

#[tokio::test]
async fn durable_edge_and_clock_only_heartbeats_keep_the_cached_row() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let (id, _) = add_seeding(&mut actor, work.path(), 68).await;
    let mut stats = actor.entries[0].handle.as_ref().unwrap().stats();
    stats.queued = false;
    stats.durable = false;
    stats.seeding_secs = 58;
    stats.seeding_clock.elapsed = Duration::from_secs(57);
    stats.seeding_clock.started_at = Some(tokio::time::Instant::now().into_std());
    stats.downloaded = 28;
    stats.uploaded = 40;
    stats.upload_rate = 13;
    stats.peers = 2;
    actor.entries[0].apply_stats(stats.clone(), &mut actor.alerts);
    actor.publish();
    assert_eq!(
        actor.alerts.pop(),
        Some(Alert::TorrentStateChanged {
            id,
            state: TorrentState::Seeding
        })
    );
    let old = snapshot(&actor);
    let rebuilds = actor.sampling.rows_rebuilt;

    stats.durable = true;
    stats.seeding_secs = 59;
    for _ in 0..2 {
        actor.entries[0].apply_stats(stats.clone(), &mut actor.alerts);
        actor.publish();
    }
    assert_eq!(actor.alerts.pop(), Some(Alert::TorrentFinished { id }));
    assert_eq!(actor.alerts.pop(), None);
    assert_eq!(actor.sampling.rows_rebuilt, rebuilds);
    assert_eq!(snapshot(&actor).torrents[&id].row.seeding_secs, 57);
    assert_eq!(actor.entries[0].last.as_ref().unwrap().seeding_secs, 59);

    // Settle the effect of draining alerts before isolating the lifetime change.
    actor.publish();
    let before_rollover = snapshot(&actor);
    for secs in [60, 61, 70] {
        stats.seeding_secs = secs;
        stats.active_secs = secs;
        actor.entries[0].apply_stats(stats.clone(), &mut actor.alerts);
        actor.publish();
        assert_eq!(actor.sampling.rows_rebuilt, rebuilds);
        assert!(Arc::ptr_eq(&before_rollover, &snapshot(&actor)));
        assert_eq!(actor.entries[0].last.as_ref().unwrap().seeding_secs, secs);
    }

    stats.state = nt_session::TorrentState::Paused;
    stats.seeding_clock.elapsed = Duration::from_secs(71);
    stats.seeding_clock.started_at = None;
    actor.entries[0].apply_stats(stats, &mut actor.alerts);
    actor.publish();
    assert_eq!(snapshot(&actor).torrents[&id].row.seeding_secs, 71);
    assert_eq!(old.torrents[&id].row.seeding_secs, 57);
    assert_matches_full_rebuild(&actor);
    actor.stop().await;
}

#[tokio::test]
async fn eta_change_publishes_even_when_session_rates_are_constant() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let id = add_empty(&mut actor, work.path(), 77).await;
    let mut stats = actor.entries[0].handle.as_ref().unwrap().stats();
    stats.state = nt_session::TorrentState::Downloading;
    stats.queued = false;
    stats.total_bytes = 1000;
    stats.verified_bytes = 500;
    stats.wanted_bytes = 800;
    stats.wanted_verified_bytes = 300;
    stats.download_rate = 50;
    actor.entries[0].apply_stats(stats.clone(), &mut actor.alerts);
    actor.publish();
    let before = snapshot(&actor);

    stats.wanted_verified_bytes = 350;
    actor.entries[0].apply_stats(stats, &mut actor.alerts);
    actor.publish();
    let after = snapshot(&actor);
    assert_eq!(after.version, before.version + 1);
    assert_eq!(after.session, before.session);
    assert_eq!(before.torrents[&id].row.eta_secs, Some(10));
    assert_eq!(after.torrents[&id].row.eta_secs, Some(9));
    actor.publish();
    assert!(Arc::ptr_eq(&after, &snapshot(&actor)));
    actor.stop().await;
}

#[tokio::test]
async fn queue_reorder_invalidates_the_other_cached_row_without_sampling_stats() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let a = add_empty(&mut actor, work.path(), 71).await;
    let b = add_empty(&mut actor, work.path(), 72).await;
    wait_rows(
        &mut actor,
        [a, b],
        "both downloads started in order",
        |a, b| {
            a.state == TorrentState::Downloading
                && b.state == TorrentState::Downloading
                && a.queue_position == Some(0)
                && b.queue_position == Some(1)
        },
    )
    .await;
    let old = snapshot(&actor);
    let cloned = actor.sampling.stats_cloned;
    let rebuilt = actor.sampling.rows_rebuilt;
    let (tx, rx) = oneshot::channel();
    actor
        .handle(Msg::Command(
            Command::QueueMove {
                id: b,
                to: QueueMove::Top,
            },
            tx,
        ))
        .await;
    rx.await.unwrap().unwrap();
    assert_eq!(actor.sampling.stats_cloned, cloned);
    assert_eq!(actor.sampling.rows_rebuilt, rebuilt + 2);
    let new = snapshot(&actor);
    assert_eq!(new.torrents[&a].row.queue_position, Some(1));
    assert_eq!(new.torrents[&b].row.queue_position, Some(0));
    assert_eq!(old.torrents[&a].row.queue_position, Some(0));
    assert_matches_full_rebuild(&actor);
    actor.stop().await;
}

#[tokio::test]
async fn tracker_issues_invalidate_cached_rows_when_set_and_cleared() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let (id, _) = add_seeding(&mut actor, work.path(), 73).await;
    actor.on_tick().await;
    let old = snapshot(&actor);
    let cloned = actor.sampling.stats_cloned;
    let issue = nt_session::TrackerIssue {
        key: 1,
        origin: "https://tracker.example".to_owned(),
        reason: "unregistered torrent",
    };
    actor.entries[0].update_tracker_issues(vec![issue.clone()]);
    actor.publish();
    assert_eq!(
        snapshot(&actor).torrents[&id].row.tracker_issues[0].reason,
        issue.reason
    );
    assert_eq!(actor.sampling.rows_rebuilt, 2);
    actor.entries[0].update_tracker_issues(vec![issue]);
    actor.publish();
    assert_eq!(actor.sampling.rows_rebuilt, 2);
    actor.entries[0].update_tracker_issues(Vec::new());
    actor.publish();
    assert_eq!(actor.sampling.rows_rebuilt, 3);
    assert_eq!(actor.sampling.stats_cloned, cloned);
    assert!(snapshot(&actor).torrents[&id].row.tracker_issues.is_empty());
    assert_eq!(snapshot(&actor).torrents, old.torrents);
    assert_matches_full_rebuild(&actor);
    actor.stop().await;
}

#[tokio::test]
async fn hybrid_content_size_matches_general_after_add_and_restore() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let bytes =
        include_bytes!("../../../../nt-metainfo/tests/fixtures/builder/tree-hybrid.torrent");
    let mut actor = offline_actor(state.clone()).await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(bytes.to_vec()),
            incomplete_path: None,
            save_path: work.path().join("downloads"),
            paused: true,
            preallocation: None,
            file_priorities: vec![(FileIndex(0), FilePriority::Skip)],
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    let check_size = |actor: &Actor| {
        let snap = snapshot(actor);
        let row = &snap.torrents[&id].row;
        assert_eq!(row.content_size, Some(120_518));
        assert_eq!(row.total_bytes, 196_608);
        assert!(row.wanted_bytes < row.total_bytes);
        assert_eq!(
            actor.entries[0].detail(false).content_size,
            row.content_size
        );
    };
    actor.publish();
    check_size(&actor);
    actor.stop().await;
    drop(actor);

    let mut restored = offline_actor(state.clone()).await;
    let [stored]: [StoredTorrent; 1] = load_state(&state).unwrap().torrents.try_into().unwrap();
    restored.restore(stored, false).await.unwrap();
    restored.outputs.initialize_index().unwrap();
    restored.publish();
    check_size(&restored);
    restored.stop().await;
}

#[tokio::test]
async fn acquired_magnet_metadata_updates_the_cached_row() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = offline_actor_session(
        state.clone(),
        None,
        nt_session::SymlinkPolicy::Skip,
        Some(state.clone()),
    )
    .await;
    let src = work.path().join("payload");
    let torrent = data::build(&src, "resolved", &Layout::uniform(1, 100), 16 * 1024, 74).unwrap();
    let meta = Metainfo::from_bytes(&torrent.torrent).unwrap();
    let hash = meta.info_hash.wire_id();
    let CommandOutcome::Added { id } = actor
        .command(Command::AddMagnet {
            uri: format!("magnet:?xt=urn:btih:{hash}&dn=unresolved"),
            incomplete_path: None,
            save_path: src,
            paused: true,
            preallocation: None,
            select_files_before_download: false,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    actor.publish();
    let old = snapshot(&actor);
    assert_eq!(old.torrents[&id].row.name, "unresolved");
    assert_eq!(old.torrents[&id].row.content_size, None);
    let resume = state.join("resume");
    fs::create_dir_all(&resume).unwrap();
    fs::write(resume.join(format!("{hash}.info")), meta.raw_info()).unwrap();
    actor.command(Command::Resume { id }).await.unwrap();
    actor.publish();
    assert_eq!(snapshot(&actor).torrents[&id].row.name, "unresolved");
    let handle = actor.entries[0].handle.as_mut().unwrap();
    tokio::time::timeout(Duration::from_secs(10), handle.wait_metadata())
        .await
        .unwrap()
        .unwrap();
    actor.on_tick().await;
    let current = snapshot(&actor);
    assert_eq!(current.torrents[&id].row.name, "resolved");
    assert_eq!(current.torrents[&id].row.content_size, Some(100));
    assert_eq!(old.torrents[&id].row.name, "unresolved");
    assert_eq!(old.torrents[&id].row.content_size, None);
    assert_matches_full_rebuild(&actor);
    actor.stop().await;
}

async fn wait_for_tick(saved: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if saved() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("periodic tick did not save the list");
}

#[tokio::test]
async fn real_tick_retries_a_failed_list_write_without_stats_updates() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = offline_actor(state.clone()).await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddMagnet {
            uri: format!("magnet:?xt=urn:btih:{:040x}", 75),
            incomplete_path: None,
            save_path: work.path().join("downloads"),
            paused: true,
            preallocation: None,
            select_files_before_download: false,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    let list = state.join(crate::store::STATE_FILE);
    fs::remove_file(&list).unwrap();
    fs::create_dir(&list).unwrap();
    actor.list_dirty = true;
    assert!(actor.try_persist(ListSaveMode::Ordered).await.is_err());
    let shared = Arc::clone(&actor.shared);
    // Add may already have published while waiting for disk work. Wait for the
    // tick that publishes this save failure, not merely for any publication.
    let before_run_version = shared.snapshot().version;
    let (engine, task) = run_actor(actor);
    wait_for_tick(|| shared.snapshot().version > before_run_version).await;
    let before_retry = shared.snapshot();
    assert_eq!(before_retry.session.memory.alert_queue_len, 2);
    assert!(list.is_dir());
    fs::remove_dir(&list).unwrap();
    wait_for_tick(|| list.is_file()).await;
    assert!(engine.detail_summary(id).await.is_some());
    assert!(Arc::ptr_eq(&before_retry, &shared.snapshot()));
    assert_eq!(load_state(&state).unwrap().torrents[0].id, id);
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn goal_pause_sampled_by_move_completion_is_saved_by_the_real_tick() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = offline_actor(state.clone()).await;
    let (id, _) = add_seeding(&mut actor, work.path(), 76).await;
    let dst = work.path().join("dst");
    let (tx, rx) = oneshot::channel();
    actor.begin_move(id, dst.clone(), None, tx).await;
    // The durable intent journals payload identities during the relocation, so the first
    // events are RelocationEvidence; drain them until the prepared stage is reached.
    let prepared = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let event = actor.moves_rx.recv().await.unwrap();
            match event {
                MoveEvent::Done(done) => break MoveEvent::Done(done),
                relocation => actor.on_move_done(relocation).await,
            }
        }
    })
    .await
    .unwrap();
    assert!(
        matches!(&prepared, MoveEvent::Done(done) if matches!(done.stage, MoveStage::Prepared(_)))
    );
    actor.on_move_done(prepared).await;
    let done = tokio::time::timeout(Duration::from_secs(20), actor.moves_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        &done,
        MoveEvent::Done(done) if matches!(done.stage, MoveStage::Finished { result: Ok(()), .. })
    ));
    let handle = actor.entries[0].handle.as_mut().unwrap();
    handle
        .set_seed_time_limit(Some(Duration::ZERO))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while handle.stats().state != nt_session::TorrentState::Paused {
            assert!(handle.changed().await);
        }
    })
    .await
    .unwrap();
    actor.on_move_done(done).await;
    rx.await.unwrap().unwrap();
    assert!(actor.entries[0].paused);
    assert!(actor.list_dirty);
    let saved = load_state(&state).unwrap();
    assert_eq!(saved.torrents[0].save_path, dst);
    assert!(!saved.torrents[0].paused);

    let (tx, rx) = mpsc::channel(1);
    let task = tokio::spawn(actor.run(rx));
    wait_for_tick(|| load_state(&state).unwrap().torrents[0].paused).await;
    drop(tx);
    task.await.unwrap();
}
