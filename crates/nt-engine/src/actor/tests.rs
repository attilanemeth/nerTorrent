use std::fs;

use nt_bench::data::{self, Layout};
use nt_metainfo::builder::TorrentFormat;
use nt_session::{SessionConfig, UtpPolicy};
use nt_storage::create::{BuildInput, BuildOptions, CancellationToken, TorrentFile, build_torrent};

use super::*;

mod addition;
mod alerts;
mod completion;
mod content_warnings;
mod data_integrity;
mod durability;
mod initial_selection;
mod move_recovery;
mod ownership;
mod partial_files;
mod recheck;
mod removal;
mod removal_identity;
mod renamed_paths;
mod renamed_root;
mod responsiveness;
mod sampling;
mod security;
mod seed_only;
mod verification_publication;

impl Actor {
    async fn command(&mut self, cmd: Command) -> CommandResult {
        if let Command::Remove { id, delete_files } = cmd {
            let (reply, result) = oneshot::channel();
            self.begin_remove(id, delete_files, reply).await;
            await_command_reply(self, result).await
        } else {
            self.command_scoped(cmd, None, false).await
        }
    }
}

fn claim_worker(actor: &Actor) -> oneshot::Receiver<std::thread::ThreadId> {
    let (observed, worker) = oneshot::channel();
    actor.outputs.after_next_snapshot(move || {
        let _ = observed.send(std::thread::current().id());
    });
    worker
}

fn assert_claim_worker(mut worker: oneshot::Receiver<std::thread::ThreadId>) {
    assert_ne!(worker.try_recv().unwrap(), std::thread::current().id());
}

async fn next_removal_done(actor: &mut Actor) -> RemovalDone {
    tokio::time::timeout(Duration::from_secs(20), actor.removals_rx.recv())
        .await
        .expect("a removal did not finish")
        .unwrap()
}

/// Collects background outcomes without saving the list, as during shutdown.
async fn settle_removals(actor: &mut Actor) {
    while !actor.removing.is_empty() {
        let done = next_removal_done(actor).await;
        actor.on_removal_done(done);
    }
}

async fn offline_actor(state_dir: PathBuf) -> Actor {
    offline_actor_with(state_dir, None).await
}

async fn offline_actor_with(
    state_dir: PathBuf,
    move_gate: Option<Arc<nt_session::MoveGate>>,
) -> Actor {
    offline_actor_config(state_dir, move_gate, nt_session::SymlinkPolicy::Skip).await
}

async fn offline_actor_config(
    state_dir: PathBuf,
    move_gate: Option<Arc<nt_session::MoveGate>>,
    symlinks: nt_session::SymlinkPolicy,
) -> Actor {
    offline_actor_session(state_dir, move_gate, symlinks, None).await
}

/// Like `offline_actor_config`, with a state directory for the session itself (resume
/// records, ownership of symlinks).
async fn offline_actor_session(
    state_dir: PathBuf,
    move_gate: Option<Arc<nt_session::MoveGate>>,
    symlinks: nt_session::SymlinkPolicy,
    session_state: Option<PathBuf>,
) -> Actor {
    let session = Session::new(SessionConfig {
        symlinks,
        state_dir: session_state,
        move_gate,
        listen_addr: None,
        utp: UtpPolicy::Disabled,
        enable_dht: false,
        enable_trackers: false,
        enable_portmap: false,
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    let (moves_tx, moves_rx) = tokio::sync::mpsc::unbounded_channel();
    let (removals_tx, removals_rx) = tokio::sync::mpsc::unbounded_channel();
    Actor {
        queries: mpsc::channel(1).1,
        query_replies: Replies::default(),
        tick: Actor::sample_interval(),
        moves_tx,
        moves_rx,
        relocation_slots: Arc::new(tokio::sync::Semaphore::new(MAX_ACTIVE_RELOCATIONS)),
        additions: super::addition::Additions::default(),
        ownership: super::ownership::OwnershipChecks::default(),
        rechecks: super::recheck::Rechecks::default(),
        removal_preparations: JoinSet::new(),
        auto_confirmation: Default::default(),
        session: Arc::new(session),
        outputs: Arc::default(),
        removals_tx,
        removals_rx,
        removing: Vec::new(),
        pending_deletes: Vec::new(),
        completed_deletes: Vec::new(),
        recovery: VecDeque::new(),
        recovery_synced: Arc::default(),
        unsynced_removals: None,
        removal_gate: None,
        sync_state_dir,
        publish_state,
        state_dir,
        entries: Vec::new(),
        rate_history: RateHistoryBuffer::default(),
        history_started: tokio::time::Instant::now(),
        next_id: 1,
        alerts: AlertQueue::default(),
        shared: Arc::new(Shared::default()),
        reader_bounds: Default::default(),
        queue: SessionConfig::default().queue,
        startup_seeding_goals: SeedingGoalsView::default(),
        session_seeding_goals: None,
        seed_time_migrated: true,
        list_dirty: false,
        list_save_failed: false,
        retry_removal_save: false,
        network_outages_seen: 0,
        sampling: SamplingCounters::default(),
    }
}

fn run_actor(mut actor: Actor) -> (crate::Engine, tokio::task::JoinHandle<()>) {
    let (tx, rx) = mpsc::channel(8);
    let (queries, query_rx) = mpsc::channel(8);
    actor.queries = query_rx;
    let (done, stopped) = watch::channel(());
    let engine = crate::Engine {
        _stop_on_drop: oneshot::channel().0,
        stopped,
        tx,
        queries,
        mailbox_payload: Arc::new(tokio::sync::Semaphore::new(crate::MAILBOX_PAYLOAD_BYTES)),
        shared: Arc::clone(&actor.shared),
        state_dir: actor.state_dir.clone(),
        runtime: tokio::runtime::Handle::current(),
    };
    let task = tokio::spawn(async move {
        actor.run(rx).await;
        drop(done);
    });
    (engine, task)
}

#[tokio::test]
async fn indexed_file_status_matches_detail_online_and_offline() {
    let work = tempfile::tempdir().unwrap();
    let built = data::build(
        work.path(),
        "indexed",
        &Layout::uniform(3, 100),
        16 * 1024,
        7,
    )
    .unwrap();
    let (engine, task) = run_actor(offline_actor(work.path().join("state")).await);
    let CommandOutcome::Added { id } = engine
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent),
            incomplete_path: None,
            save_path: work.path().join("download"),
            paused: true,
            preallocation: None,
            file_priorities: vec![
                (FileIndex(2), FilePriority::Skip),
                (FileIndex(0), FilePriority::Low),
                (FileIndex(2), FilePriority::High),
            ],
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected torrent ID");
    };
    let meta = engine.metainfo(id).await.unwrap().unwrap();
    let indices = [FileIndex(2), FileIndex(0), FileIndex(2)];
    for offline in [true, false] {
        if !offline {
            engine.command(Command::Resume { id }).await.unwrap();
        }
        assert!(Arc::ptr_eq(
            &meta,
            &engine.metainfo(id).await.unwrap().unwrap()
        ));
        let (detail, count) = engine
            .detail_tables(
                id,
                nt_api::command::DetailParts {
                    files: true,
                    ..Default::default()
                },
                3,
            )
            .await
            .unwrap();
        assert_eq!(count, 3);
        assert_eq!(
            engine.file_status(id, indices.to_vec()).await.unwrap(),
            indices.map(|index| {
                let f = &detail.files[index.0 as usize];
                FileStatus {
                    index,
                    downloaded: f.downloaded,
                    progress: f.progress,
                    priority: f.priority,
                }
            }),
        );
        for invalid in [vec![FileIndex(u64::MAX)], vec![FileIndex(0); 1_001]] {
            assert_eq!(
                engine.file_status(id, invalid).await.unwrap_err().code,
                CommandErrorCode::InvalidInput,
            );
        }
    }
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn file_add_and_restore_share_the_engine_metainfo() {
    let work = tempfile::tempdir().unwrap();
    let state_dir = work.path().join("state");
    let built = data::build(
        work.path(),
        "payload",
        &Layout::uniform(1, 100),
        16 * 1024,
        7,
    )
    .unwrap();
    let source = work.path().join("source.torrent");
    fs::write(&source, &built.torrent).unwrap();
    let mut actor = offline_actor(state_dir.clone()).await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Path(source),
            incomplete_path: None,
            save_path: work.path().join("download"),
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
    assert!(Arc::ptr_eq(
        actor.entries[0].meta.as_ref().unwrap(),
        &actor.running_handle(0).unwrap().metainfo().unwrap(),
    ));
    actor.stop().await;
    drop(actor);

    let mut restored = offline_actor(state_dir.clone()).await;
    let [stored]: [StoredTorrent; 1] = load_state(&state_dir).unwrap().torrents.try_into().unwrap();
    restored.restore(stored, false).await.unwrap();
    restored.outputs.initialize_index().unwrap();
    restored.start_restored(0).await;
    assert!(Arc::ptr_eq(
        restored.entries[0].meta.as_ref().unwrap(),
        &restored.running_handle(0).unwrap().metainfo().unwrap(),
    ));
    let export = work.path().join("exported.torrent");
    restored.save_torrent(id, export.clone()).await.unwrap();
    assert_eq!(fs::read(export).unwrap(), built.torrent);
    restored.stop().await;
}

#[tokio::test]
async fn restored_torrent_starts_with_session_global_limits() {
    let work = tempfile::tempdir().unwrap();
    let state_dir = work.path().join("state");
    let mut actor = offline_actor(state_dir.clone()).await;
    let id = add_empty(&mut actor, work.path(), 71).await;
    actor.stop().await;
    drop(actor);

    let limits = Limits {
        upload: Some(0),
        download: Some(24_000),
    };
    let (_, queries) = mpsc::channel(1);
    let mut restored = Actor::new(
        EngineConfig {
            state_dir,
            settings: crate::EngineSettings {
                initial_global_limits: limits,
                enable_trackers: false,
                proxy: crate::ProxySettings {
                    kind: crate::ProxyKind::Socks5,
                    host: "127.0.0.1".into(),
                    port: 1080,
                    force_proxy: true,
                    ..crate::ProxySettings::default()
                },
                ..crate::EngineSettings::default()
            },
        },
        Arc::default(),
        queries,
    )
    .await
    .unwrap();
    assert_eq!(restored.entries[0].id, id);
    assert!(restored.running_handle(0).is_ok());
    assert_eq!(restored.session.limits(), (limits.upload, limits.download));
    restored.stop().await;
}

#[tokio::test]
async fn tracker_exports_use_replaced_and_cleared_lists() {
    let work = tempfile::tempdir().unwrap();
    let save_path = work.path().join("payload");
    let data = data::build(
        &save_path,
        "exports",
        &Layout::uniform(1, 100),
        16 * 1024,
        17,
    )
    .unwrap();
    let meta = Metainfo::from_bytes(&data.torrent).unwrap();
    let old = "https://old.example/announce?passkey=export-secret".to_owned();
    let replacement = vec![vec![
        "https://new.example/announce?passkey=replacement".to_owned(),
    ]];
    let mut actor = offline_actor(work.path().join("state")).await;
    let CommandOutcome::Added { id: file } = actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(torrent_file_bytes(&meta, &[vec![old.clone()]], &[])),
            incomplete_path: None,
            save_path,
            paused: true,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected torrent id")
    };

    // Use a different hash so both source types can coexist in the same library.
    let magnet_data = data::build(
        &work.path().join("seed"),
        "magnet",
        &Layout::uniform(1, 101),
        16 * 1024,
        18,
    )
    .unwrap();
    let magnet_meta = Arc::new(Metainfo::from_bytes(&magnet_data.torrent).unwrap());
    let uri = Magnet {
        info_hash: magnet_meta.info_hash,
        display_name: Some("magnet".into()),
        trackers: vec![old.clone()],
        web_seeds: Vec::new(),
        peers: Vec::new(),
        select_only: Vec::new(),
    }
    .to_uri();
    let CommandOutcome::Added { id: magnet } = actor
        .command(Command::AddMagnet {
            uri,
            incomplete_path: None,
            save_path: work.path().join("magnet"),
            paused: true,
            preallocation: None,
            select_files_before_download: false,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected magnet id")
    };

    let export = work.path().join("export.torrent");
    for tiers in [replacement, Vec::new()] {
        for id in [file, magnet] {
            actor
                .command(Command::ReplaceTrackers {
                    id,
                    tiers: tiers.clone(),
                    if_current: None,
                })
                .await
                .unwrap();
            let entry = &actor.entries[actor.require(id).unwrap()];
            let uri = entry.magnet_uri().unwrap();
            assert!(!uri.contains("export-secret"));
            assert_eq!(
                Magnet::parse(&uri).unwrap().trackers,
                tiers.iter().flatten().cloned().collect::<Vec<_>>()
            );
        }
        let magnet_index = actor.require(magnet).unwrap();
        actor.entries[magnet_index].meta = Some(Arc::clone(&magnet_meta));
        for (id, original) in [(file, &meta), (magnet, magnet_meta.as_ref())] {
            let uri = actor.entries[actor.require(id).unwrap()]
                .magnet_uri()
                .unwrap();
            assert_eq!(
                Magnet::parse(&uri).unwrap().trackers,
                tiers.iter().flatten().cloned().collect::<Vec<_>>()
            );
            actor.save_torrent(id, export.clone()).await.unwrap();
            let bytes = fs::read(&export).unwrap();
            assert!(
                !bytes
                    .windows(b"export-secret".len())
                    .any(|window| window == b"export-secret")
            );
            let saved = Metainfo::from_bytes(&bytes).unwrap();
            assert_eq!(saved.trackers, tiers);
            assert_eq!(saved.info_hash, original.info_hash);
            assert_eq!(saved.raw_info(), original.raw_info());
        }
        actor.entries[magnet_index].meta = None;
    }
    actor.stop().await;
}

#[tokio::test]
async fn add_torrent_reports_save_directory_errors() {
    let work = tempfile::tempdir().unwrap();
    let built = data::build(
        work.path(),
        "payload",
        &Layout::uniform(1, 100),
        16 * 1024,
        7,
    )
    .unwrap();
    let save_path = work.path().join("not-a-directory");
    fs::write(&save_path, b"file").unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;

    let err = actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent),
            incomplete_path: None,
            save_path,
            paused: false,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code, CommandErrorCode::Io);
    assert!(
        err.message
            .starts_with("cannot resolve the save directory:")
    );
    assert!(actor.entries.is_empty());
    actor.stop().await;
}

#[tokio::test]
async fn full_preallocation_override_is_kept_on_resume_and_restart() {
    let work = tempfile::tempdir().unwrap();
    let state_dir = work.path().join("state");
    let save_path = work.path().join("downloads");
    let piece_size = 16 * 1024;
    let file_size = u64::from(piece_size) * 2;
    let built = data::build(
        work.path(),
        "payload",
        &Layout::uniform(2, file_size),
        piece_size,
        7,
    )
    .unwrap();
    let paths = [0, 1].map(|i| {
        let [dir, file] = Layout::path(i);
        nt_storage::partial_file_path(&save_path.join("payload").join(dir).join(file))
    });
    let mut actor = offline_actor(state_dir.clone()).await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent),
            incomplete_path: None,
            save_path,
            paused: true,
            preallocation: Some(Preallocation::Full),
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    assert!(paths.iter().all(|path| !path.exists()));
    actor.command(Command::Resume { id }).await.unwrap();
    assert_preallocated(actor.running_handle(0).unwrap().clone(), &paths, file_size).await;
    actor.stop().await;

    for path in &paths {
        fs::remove_file(path).unwrap();
    }
    let mut restored = offline_actor(state_dir.clone()).await;
    let [stored]: [StoredTorrent; 1] = load_state(&state_dir).unwrap().torrents.try_into().unwrap();
    restored.restore(stored, false).await.unwrap();
    restored.outputs.initialize_index().unwrap();
    restored.start_restored(0).await;
    assert_preallocated(
        restored.running_handle(0).unwrap().clone(),
        &paths,
        file_size,
    )
    .await;
    restored.stop().await;
}

async fn assert_preallocated(mut handle: TorrentHandle, paths: &[PathBuf], file_size: u64) {
    let stats = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let stats = handle.stats();
            if stats.state != nt_session::TorrentState::Checking {
                break stats;
            }
            assert!(handle.changed().await);
        }
    })
    .await
    .unwrap();
    assert_eq!(
        stats.state,
        nt_session::TorrentState::Downloading,
        "{stats:?}"
    );
    for path in paths {
        assert_eq!(fs::metadata(path).unwrap().len(), file_size);
    }
}

#[tokio::test]
async fn removing_a_torrent_preserves_other_payloads_in_the_same_directory() {
    let work = tempfile::tempdir().unwrap();
    let save_path = work.path().join("downloads");
    let content = save_path.join("shared");
    let nested = content.join("nested");
    fs::create_dir_all(&nested).unwrap();
    fs::write(nested.join("first"), b"first torrent").unwrap();
    fs::write(content.join("another"), b"first torrent, another file").unwrap();
    fs::write(nested.join("second"), b"second torrent").unwrap();
    fs::write(content.join("user"), b"user's file").unwrap();

    let mut actor = offline_actor(work.path().join("state")).await;
    let first = add(
        &mut actor,
        &save_path,
        &[&["nested", "first"], &["another"]],
    )
    .await;
    let second = add(&mut actor, &save_path, &[&["nested", "second"]]).await;

    actor
        .command(Command::Remove {
            id: first,
            delete_files: true,
        })
        .await
        .unwrap();

    settle_removals(&mut actor).await;

    assert!(actor.find(first).is_none());
    assert!(actor.find(second).is_some());
    assert!(!nested.join("first").exists());
    assert!(!content.join("another").exists());
    assert!(content.is_dir());
    assert_eq!(fs::read(nested.join("second")).unwrap(), b"second torrent");
    assert_eq!(fs::read(content.join("user")).unwrap(), b"user's file");
    actor.stop().await;
}

/// `shared/data/payload` plus the BEP 47 entry `shared/alias/link` -> `data/payload`.
#[cfg(unix)]
fn link_torrent() -> Vec<u8> {
    use nt_metainfo::builder::{BuildOptions as MetaOptions, BuildPlan, InputFile};

    let input =
        |path: &str, length| InputFile::new(path.split('/').map(str::to_owned).collect(), length);
    let files = vec![
        input("data/payload", 4),
        InputFile {
            symlink_target: Some(vec!["data".into(), "payload".into()]),
            ..input("alias/link", 0)
        },
    ];
    let plan = BuildPlan::multi(
        "shared".into(),
        files,
        MetaOptions {
            format: TorrentFormat::V1,
            ..MetaOptions::default()
        },
    )
    .unwrap();
    let mut assembler = plan.assembler();
    assembler
        .set_v1_piece(nt_core::PieceIndex(0), nt_hash::sha1(b"data"))
        .unwrap();
    assembler.finish().unwrap().into_bytes()
}

/// Delete-with-files removes the link the torrent created, never one it did not: the
/// payload goes in both cases.
#[cfg(unix)]
#[tokio::test]
async fn removing_with_files_deletes_only_links_the_torrent_created() {
    for preexisting in [false, true] {
        let work = tempfile::tempdir().unwrap();
        let save_path = work.path().join("downloads");
        let content = save_path.join("shared");
        let link = content.join("alias").join("link");
        fs::create_dir_all(content.join("data")).unwrap();
        fs::write(content.join("data").join("payload"), b"data").unwrap();
        fs::write(content.join("user"), b"user's file").unwrap();
        if preexisting {
            fs::create_dir_all(content.join("alias")).unwrap();
            std::os::unix::fs::symlink("../data/payload", &link).unwrap();
        }
        let mut actor = offline_actor_config(
            work.path().join("state"),
            None,
            nt_session::SymlinkPolicy::Create,
        )
        .await;
        let CommandOutcome::Added { id } = actor
            .command(Command::AddTorrent {
                root_name: None,
                path_mappings: Vec::new(),
                source: MetainfoSource::Bytes(link_torrent()),
                incomplete_path: None,
                save_path: save_path.clone(),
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
        let handle = actor.entries.last_mut().unwrap().handle.as_mut().unwrap();
        tokio::time::timeout(Duration::from_secs(20), handle.wait_complete())
            .await
            .unwrap();
        let is_link = |p: &Path| fs::symlink_metadata(p).is_ok_and(|m| m.file_type().is_symlink());
        tokio::time::timeout(Duration::from_secs(20), async {
            while !is_link(&link) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let counts = wait_for_symlink_counts(&mut actor, id).await;
        assert_eq!(
            counts,
            SymlinkCounts {
                created: u32::from(!preexisting),
                skipped: u32::from(preexisting),
                errors: 0,
            }
        );

        actor
            .command(Command::Remove {
                id,
                delete_files: true,
            })
            .await
            .unwrap();

        settle_removals(&mut actor).await;
        assert_eq!(is_link(&link), preexisting, "preexisting = {preexisting}");
        assert!(!content.join("data").join("payload").exists());
        assert_eq!(fs::read(content.join("user")).unwrap(), b"user's file");
        assert_eq!(content.join("alias").exists(), preexisting);
        actor.stop().await;
    }
}

#[cfg(unix)]
async fn wait_for_symlink_counts(actor: &mut Actor, id: TorrentId) -> SymlinkCounts {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let detail = settings_detail(actor, id).await;
            if detail.symlinks != SymlinkCounts::default() {
                return detail.symlinks;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}

#[cfg(unix)]
#[tokio::test]
async fn detail_reports_failed_link_creation_after_completion() {
    let work = tempfile::tempdir().unwrap();
    let save_path = work.path().join("downloads");
    let content = save_path.join("shared");
    fs::create_dir_all(content.join("data")).unwrap();
    fs::write(content.join("data/payload"), b"data").unwrap();
    fs::create_dir_all(content.join("alias")).unwrap();
    fs::write(content.join("alias/link"), b"user data").unwrap();
    let mut actor = offline_actor_config(
        work.path().join("state"),
        None,
        nt_session::SymlinkPolicy::Create,
    )
    .await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(link_torrent()),
            incomplete_path: None,
            save_path,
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
    let counts = wait_for_symlink_counts(&mut actor, id).await;
    assert_eq!(
        counts,
        SymlinkCounts {
            created: 0,
            skipped: 0,
            errors: 1
        }
    );
    assert!(
        actor
            .running_handle(0)
            .unwrap()
            .stats()
            .is_durable_complete()
    );
    assert_eq!(fs::read(content.join("alias/link")).unwrap(), b"user data");
    actor.stop().await;
}

/// A plain `Remove` (keep files) deletes every file of the torrent in the session's state
/// directory (resume record, symlink ownership record, their staging and lock files) and
/// leaves the payload and the link it created. Nothing comes back afterwards, also when the
/// removal comes right after the download finished, with the link job and the first
/// checkpoint possibly still running.
#[cfg(unix)]
#[tokio::test]
async fn a_plain_remove_deletes_the_torrents_state_and_keeps_the_payload_and_links() {
    for settled in [true, false] {
        let work = tempfile::tempdir().unwrap();
        let save_path = work.path().join("downloads");
        let content = save_path.join("shared");
        let link = content.join("alias").join("link");
        fs::create_dir_all(content.join("data")).unwrap();
        fs::write(content.join("data").join("payload"), b"data").unwrap();
        let session_state = work.path().join("session");
        let mut actor = offline_actor_session(
            work.path().join("state"),
            None,
            nt_session::SymlinkPolicy::Create,
            Some(session_state.clone()),
        )
        .await;
        let CommandOutcome::Added { id } = actor
            .command(Command::AddTorrent {
                root_name: None,
                path_mappings: Vec::new(),
                source: MetainfoSource::Bytes(link_torrent()),
                incomplete_path: None,
                save_path: save_path.clone(),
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
        let handle = actor.entries.last_mut().unwrap().handle.as_mut().unwrap();
        tokio::time::timeout(Duration::from_secs(20), handle.wait_complete())
            .await
            .unwrap();
        let resume_dir = session_state.join("resume");
        let names = |suffix: &str| -> Vec<String> {
            fs::read_dir(&resume_dir)
                .map(|dir| {
                    dir.map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                        .filter(|n| n.contains(suffix))
                        .collect()
                })
                .unwrap_or_default()
        };
        if settled {
            tokio::time::timeout(Duration::from_secs(20), async {
                while names(".links").is_empty() || names(".resume").is_empty() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
        }

        actor
            .command(Command::Remove {
                id,
                delete_files: false,
            })
            .await
            .unwrap();

        settle_removals(&mut actor).await;
        let leftovers = || {
            fs::read_dir(&resume_dir)
                .map(|dir| dir.map(|e| e.unwrap().path()).collect::<Vec<_>>())
                .unwrap_or_default()
        };
        assert!(leftovers().is_empty(), "{:?}", leftovers());
        // The payload is the user's; the link stays too (only delete-with-files removes it).
        if settled {
            assert!(
                fs::symlink_metadata(&link)
                    .unwrap()
                    .file_type()
                    .is_symlink()
            );
        }
        assert_eq!(
            fs::read(content.join("data").join("payload")).unwrap(),
            b"data"
        );
        // Stopping the engine writes nothing for a torrent that is gone.
        actor.stop().await;
        assert!(leftovers().is_empty(), "{:?}", leftovers());
    }
}

/// Delete-with-files of a torrent without a session handle (stopped, as a queued or not yet
/// started one is) removes the links its record names, with the same checks as for a running
/// torrent: a link the user replaced stays. The record goes, the payload goes.
#[cfg(unix)]
#[tokio::test]
async fn removing_a_torrent_without_a_handle_with_files_removes_its_recorded_links() {
    for replaced in [false, true] {
        let work = tempfile::tempdir().unwrap();
        let save_path = work.path().join("downloads");
        let content = save_path.join("shared");
        let link = content.join("alias").join("link");
        fs::create_dir_all(content.join("data")).unwrap();
        fs::write(content.join("data").join("payload"), b"data").unwrap();
        let session_state = work.path().join("session");
        let mut actor = offline_actor_session(
            work.path().join("state"),
            None,
            nt_session::SymlinkPolicy::Create,
            Some(session_state.clone()),
        )
        .await;
        let CommandOutcome::Added { id } = actor
            .command(Command::AddTorrent {
                root_name: None,
                path_mappings: Vec::new(),
                source: MetainfoSource::Bytes(link_torrent()),
                incomplete_path: None,
                save_path: save_path.clone(),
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
        let handle = actor.entries.last_mut().unwrap().handle.as_mut().unwrap();
        tokio::time::timeout(Duration::from_secs(20), handle.wait_complete())
            .await
            .unwrap();
        let links_record = || {
            fs::read_dir(session_state.join("resume"))
                .map(|dir| {
                    dir.map(|e| e.unwrap().path())
                        .filter(|p| p.extension().is_some_and(|e| e == "links"))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default()
        };
        tokio::time::timeout(Duration::from_secs(20), async {
            while links_record().is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        // Not running any more: only the record on disk knows the link.
        actor.entries[0].stop().await;
        assert!(actor.entries[0].handle.is_none());
        if replaced {
            fs::remove_file(&link).unwrap();
            std::os::unix::fs::symlink("elsewhere", &link).unwrap();
        }

        actor
            .command(Command::Remove {
                id,
                delete_files: true,
            })
            .await
            .unwrap();

        settle_removals(&mut actor).await;
        if replaced {
            assert_eq!(fs::read_link(&link).unwrap(), Path::new("elsewhere"));
        } else {
            assert!(fs::symlink_metadata(&link).is_err(), "our link is dangling");
        }
        assert!(!content.join("data").join("payload").exists());
        assert!(links_record().is_empty());
        actor.stop().await;
    }
}

#[tokio::test]
async fn get_torrent_detail_maps_the_session_tables_and_honours_the_filter() {
    use nt_api::command::{DetailParts, FilePriority};
    use nt_api::snapshot::Progress;

    let work = tempfile::tempdir().unwrap();
    let save_path = work.path().join("downloads");
    let content = save_path.join("shared");
    fs::create_dir_all(content.join("nested")).unwrap();
    fs::write(content.join("nested").join("first"), vec![1u8; 40_000]).unwrap();
    fs::write(content.join("another"), b"second file").unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let id = add(
        &mut actor,
        &save_path,
        &[&["nested", "first"], &["another"]],
    )
    .await;

    let CommandOutcome::TorrentDetail(d) = actor
        .command(Command::GetTorrentDetail {
            id,
            include: DetailParts {
                files: true,
                ..DetailParts::default()
            },
        })
        .await
        .unwrap()
    else {
        panic!("expected a detail");
    };
    assert_eq!(d.id, id);
    assert!(d.peers.is_empty() && d.trackers.is_empty());
    assert_eq!(d.files.len(), 2);
    let paths: Vec<_> = d.files.iter().map(|f| f.path.as_str()).collect();
    assert_eq!(paths, ["shared/another", "shared/nested/first"]);
    assert_eq!(d.files[0].size, 11);
    assert_eq!(d.files[1].size, 40_000);
    for f in &d.files {
        assert_eq!(f.downloaded, f.size);
        assert_eq!(f.progress, Progress::COMPLETE);
        assert_eq!(f.priority, FilePriority::Normal);
    }
    assert_eq!(
        d.files.iter().map(|f| f.index.0).collect::<Vec<_>>(),
        [0, 1]
    );

    let (limited, total) = actor
        .torrent_detail(
            id,
            DetailParts {
                files: true,
                ..DetailParts::default()
            },
            1,
        )
        .await
        .unwrap();
    assert_eq!(total, 2);
    assert_eq!(limited.files, d.files[..1]);

    // Everything requested, but nothing to list but the files (no peers, no trackers).
    let CommandOutcome::TorrentDetail(all) = actor
        .command(Command::GetTorrentDetail {
            id,
            include: DetailParts {
                peers: true,
                trackers: true,
                files: true,
                pieces: false,
                rate_history: false,
            },
        })
        .await
        .unwrap()
    else {
        panic!("expected a detail");
    };
    assert!(all.peers.is_empty() && all.trackers.is_empty());
    assert_eq!(all.files, d.files);

    let err = actor
        .command(Command::GetTorrentDetail {
            id: TorrentId(999),
            include: DetailParts::default(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code, CommandErrorCode::NotFound);
    actor.stop().await;
}

#[tokio::test]
async fn detail_summary_and_capped_file_sample_for_a_paused_multifile_torrent() {
    use nt_metainfo::builder::{BuildOptions, BuildPlan, InputFile, PieceSize};

    const COUNT: usize = 2_003;
    const LIMIT: usize = 2_000;
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let files = (0..COUNT)
        .map(|i| InputFile::new(vec![format!("{i:04}.bin")], 1))
        .collect();
    let plan = BuildPlan::multi(
        "payload".into(),
        files,
        BuildOptions {
            format: TorrentFormat::V1,
            piece_size: PieceSize::Bytes(16 * 1024),
            ..BuildOptions::default()
        },
    )
    .unwrap();
    let mut assembler = plan.assembler();
    assembler
        .set_v1_piece(nt_core::PieceIndex(0), nt_hash::sha1(&[0; COUNT]))
        .unwrap();
    let bytes = assembler.finish().unwrap().into_bytes();
    let CommandOutcome::Added { id } =
        add_paused(&mut actor, &bytes, &work.path().join("downloads"))
            .await
            .unwrap()
    else {
        panic!("expected a paused torrent");
    };

    let (tx, rx) = oneshot::channel();
    actor
        .handle_query(Query::Detail(id, false, tx).into())
        .await;
    let summary = rx.await.unwrap().unwrap();
    assert!(summary.files.is_empty());
    assert_eq!(summary.content_size, Some(COUNT as u64));
    assert_eq!(actor.entries[0].detail(true).files.len(), COUNT);

    let (tx, rx) = oneshot::channel();
    actor
        .handle_query(
            Query::DetailTables {
                id,
                include: nt_api::command::DetailParts {
                    files: true,
                    ..Default::default()
                },
                max_files: LIMIT,
                reply: tx,
            }
            .into(),
        )
        .await;
    let (sample, total) = rx.await.unwrap().unwrap();
    assert_eq!(total, COUNT);
    assert_eq!(sample.files.len(), LIMIT);
    assert_eq!(sample.files.last().unwrap().index, nt_api::FileIndex(1999));
    assert_eq!(sample.files.last().unwrap().path, "payload/1999.bin");
    actor.stop().await;
}

#[test]
fn detail_conversion_maps_peers_trackers_and_progress() {
    use std::time::Duration;

    use nt_api::snapshot::{PeerSource, PeerTransport, TrackerStatus};
    use nt_session::{
        FileDetail, PeerDetail, PeerSource as S, PeerTransport as T, TorrentDetailData,
        TrackerDetail, TrackerState,
    };

    let data = TorrentDetailData {
        peers: vec![PeerDetail {
            addr: "10.0.0.1:6881".parse().unwrap(),
            client: Some("qBittorrent 4".into()),
            outgoing: false,
            am_choking: true,
            am_interested: false,
            peer_choking: false,
            peer_interested: true,
            snubbed: true,
            seed: false,
            optimistic: true,
            endgame: true,
            upload_only: true,
            encrypted: true,
            transport: T::Utp,
            source: S::Holepunch,
            holepunched: true,
            down_rate: 7,
            up_rate: 9,
            progress_ppm: Some(250_000),
        }],
        peers_total: 1,
        trackers: vec![TrackerDetail {
            url: "http://t.example/announce?k=1".into(),
            tier: 2,
            state: TrackerState::Error,
            last_error: Some("boom".into()),
            seeders: Some(4),
            leechers: None,
            downloaded: Some(42),
            next_announce_in: Some(Duration::from_millis(1500)),
            last_announce_ago: Some(Duration::from_millis(2500)),
        }],
        files: vec![
            FileDetail {
                index: 3,
                path: "x/y".into(),
                size: 4,
                downloaded: 1,
                priority: nt_session::FilePriority::High,
            },
            FileDetail {
                index: 4,
                path: "x/empty".into(),
                size: 0,
                downloaded: 0,
                priority: nt_session::FilePriority::Skip,
            },
        ],
        pieces: None,
    };
    let d = detail_snapshot(
        TorrentId(5),
        data,
        Limits::default(),
        SeedingGoalsView::default(),
        SymlinkCounts::default(),
        None,
    );
    let p = &d.peers[0];
    assert!(p.flags.incoming && p.flags.am_choking && p.flags.peer_interested && p.flags.snubbed);
    assert!(p.flags.optimistic && p.flags.endgame);
    assert!(p.flags.upload_only);
    assert!(!p.flags.peer_choking && !p.flags.seed);
    assert_eq!((p.down_rate, p.up_rate), (7, 9));
    assert_eq!(p.progress.unwrap().as_ppm(), 250_000);
    assert_eq!(
        (p.transport, p.source),
        (PeerTransport::Utp, PeerSource::Holepunch)
    );
    assert!(p.flags.holepunched);
    assert!(p.encrypted);
    let t = &d.trackers[0];
    assert_eq!(t.status, TrackerStatus::Error);
    assert_eq!(t.url, "http://t.example/announce?k=1");
    assert_eq!((t.tier, t.seeders, t.leechers), (2, Some(4), None));
    assert_eq!(t.downloaded, Some(42));
    assert_eq!(
        (t.next_announce_secs, t.last_announce_secs),
        (Some(2), Some(2))
    );
    assert_eq!(d.files[0].progress.as_ppm(), 250_000);
    assert_eq!(d.files[0].index.0, 3);
    assert_eq!(d.files[1].progress.as_ppm(), 1_000_000);
}

async fn add(actor: &mut Actor, save_path: &Path, paths: &[&[&str]]) -> TorrentId {
    let input = BuildInput::Files {
        name: "shared".into(),
        files: paths
            .iter()
            .map(|path| TorrentFile {
                path: path.iter().map(|part| (*part).to_owned()).collect(),
                source: save_path
                    .join("shared")
                    .join(path.iter().collect::<PathBuf>()),
            })
            .collect(),
    };
    let mut options = BuildOptions::default();
    options.metainfo.format = TorrentFormat::V1;
    let created = build_torrent(input, options, &CancellationToken::default(), |_| {}).unwrap();
    let CommandOutcome::Added { id } = actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(created.torrent.bytes().to_vec()),
            incomplete_path: None,
            save_path: save_path.to_path_buf(),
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
    let handle = actor.entries.last_mut().unwrap().handle.as_mut().unwrap();
    let stats = tokio::time::timeout(Duration::from_secs(20), handle.wait_complete())
        .await
        .unwrap();
    assert!(stats.is_durable_complete());
    id
}

async fn add_empty(actor: &mut Actor, work: &Path, seed: u64) -> TorrentId {
    let built = data::build(
        work,
        &format!("payload{seed}"),
        &Layout::uniform(1, 100),
        16 * 1024,
        seed,
    )
    .unwrap();
    // An empty save directory: the torrent has nothing and waits for peers.
    let save = work.join(format!("save{seed}"));
    fs::create_dir_all(&save).unwrap();
    let CommandOutcome::Added { id } = actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent),
            incomplete_path: None,
            save_path: save,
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
    id
}

async fn settings_detail(actor: &mut Actor, id: TorrentId) -> nt_api::snapshot::TorrentDetail {
    let CommandOutcome::TorrentDetail(detail) = actor
        .command(Command::GetTorrentDetail {
            id,
            include: nt_api::command::DetailParts::default(),
        })
        .await
        .unwrap()
    else {
        panic!("expected TorrentDetail");
    };
    detail
}

#[tokio::test]
async fn torrent_settings_read_back_through_pause_clear_and_restart() {
    use nt_api::command::SessionSettings;

    let work = tempfile::tempdir().unwrap();
    let state_dir = work.path().join("state");
    let config = SessionConfig {
        state_dir: Some(state_dir.clone()),
        share_ratio_limit: Some(2.0),
        listen_addr: None,
        utp: UtpPolicy::Disabled,
        enable_dht: false,
        enable_trackers: false,
        enable_portmap: false,
        ..SessionConfig::default()
    };
    let start = || {
        Actor::start(
            state_dir.clone(),
            config.clone(),
            nt_api::alert::DEFAULT_ALERT_CAPACITY,
            Arc::new(Shared::default()),
        )
    };
    let mut actor = start().await.unwrap();
    let id = add_empty(&mut actor, work.path(), 9).await;
    let mut handle = actor.running_handle(0).unwrap().clone();
    tokio::time::timeout(Duration::from_secs(20), async {
        while handle.stats().state == nt_session::TorrentState::Checking {
            assert!(handle.changed().await);
        }
    })
    .await
    .unwrap();
    drop(handle);
    assert_eq!(
        settings_detail(&mut actor, id)
            .await
            .seeding_goals
            .ratio_milli,
        Some(2000)
    );
    let limits = Limits {
        upload: Some(0),
        download: Some(1024),
    };
    actor
        .command(Command::SetLimits {
            scope: LimitScope::Torrent { id },
            limits,
        })
        .await
        .unwrap();
    assert_eq!(settings_detail(&mut actor, id).await.limits, limits);

    let inherited = SeedingGoalsView {
        ratio_milli: Some(1800),
        seed_time_secs: Some(90),
        ..SeedingGoalsView::default()
    };
    actor
        .command(Command::SetSessionSettings {
            settings: SessionSettings {
                seeding_goals: Some(SeedingGoals {
                    ratio_milli: Some(1800),
                    seed_time_secs: Some(90),
                    ..SeedingGoals::default()
                }),
                ..SessionSettings::default()
            },
        })
        .await
        .unwrap();
    assert_eq!(
        settings_detail(&mut actor, id).await.seeding_goals,
        inherited
    );

    let custom = SeedingGoalsView {
        ratio_milli: Some(1234),
        source: SeedingGoalsSource::Custom,
        ..SeedingGoalsView::default()
    };
    actor
        .command(Command::SetSeedingGoals {
            id,
            goals: SeedingGoals {
                ratio_milli: Some(1234),
                ..SeedingGoals::default()
            },
        })
        .await
        .unwrap();
    assert_eq!(settings_detail(&mut actor, id).await.seeding_goals, custom);
    actor
        .command(Command::SetSequential { id, enabled: true })
        .await
        .unwrap();
    actor.publish();
    assert!(actor.shared.snapshot().torrents[&id].row.sequential);
    actor
        .command(Command::SetAutoManaged { id, enabled: false })
        .await
        .unwrap();
    actor.command(Command::Pause { id }).await.unwrap();
    actor.stop().await;
    drop(actor);

    // Older engines wrote overrides only to queue.state. Restore from that format as well.
    let mut stored = load_state(&state_dir).unwrap();
    assert!(matches!(
        stored.torrents[0].seeding_override,
        Some(SeedingOverride::Custom(_))
    ));
    stored.torrents[0].seeding_override = None;
    save_state(&state_dir, &stored).unwrap();
    let mut actor = start().await.unwrap();
    let restored = settings_detail(&mut actor, id).await;
    assert_eq!(restored.limits, limits);
    assert_eq!(restored.seeding_goals, custom);
    let paused = actor.shared.snapshot().torrents[&id].row.clone();
    assert_eq!(paused.state, nt_api::snapshot::TorrentState::Paused);
    assert!(paused.sequential);
    assert!(!paused.auto_managed);
    assert_eq!(paused.queue_position, None);
    actor
        .command(Command::ClearSeedingGoals { id })
        .await
        .unwrap();
    assert_eq!(
        settings_detail(&mut actor, id).await.seeding_goals,
        inherited
    );
    assert!(actor.entries[0].paused);
    assert!(actor.entries[0].handle.is_none());
    actor.stop().await;
    drop(actor);

    let mut actor = start().await.unwrap();
    assert_eq!(
        settings_detail(&mut actor, id).await.seeding_goals,
        inherited
    );
    actor.command(Command::Resume { id }).await.unwrap();
    let handle = actor.running_handle(0).unwrap();
    assert_eq!(handle.share_ratio_limit(), None);
    assert_eq!(handle.seed_time_limit(), None);
    assert_eq!(
        settings_detail(&mut actor, id).await.seeding_goals,
        inherited
    );
    actor.stop().await;
}

fn goals_config(state_dir: &Path, ratio: Option<f64>) -> SessionConfig {
    SessionConfig {
        state_dir: Some(state_dir.to_path_buf()),
        share_ratio_limit: ratio,
        listen_addr: None,
        utp: UtpPolicy::Disabled,
        enable_dht: false,
        enable_trackers: false,
        enable_portmap: false,
        ..SessionConfig::default()
    }
}

async fn start_goals_actor(state_dir: &Path, ratio: Option<f64>) -> Actor {
    Actor::start(
        state_dir.to_path_buf(),
        goals_config(state_dir, ratio),
        nt_api::alert::DEFAULT_ALERT_CAPACITY,
        Arc::new(Shared::default()),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn set_seeding_goals_works_on_a_paused_torrent_and_persists() {
    let work = tempfile::tempdir().unwrap();
    let state_dir = work.path().join("state");
    let mut actor = start_goals_actor(&state_dir, None).await;
    let id = add_empty(&mut actor, work.path(), 11).await;
    actor.command(Command::Pause { id }).await.unwrap();
    actor.stop().await;
    drop(actor);

    let mut actor = start_goals_actor(&state_dir, None).await;
    assert!(actor.entries[0].paused);
    assert!(actor.entries[0].handle.is_none());
    actor
        .command(Command::SetSeedingGoals {
            id,
            goals: SeedingGoals {
                ratio_milli: Some(3000),
                ..SeedingGoals::default()
            },
        })
        .await
        .unwrap();
    let custom = SeedingGoalsView {
        ratio_milli: Some(3000),
        source: SeedingGoalsSource::Custom,
        ..SeedingGoalsView::default()
    };
    assert_eq!(settings_detail(&mut actor, id).await.seeding_goals, custom);
    assert!(actor.entries[0].handle.is_none());
    actor.stop().await;
    drop(actor);

    let mut actor = start_goals_actor(&state_dir, None).await;
    assert_eq!(settings_detail(&mut actor, id).await.seeding_goals, custom);
    actor.command(Command::Resume { id }).await.unwrap();
    let handle = actor.running_handle(0).unwrap();
    assert_eq!(handle.share_ratio_limit(), Some(3.0));
    assert_eq!(settings_detail(&mut actor, id).await.seeding_goals, custom);
    actor.stop().await;
}

#[tokio::test]
async fn stored_session_goals_override_the_config_defaults_at_startup() {
    use nt_api::command::SessionSettings;

    let work = tempfile::tempdir().unwrap();
    let state_dir = work.path().join("state");
    let mut actor = start_goals_actor(&state_dir, Some(2.0)).await;
    let id = add_empty(&mut actor, work.path(), 12).await;
    assert_eq!(
        settings_detail(&mut actor, id)
            .await
            .seeding_goals
            .ratio_milli,
        Some(2000)
    );
    actor
        .command(Command::SetSessionSettings {
            settings: SessionSettings {
                seeding_goals: Some(SeedingGoals {
                    ratio_milli: Some(1500),
                    ..SeedingGoals::default()
                }),
                ..SessionSettings::default()
            },
        })
        .await
        .unwrap();
    actor.stop().await;
    drop(actor);

    // The config still says 2.0, but the user's persisted choice wins.
    let mut actor = start_goals_actor(&state_dir, Some(2.0)).await;
    let goals = settings_detail(&mut actor, id).await.seeding_goals;
    assert_eq!(goals.ratio_milli, Some(1500));
    assert_eq!(goals.source, SeedingGoalsSource::Inherited);
    actor.stop().await;
}

/// Refreshes the published rows until `ok` holds for the two torrents' rows.
async fn wait_rows(
    actor: &mut Actor,
    ids: [TorrentId; 2],
    what: &str,
    ok: impl Fn(&nt_api::snapshot::TorrentRow, &nt_api::snapshot::TorrentRow) -> bool,
) {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        actor.sample_entries();
        actor.publish();
        let snap = actor.shared.snapshot();
        if ok(&snap.torrents[&ids[0]].row, &snap.torrents[&ids[1]].row) {
            return;
        }
        assert!(std::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn queue_commands_map_to_the_session_and_fill_the_rows() {
    use nt_api::command::{QueueMove, SeedingGoals, SessionSettings};
    use nt_api::snapshot::TorrentState;
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let set = SessionSettings {
        active_downloads: Some(1),
        ..SessionSettings::default()
    };
    actor
        .command(Command::SetSessionSettings { settings: set })
        .await
        .unwrap();
    assert_eq!(actor.queue.active_downloads, 1);
    let a = add_empty(&mut actor, work.path(), 1).await;
    let b = add_empty(&mut actor, work.path(), 2).await;
    wait_rows(&mut actor, [a, b], "a runs, b queued", |ra, rb| {
        ra.state != TorrentState::Queued
            && rb.state == TorrentState::Queued
            && ra.queue_position == Some(0)
            && rb.queue_position == Some(1)
            && ra.auto_managed
            && rb.auto_managed
    })
    .await;

    actor
        .command(Command::QueueMove {
            id: b,
            to: QueueMove::Top,
        })
        .await
        .unwrap();
    wait_rows(&mut actor, [a, b], "b first", |ra, rb| {
        rb.state != TorrentState::Queued
            && ra.state == TorrentState::Queued
            && rb.queue_position == Some(0)
            && ra.queue_position == Some(1)
    })
    .await;

    // Out of the queue: runs whatever the limit says, and has no position.
    actor
        .command(Command::SetAutoManaged {
            id: a,
            enabled: false,
        })
        .await
        .unwrap();
    wait_rows(&mut actor, [a, b], "a unmanaged", |ra, rb| {
        !ra.auto_managed
            && ra.queue_position.is_none()
            && ra.state != TorrentState::Queued
            && rb.state != TorrentState::Queued
    })
    .await;

    // Torrent goals reach the handle (a missing threshold is "no goal").
    actor
        .command(Command::SetSeedingGoals {
            id: a,
            goals: SeedingGoals {
                ratio_milli: Some(1500),
                ..SeedingGoals::default()
            },
        })
        .await
        .unwrap();
    let h = actor.entries[0].handle.as_ref().unwrap();
    assert_eq!(h.share_ratio_limit(), Some(1.5));
    assert_eq!(h.seed_time_limit(), Some(Duration::MAX));
    actor
        .command(Command::ClearSeedingGoals { id: a })
        .await
        .unwrap();
    let h = actor.entries[0].handle.as_ref().unwrap();
    assert_eq!(h.share_ratio_limit(), None);
    assert_eq!(h.seed_time_limit(), None);

    // Session settings merge into the limits and set the global goals.
    actor
        .command(Command::SetSessionSettings {
            settings: SessionSettings {
                active_seeds: Some(7),
                active_limit: Some(9),
                seeding_goals: Some(SeedingGoals {
                    seed_time_secs: Some(60),
                    ..SeedingGoals::default()
                }),
                ..SessionSettings::default()
            },
        })
        .await
        .unwrap();
    assert_eq!(
        (
            actor.queue.active_downloads,
            actor.queue.active_seeds,
            actor.queue.active_limit
        ),
        (1, 7, 9)
    );

    // Not running: refused rather than ignored.
    actor.entries[1].handle = None;
    let err = actor
        .command(Command::SetAutoManaged {
            id: b,
            enabled: true,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code, CommandErrorCode::InvalidState);
    actor.stop().await;
}

/// Opens the gate when dropped, so a failed assertion does not leave a relocation waiting.
struct OpenOnDrop(Arc<nt_session::MoveGate>);

impl Drop for OpenOnDrop {
    fn drop(&mut self) {
        self.0.open();
    }
}

fn count_files(dir: &Path) -> usize {
    fs::read_dir(dir).map_or(0, |d| {
        d.flatten()
            .map(|e| {
                if e.path().is_dir() {
                    count_files(&e.path())
                } else {
                    1
                }
            })
            .sum()
    })
}

/// Adds a seeding torrent whose payload is `work/src/payload`, and returns its id.
async fn add_seeding(actor: &mut Actor, work: &Path, seed: u64) -> (TorrentId, PathBuf) {
    let src = work.join("src");
    fs::create_dir_all(&src).unwrap();
    let built = data::build(
        &src,
        "payload",
        &Layout::uniform(2, 100_000),
        16 * 1024,
        seed,
    )
    .unwrap();
    let CommandOutcome::Added { id } = actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent),
            incomplete_path: None,
            save_path: src.clone(),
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
    let handle = actor.entries.last_mut().unwrap().handle.as_mut().unwrap();
    let stats = tokio::time::timeout(Duration::from_secs(20), handle.wait_complete())
        .await
        .unwrap();
    assert!(stats.is_durable_complete());
    (id, src)
}

#[tokio::test]
async fn paused_restore_reads_the_queue_stop_cause_only_when_the_list_omits_it() {
    let work = tempfile::tempdir().unwrap();
    let state_dir = work.path().join("state");
    let mut actor = start_goals_actor(&state_dir, None).await;
    let (id, _) = add_seeding(&mut actor, work.path(), 25).await;
    let hash = actor.entries[0].key.clone();
    actor.command(Command::Pause { id }).await.unwrap();
    actor.stop().await;

    fs::write(
        state_dir.join("queue.state"),
        format!("nt-queue 1\n{hash} - 1 - - 0 1\n"),
    )
    .unwrap();
    let mut stored = load_state(&state_dir).unwrap();
    for (saved, reached) in [(None, true), (Some(false), false)] {
        stored.torrents[0].seeding_goal_reached = saved;
        save_state(&state_dir, &stored).unwrap();
        let mut actor = start_goals_actor(&state_dir, None).await;
        assert!(actor.entries[0].handle.is_none());
        let row = &actor.shared.snapshot_with_status().0.torrents[&id].row;
        assert_eq!(row.state, nt_api::snapshot::TorrentState::Paused);
        assert_eq!(row.wanted_verified_bytes, row.wanted_bytes);
        assert!(row.wanted_bytes > 0);
        assert_eq!(row.seeding_goal_reached, reached);
        actor.stop().await;
    }
}

#[tokio::test]
async fn path_only_move_clears_a_restored_magnets_checkpoint_progress() {
    let work = tempfile::tempdir().unwrap();
    let state_dir = work.path().join("state");
    let mut actor = start_goals_actor(&state_dir, None).await;
    let (id, src) = add_seeding(&mut actor, work.path(), 26).await;
    let meta = actor.entries[0].meta.as_ref().unwrap();
    let hash = meta.info_hash.wire_id();
    let total = meta.total_length;
    let resume_dir = state_dir.join("resume");
    fs::create_dir_all(&resume_dir).unwrap();
    fs::write(resume_dir.join(format!("{hash}.info")), meta.raw_info()).unwrap();
    actor.command(Command::Pause { id }).await.unwrap();
    actor.stop().await;

    let mut stored = load_state(&state_dir).unwrap();
    let entry = &mut stored.torrents[0];
    entry.source = StoredSource::Magnet {
        uri: format!("magnet:?xt=urn:btih:{hash}"),
    };
    entry.seeding_goal_reached = Some(true);
    entry.verified_bytes = 0;
    entry.selection = None;
    save_state(&state_dir, &stored).unwrap();

    let mut actor = start_goals_actor(&state_dir, None).await;
    assert!(actor.entries[0].handle.is_none());
    {
        let row = &actor.shared.snapshot_with_status().0.torrents[&id].row;
        assert_eq!(row.wanted_verified_bytes, total);
        assert!(row.seeding_goal_reached);
    }
    #[cfg(unix)]
    {
        let alias = work.path().join("alias");
        std::os::unix::fs::symlink(work.path(), &alias).unwrap();
        let same_root = alias.join(src.file_name().unwrap());
        let (tx, rx) = oneshot::channel();
        actor
            .handle(Msg::Command(
                Command::MoveStorage {
                    id,
                    save_path: same_root.clone(),
                },
                tx,
            ))
            .await;
        rx.await.unwrap().unwrap();
        let row = &actor.shared.snapshot_with_status().0.torrents[&id].row;
        assert_eq!(row.save_path, same_root);
        assert_eq!(row.wanted_verified_bytes, total);
        assert!(row.seeding_goal_reached);
    }
    let dst = work.path().join("dst");
    let (tx, rx) = oneshot::channel();
    actor
        .handle(Msg::Command(
            Command::MoveStorage {
                id,
                save_path: dst.clone(),
            },
            tx,
        ))
        .await;
    rx.await.unwrap().unwrap();

    let assert_moved = |actor: &Actor| {
        let row = &actor.shared.snapshot_with_status().0.torrents[&id].row;
        assert_eq!(row.state, nt_api::snapshot::TorrentState::Paused);
        assert_eq!(row.save_path, dst);
        assert_eq!(row.wanted_bytes, total);
        assert_eq!(row.wanted_verified_bytes, 0);
        assert_eq!(row.verified_bytes, 0);
        assert_eq!(row.progress, nt_api::snapshot::Progress::ZERO);
        assert!(!row.seeding_goal_reached);
    };
    assert_moved(&actor);
    assert_eq!(count_files(&src), 2);
    assert_eq!(count_files(&dst), 0);
    actor.stop().await;

    let mut restarted = start_goals_actor(&state_dir, None).await;
    assert_moved(&restarted);
    restarted.stop().await;
}

#[tokio::test]
async fn paused_restore_uses_the_durable_selection_with_or_without_list_counters() {
    use nt_api::FileIndex;
    use nt_api::command::FilePriority;

    const PIECE: u32 = 16_384;
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let session_actor = || {
        offline_actor_session(
            state.clone(),
            None,
            nt_session::SymlinkPolicy::Skip,
            Some(state.clone()),
        )
    };
    let mut actor = session_actor().await;
    let built = data::build(
        work.path(),
        "selected",
        &Layout {
            sizes: vec![u64::from(PIECE), 7],
        },
        PIECE,
        23,
    )
    .unwrap();
    let [dir, name] = Layout::path(1);
    fs::remove_file(work.path().join(&built.name).join(dir).join(name)).unwrap();
    let CommandOutcome::Added { id } = actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent),
            incomplete_path: None,
            save_path: work.path().into(),
            paused: true,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    let priority = |priority| Command::SetFilePriority {
        id,
        file_index: FileIndex(1),
        priority,
    };
    actor.command(priority(FilePriority::Skip)).await.unwrap();
    let mut handle = actor.running_handle(0).unwrap().clone();
    let done = tokio::time::timeout(Duration::from_secs(10), handle.wait_complete())
        .await
        .unwrap();
    assert_eq!(
        (done.wanted_bytes, done.wanted_verified_bytes),
        (u64::from(PIECE), u64::from(PIECE))
    );
    actor.stop().await;
    let complete_list = load_state(&state).unwrap().torrents.remove(0);

    let assert_paused_progress = |restored: &mut Actor, wanted_bytes| {
        assert!(restored.entries[0].handle.is_none());
        restored.publish();
        let row = &restored.shared.snapshot_with_status().0.torrents[&id].row;
        assert_eq!(row.state, nt_api::snapshot::TorrentState::Paused);
        assert_eq!(row.verified_bytes, u64::from(PIECE));
        assert_eq!(row.wanted_verified_bytes, u64::from(PIECE));
        assert_eq!(row.wanted_bytes, wanted_bytes);
    };

    let mut legacy_list = complete_list.clone();
    legacy_list.selection = None;
    let mut restored = session_actor().await;
    restored.restore(legacy_list, false).await.unwrap();
    restored.outputs.initialize_index().unwrap();
    restored.start_restored(0).await;
    assert_paused_progress(&mut restored, u64::from(PIECE));

    restored.command(Command::Resume { id }).await.unwrap();
    let mut handle = restored.running_handle(0).unwrap().clone();
    let done = tokio::time::timeout(Duration::from_secs(10), handle.wait_active_seeding())
        .await
        .unwrap();
    assert!(done.is_active_seeding());
    restored.command(Command::Pause { id }).await.unwrap();
    restored
        .command(priority(FilePriority::Normal))
        .await
        .unwrap();
    // The edit invalidates the old sidecar-backed verdict. Wait for the paused recheck
    // before testing that a newer durable checkpoint overrides stale list counters.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let stats = handle.stats();
            if stats.state == nt_session::TorrentState::Paused
                && stats.verified_bytes == u64::from(PIECE)
                && stats.wanted_bytes == u64::from(PIECE) + 7
            {
                break;
            }
            assert!(handle.changed().await, "torrent stopped during the recheck");
        }
    })
    .await
    .unwrap();
    restored.stop().await;

    // Load the list from before the selection change with its newer resume record.
    let mut restored = session_actor().await;
    restored.restore(complete_list, false).await.unwrap();
    restored.outputs.initialize_index().unwrap();
    restored.start_restored(0).await;
    assert_paused_progress(&mut restored, u64::from(PIECE) + 7);
    restored.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resume_then_manual_pause_during_move_clears_the_seeding_goal_stop() {
    let work = tempfile::tempdir().unwrap();
    let gate = Arc::new(nt_session::MoveGate::default());
    let _open = OpenOnDrop(Arc::clone(&gate));
    let mut actor = offline_actor_with(work.path().join("state"), Some(Arc::clone(&gate))).await;
    let (id, _) = add_seeding(&mut actor, work.path(), 24).await;
    actor
        .command(Command::SetSeedingGoals {
            id,
            goals: SeedingGoals {
                ratio_milli: Some(0),
                ..SeedingGoals::default()
            },
        })
        .await
        .unwrap();
    let mut handle = actor.running_handle(0).unwrap().clone();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !handle.stats().seeding_goal_reached {
            assert!(handle.changed().await);
        }
    })
    .await
    .unwrap();
    actor.publish_command_effects();
    assert!(actor.entries[0].seeding_goal_reached);

    let (tx, rx) = oneshot::channel();
    actor
        .handle(Msg::Command(
            Command::MoveStorage {
                id,
                save_path: work.path().join("moved"),
            },
            tx,
        ))
        .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while !gate.reached() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    actor.command(Command::Resume { id }).await.unwrap();
    actor.publish_command_effects();
    actor.command(Command::Pause { id }).await.unwrap();
    actor.publish_command_effects();
    gate.open();
    await_command_reply(&mut actor, rx).await.unwrap();
    let row = &actor.shared.snapshot_with_status().0.torrents[&id].row;
    assert_eq!(row.state, nt_api::snapshot::TorrentState::Paused);
    assert!(!row.seeding_goal_reached);
    assert!(!handle.stats().seeding_goal_reached);
    actor.stop().await;
}

#[tokio::test]
async fn file_priority_changes_during_move_return_busy_and_allow_shutdown() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let gate = Arc::new(nt_session::MoveGate::default());
    let _open = OpenOnDrop(Arc::clone(&gate));
    let mut actor = offline_actor_with(state.clone(), Some(Arc::clone(&gate))).await;
    let (id, _) = add_seeding(&mut actor, work.path(), 21).await;
    let dst = work.path().join("dst");
    let (tx, rx) = mpsc::channel(8);
    let mut task = tokio::spawn(actor.run(rx));
    let (move_tx, move_rx) = oneshot::channel();
    tx.send(
        Msg::Command(
            Command::MoveStorage {
                id,
                save_path: dst.clone(),
            },
            move_tx,
        )
        .into(),
    )
    .await
    .unwrap();
    let timeout = Duration::from_secs(10);
    tokio::time::timeout(timeout, async {
        while !gate.reached() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the move did not reach the relocation gate");

    for command in [
        Command::SetFilePriority {
            id,
            file_index: FileIndex(0),
            priority: FilePriority::High,
        },
        Command::SetFilePriorities {
            id,
            files: vec![(FileIndex(1), FilePriority::Skip)],
        },
    ] {
        let (reply_tx, reply_rx) = oneshot::channel();
        tx.send(Msg::Command(command, reply_tx).into())
            .await
            .unwrap();
        let result = tokio::time::timeout(timeout, reply_rx)
            .await
            .expect("the priority change waited for the move")
            .unwrap();
        assert_eq!(result.unwrap_err().code, CommandErrorCode::Busy);
    }

    gate.open();
    let result = tokio::time::timeout(timeout, move_rx)
        .await
        .expect("the move did not settle")
        .unwrap();
    assert_eq!(result.unwrap(), CommandOutcome::Accepted);
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    tx.send(Msg::Shutdown(shutdown_tx).into()).await.unwrap();
    tokio::time::timeout(timeout, async {
        shutdown_rx.await.unwrap();
        (&mut task).await.unwrap();
    })
    .await
    .expect("the engine did not shut down");
    assert_eq!(load_state(&state).unwrap().torrents[0].save_path, dst);
}

/// `Remove { delete_files }` while the files are being relocated waits for the move and then
/// deletes them where they ended up (the new directory), not by name under the old one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removing_during_a_move_deletes_the_files_under_the_new_root() {
    let work = tempfile::tempdir().unwrap();
    let gate = Arc::new(nt_session::MoveGate::default());
    let _open = OpenOnDrop(Arc::clone(&gate));
    let mut actor = offline_actor_with(work.path().join("state"), Some(Arc::clone(&gate))).await;
    let (id, src) = add_seeding(&mut actor, work.path(), 21).await;
    let dst = work.path().join("dst");

    let (mtx, mrx) = oneshot::channel();
    actor
        .handle(Msg::Command(
            Command::MoveStorage {
                id,
                save_path: dst.clone(),
            },
            mtx,
        ))
        .await;
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !gate.reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "the move never started"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let (tx, rx) = oneshot::channel();
    actor
        .handle(Msg::Command(
            Command::MoveStorage {
                id,
                save_path: work.path().join("another-dst"),
            },
            tx,
        ))
        .await;
    assert_eq!(rx.await.unwrap().unwrap_err().code, CommandErrorCode::Busy);
    assert!(actor.entries[actor.require(id).unwrap()].moving);

    let (rtx, mut rrx) = oneshot::channel();
    tokio::time::timeout(
        Duration::from_secs(2),
        actor.handle(Msg::Command(
            Command::Remove {
                id,
                delete_files: true,
            },
            rtx,
        )),
    )
    .await
    .expect("a removal must wait for the move, not stop the torrent under it");
    assert!(rrx.try_recv().is_err(), "removed before the move settled");
    assert!(actor.find(id).is_some());

    gate.open();
    await_command_reply(&mut actor, mrx).await.unwrap();
    await_command_reply(&mut actor, rrx).await.unwrap();
    settle_removals(&mut actor).await;
    assert!(actor.find(id).is_none());
    assert_eq!(count_files(&dst), 0, "the moved payload is deleted");
    assert_eq!(count_files(&src), 0);
    actor.stop().await;
}

async fn await_command_reply(
    actor: &mut Actor,
    mut reply: oneshot::Receiver<CommandResult>,
) -> CommandResult {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            tokio::select! {
                reply = &mut reply => return reply.unwrap(),
                Some(done) = actor.moves_rx.recv() => actor.on_move_done(done).await,
                Some(done) = actor.removal_preparations.join_next_with_id() => actor.on_removal_prepared(done).await,
            }
        }
    })
    .await
    .expect("command did not finish")
}

/// Builds two torrents with seeded payloads (each in its own source directory) and adds both.
async fn add_two_seeded(
    actor: &mut Actor,
    work: &Path,
) -> ([(TorrentId, PathBuf, Vec<u8>); 2], PathBuf) {
    let mut out = Vec::new();
    for (seed, name) in [(31, "first"), (32, "second")] {
        let src = work.join(format!("src-{name}"));
        fs::create_dir(&src).unwrap();
        let built = data::build(&src, name, &Layout::uniform(3, 100_000), 16 * 1024, seed).unwrap();
        let CommandOutcome::Added { id } = actor
            .command(Command::AddTorrent {
                root_name: None,
                path_mappings: Vec::new(),
                source: MetainfoSource::Bytes(built.torrent.clone()),
                incomplete_path: None,
                save_path: src.clone(),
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
        let handle = actor.entries.last_mut().unwrap().handle.as_mut().unwrap();
        let stats = tokio::time::timeout(Duration::from_secs(20), handle.wait_complete())
            .await
            .unwrap();
        assert!(stats.is_durable_complete());
        out.push((id, src, built.torrent));
    }
    let [a, b]: [_; 2] = out.try_into().unwrap();
    let first_payload = a.1.join("first");
    ([a, b], first_payload)
}

async fn add_paused(actor: &mut Actor, torrent: &[u8], save_path: &Path) -> CommandResult {
    actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(torrent.to_vec()),
            incomplete_path: None,
            save_path: save_path.to_path_buf(),
            paused: true,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
}

fn gate_removals(actor: &mut Actor) -> Arc<tokio::sync::Semaphore> {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    actor.removal_gate = Some(Arc::clone(&gate));
    gate
}

#[test]
fn pending_deletion_survives_a_crash_after_the_library_save() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let save_path = work.path().join("downloads");
    let payload = save_path.join("shared/nested/file");
    fs::create_dir_all(payload.parent().unwrap()).unwrap();
    fs::write(&payload, b"torrent data").unwrap();
    let unrelated = save_path.join("unrelated");
    fs::write(&unrelated, b"keep").unwrap();

    // Drop the first runtime with the removal still behind its gate. There is
    // no orderly shutdown, and the restarted actor only has the on-disk state.
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let id = runtime().block_on(async {
        let mut actor = offline_actor(state.clone()).await;
        let id = add(&mut actor, &save_path, &[&["nested", "file"]]).await;
        let _gate = gate_removals(&mut actor);
        actor
            .command(Command::Remove {
                id,
                delete_files: true,
            })
            .await
            .unwrap();
        let saved = load_state(&state).unwrap();
        assert!(saved.torrents.is_empty());
        assert_eq!(saved.pending_deletes.len(), 1);
        assert_eq!(saved.pending_deletes[0].id, id);
        assert!(payload.exists());
        id
    });

    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        assert!(actor.find(id).is_none());
        let done = next_removal_done(&mut actor).await;
        actor.on_removals_ready(done).await;
        assert!(!payload.exists());
        assert!(!save_path.join("shared").exists());
        assert_eq!(fs::read(unrelated).unwrap(), b"keep");
        assert!(load_state(&state).unwrap().pending_deletes.is_empty());
        assert_eq!(fs::read_dir(state.join(TORRENT_DIR)).unwrap().count(), 0);
        actor.stop().await;
    });
}

#[tokio::test]
async fn failed_deletion_waits_for_the_next_start_to_retry() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let save_path = work.path().join("downloads");
    let content = save_path.join("shared");
    fs::create_dir_all(&content).unwrap();
    let blocked = content.join("blocked");
    fs::write(&blocked, b"torrent data").unwrap();
    fs::write(content.join("already-removed"), b"torrent data").unwrap();
    let mut actor = offline_actor(state.clone()).await;
    let id = add(
        &mut actor,
        &save_path,
        &[&["blocked"], &["already-removed"]],
    )
    .await;
    actor.command(Command::Pause { id }).await.unwrap();
    let gate = gate_removals(&mut actor);
    actor
        .command(Command::Remove {
            id,
            delete_files: true,
        })
        .await
        .unwrap();
    fs::rename(&blocked, work.path().join("original")).unwrap();
    fs::create_dir(&blocked).unwrap();
    fs::write(blocked.join("unrelated"), b"keep").unwrap();
    gate.add_permits(1);
    settle_removals(&mut actor).await;
    assert_eq!(fs::read(blocked.join("unrelated")).unwrap(), b"keep");
    assert!(!content.join("already-removed").exists());
    let saved = load_state(&state).unwrap();
    let [pending] = saved.pending_deletes.as_slice() else {
        panic!("expected a pending removal");
    };
    let kept = fs::read(pending.metadata_path(&state).unwrap()).unwrap();
    assert_eq!(
        add_paused(&mut actor, &kept, &save_path)
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::Busy
    );
    assert!(
        std::iter::from_fn(|| actor.alerts.pop())
            .any(|alert| matches!(alert, Alert::TorrentError { id: failed, .. } if failed == id))
    );

    fs::remove_dir_all(&blocked).unwrap();
    fs::write(&blocked, b"torrent data").unwrap();
    actor.on_tick().await;
    assert!(actor.removing.is_empty());
    assert!(actor.removals_rx.try_recv().is_err());
    assert!(blocked.exists());
    actor.stop().await;
    drop(actor);

    let mut restarted = start_goals_actor(&state, None).await;
    settle_removals(&mut restarted).await;
    restarted.on_tick().await;
    assert_eq!(fs::read(&blocked).unwrap(), b"torrent data");
    assert_eq!(load_state(&state).unwrap().pending_deletes.len(), 1);
    restarted.stop().await;
}

#[test]
fn pending_magnet_deletion_keeps_the_verified_layout_without_the_session_cache() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let built = data::build(
        work.path(),
        "magnet",
        &Layout::uniform(1, 100),
        16 * 1024,
        27,
    )
    .unwrap();
    let payload = work.path().join("magnet");
    let meta = Arc::new(Metainfo::from_bytes(&built.torrent).unwrap());
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };

    runtime().block_on(async {
        let mut actor = offline_actor(state.clone()).await;
        let CommandOutcome::Added { id } = actor
            .command(Command::AddMagnet {
                uri: format!("magnet:?xt=urn:btih:{}", meta.info_hash.wire_id()),
                incomplete_path: None,
                save_path: work.path().to_path_buf(),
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
        // Simulate the output being reserved just before the handle can publish
        // the verified metainfo or the session can save its cache.
        actor
            .outputs
            .adopt(id, &meta, actor.entries[0].storage_path())
            .unwrap();
        let _gate = gate_removals(&mut actor);
        actor
            .command(Command::Remove {
                id,
                delete_files: true,
            })
            .await
            .unwrap();
        assert!(payload.exists());
        let saved = load_state(&state).unwrap();
        assert!(saved.pending_deletes[0].info_dictionary);
        assert!(
            saved.pending_deletes[0]
                .metadata_path(&state)
                .unwrap()
                .exists()
        );
    });

    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        settle_removals(&mut actor).await;
        actor.on_tick().await;
        assert_eq!(count_files(&payload), 0);
        assert!(payload.is_dir());
        assert!(load_state(&state).unwrap().pending_deletes.is_empty());
        actor.stop().await;
    });
}

/// A removal with its files whose shutdown is slow answers at once; the torrent is gone from
/// the snapshot and the stored list, the actor keeps serving other commands and publishing,
/// the payload goes once the background task finishes, and adding the same torrent again
/// while it runs is refused as busy (the new record and files would be deleted under it).
#[tokio::test]
async fn a_removal_with_files_does_not_block_the_actor() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = offline_actor(state.clone()).await;
    let ([(first, src, torrent), (second, ..)], payload) =
        add_two_seeded(&mut actor, work.path()).await;
    assert!(payload.exists());
    let gate = gate_removals(&mut actor);

    let (rtx, rrx) = oneshot::channel();
    tokio::time::timeout(
        Duration::from_secs(5),
        actor.handle(Msg::Command(
            Command::Remove {
                id: first,
                delete_files: true,
            },
            rtx,
        )),
    )
    .await
    .expect("the removal must not wait for the torrent's shutdown");
    assert!(await_command_reply(&mut actor, rrx).await.is_ok());

    // Gone at once: entries, snapshot, stored list. Nothing deleted yet; the task waits.
    let version = actor.shared.snapshot().version;
    {
        let snap = actor.shared.snapshot();
        assert!(!snap.torrents.contains_key(&first));
        assert!(snap.torrents.contains_key(&second));
    }
    assert!(actor.find(first).is_none());
    let stored = load_state(&state).unwrap();
    assert_eq!(stored.torrents.len(), 1);
    assert_eq!(stored.pending_deletes.len(), 1);
    assert_eq!(stored.pending_deletes[0].id, first);
    assert_eq!(actor.removing.len(), 1);
    assert!(payload.exists());

    // The actor still answers and publishes.
    let (dtx, drx) = oneshot::channel();
    tokio::time::timeout(
        Duration::from_secs(5),
        actor.handle_query(Query::Detail(second, true, dtx).into()),
    )
    .await
    .unwrap();
    assert!(drx.await.unwrap().is_some());
    actor
        .handle(Msg::Command(
            Command::Pause { id: second },
            oneshot::channel().0,
        ))
        .await;
    assert!(actor.shared.snapshot().version > version);

    // The same torrent again is refused until the removal is over.
    assert_eq!(
        add_paused(&mut actor, &torrent, &src)
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::Busy
    );
    assert!(actor.find(first).is_none());

    gate.add_permits(1);
    let done = next_removal_done(&mut actor).await;
    actor.on_removals_ready(done).await;
    assert!(!payload.exists());
    assert!(load_state(&state).unwrap().pending_deletes.is_empty());
    assert!(matches!(
        add_paused(&mut actor, &torrent, &src).await,
        Ok(CommandOutcome::Added { .. })
    ));
    // A removal that worked is no error alert.
    while let Some(alert) = actor.alerts.pop() {
        assert!(!matches!(alert, Alert::TorrentError { .. }), "{alert:?}");
    }
    actor.stop().await;
}

/// A different torrent with another name may be added into the same directory meanwhile; one
/// with the name of the payload being deleted may not.
#[tokio::test]
async fn adding_into_the_directory_of_a_pending_deletion_waits_only_for_the_same_name() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let ([(first, src, _), _], _) = add_two_seeded(&mut actor, work.path()).await;
    let gate = gate_removals(&mut actor);
    actor
        .command(Command::Remove {
            id: first,
            delete_files: true,
        })
        .await
        .unwrap();

    let other = data::build(
        work.path(),
        "other",
        &Layout::uniform(1, 20_000),
        16 * 1024,
        40,
    )
    .unwrap();
    let same_name = data::build(
        work.path(),
        "first",
        &Layout::uniform(1, 20_000),
        16 * 1024,
        41,
    )
    .unwrap();
    assert_eq!(
        add_paused(&mut actor, &same_name.torrent, &src)
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::Busy
    );
    assert!(matches!(
        add_paused(&mut actor, &other.torrent, &src).await,
        Ok(CommandOutcome::Added { .. })
    ));
    gate.add_permits(1);
    settle_removals(&mut actor).await;
    actor.stop().await;
}

/// Stopping the engine waits for a deletion still running, so no payload is left half-deleted.
#[tokio::test]
async fn stopping_the_engine_waits_for_a_pending_deletion() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let ([(first, ..), _], payload) = add_two_seeded(&mut actor, work.path()).await;
    let gate = gate_removals(&mut actor);
    actor
        .command(Command::Remove {
            id: first,
            delete_files: true,
        })
        .await
        .unwrap();
    assert!(payload.exists());
    assert_eq!(actor.removing.len(), 1);

    // The gate opens while the stop waits for the removal.
    let ((), ()) = tokio::join!(actor.stop(), async { gate.add_permits(1) });
    assert!(actor.removing.is_empty());
    assert!(!payload.exists());
}

/// The same torrent is busy while its removal runs, also when the new add names another
/// directory (its records in the state directory are shared); a magnet add has no name, so
/// any pending delete-files removal in its directory blocks it.
#[tokio::test]
async fn adds_that_clash_with_a_pending_removal_are_busy() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let ([(first, src, torrent), (_, other_src, _)], _) =
        add_two_seeded(&mut actor, work.path()).await;
    let gate = gate_removals(&mut actor);
    actor
        .command(Command::Remove {
            id: first,
            delete_files: true,
        })
        .await
        .unwrap();

    let elsewhere = work.path().join("elsewhere");
    assert_eq!(
        add_paused(&mut actor, &torrent, &elsewhere)
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::Busy
    );
    let magnet = |hash: &str, dir: &Path| {
        let uri = format!("magnet:?xt=urn:btih:{hash}");
        (uri, dir.to_path_buf())
    };
    let (uri, dir) = magnet(&"ab".repeat(20), &src);
    let add = |uri: String, save_path: PathBuf| Command::AddMagnet {
        uri,
        incomplete_path: None,
        save_path,
        paused: true,
        preallocation: None,
        select_files_before_download: false,
        file_priorities: Vec::new(),
        labels: Vec::new(),
    };
    assert_eq!(
        actor.command(add(uri, dir)).await.unwrap_err().code,
        CommandErrorCode::Busy
    );
    // Another directory is free.
    let (uri, dir) = magnet(&"cd".repeat(20), &other_src);
    assert!(actor.command(add(uri, dir)).await.is_ok());
    gate.add_permits(1);
    settle_removals(&mut actor).await;
    actor.stop().await;
}

/// A removal task that dies still reports, so nothing waits for it and the user hears of it.
#[tokio::test]
async fn a_removal_task_that_panics_is_reported_and_unblocks() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let ([(first, ..), _], _) = add_two_seeded(&mut actor, work.path()).await;
    let gate = gate_removals(&mut actor);
    gate.close();
    actor
        .command(Command::Remove {
            id: first,
            delete_files: true,
        })
        .await
        .unwrap();
    settle_removals(&mut actor).await;
    let mut seen = Vec::new();
    while let Some(alert) = actor.alerts.pop() {
        seen.push(alert);
    }
    assert!(matches!(
        seen.last(),
        Some(Alert::TorrentError { id, .. }) if *id == first
    ));
    // Stopping does not wait out the bound for it.
    tokio::time::timeout(Duration::from_secs(10), actor.stop())
        .await
        .unwrap();
}

/// A deletion that fails is an error alert after `TorrentRemoved`; the removal is over.
#[cfg(unix)]
#[tokio::test]
async fn a_failing_deletion_raises_an_error_alert_after_removed() {
    use std::os::unix::fs::PermissionsExt;

    fn chmod_tree(dir: &Path, mode: u32) {
        for e in fs::read_dir(dir).unwrap().flatten() {
            if e.path().is_dir() {
                chmod_tree(&e.path(), mode);
            }
        }
        fs::set_permissions(dir, fs::Permissions::from_mode(mode)).unwrap();
    }

    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let ([(first, ..), _], payload) = add_two_seeded(&mut actor, work.path()).await;
    // Stop the torrent so nothing writes while the directories are read-only.
    actor.command(Command::Pause { id: first }).await.unwrap();
    chmod_tree(&payload, 0o555);
    if fs::File::create(payload.join("probe")).is_ok() {
        // Running as root: permissions do not apply.
        chmod_tree(&payload, 0o755);
        actor.stop().await;
        return;
    }
    while actor.alerts.pop().is_some() {}
    actor
        .command(Command::Remove {
            id: first,
            delete_files: true,
        })
        .await
        .unwrap();
    settle_removals(&mut actor).await;
    let mut seen = Vec::new();
    while let Some(alert) = actor.alerts.pop() {
        seen.push(alert);
    }
    let removed = seen
        .iter()
        .position(|a| matches!(a, Alert::TorrentRemoved { id } if *id == first))
        .expect("TorrentRemoved");
    let error = seen
        .iter()
        .position(|a| matches!(a, Alert::TorrentError { id, code } if *id == first && *code == CommandErrorCode::Io))
        .expect("TorrentError");
    assert!(removed < error, "{seen:?}");
    chmod_tree(&payload, 0o755);
    actor.stop().await;
}

#[tokio::test]
async fn actor_settings_patch_uses_the_latest_limits_and_seeding_goals() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddMagnet {
            uri: format!("magnet:?xt=urn:btih:{}", "2a".repeat(20)),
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
        panic!("expected a paused torrent");
    };

    actor
        .command(Command::SetLimits {
            scope: LimitScope::Torrent { id },
            limits: Limits {
                download: Some(1234),
                upload: None,
            },
        })
        .await
        .unwrap();
    actor
        .command(Command::SetSeedingGoals {
            id,
            goals: SeedingGoals {
                ratio_milli: Some(1200),
                seed_time_secs: Some(437),
                ..SeedingGoals::default()
            },
        })
        .await
        .unwrap();
    let (tx, rx) = oneshot::channel();
    actor
        .handle(Msg::EditTorrentSettings(
            id,
            Box::new(|mut limits, goals| {
                limits.upload = Some(8192);
                crate::TorrentSettingsUpdate {
                    limits: Some(limits),
                    seeding_goals: Some(Some(SeedingGoals {
                        ratio_milli: None,
                        seed_time_secs: goals.seed_time_secs,
                        action_on_reach: goals.action_on_reach,
                        ..SeedingGoals::default()
                    })),
                }
            }),
            tx,
        ))
        .await;

    assert_eq!(rx.await.unwrap().unwrap().download, Some(1234));
    let settings = settings_detail(&mut actor, id).await;
    assert_eq!(
        settings.limits,
        Limits {
            download: Some(1234),
            upload: Some(8192)
        }
    );
    assert_eq!(settings.seeding_goals.ratio_milli, None);
    assert_eq!(settings.seeding_goals.seed_time_secs, Some(437));
    actor.stop().await;
}

#[tokio::test]
async fn saved_tracker_override_still_requires_live_confirmation_on_retry() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = offline_actor(state.clone()).await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddMagnet {
            uri: format!("magnet:?xt=urn:btih:{}", "2a".repeat(20)),
            incomplete_path: None,
            save_path: work.path().join("downloads"),
            paused: false,
            preallocation: None,
            select_files_before_download: false,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected a live magnet");
    };
    // Keep the handle in the entry while its actor stops, so no live reply is possible.
    actor.entries[0].handle.as_ref().unwrap().shutdown().await;
    let tiers = vec![vec!["https://updated.example/announce".to_owned()]];
    let original = actor.entries[0].tracker_revision;
    let replace = |revision| Command::ReplaceTrackers {
        id,
        tiers: tiers.clone(),
        if_current: Some(revision),
    };
    let error = actor.command(replace(original)).await.unwrap_err();
    assert_eq!(error.code, CommandErrorCode::InvalidState);
    let saved_revision = actor.entries[0].tracker_revision;
    assert_ne!(saved_revision, original);
    assert_eq!(
        load_state(&state).unwrap().torrents[0]
            .tracker_override
            .as_ref(),
        Some(&tiers)
    );

    let error = actor.command(replace(saved_revision)).await.unwrap_err();
    assert_eq!(error.code, CommandErrorCode::InvalidState);
    assert_eq!(actor.entries[0].tracker_revision, saved_revision);
    actor.stop().await;
}

#[tokio::test]
async fn tracker_overrides_are_live_and_survive_restart_for_files_and_magnets() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let file_dir = work.path().join("file");
    let magnet_dir = work.path().join("magnet");
    let file = data::build(
        &file_dir,
        "tracker-edit",
        &Layout::uniform(1, 100),
        16 * 1024,
        7,
    )
    .unwrap();
    let meta = Metainfo::from_bytes(&file.torrent).unwrap();
    let original = vec![vec!["https://original.example/announce".to_owned()]];
    let tiers = vec![
        vec![
            "https://first.example/announce".to_owned(),
            "https://backup.example/announce".to_owned(),
        ],
        vec!["udp://second.example:6969/announce".to_owned()],
    ];
    let mut actor = offline_actor(state.clone()).await;
    let CommandOutcome::Added { id: file } = actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(torrent_file_bytes(&meta, &original, &[])),
            incomplete_path: None,
            save_path: file_dir,
            paused: false,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected torrent id")
    };
    let CommandOutcome::Added { id: magnet } = actor.command(Command::AddMagnet {
        uri: "magnet:?xt=urn:btih:1111111111111111111111111111111111111111&tr=https%3A%2F%2Fmagnet.example%2Fannounce".into(),
        incomplete_path: None,
        save_path: magnet_dir,
        paused: true,
        preallocation: None,
        select_files_before_download: false,
        file_priorities: Vec::new(),
        labels: Vec::new(),
    }).await.unwrap() else { panic!("expected magnet id") };
    let replace = |id, tiers, if_current| Command::ReplaceTrackers {
        id,
        tiers,
        if_current,
    };

    assert_eq!(actor.entries[0].detail(false).trackers, original);
    let original_revision = actor.entries[0].detail(false).tracker_revision;
    assert!(!actor.entries[1].detail(false).trackers.is_empty());
    assert!(!actor.entries[1].detail(false).has_metadata);
    actor
        .command(replace(file, tiers.clone(), Some(original_revision)))
        .await
        .unwrap();
    actor
        .command(replace(magnet, Vec::new(), None))
        .await
        .unwrap();
    let conflict = actor
        .command(replace(file, Vec::new(), Some(original_revision)))
        .await
        .unwrap_err();
    assert_eq!(conflict.code, CommandErrorCode::InvalidState);
    let invalid = actor
        .command(replace(
            file,
            vec![vec!["udp://missing-port.example/announce".into()]],
            None,
        ))
        .await
        .unwrap_err();
    assert_eq!(invalid.code, CommandErrorCode::InvalidInput);
    let parts = nt_api::command::DetailParts {
        trackers: true,
        ..Default::default()
    };
    let table = |detail: nt_api::snapshot::TorrentDetail| {
        detail
            .trackers
            .into_iter()
            .map(|row| (row.tier, row.url))
            .collect::<Vec<_>>()
    };
    let expected = vec![
        (0, tiers[0][0].clone()),
        (0, tiers[0][1].clone()),
        (1, tiers[1][0].clone()),
    ];
    assert_eq!(
        table(actor.torrent_detail(file, parts, 0).await.unwrap().0),
        expected
    );
    assert_eq!(actor.entries[0].detail(false).trackers, tiers);
    assert!(actor.entries[1].detail(false).trackers.is_empty());

    actor.stop().await;
    drop(actor);
    let mut restored = offline_actor(state.clone()).await;
    let saved = load_state(&state).unwrap();
    assert_eq!(saved.torrents[0].tracker_override.as_ref(), Some(&tiers));
    assert_eq!(saved.torrents[1].tracker_override, Some(Vec::new()));
    for torrent in saved.torrents {
        restored.restore(torrent, false).await.unwrap();
    }
    restored.outputs.initialize_index().unwrap();
    restored.start_restored(0).await;
    assert_eq!(
        table(restored.torrent_detail(file, parts, 0).await.unwrap().0),
        expected
    );
    assert_eq!(restored.entries[0].detail(false).trackers, tiers);
    assert!(restored.entries[1].detail(false).trackers.is_empty());
    assert_ne!(
        restored.entries[0].detail(false).tracker_revision,
        original_revision
    );
    restored
        .command(Command::Resume { id: magnet })
        .await
        .unwrap();
    assert!(
        restored
            .torrent_detail(magnet, parts, 0)
            .await
            .unwrap()
            .0
            .trackers
            .is_empty()
    );
    restored.stop().await;
}

#[tokio::test]
async fn playback_open_never_resumes_a_paused_moving_or_failed_entry() {
    use nt_api::read::{ReadError, ReadMode};

    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let built = data::build(work.path(), "reader", &Layout::uniform(1, 100), 16384, 15).unwrap();
    let CommandOutcome::Added { id } = actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent),
            save_path: work.path().to_owned(),
            incomplete_path: None,
            paused: true,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    let playback = ReadMode::Playback {
        bytes_per_sec: std::num::NonZeroU64::MIN,
    };

    let open = actor.admit_reader(id, FileIndex(0), playback).unwrap();
    let request = crate::readers::ResumeReader {
        id,
        entry: open.lifetime.removed.clone(),
        actor: None,
        order: open.playback.unwrap().1,
        opening: true,
    };
    actor.entries[0].moving = true;
    assert_eq!(
        actor.admit_reader(id, FileIndex(0), playback).err(),
        Some(ReadError::Busy)
    );
    assert_eq!(
        actor.resume_reader(request.clone()).await.unwrap_err(),
        ReadError::Busy
    );
    actor.entries[0].moving = false;
    actor.entries[0].error = Some("test storage error".into());
    assert_eq!(
        actor.admit_reader(id, FileIndex(0), playback).err(),
        Some(ReadError::StorageUnavailable)
    );
    assert_eq!(
        actor.resume_reader(request).await.unwrap_err(),
        ReadError::StorageUnavailable
    );
    assert!(actor.entries[0].paused);
    assert!(actor.entries[0].handle.is_none());
    actor.stop().await;
}
