use std::sync::atomic::{AtomicUsize, Ordering};

use nt_session::{SessionConfig, UtpPolicy};

use super::*;

const WATCHDOG: Duration = Duration::from_secs(10);

async fn prepare<T: Send + 'static>(
    work: impl IntoIterator<Item = (usize, bool, impl Future<Output = T> + Send + 'static)>,
    slots: usize,
    large_slots: usize,
) -> BTreeMap<usize, Preparation<T>> {
    let mut jobs = Preparations::new(work, slots, large_slots);
    let mut results = BTreeMap::new();
    while let Some((index, prepared)) = jobs.next().await {
        results.insert(index, prepared);
    }
    results
}

fn config(state: &Path) -> SessionConfig {
    SessionConfig {
        state_dir: Some(state.to_path_buf()),
        listen_addr: None,
        utp: UtpPolicy::Disabled,
        enable_dht: false,
        enable_trackers: false,
        enable_portmap: false,
        ..SessionConfig::default()
    }
}

async fn actor(state: &Path) -> Actor {
    Actor::start(
        state.to_owned(),
        config(state),
        128,
        Arc::new(Shared::default()),
    )
    .await
    .unwrap()
}

fn torrent(name: &str, digest: u8) -> Vec<u8> {
    let mut bytes = format!(
        "d4:infod6:lengthi1e4:name{}:{name}12:piece lengthi16384e6:pieces20:",
        name.len()
    )
    .into_bytes();
    bytes.extend([digest; 20]);
    bytes.extend(b"ee");
    bytes
}

async fn add_paused(actor: &mut Actor, root: &Path, index: usize) {
    add_paused_bytes(
        actor,
        root,
        torrent(&format!("file-{index}.part"), index as u8),
    )
    .await;
}

async fn add_paused_bytes(actor: &mut Actor, root: &Path, bytes: Vec<u8>) {
    actor
        .command_scoped(
            Command::AddTorrent {
                source: MetainfoSource::Bytes(bytes),
                root_name: None,
                path_mappings: Vec::new(),
                incomplete_path: None,
                save_path: root.to_owned(),
                paused: true,
                preallocation: Some(Preallocation::None),
                file_priorities: Vec::new(),
                labels: Vec::new(),
            },
            None,
            false,
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn slow_large_preparations_do_not_block_small_backlog() {
    let large_gate = Arc::new(tokio::sync::Semaphore::new(0));
    let large_started = Arc::new(AtomicUsize::new(0));
    let small_finished = Arc::new(AtomicUsize::new(0));
    let (progress, mut events) = mpsc::unbounded_channel();
    let work = (0..35).map(|index| {
        let large = index < 3;
        let gate = Arc::clone(&large_gate);
        let started = Arc::clone(&large_started);
        let finished = Arc::clone(&small_finished);
        let progress = progress.clone();
        (index, large, async move {
            if large {
                started.fetch_add(1, Ordering::SeqCst);
                progress.send(()).unwrap();
                gate.acquire().await.unwrap().forget();
            } else {
                finished.fetch_add(1, Ordering::SeqCst);
                progress.send(()).unwrap();
            }
            index
        })
    });
    let task = tokio::spawn(prepare(
        work.collect::<Vec<_>>(),
        PREPARATIONS,
        LARGE_PREPARATIONS,
    ));
    tokio::time::timeout(WATCHDOG, async {
        while small_finished.load(Ordering::SeqCst) != 32
            || large_started.load(Ordering::SeqCst) != LARGE_PREPARATIONS
        {
            events.recv().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(large_started.load(Ordering::SeqCst), 2);
    assert!(!task.is_finished());
    large_gate.add_permits(3);
    let results = task.await.unwrap();
    assert_eq!(results.len(), 35);
    for (index, preparation) in results {
        assert_eq!(preparation.result.unwrap(), index);
    }
}

#[tokio::test]
async fn worker_failure_and_panic_preserve_later_results() {
    let results = prepare(
        (0..12).map(|index| {
            (index, false, async move {
                assert_ne!(index, 2, "injected preparation panic");
                if index == 4 {
                    Err("injected binding failure")
                } else {
                    Ok(index)
                }
            })
        }),
        PREPARATIONS,
        LARGE_PREPARATIONS,
    )
    .await;
    assert_eq!(results.len(), 12);
    assert!(results[&2].result.as_ref().unwrap_err().is_panic());
    assert_eq!(
        results[&4].result.as_ref().unwrap(),
        &Err("injected binding failure")
    );
    assert_eq!(results[&11].result.as_ref().unwrap(), &Ok(11));
}

#[tokio::test]
async fn dropped_preparation_releases_storage_without_payload_io() {
    let temp = tempfile::tempdir_in("/tmp/opencode").unwrap();
    let mut actor = actor(&temp.path().join("state")).await;
    let root = temp.path().join("payload");
    add_paused(&mut actor, &root, 1).await;
    actor.entries[0].paused = false;
    let Prepared { mut handle, start } = actor.prepare_restored(0).await.unwrap();
    assert!(!root.join("file-1.part").exists());
    assert!(handle.queue_position().is_none());
    drop(start);
    tokio::time::timeout(WATCHDOG, async { while handle.changed().await {} })
        .await
        .unwrap();
    let Prepared { handle, start } = actor.prepare_restored(0).await.unwrap();
    // Explicit shutdown also cancels a gate without waiting for it to open.
    tokio::time::timeout(WATCHDOG, handle.shutdown())
        .await
        .unwrap();
    drop(start);
    assert!(!root.join("file-1.part").exists());
    actor.stop().await;
}

#[tokio::test]
async fn cancelling_preparation_batch_releases_completed_reservations() {
    let temp = tempfile::tempdir_in("/tmp/opencode").unwrap();
    let mut actor = actor(&temp.path().join("state")).await;
    let root = temp.path().join("payload");
    for index in 0..3 {
        add_paused(&mut actor, &root, index).await;
        actor.entries[index].paused = false;
    }
    let hashes: Vec<_> = actor
        .entries
        .iter()
        .map(|entry| entry.meta.as_ref().unwrap().info_hash.wire_id())
        .collect();
    let order = actor.session.reserve_restored_torrent_order(&hashes);
    let work = (0..3).map(|index| (index, false, actor.prepare_restored(index)));
    let mut preparations = Preparations::new(work, PREPARATIONS, LARGE_PREPARATIONS);
    let (_, prepared) = preparations.next().await.unwrap();
    let Prepared { mut handle, start } = prepared.result.unwrap().unwrap();
    // Cancel with one result held by the caller and others either ready in
    // the JoinSet or still binding. All unopened gates must be dropped.
    drop(preparations);
    drop(order);
    drop(start);
    tokio::time::timeout(WATCHDOG, async {
        while handle.changed().await {}
        while hashes
            .iter()
            .any(|hash| actor.session.has_output_reservation(*hash))
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    actor.start_restored_library().await;
    assert!(actor.entries.iter().all(|entry| entry.handle.is_some()));
    actor.stop().await;
}

#[tokio::test]
async fn cancelling_one_shared_read_only_preparation_keeps_the_other_claim() {
    let temp = tempfile::tempdir_in("/tmp/opencode").unwrap();
    let mut actor = actor(&temp.path().join("state")).await;
    let root = temp.path().join("payload");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("shared.part"), b"x").unwrap();
    let bytes = |source: u8| {
        let mut bytes =
            b"d4:infod6:lengthi1e4:name11:shared.part12:piece lengthi16384e6:pieces20:".to_vec();
        bytes.extend(nt_hash::sha1(b"x").0);
        bytes.extend(b"6:source1:");
        bytes.push(source);
        bytes.extend(b"ee");
        bytes
    };
    for source in *b"ab" {
        actor
            .command_scoped(
                Command::AddSeed {
                    source: MetainfoSource::Bytes(bytes(source)),
                    root_name: None,
                    path_mappings: Vec::new(),
                    save_path: root.clone(),
                    paused: true,
                    labels: Vec::new(),
                },
                None,
                false,
            )
            .await
            .unwrap();
    }
    let (first, second) = tokio::join!(actor.prepare_restored(0), actor.prepare_restored(1));
    let Prepared { mut handle, start } = first.unwrap();
    let second = second.unwrap();
    drop(start);
    tokio::time::timeout(WATCHDOG, async { while handle.changed().await {} })
        .await
        .unwrap();
    let meta = Arc::new(Metainfo::from_bytes(&bytes(b'c')).unwrap());
    let (start, gate) = oneshot::channel();
    let rejected = actor
        .session
        .add_shared_torrent_gated(Arc::clone(&meta), &root, AddTorrentOptions::default(), gate)
        .await;
    assert!(matches!(
        rejected,
        Err(AddTorrentError::PathConflict { .. })
    ));
    drop(start);
    let Prepared { mut handle, start } = second;
    drop(start);
    tokio::time::timeout(WATCHDOG, async { while handle.changed().await {} })
        .await
        .unwrap();
    let (start, gate) = oneshot::channel();
    let mut handle = actor
        .session
        .add_shared_torrent_gated(meta, &root, AddTorrentOptions::default(), gate)
        .await
        .unwrap();
    drop(start);
    tokio::time::timeout(WATCHDOG, async { while handle.changed().await {} })
        .await
        .unwrap();
    assert_eq!(std::fs::read(root.join("shared.part")).unwrap(), b"x");
    assert!(!root.join("shared.part.part").exists());
    actor.stop().await;
}

#[tokio::test]
async fn readiness_activation_preserves_queue_order_and_isolates_binding_errors() {
    let temp = tempfile::tempdir_in("/tmp/opencode").unwrap();
    let mut actor = actor(&temp.path().join("state")).await;
    let root = temp.path().join("payload");
    for index in 0..7 {
        add_paused(&mut actor, &root, index).await;
    }
    for entry in &mut actor.entries {
        entry.paused = false;
        entry.sequential_override = Some(true);
    }
    actor.entries[2].file_priorities = vec![(FileIndex(999), FilePriority::Normal)];
    actor.entries[4].paused = true;
    actor.start_restored_library().await;
    assert!(actor.entries[2].error.is_some());
    assert!(actor.entries[2].handle.is_none());
    assert!(actor.entries[4].handle.is_none());
    let running = [0, 1, 3, 5, 6];
    tokio::time::timeout(WATCHDOG, async {
        loop {
            if running.iter().enumerate().all(|(position, &index)| {
                actor.entries[index]
                    .handle
                    .as_ref()
                    .unwrap()
                    .queue_position()
                    == Some(position)
            }) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    for index in running {
        assert!(
            actor.entries[index]
                .handle
                .as_ref()
                .unwrap()
                .stats()
                .sequential
        );
    }
    actor.stop().await;
}

#[tokio::test]
async fn small_torrent_checks_while_large_binding_is_blocked_then_restores_order() {
    let temp = tempfile::tempdir_in("/tmp/opencode").unwrap();
    let mut actor = actor(&temp.path().join("state")).await;
    let root = temp.path().join("payload");
    add_paused_bytes(&mut actor, &root, many_file_torrent(0, LARGE_FILES)).await;
    add_paused(&mut actor, &root, 1).await;
    for entry in &mut actor.entries {
        entry.paused = false;
    }
    let (release, blocked) = oneshot::channel();
    let (observed, observer) = oneshot::channel();
    let mut blocked = Some(blocked);
    let mut observed = Some(observed);
    let work: Vec<_> = (0..2)
        .map(|index| {
            let binding = actor.prepare_restored(index);
            let blocked = (index == 0).then(|| blocked.take().unwrap());
            let observed = (index == 1).then(|| observed.take().unwrap());
            (index, index == 0, async move {
                if let Some(blocked) = blocked {
                    // Hold a blocking worker at the binding boundary. The exact
                    // same scheduler/gates then run actual filesystem bindings.
                    tokio::task::spawn_blocking(move || blocked.blocking_recv().unwrap())
                        .await
                        .unwrap();
                }
                let prepared = binding.await?;
                if let Some(observed) = observed {
                    observed.send(prepared.handle.observe()).unwrap();
                }
                Ok(prepared)
            })
        })
        .collect();
    let task = tokio::spawn(async move {
        actor
            .activate_restored_preparations(work, Vec::new(), PREPARATIONS, LARGE_PREPARATIONS)
            .await;
        actor
    });
    let mut observer = tokio::time::timeout(WATCHDOG, observer)
        .await
        .unwrap()
        .unwrap();
    let checked = tokio::time::timeout(WATCHDOG, async {
        loop {
            if let Some(stats) = observer.poll_stats()
                && stats.state == nt_session::TorrentState::Downloading
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    let still_blocked = !task.is_finished();
    // Release before assertions, including on failure, so no worker leaks.
    release.send(()).unwrap();
    let mut actor = task.await.unwrap();
    assert!(
        checked.is_ok(),
        "small torrent did not finish its check during the large binding"
    );
    assert!(still_blocked);
    tokio::time::timeout(WATCHDOG, async {
        loop {
            if actor.entries.iter().enumerate().all(|(index, entry)| {
                entry.handle.as_ref().unwrap().queue_position() == Some(index)
            }) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    actor.stop().await;
}

#[tokio::test]
async fn invalid_move_recovery_stays_held_while_unrelated_entry_starts() {
    let temp = tempfile::tempdir_in("/tmp/opencode").unwrap();
    let mut actor = actor(&temp.path().join("state")).await;
    let root = temp.path().join("payload");
    for index in 0..2 {
        add_paused(&mut actor, &root, index).await;
        actor.entries[index].paused = false;
    }
    actor.entries[0].interrupted_move = Some(InterruptedMove {
        save_path: temp.path().join("destination"),
        save_scope: None,
        off_length_copies: BTreeMap::new(),
    });
    // A missing destination-root journal must never turn into an ordinary add.
    actor.start_restored_library().await;
    assert!(actor.entries[0].handle.is_none());
    assert_eq!(actor.entries[0].error.as_deref(), Some(UNSETTLED_MOVE));
    assert!(actor.entries[0].interrupted_move.is_some());
    assert!(actor.entries[1].handle.is_some());
    assert!(!temp.path().join("destination").exists());
    actor.stop().await;
}

#[tokio::test]
async fn persisted_move_intent_recovers_after_ready_small_torrent_activation() {
    let temp = tempfile::tempdir_in("/tmp/opencode").unwrap();
    let state = temp.path().join("state");
    let mut original = actor(&state).await;
    let root = temp.path().join("payload");
    std::fs::create_dir(&root).unwrap();
    for index in 0..2 {
        add_paused(&mut original, &root, index).await;
    }
    std::fs::write(root.join("file-0.part"), b"x").unwrap();
    let destination = temp.path().join("destination");
    std::fs::create_dir(&destination).unwrap();
    original.entries[0].interrupted_move_root =
        Some(capture_output_root(&destination, None).await.unwrap());
    original.entries[0].interrupted_move = Some(InterruptedMove {
        save_path: destination.clone(),
        save_scope: None,
        off_length_copies: BTreeMap::new(),
    });
    original.entries[1].paused = false;
    original.persist(ListSaveMode::Ordered).await;
    original.stop().await;
    drop(original);
    let mut restored = actor(&state).await;
    assert!(restored.entries[1].handle.is_some());
    tokio::time::timeout(WATCHDOG, async {
        while restored.entries[0].moving {
            let event = restored.moves_rx.recv().await.unwrap();
            restored.on_move_done(event).await;
        }
    })
    .await
    .unwrap();
    assert!(
        restored.entries[0].error.is_none(),
        "{:?}",
        restored.entries[0].error
    );
    assert_eq!(restored.entries[0].save_path, destination);
    assert!(restored.entries[0].interrupted_move.is_none());
    assert_eq!(
        std::fs::read(destination.join("file-0.part")).unwrap(),
        b"x"
    );
    assert!(!root.join("file-0.part").exists());
    assert!(restored.entries[0].paused);
    restored.stop().await;
    assert!(
        load_state(&state).unwrap().torrents[0]
            .interrupted_move
            .is_none()
    );
}

fn setting(name: &str, fallback: usize) -> usize {
    std::env::var(name).map_or(fallback, |value| value.parse().unwrap())
}

fn many_file_torrent(index: usize, files: usize) -> Vec<u8> {
    let mut bytes = b"d4:infod5:filesl".to_vec();
    for file in 0..files {
        let name = format!("file-{file}.part");
        bytes.extend(format!("d6:lengthi1e4:pathl{}:{name}ee", name.len()).bytes());
    }
    let name = format!("torrent-{index}");
    let pieces = files.div_ceil(16_384);
    bytes.extend(
        format!(
            "e4:name{}:{name}12:piece lengthi16384e6:pieces{}:",
            name.len(),
            pieces * 20
        )
        .bytes(),
    );
    bytes.extend(std::iter::repeat_n(0, pieces * 20));
    bytes.extend(b"ee");
    bytes
}

fn copy_state(source: &Path, destination: &Path) {
    std::fs::create_dir_all(destination).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let to = destination.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_state(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), to).unwrap();
        }
    }
}

/// This is the same-binary sequential preparation algorithm, not an archived
/// xav19 binary. Both arms use the real binding, gate and settings code; the
/// reference differs only in the number of binding workers.
#[tokio::test]
#[ignore = "paired restored-start benchmark; run scripts/bench-lifecycle.py"]
async fn paired_restored_start() {
    let torrents = setting("NT_BENCH_TORRENTS", 128);
    let files = setting("NT_BENCH_FILES", 8192);
    let large_files = setting("NT_BENCH_LARGE_FILES", files / 2);
    let samples = setting("NT_BENCH_SAMPLES", 15);
    let warmup = setting("NT_BENCH_WARMUP", 2);
    let seeds = setting("NT_BENCH_SEEDS", torrents * 3 / 5);
    let binding_delay_ms = setting("NT_BENCH_BIND_DELAY_MS", 0);
    assert!(torrents >= 2 && large_files > 0 && files >= large_files + torrents - 1);
    assert!(seeds <= torrents);
    let directory = std::env::var_os("NT_BENCH_DIRECTORY").expect("disk-backed fixture directory");
    let temp = tempfile::Builder::new()
        .prefix("nt-restored-start-")
        .tempdir_in(directory)
        .unwrap();
    let state = temp.path().join("fixture-state");
    let root = temp.path().join("payload");
    let mut fixture = actor(&state).await;
    let mut pieces = 0;
    for index in 0..torrents {
        let count = if index == 0 {
            large_files
        } else {
            (files - large_files) / (torrents - 1)
                + usize::from(index - 1 < (files - large_files) % (torrents - 1))
        };
        // Actual payload, correct piece hashes, then a completed durable check:
        // this arm models the fully restored production library, not missing
        // paths whose empty checks accidentally make binding look cheap.
        let built = nt_bench::data::build(
            &root,
            &format!("torrent-{index}"),
            &nt_bench::data::Layout::uniform(count, 1),
            16 * 1024,
            index as u64,
        )
        .unwrap();
        let command = if index < seeds {
            Command::AddSeed {
                source: MetainfoSource::Bytes(built.torrent),
                root_name: None,
                path_mappings: Vec::new(),
                save_path: root.clone(),
                paused: false,
                labels: Vec::new(),
            }
        } else {
            Command::AddTorrent {
                source: MetainfoSource::Bytes(built.torrent),
                root_name: None,
                path_mappings: Vec::new(),
                incomplete_path: None,
                save_path: root.clone(),
                paused: false,
                preallocation: Some(Preallocation::None),
                file_priorities: Vec::new(),
                labels: Vec::new(),
            }
        };
        fixture.command_scoped(command, None, false).await.unwrap();
        let entry = fixture.entries.last_mut().unwrap();
        entry.sequential_override = Some(true);
        entry
            .handle
            .as_ref()
            .unwrap()
            .set_sequential(true)
            .await
            .unwrap();
        let stats = tokio::time::timeout(WATCHDOG, entry.handle.as_mut().unwrap().wait_complete())
            .await
            .unwrap();
        assert!(stats.is_durable_complete(), "{stats:?}");
        pieces += stats.pieces_total;
        // Suppress automatic activation while loading each arm's engine list,
        // but retain the active-session checkpoint shape seen in production.
        // Shutdown below drains and records the still-running session actor.
        entry.paused = true;
    }
    fixture.stop().await;
    drop(fixture);
    for pair in 0..samples + warmup {
        let variants = if pair % 2 == 0 {
            ["sequential", "parallel"]
        } else {
            ["parallel", "sequential"]
        };
        for variant in variants {
            // Both arms get byte-identical queue/checkpoint/list state. Opening
            // and ownership validation remain outside this stage's timer.
            let arm_state = temp.path().join(format!("state-{pair}-{variant}"));
            copy_state(&state, &arm_state);
            let mut actor = actor(&arm_state).await;
            for entry in &mut actor.entries {
                entry.paused = false;
                entry.sequential_override = Some(true);
            }
            let (slots, large_slots) = if variant == "parallel" {
                (PREPARATIONS, LARGE_PREPARATIONS)
            } else {
                (1, 1)
            };
            let started = Instant::now();
            let (small, small_handle) = oneshot::channel::<TorrentHandle>();
            let checked = tokio::spawn(async move {
                let mut handle = small_handle.await.unwrap();
                let stats = handle.wait_complete().await;
                assert!(stats.is_durable_complete(), "{stats:?}");
                started.elapsed()
            });
            let mut small = Some(small);
            let work = (0..actor.entries.len())
                .map(|index| {
                    let binding = actor.prepare_restored(index);
                    let small = (index == 1).then(|| small.take().unwrap());
                    let large =
                        actor.entries[index].meta.as_ref().unwrap().files.len() >= LARGE_FILES;
                    (index, large, async move {
                        if index == 0 && binding_delay_ms > 0 {
                            tokio::task::spawn_blocking(move || {
                                std::thread::sleep(Duration::from_millis(binding_delay_ms as u64));
                            })
                            .await
                            .unwrap();
                        }
                        let prepared = binding.await?;
                        if let Some(small) = small {
                            small.send(prepared.handle.clone()).unwrap();
                        }
                        Ok(prepared)
                    })
                })
                .collect();
            let costs = actor
                .activate_restored_preparations(work, Vec::new(), slots, large_slots)
                .await;
            let elapsed = started.elapsed();
            assert!(actor.entries.iter().all(|entry| entry.handle.is_some()));
            let settling = Instant::now();
            for entry in &mut actor.entries {
                let stats =
                    tokio::time::timeout(WATCHDOG, entry.handle.as_mut().unwrap().wait_complete())
                        .await
                        .unwrap();
                assert!(stats.is_durable_complete(), "{stats:?}");
            }
            let check_settle = settling.elapsed();
            let small_checked = tokio::time::timeout(WATCHDOG, checked)
                .await
                .unwrap()
                .unwrap();
            if pair >= warmup {
                println!(
                    "LIFECYCLE_SAMPLE {}",
                    serde_json::json!({
                        "stage": "restored_start",
                        "variant": variant,
                        "reference": "same_binary_sequential_preparation",
                        "pair": pair - warmup,
                        "elapsed_ns": elapsed.as_nanos(),
                        "torrents": torrents,
                        "files": files,
                        "large_files": large_files,
                        "seeds": seeds,
                        "pieces": pieces,
                        "fixture": "existing_payload_valid_complete_resume",
                        "binding_delay_ms": binding_delay_ms,
                        "preparation_wall_ns": costs.preparation_wall.as_nanos(),
                        "binding_work_ns": costs.binding.as_nanos(),
                        "registration_ns": costs.registration.as_nanos(),
                        "settings_ns": costs.settings.as_nanos(),
                        "resume_ns": costs.resume.as_nanos(),
                    "first_small_activated_ns": costs.first_small_activated.map(|elapsed| elapsed.as_nanos()),
                    "small_checked_ns": small_checked.as_nanos(),
                        "check_settle_ns": check_settle.as_nanos(),
                        "binding_calls": torrents,
                        "queue_registrations": torrents,
                        "settings_calls": torrents,
                        "resume_calls": torrents,
                        "preparation_slots": slots,
                    })
                );
            }
            // Drain checks, checkpoints, and shutdown before the next arm.
            // The immutable fixture state is never passed to a measured actor.
            actor.stop().await;
            drop(actor);
            std::fs::remove_dir_all(arm_state).unwrap();
        }
    }
}
