use super::*;
use crate::SaveMatch;

async fn budgeted_add(
    engine: &crate::Engine,
    budget: &Arc<tokio::sync::Semaphore>,
    command: Command,
) -> oneshot::Receiver<CommandResult> {
    let permit = Arc::clone(budget).acquire_owned().await.unwrap();
    let (reply, result) = oneshot::channel();
    engine
        .tx
        .send(QueuedMsg {
            msg: Msg::Command(command, reply),
            _payload_budget: Some(permit),
        })
        .await
        .unwrap();
    result
}

/// Waits until `n` preparations are blocked on the hold gate.
async fn wait_for_blocked(hold: &std::sync::Arc<crate::AddPreparationHold>, n: usize) {
    use std::sync::atomic::Ordering::SeqCst;
    tokio::time::timeout(WATCHDOG, async {
        while hold.blocked.load(SeqCst) < n {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("preparations did not block in time");
}

/// Inflates the metainfo `Vec` capacity without changing the torrent content,
/// so the retained-metainfo byte budget sees a large allocation.
fn reserved(root: &Path, name: &str, digest: u8, capacity: usize) -> Command {
    let mut command = add_command(root, name, digest);
    if let Command::AddTorrent {
        source: MetainfoSource::Bytes(bytes),
        ..
    } = &mut command
    {
        bytes.reserve_exact(capacity - bytes.len());
    }
    command
}

fn add_command_bytes(root: &Path, bytes: Vec<u8>) -> Command {
    Command::AddTorrent {
        source: MetainfoSource::Bytes(bytes),
        root_name: None,
        path_mappings: Vec::new(),
        incomplete_path: None,
        save_path: root.to_owned(),
        paused: true,
        preallocation: None,
        file_priorities: Vec::new(),
        labels: Vec::new(),
    }
}

/// A torrent with `files` single-byte files, enough to classify as "large".
fn multi_file_torrent(name: &str, files: usize) -> Vec<u8> {
    use nt_metainfo::builder::{BuildOptions, BuildPlan, InputFile, PieceSize};
    let inputs: Vec<_> = (0..files)
        .map(|i| InputFile::new(vec![format!("{i:05}.bin")], 1))
        .collect();
    let plan = BuildPlan::multi(
        name.into(),
        inputs,
        BuildOptions {
            format: TorrentFormat::V1,
            piece_size: PieceSize::Bytes(16 * 1024),
            ..BuildOptions::default()
        },
    )
    .unwrap();
    let mut assembler = plan.assembler();
    assembler
        .set_v1_piece(nt_core::PieceIndex(0), nt_hash::sha1(&vec![0u8; files]))
        .unwrap();
    assembler.finish().unwrap().into_bytes()
}

/// A single-file torrent whose `pieces` string dominates the metainfo size, so
/// a path source of it retains roughly `2 * pieces * 20` bytes (raw bytes plus
/// the parsed info-dictionary copy).
fn write_path_torrent(dir: &Path, name: &str, pieces: usize) -> PathBuf {
    let total = pieces as u64 * 16 * 1024;
    let pieces_len = pieces * 20;
    let mut torrent = Vec::with_capacity(pieces_len + 256);
    torrent.extend_from_slice(b"d4:infod6:lengthi");
    torrent.extend_from_slice(total.to_string().as_bytes());
    torrent.extend_from_slice(b"e4:name");
    torrent.extend_from_slice(name.len().to_string().as_bytes());
    torrent.push(b':');
    torrent.extend_from_slice(name.as_bytes());
    torrent.extend_from_slice(b"12:piece lengthi16384e6:pieces");
    torrent.extend_from_slice(pieces_len.to_string().as_bytes());
    torrent.push(b':');
    torrent.resize(torrent.len() + pieces_len, 0);
    torrent.extend_from_slice(b"ee");
    let path = dir.join(format!("{name}.torrent"));
    fs::write(&path, &torrent).unwrap();
    path
}

fn add_command_path(root: &Path, path: PathBuf) -> Command {
    Command::AddTorrent {
        source: MetainfoSource::Path(path),
        root_name: None,
        path_mappings: Vec::new(),
        incomplete_path: None,
        save_path: root.to_owned(),
        paused: true,
        preallocation: None,
        file_priorities: Vec::new(),
        labels: Vec::new(),
    }
}

#[tokio::test]
#[allow(clippy::await_holding_lock)] // The latch blocks preparations on their own threads.
async fn add_queue_is_bounded_and_keeps_budgets_after_reply_cancellation() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let actor = offline_actor(state.clone()).await;
    let hold = actor.shared.hold_add_preparations();
    let guard = hold.latch.lock().unwrap();
    let (engine, task) = run_actor(actor);
    let pending_limit = engine.tx.max_capacity();
    // Four preparation slots plus four load slots plus a `pending_limit` backlog
    // can all be in flight at once; enqueue past that so the bound must reject.
    let total = pending_limit + 12;
    let budget = Arc::new(tokio::sync::Semaphore::new(total));
    let mut receivers = Vec::new();
    for i in 0..total {
        let command = add_command(&root, &format!("n{i}"), (i as u8).wrapping_add(1));
        receivers.push(budgeted_add(&engine, &budget, command).await);
    }
    wait_for_blocked(&hold, 4).await;
    // Cancelling the first caller must not release its retained byte permit.
    drop(receivers.remove(0));
    // Let the actor drain the mailbox and reject the overflow beyond the bound.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(budget.available_permits() < total);
    drop(guard);
    let mut added = 0;
    let mut busy = 0;
    for receiver in receivers {
        match tokio::time::timeout(WATCHDOG, receiver)
            .await
            .unwrap()
            .unwrap()
        {
            Ok(CommandOutcome::Added { .. }) => added += 1,
            Ok(_) => panic!("an add command returned a non-add outcome"),
            Err(error) => {
                assert_eq!(error.code, CommandErrorCode::Busy);
                busy += 1;
            }
        }
    }
    assert!(busy >= 1, "the add queue was not bounded");
    // The cancelled add still committed; only the overflow was rejected.
    assert_eq!(added + 1, load_state(&state).unwrap().torrents.len());
    assert_eq!(added + busy + 1, total);
    engine.shutdown().await;
    task.await.unwrap();
    assert_eq!(budget.available_permits(), total);
}

#[tokio::test]
#[allow(clippy::await_holding_lock)] // The latch blocks preparations on their own threads.
async fn pending_add_bytes_count_allocated_metainfo_and_are_released_on_admission() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let actor = offline_actor(state.clone()).await;
    let hold = actor.shared.hold_add_preparations();
    let guard = hold.latch.lock().unwrap();
    let (engine, task) = run_actor(actor);
    // Fill the four preparation slots.
    let mut fillers = Vec::new();
    for i in 0..4 {
        fillers.push(
            enqueue(
                &engine,
                add_command(&root, &format!("f{i}"), (i as u8).wrapping_add(1)),
            )
            .await,
        );
    }
    wait_for_blocked(&hold, 4).await;
    // A single 9 MiB import always fits: the byte budget bounds the backlog,
    // not a lone import. Once it waits for a slot, the budget applies.
    let queued = enqueue(&engine, reserved(&root, "queued", 9, 9 * 1024 * 1024)).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let overflow = enqueue(&engine, reserved(&root, "overflow", 10, 9 * 1024 * 1024)).await;
    assert_eq!(
        tokio::time::timeout(CONTROL_DEADLINE, overflow)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
            .code,
        CommandErrorCode::Busy
    );
    drop(guard);
    for filler in fillers {
        tokio::time::timeout(WATCHDOG, filler)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    tokio::time::timeout(WATCHDOG, queued)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(load_state(&state).unwrap().torrents.len(), 5);
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn a_large_candidate_does_not_block_an_unrelated_small_add() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let actor = offline_actor(state.clone()).await;
    let large_bytes = multi_file_torrent("payload", 1100);
    let large_key = Metainfo::from_bytes(&large_bytes)
        .unwrap()
        .info_hash
        .wire_id()
        .to_hex();
    let (waiting, release) = actor
        .shared
        .gate_add_preparation_for(Some(large_key.clone()));
    let (engine, task) = run_actor(actor);
    let mut large = enqueue(&engine, add_command_bytes(&root, large_bytes)).await;
    tokio::time::timeout(WATCHDOG, waiting)
        .await
        .unwrap()
        .unwrap();
    // The large candidate is now paused inside preparation. A small candidate
    // with the same save root must still complete promptly.
    let small = enqueue(&engine, add_command(&root, "small", 2)).await;
    let small_result = tokio::time::timeout(CONTROL_DEADLINE, small)
        .await
        .expect("the small add was starved behind the large candidate")
        .unwrap();
    assert!(matches!(small_result, Ok(CommandOutcome::Added { .. })));
    assert!(matches!(
        large.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    release.send(Ok(())).unwrap();
    assert!(matches!(
        tokio::time::timeout(WATCHDOG, large)
            .await
            .unwrap()
            .unwrap(),
        Ok(CommandOutcome::Added { .. })
    ));
    assert_eq!(load_state(&state).unwrap().torrents.len(), 2);
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn parallel_duplicate_candidates_make_exactly_one_claim() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let actor = offline_actor(state.clone()).await;
    let (engine, task) = run_actor(actor);
    let command = add_command(&root, "dup", 7);
    let first = enqueue(&engine, command.clone()).await;
    let second = enqueue(&engine, command.clone()).await;
    let results = tokio::time::timeout(WATCHDOG, async {
        (first.await.unwrap(), second.await.unwrap())
    })
    .await
    .unwrap();
    let added = [&results.0, &results.1]
        .iter()
        .filter(|result| matches!(result, Ok(CommandOutcome::Added { .. })))
        .count();
    let duplicate = [&results.0, &results.1]
        .iter()
        .filter(|result| matches!(result, Err(error) if error.code == CommandErrorCode::Duplicate))
        .count();
    assert_eq!((added, duplicate), (1, 1));
    assert_eq!(engine.snapshot().torrents.len(), 1);
    engine.shutdown().await;
    task.await.unwrap();
    let saved = load_state(&state).unwrap();
    assert_eq!(saved.torrents.len(), 1);
    // Exactly one kept metainfo: the duplicate never writes a second file.
    assert_eq!(fs::read_dir(state.join(TORRENT_DIR)).unwrap().count(), 1);
}

#[tokio::test]
async fn cross_hash_candidates_on_the_same_output_claim_exactly_one() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let actor = offline_actor(state.clone()).await;
    let (engine, task) = run_actor(actor);
    // Same storage root name, different hashes: both resolve to `root/same`.
    let first = enqueue(&engine, add_command(&root, "same", 1)).await;
    let second = enqueue(&engine, add_command(&root, "same", 2)).await;
    let results = tokio::time::timeout(WATCHDOG, async {
        (first.await.unwrap(), second.await.unwrap())
    })
    .await
    .unwrap();
    let added = [&results.0, &results.1]
        .iter()
        .filter(|result| matches!(result, Ok(CommandOutcome::Added { .. })))
        .count();
    let rejected = [&results.0, &results.1]
        .iter()
        .filter(|result| result.is_err())
        .count();
    assert_eq!((added, rejected), (1, 1));
    assert_eq!(engine.snapshot().torrents.len(), 1);
    engine.shutdown().await;
    task.await.unwrap();
    let saved = load_state(&state).unwrap();
    assert_eq!(saved.torrents.len(), 1);
    assert_eq!(fs::read_dir(state.join(TORRENT_DIR)).unwrap().count(), 1);
}

#[tokio::test]
async fn parked_large_candidates_do_not_block_an_unrelated_small_add() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let actor = offline_actor(state.clone()).await;
    let first_bytes = multi_file_torrent("large1", 1100);
    let first_key = Metainfo::from_bytes(&first_bytes)
        .unwrap()
        .info_hash
        .wire_id()
        .to_hex();
    let (waiting, release) = actor
        .shared
        .gate_add_preparation_for(Some(first_key.clone()));
    let (engine, task) = run_actor(actor);
    // Block the first large candidate; it occupies the large lane.
    let mut first = enqueue(&engine, add_command_bytes(&root, first_bytes)).await;
    tokio::time::timeout(WATCHDOG, waiting)
        .await
        .unwrap()
        .unwrap();
    // Park two more large candidates behind the occupied lane.
    let mut second = enqueue(
        &engine,
        add_command_bytes(&root, multi_file_torrent("large2", 1101)),
    )
    .await;
    let mut third = enqueue(
        &engine,
        add_command_bytes(&root, multi_file_torrent("large3", 1102)),
    )
    .await;
    // A small candidate with the same save root must still complete promptly.
    let small = enqueue(&engine, add_command(&root, "small", 2)).await;
    let small_result = tokio::time::timeout(CONTROL_DEADLINE, small)
        .await
        .expect("the small add was starved behind parked large candidates")
        .unwrap();
    assert!(matches!(small_result, Ok(CommandOutcome::Added { .. })));
    for large in [&mut first, &mut second, &mut third] {
        assert!(matches!(
            large.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
    }
    release.send(Ok(())).unwrap();
    for large in [first, second, third] {
        assert!(matches!(
            tokio::time::timeout(WATCHDOG, large)
                .await
                .unwrap()
                .unwrap(),
            Ok(CommandOutcome::Added { .. })
        ));
    }
    assert_eq!(load_state(&state).unwrap().torrents.len(), 4);
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn parked_large_backlog_is_capped_and_reserves_capacity_for_small() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let actor = offline_actor(state.clone()).await;
    let first_bytes = multi_file_torrent("large1", 1100);
    let first_key = Metainfo::from_bytes(&first_bytes)
        .unwrap()
        .info_hash
        .wire_id()
        .to_hex();
    let (waiting, release) = actor
        .shared
        .gate_add_preparation_for(Some(first_key.clone()));
    let (engine, task) = run_actor(actor);
    // Block the first large candidate; it occupies the large lane.
    let first = enqueue(&engine, add_command_bytes(&root, first_bytes)).await;
    tokio::time::timeout(WATCHDOG, waiting)
        .await
        .unwrap()
        .unwrap();
    // Park the three large candidates the cap allows.
    let mut parked = Vec::new();
    for i in 0..3 {
        parked.push(
            enqueue(
                &engine,
                add_command_bytes(
                    &root,
                    multi_file_torrent(&format!("large{}", i + 2), 1101 + i),
                ),
            )
            .await,
        );
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    // A fourth large import is rejected Busy: the parked backlog is capped.
    let overflow = enqueue(
        &engine,
        add_command_bytes(&root, multi_file_torrent("large5", 1105)),
    )
    .await;
    let error = tokio::time::timeout(CONTROL_DEADLINE, overflow)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Busy);
    // A small candidate with the same save root still completes.
    let small = enqueue(&engine, add_command(&root, "small", 2)).await;
    let small_result = tokio::time::timeout(CONTROL_DEADLINE, small)
        .await
        .expect("the small add was starved behind a full large backlog")
        .unwrap();
    assert!(matches!(small_result, Ok(CommandOutcome::Added { .. })));
    release.send(Ok(())).unwrap();
    for large in std::iter::once(first).chain(parked) {
        assert!(matches!(
            tokio::time::timeout(WATCHDOG, large)
                .await
                .unwrap()
                .unwrap(),
            Ok(CommandOutcome::Added { .. })
        ));
    }
    assert_eq!(load_state(&state).unwrap().torrents.len(), 5);
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
#[allow(clippy::await_holding_lock)] // The latch blocks preparations on their own threads.
async fn path_source_is_charged_its_actual_retained_bytes() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let actor = offline_actor(state.clone()).await;
    let hold = actor.shared.hold_add_preparations();
    let guard = hold.latch.lock().unwrap();
    let (engine, task) = run_actor(actor);
    // Fill the four preparation slots.
    let mut fillers = Vec::new();
    for i in 0..4 {
        fillers.push(
            enqueue(
                &engine,
                add_command(&root, &format!("f{i}"), (i as u8).wrapping_add(1)),
            )
            .await,
        );
    }
    wait_for_blocked(&hold, 4).await;
    // A path source is charged its actual read bytes (plus the parsed info
    // copy), not its short path string. ~18 MiB of retention exceeds the budget
    // and, because every preparation slot is occupied, it cannot start
    // immediately, so it is rejected Busy before it can park.
    let path = write_path_torrent(work.path(), "big", 450_000);
    let oversized = enqueue(&engine, add_command_path(&root, path)).await;
    let error = tokio::time::timeout(CONTROL_DEADLINE, oversized)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Busy);
    drop(guard);
    for filler in fillers {
        tokio::time::timeout(WATCHDOG, filler)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    assert_eq!(load_state(&state).unwrap().torrents.len(), 4);
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn small_bytes_add_completes_behind_held_path_loads() {
    small_bytes_add_behind_held_path_loads(false).await;
}

#[tokio::test]
async fn scoped_small_bytes_add_completes_behind_held_path_loads() {
    small_bytes_add_behind_held_path_loads(true).await;
}

#[allow(clippy::await_holding_lock)] // The latch blocks path loads on their own threads.
async fn small_bytes_add_behind_held_path_loads(scoped: bool) {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    std::fs::create_dir(&root).unwrap();
    let root = std::fs::canonicalize(root).unwrap();
    let actor = offline_actor(state.clone()).await;
    let hold = actor.shared.hold_path_loads();
    let guard = hold.latch.lock().unwrap();
    let (engine, task) = run_actor(actor);
    // Three filesystem loads occupy the expensive loading slots.
    let mut paths = Vec::new();
    for i in 0..3 {
        let path = write_path_torrent(work.path(), &format!("p{i}"), 4);
        paths.push(enqueue(&engine, add_command_path(&root, path)).await);
    }
    wait_for_blocked(&hold, 3).await;
    // A non-cheap (large) in-memory import parks behind the blocked loads.
    let parked = enqueue(&engine, reserved(&root, "big", 1, 128 * 1024)).await;
    // A small in-memory import uses the reserved loading slot and completes.
    let small_result = tokio::time::timeout(CONTROL_DEADLINE, async {
        let command = add_command(&root, "small", 2);
        if scoped {
            engine
                .command_with_save_scopes(
                    command,
                    crate::SaveScopes {
                        save: crate::SavePathScope {
                            allowed_root: root.clone(),
                            resolved_path: root.clone(),
                        },
                        incomplete: None,
                    },
                )
                .await
        } else {
            engine.command(command).await
        }
    })
    .await;
    // Release even on a regression, so blocked filesystem workers cannot hang
    // runtime shutdown after the watchdog expires.
    drop(guard);
    for path in paths {
        tokio::time::timeout(WATCHDOG, path)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    tokio::time::timeout(WATCHDOG, parked)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    engine.shutdown().await;
    task.await.unwrap();
    assert!(matches!(
        small_result.expect("the small in-memory add was starved behind held path loads"),
        Ok(CommandOutcome::Added { .. })
    ));
}

#[tokio::test]
#[allow(clippy::await_holding_lock)] // The latch blocks path loads on their own threads.
async fn oversized_bytes_rejected_behind_held_path_loads_and_cheap_fits() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let actor = offline_actor(state.clone()).await;
    let hold = actor.shared.hold_path_loads();
    let guard = hold.latch.lock().unwrap();
    let (engine, task) = run_actor(actor);
    // Three filesystem loads occupy the expensive loading slots.
    let mut paths = Vec::new();
    for i in 0..3 {
        let path = write_path_torrent(work.path(), &format!("p{i}"), 4);
        paths.push(enqueue(&engine, add_command_path(&root, path)).await);
    }
    wait_for_blocked(&hold, 3).await;
    // An oversized in-memory import cannot bypass the byte budget while those
    // loads are active: it is rejected before it can park and block a cheap add.
    let oversized = enqueue(&engine, reserved(&root, "big", 1, 32 * 1024 * 1024)).await;
    let error = tokio::time::timeout(CONTROL_DEADLINE, oversized)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Busy);
    // A near-full cheap in-memory import uses the reserved loading slot and
    // completes.
    let cheap = enqueue(&engine, reserved(&root, "cheap", 2, 60 * 1024)).await;
    let cheap_result = tokio::time::timeout(CONTROL_DEADLINE, cheap)
        .await
        .expect("the cheap in-memory add was starved behind held path loads")
        .unwrap();
    assert!(matches!(cheap_result, Ok(CommandOutcome::Added { .. })));
    drop(guard);
    for path in paths {
        tokio::time::timeout(WATCHDOG, path)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
#[allow(clippy::await_holding_lock)] // The latch blocks preparations on their own threads.
async fn path_source_at_boundary_does_not_eat_the_cheap_reserve() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let actor = offline_actor(state.clone()).await;
    let hold = actor.shared.hold_add_preparations();
    let guard = hold.latch.lock().unwrap();
    let (engine, task) = run_actor(actor);
    // Fill the four preparation slots.
    let mut fillers = Vec::new();
    for i in 0..4 {
        fillers.push(
            enqueue(
                &engine,
                add_command(&root, &format!("f{i}"), (i as u8).wrapping_add(1)),
            )
            .await,
        );
    }
    wait_for_blocked(&hold, 4).await;
    // Park a non-cheap import that leaves only ~128 KiB of the shared budget.
    let parked = enqueue(
        &engine,
        reserved(&root, "big", 1, 16 * 1024 * 1024 - 128 * 1024),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    // A ~96 KiB path source would leave less than the 64 KiB cheap reserve, so
    // it is rejected before parking: it must not eat into the reserved budget.
    let edge_path = write_path_torrent(work.path(), "edge", 2457);
    let edge = enqueue(&engine, add_command_path(&root, edge_path)).await;
    let error = tokio::time::timeout(CONTROL_DEADLINE, edge)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Busy);
    // A cheap in-memory import still fits the reserved 64 KiB.
    let cheap = enqueue(&engine, reserved(&root, "cheap", 2, 60 * 1024)).await;
    drop(guard);
    for filler in fillers {
        tokio::time::timeout(WATCHDOG, filler)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    tokio::time::timeout(WATCHDOG, parked)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(WATCHDOG, cheap)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    engine.shutdown().await;
    task.await.unwrap();
    assert_eq!(load_state(&state).unwrap().torrents.len(), 6);
}

#[tokio::test]
async fn panicked_preparation_releases_the_hash_and_allows_retry() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let actor = offline_actor(state.clone()).await;
    actor.shared.set_panic_add_preparation(true);
    let (engine, task) = run_actor(actor);
    let command = add_command(&root, "panic", 1);
    let first = enqueue(&engine, command.clone()).await;
    let error = tokio::time::timeout(WATCHDOG, first)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io);
    // The panicked candidate must not poison its hash: the retry succeeds.
    engine.shared.set_panic_add_preparation(false);
    let retried = tokio::time::timeout(WATCHDOG, engine.command(command))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(retried, CommandOutcome::Added { .. }));
    assert_eq!(load_state(&state).unwrap().torrents.len(), 1);
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn post_start_panic_releases_registration_and_allows_retry() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let actor = offline_actor(state.clone()).await;
    let session = Arc::clone(&actor.session);
    actor.shared.set_panic_add_preparation_after_start(true);
    let (engine, task) = run_actor(actor);
    let mut command = add_command(&root, "panic", 1);
    if let Command::AddTorrent { paused, .. } = &mut command {
        *paused = false;
    }
    let hash = Metainfo::from_bytes(&torrent("panic", 1))
        .unwrap()
        .info_hash
        .wire_id();
    let first = enqueue(&engine, command.clone()).await;
    let error = tokio::time::timeout(WATCHDOG, first)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io);
    engine.shared.set_panic_add_preparation_after_start(false);
    // The gated registration cancels on the dropped start sender and releases
    // its reservation; wait for that drain, then the same hash retries cleanly.
    tokio::time::timeout(WATCHDOG, async {
        while session.has_output_reservation(hash) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let retried = tokio::time::timeout(WATCHDOG, engine.command(command))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(retried, CommandOutcome::Added { .. }));
    assert_eq!(load_state(&state).unwrap().torrents.len(), 1);
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn post_start_panic_immediate_retry_never_overwrites() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let actor = offline_actor(state.clone()).await;
    actor.shared.set_panic_add_preparation_after_start(true);
    let (engine, task) = run_actor(actor);
    let mut command = add_command(&root, "panic", 1);
    if let Command::AddTorrent { paused, .. } = &mut command {
        *paused = false;
    }
    let first = enqueue(&engine, command.clone()).await;
    let error = tokio::time::timeout(WATCHDOG, first)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io);
    engine.shared.set_panic_add_preparation_after_start(false);
    // Retry immediately, without waiting for the cancelled registration to
    // drain: each attempt either succeeds or is cleanly rejected (a transient
    // duplicate/conflict), never overwriting the panicked candidate's state.
    tokio::time::timeout(WATCHDOG, async {
        loop {
            match engine.command(command.clone()).await {
                Ok(CommandOutcome::Added { .. }) => break,
                Ok(_) | Err(_) => tokio::task::yield_now().await,
            }
        }
    })
    .await
    .expect("the hash never became addable after the panic");
    assert_eq!(load_state(&state).unwrap().torrents.len(), 1);
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn failed_metainfo_preparation_releases_the_claim_and_budget() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    fs::create_dir_all(&state).unwrap();
    // Saving metainfo fails after acquiring the output claim.
    fs::write(state.join(TORRENT_DIR), b"not a directory").unwrap();
    let actor = offline_actor(state.clone()).await;
    let outputs = Arc::clone(&actor.outputs);
    let pending = TorrentId(actor.next_id);
    let (engine, task) = run_actor(actor);
    let budget = Arc::new(tokio::sync::Semaphore::new(1));
    let command = add_command(&work.path().join("payload"), "new", 1);
    let result = budgeted_add(&engine, &budget, command.clone()).await;
    assert_eq!(
        tokio::time::timeout(WATCHDOG, result)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
            .code,
        CommandErrorCode::Io
    );
    assert_eq!(budget.available_permits(), 1);
    assert!(outputs.layout(pending).is_none());
    assert!(engine.snapshot().torrents.is_empty());
    fs::remove_file(state.join(TORRENT_DIR)).unwrap();
    assert!(
        tokio::time::timeout(WATCHDOG, engine.command(command))
            .await
            .unwrap()
            .is_ok()
    );
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn rejected_add_discards_gated_session_claim_and_created_metainfo() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let actor = offline_actor(state.clone()).await;
    let outputs = Arc::clone(&actor.outputs);
    let session = Arc::clone(&actor.session);
    let pending = TorrentId(actor.next_id);
    let (entered, release) = actor.shared.gate_save(SaveMatch::Addition(pending));
    let mut command = add_command(&root, "new", 1);
    if let Command::AddTorrent { paused, .. } = &mut command {
        *paused = false;
    }
    let hash = Metainfo::from_bytes(&torrent("new", 1))
        .unwrap()
        .info_hash
        .wire_id();
    let (engine, task) = run_actor(actor);
    let added = enqueue(&engine, command).await;
    tokio::time::timeout(WATCHDOG, entered)
        .await
        .unwrap()
        .unwrap();
    assert!(outputs.layout(pending).is_some());
    assert!(!root.join("new").exists());
    release.send(Err(io::Error::other("reject add"))).unwrap();
    assert!(
        tokio::time::timeout(WATCHDOG, added)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(outputs.layout(pending).is_none());
    assert!(!session.has_output_reservation(hash));
    assert!(
        fs::read_dir(state.join(TORRENT_DIR))
            .unwrap()
            .next()
            .is_none()
    );
    assert!(!root.join("new").exists());
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
#[allow(clippy::await_holding_lock)] // The latch blocks preparations on their own threads.
async fn shutdown_discards_active_and_queued_adds_without_publication() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let actor = offline_actor(state.clone()).await;
    let hold = actor.shared.hold_add_preparations();
    let guard = hold.latch.lock().unwrap();
    let (engine, task) = run_actor(actor);
    let budget = Arc::new(tokio::sync::Semaphore::new(6));
    let mut receivers = Vec::new();
    for i in 0..6 {
        let command = add_command(&root, &format!("n{i}"), (i as u8).wrapping_add(1));
        receivers.push(budgeted_add(&engine, &budget, command).await);
    }
    // Four adds are preparing (blocked), two are queued behind them.
    wait_for_blocked(&hold, 4).await;
    let (reply, stopped) = oneshot::channel();
    engine.tx.send(Msg::Shutdown(reply).into()).await.unwrap();
    tokio::time::timeout(CONTROL_DEADLINE, engine.queries.closed())
        .await
        .unwrap();
    // Release the hold so the blocked preparations finish and are drained.
    drop(guard);
    tokio::time::timeout(WATCHDOG, stopped)
        .await
        .unwrap()
        .unwrap();
    task.await.unwrap();
    for receiver in receivers {
        assert!(receiver.await.is_err());
    }
    assert_eq!(budget.available_permits(), 6);
    assert!(load_state(&state).unwrap().torrents.is_empty());
    assert!(
        fs::read_dir(state.join(TORRENT_DIR))
            .unwrap()
            .next()
            .is_none()
    );
    assert!(!root.join("payload").exists());
}

#[tokio::test]
async fn removal_during_add_inspection_is_not_resurrected_by_add_commit() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let mut actor = offline_actor(state.clone()).await;
    let CommandOutcome::Added { id } = actor
        .command(add_command(&root, "existing", 1))
        .await
        .unwrap()
    else {
        panic!("expected add");
    };
    let pending = TorrentId(actor.next_id);
    let (entered, waiting) = oneshot::channel();
    let (release, proceed) = oneshot::channel();
    actor.outputs.after_next_snapshot(move || {
        let _ = entered.send(());
        let _ = proceed.blocking_recv();
    });
    let (engine, task) = run_actor(actor);
    let added = enqueue(&engine, add_command(&root, "new", 2)).await;
    tokio::time::timeout(WATCHDOG, waiting)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(
        CONTROL_DEADLINE,
        engine.command(Command::Remove {
            id,
            delete_files: false,
        }),
    )
    .await
    .unwrap()
    .unwrap();
    release.send(()).unwrap();
    assert!(matches!(
        tokio::time::timeout(WATCHDOG, added).await.unwrap().unwrap(),
        Ok(CommandOutcome::Added { id }) if id == pending
    ));
    engine.shutdown().await;
    task.await.unwrap();
    let saved = load_state(&state).unwrap();
    assert_eq!(saved.torrents.len(), 1);
    assert_eq!(saved.torrents[0].id, pending);
}

#[test]
fn abandoned_list_write_keeps_metainfo_if_it_still_publishes() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let actor = offline_actor(state.clone()).await;
        let pending = TorrentId(actor.next_id);
        let (entered, release) = actor.shared.gate_save(SaveMatch::Addition(pending));
        let (engine, task) = run_actor(actor);
        let added = enqueue(&engine, add_command(&work.path().join("payload"), "new", 1)).await;
        tokio::time::timeout(WATCHDOG, entered)
            .await
            .unwrap()
            .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(added.await.is_err());
        // The filesystem closure survives cancellation of its actor waiter.
        release.send(Ok(())).unwrap();
    });
    // Runtime shutdown drains all submitted blocking work, including any
    // erroneous cleanup scheduled by dropping the abandoned preparation.
    drop(runtime);
    let saved = load_state(&state).unwrap();
    assert_eq!(saved.torrents.len(), 1);
    let StoredSource::File { path, .. } = &saved.torrents[0].source else {
        panic!("expected persisted metainfo");
    };
    Metainfo::from_bytes(&fs::read(path).unwrap()).unwrap();
}
