use tokio::task::JoinHandle;
use tokio::time::advance;

use super::super::maintenance::now;
use super::*;

const SECOND: Duration = Duration::from_secs(1);
const HEARTBEAT: Duration = Duration::from_secs(10);

struct Running {
    tx: mpsc::Sender<TorrentMsg>,
    io: mpsc::UnboundedSender<IoEvent>,
    stats: watch::Receiver<TorrentStats>,
    join: JoinHandle<Actor>,
}

impl Running {
    fn start(
        mut actor: Actor,
        mut rx: mpsc::Receiver<TorrentMsg>,
        mut io_rx: mpsc::UnboundedReceiver<IoEvent>,
        stats: watch::Receiver<TorrentStats>,
    ) -> Self {
        let tx = actor.ctx.events.clone();
        let io = actor.ctx.io.clone();
        let join = tokio::spawn(async move {
            if let Some(ShutdownRequest::Plain(reply)) =
                actor.run_maintenance_loop(&mut rx, &mut io_rx).await
            {
                let _ = reply.send(Ok(()));
            }
            actor
        });
        Self {
            tx,
            io,
            stats,
            join,
        }
    }

    async fn detail(&self) {
        let (reply, response) = oneshot::channel();
        self.tx
            .send(TorrentMsg::Detail(DetailInclude::default(), 0, reply))
            .await
            .expect("actor alive");
        response.await.expect("detail response");
    }

    fn snapshot(&mut self) -> TorrentStats {
        assert!(self.stats.has_changed().expect("actor alive"));
        self.stats.borrow_and_update().clone()
    }

    fn unchanged(&self) {
        assert!(!self.stats.has_changed().expect("actor alive"));
    }

    async fn stop(self) -> Actor {
        let (reply, stopped) = oneshot::channel();
        self.tx
            .send(TorrentMsg::Shutdown(ShutdownRequest::Plain(reply)))
            .await
            .expect("actor alive");
        stopped
            .await
            .expect("shutdown response")
            .expect("shutdown succeeded");
        self.join.await.expect("actor joined")
    }
}

// Keep virtual time fixed while a real disk worker handles a job.
async fn disk_reply<T>(mut reply: oneshot::Receiver<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match reply.try_recv() {
            Ok(value) => return value,
            Err(oneshot::error::TryRecvError::Empty) => {
                assert!(Instant::now() < deadline, "disk worker did not reply");
                tokio::task::yield_now().await;
            }
            Err(oneshot::error::TryRecvError::Closed) => panic!("disk reply dropped"),
        }
    }
}

fn seed(actor: &mut Actor) {
    actor.set_state(TorrentState::Seeding);
    actor.picker.set_have(PieceIndex(0));
    actor.durable = true;
    actor.lengths_ok = true;
    actor.paused = false;
    actor.queued = false;
    actor.sync_transfer_clocks();
    actor.ckpt.dirty = true;
}

#[tokio::test(start_paused = true)]
async fn initial_verification_and_recheck_exclude_time_without_erasing_transfers() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, _, stats) = actor(&session, dir.path());
    actor.set_queued(false);
    advance(Duration::from_secs(120)).await;
    actor.mark_checked_piece(0);
    actor.lengths_ok = true;
    actor.finish_check();
    assert_eq!(stats.borrow().state, TorrentState::Seeding);
    assert_eq!(stats.borrow().active_secs, 0);
    assert_eq!(stats.borrow().seeding_secs, 0);
    actor.set_queued(false);

    advance(Duration::from_secs(3)).await;
    actor.set_state(TorrentState::Downloading);
    advance(Duration::from_secs(7)).await;
    actor.recheck();
    advance(Duration::from_secs(180)).await;
    let record = actor.record_stats();
    assert_eq!((record.active_secs, record.seeding_secs), (10, 3));

    actor.finish_check();
    advance(Duration::from_secs(4)).await;
    let record = actor.record_stats();
    assert_eq!((record.active_secs, record.seeding_secs), (14, 7));
    assert_eq!(
        actor.ckpt.downloading_clock().elapsed_at(now()).as_secs(),
        7
    );
}

#[tokio::test(start_paused = true)]
async fn quiet_seed_maintains_its_deadline_under_sustained_detail_requests() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, rx, io, stats) = actor(&session, dir.path());
    seed(&mut actor);
    assert!(actor.ckpt.dir.is_none());

    let mut running = Running::start(actor, rx, io, stats);
    running.detail().await;
    assert_eq!(running.snapshot().seeding_secs, 0, "immediate first pass");

    for quarter in 1..=120 {
        advance(Duration::from_millis(250)).await;
        // Keep the mailbox ready as the clock crosses each boundary.
        let mut replies = Vec::new();
        for _ in 0..8 {
            let (reply, response) = oneshot::channel();
            running
                .tx
                .try_send(TorrentMsg::Detail(DetailInclude::default(), 0, reply))
                .expect("empty mailbox after previous batch");
            replies.push(response);
        }
        for reply in replies {
            reply.await.expect("detail response");
        }
        running
            .tx
            .send(TorrentMsg::AddPeers(Vec::new()))
            .await
            .expect("empty peer batch");
        running.detail().await;
        if quarter % 40 == 0 {
            assert_eq!(running.snapshot().seeding_secs, quarter / 4);
        } else {
            running.unchanged();
        }
    }

    let actor = running.stop().await;
    assert_eq!(actor.maintenance.total, 4);
    assert_eq!(actor.maintenance.quiet, 3);
    assert!(
        actor.ckpt.dirty,
        "no state directory means no pending checkpoint"
    );
}

#[test]
fn maintenance_deadlines_follow_each_runtime_clock() {
    for offset in [Duration::ZERO, Duration::from_secs(600)] {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("time-enabled runtime");
        runtime.block_on(async {
            advance(offset).await;
            let session = session().await;
            let dir = tempfile::tempdir().expect("save directory");
            let (mut actor, rx, io, stats) = actor(&session, dir.path());
            seed(&mut actor);
            let mut running = Running::start(actor, rx, io, stats);
            running.detail().await;
            assert_eq!(running.snapshot().active_secs, 0);
            for _ in 0..HEARTBEAT.as_secs() {
                advance(SECOND).await;
            }
            running.detail().await;
            assert_eq!(running.snapshot().active_secs, 10);
            assert_eq!(running.stop().await.maintenance.total, 2);
        });
    }
}

#[tokio::test(start_paused = true)]
async fn a_final_rate_sample_decays_before_the_actor_goes_quiet() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, rx, io, stats) = actor(&session, dir.path());
    seed(&mut actor);
    actor.ctx.downloaded.store(100, Ordering::Relaxed);
    advance(SECOND).await;

    let mut running = Running::start(actor, rx, io, stats);
    running.detail().await;
    assert_eq!(running.snapshot().download_rate, 100);
    advance(SECOND).await;
    running.detail().await;
    assert_eq!(running.snapshot().download_rate, 0);
    advance(SECOND).await;
    running.detail().await;
    running.unchanged();
    assert_eq!(running.stop().await.maintenance.total, 2);
}

#[tokio::test(start_paused = true)]
async fn a_long_stall_runs_one_pass_and_shutdown_wakes_a_quiet_actor() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, rx, io, stats) = actor(&session, dir.path());
    seed(&mut actor);
    let mut running = Running::start(actor, rx, io, stats);
    running.detail().await;
    running.snapshot();

    advance(Duration::from_secs(87)).await;
    running.detail().await;
    assert_eq!(running.snapshot().seeding_secs, 5);
    advance(HEARTBEAT - SECOND).await;
    running.detail().await;
    running.unchanged();

    let requested = now();
    let actor = running.stop().await;
    assert_eq!(now(), requested);
    assert_eq!(actor.maintenance.total, 2);
    assert_eq!(actor.maintenance.quiet, 1);
}

#[tokio::test(start_paused = true)]
async fn candidates_publish_on_arrival_and_restore_one_second_maintenance() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, rx, io, stats) = actor(&session, dir.path());
    seed(&mut actor);
    // Make dials wait for capacity without opening any sockets.
    actor.fd_backoff_until = Some(now() + Duration::from_secs(60));
    let mut running = Running::start(actor, rx, io, stats);
    running.detail().await;
    running.snapshot();
    for _ in 1..HEARTBEAT.as_secs() {
        advance(SECOND).await;
    }

    running
        .tx
        .send(TorrentMsg::AddPeers(vec![
            "127.0.0.1:45001".parse().unwrap(),
        ]))
        .await
        .expect("add candidate");
    running.detail().await;
    assert_eq!(running.snapshot().candidates, 1);

    for second in 10..=12 {
        advance(SECOND).await;
        running.detail().await;
        assert_eq!(running.snapshot().seeding_secs, second);
    }
    let actor = running.stop().await;
    assert_eq!(actor.maintenance.total, 4);
    assert_eq!(actor.maintenance.quiet, 0);
}

#[tokio::test(start_paused = true)]
async fn retry_deadline_skips_stale_heads_and_precedes_the_heartbeat() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, rx, io, stats) = actor(&session, dir.path());
    seed(&mut actor);
    let addr = "127.0.0.1:45001".parse().unwrap();
    actor
        .known
        .insert(addr, Source::Manual, actor.ctx.info_hash);
    actor.known.get_mut(&addr).unwrap().known_seed = true;
    let short = Duration::from_millis(150);
    let start = now();
    actor
        .known
        .set_retry(&addr, start + Duration::from_millis(20));
    actor.known.set_retry(&addr, start + short);
    for _ in 0..2 {
        assert_eq!(actor.known.retry_deadline(), Some(start + short));
    }
    let mut running = Running::start(actor, rx, io, stats);
    running.detail().await;
    running.snapshot();

    advance(short - Duration::from_millis(1)).await;
    running.detail().await;
    running.unchanged();
    advance(Duration::from_millis(1)).await;
    running.detail().await;
    running.snapshot();

    let actor = running.stop().await;
    assert_eq!(actor.maintenance.total, 2);
    assert_eq!(actor.maintenance.quiet, 1);
    assert_eq!(
        actor.known.get(&addr).unwrap().retry_at,
        Some(start + short + SEED_RECHECK)
    );
}

#[tokio::test(start_paused = true)]
async fn an_in_flight_checkpoint_does_not_wake_the_actor_and_urgent_work_follows_its_reply() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, rx, io, stats) = actor(&session, dir.path());
    seed(&mut actor);
    actor.ckpt.dir = Some(dir.path().join("resume"));
    actor.ckpt.in_flight = true;
    actor.ckpt.urgent = true;
    let mut running = Running::start(actor, rx, io, stats);
    running.detail().await;
    running.snapshot();

    advance(SECOND).await;
    running.detail().await;
    running.unchanged();

    let due = now();
    running
        .io
        .send(IoEvent::Checkpointed(Err(resume::CheckpointError::Record(
            std::io::Error::other("resume write failed"),
        ))))
        .expect("failed checkpoint");
    // Wait for the maintenance publication without advancing virtual time.
    running
        .stats
        .changed()
        .await
        .expect("urgent checkpoint wakes the actor");
    assert_eq!(now(), due);

    let actor = running.stop().await;
    assert_eq!(actor.maintenance.total, 2);
    assert_eq!(actor.ckpt.seq, 1);
    assert_eq!(actor.ckpt.last, due);
}

#[tokio::test(start_paused = true)]
async fn a_failed_checkpoint_retries_at_the_configured_deadline() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, rx, io, stats) = actor(&session, dir.path());
    seed(&mut actor);
    actor.ckpt.dir = Some(dir.path().join("resume"));
    actor.ckpt.in_flight = true;
    actor.ckpt.dirty = false;
    actor.ckpt.interval = Duration::from_millis(200);
    let last = actor.ckpt.last;
    let mut running = Running::start(actor, rx, io, stats);
    running.detail().await;
    running.snapshot();

    running
        .io
        .send(IoEvent::Checkpointed(Err(resume::CheckpointError::Record(
            std::io::Error::other("resume write failed"),
        ))))
        .expect("failed checkpoint");
    // Give the I/O mailbox a turn at the same instant.
    running.detail().await;
    advance(Duration::from_millis(199)).await;
    running.detail().await;
    running.unchanged();
    advance(Duration::from_millis(1)).await;
    running.stats.changed().await.expect("checkpoint deadline");

    let actor = running.stop().await;
    assert_eq!(actor.maintenance.total, 2);
    assert_eq!(actor.ckpt.seq, 1);
    assert_eq!(actor.ckpt.last, last + Duration::from_millis(200));
}

#[tokio::test(start_paused = true)]
async fn fd_exhaustion_retries_the_completion_flush_at_active_cadence() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, rx, mut io, _) = actor(&session, dir.path());
    seed(&mut actor);
    actor.flush_pending = Some(actor.completion_generation);
    actor.on_io(IoEvent::CompleteSynced {
        storage_generation: actor.storage_generation,
        error: Some(DiskErr {
            transient: true,
            unavailable: false,
            msg: "descriptor exhaustion".into(),
        }),
    });
    assert!(!actor.quiet_eligible());
    advance(SECOND).await;
    actor.on_tick(now());
    assert!(actor.flush_retry);
    advance(SECOND).await;
    actor.on_tick(now());
    assert!(!actor.flush_retry);
    assert!(matches!(
        io.recv().await,
        Some(IoEvent::CompleteSynced { error: None, .. })
    ));
    drop(rx);
}

#[tokio::test(start_paused = true)]
async fn a_seed_waiting_for_store_budget_reads_at_the_next_active_pass() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    std::fs::write(dir.path().join("payload"), b"x").expect("seed data");
    let (mut actor, rx, io, stats) = actor(&session, dir.path());
    seed(&mut actor);
    let store = &actor.shared.store;
    let other = store
        .try_reserve(store.capacity())
        .expect("other torrent's budget");
    let mut running = Running::start(actor, rx, io, stats);
    running.detail().await;
    running.snapshot();
    advance(HEARTBEAT / 2).await;

    let (reply, mut data) = oneshot::channel();
    let (accepted, ack) = oneshot::channel();
    running
        .tx
        .send(TorrentMsg::Stream(
            StreamCmd::Read {
                file: 0,
                offset: 0,
                len: 1,
                reply,
            },
            accepted,
        ))
        .await
        .expect("read range");
    ack.await.expect("actor alive").expect("read accepted");
    assert_eq!(data.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    drop(other);

    advance(SECOND).await;
    running.detail().await;
    assert_eq!(running.snapshot().seeding_secs, 6);
    assert_eq!(disk_reply(data).await.expect("file data"), b"x"[..]);
    let actor = running.stop().await;
    assert!(actor.readers.is_empty());
    assert_eq!(actor.maintenance.total, 2);
}

#[tokio::test(start_paused = true)]
async fn a_selection_change_reactivates_a_durable_partial_seed() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, rx, io, stats) = actor(&session, dir.path());
    seed(&mut actor);
    assert!(actor.quiet_eligible());
    actor.set_state(TorrentState::Finished);
    assert!(actor.quiet_eligible(), "a full Finished torrent");
    actor.picker = make_picker(&actor.ctx);
    actor.picker.set_priority(PieceIndex(0), Priority::Skip);
    actor.file_prio[0] = Priority::Skip;
    actor.skip_mask.set(0);
    assert!(actor.picker.is_complete());
    assert!(!actor.have_all());
    assert!(actor.quiet_eligible(), "a partial Finished torrent");

    let mut running = Running::start(actor, rx, io, stats);
    running.detail().await;
    assert_eq!(running.snapshot().state, TorrentState::Finished);
    advance(HEARTBEAT / 2).await;
    let (reply, applied) = oneshot::channel();
    running
        .tx
        .send(TorrentMsg::Select(
            Change::One(0, Priority::Normal),
            Arc::new(tokio::sync::Semaphore::new(0))
                .try_acquire_many_owned(0)
                .unwrap(),
            reply,
        ))
        .await
        .expect("change selection");
    disk_reply(applied).await.expect("selection applied");
    assert_eq!(running.snapshot().state, TorrentState::Downloading);
    advance(SECOND).await;
    running.detail().await;
    running.snapshot();
    let actor = running.stop().await;
    assert_eq!(actor.maintenance.total, 2);
    assert!(!actor.quiet_eligible());
}

#[tokio::test(start_paused = true)]
async fn a_partial_seed_can_go_quiet_with_a_saved_leaf_and_no_hash_job() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _rx, _io, _) = actor(&session, dir.path());
    seed(&mut actor);
    actor.set_state(TorrentState::Finished);
    actor.picker = make_picker(&actor.ctx);
    actor.picker.set_priority(PieceIndex(0), Priority::Skip);
    let piece = FileVerifier::from_verified_layer(32768, 32768, Some(Id32([7; 32])), None)
        .expect("valid geometry")
        .piece(0)
        .expect("one piece");
    actor.leaves.insert(0, (1, PieceVerifier::new(piece)));
    actor.background_hash_replies = 1;
    assert!(!actor.quiet_eligible());

    actor.on_io(IoEvent::LeafHashed {
        piece: 0,
        generation: 1,
        block: 0,
        out: HashOutput::Sha256(Id32([8; 32])),
    });
    assert!(actor.leaves.contains_key(&0));
    assert!(actor.quiet_eligible());
}

#[tokio::test(start_paused = true)]
async fn pause_queue_hold_and_checking_keep_active_maintenance() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, _, _) = actor(&session, dir.path());
    seed(&mut actor);
    actor.set_queued(true);
    assert!(!actor.quiet_eligible());
    actor.set_queued(false);
    assert!(actor.quiet_eligible());
    actor.pause();
    assert!(!actor.quiet_eligible());
    actor.set_state(TorrentState::Checking);
    actor.recheck_drain = true;
    assert!(
        !actor.quiet_eligible(),
        "checking still runs while user-paused"
    );
}

#[tokio::test]
async fn a_torrent_handle_observes_quiet_heartbeats_and_closes_on_shutdown() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    std::fs::write(dir.path().join("payload"), b"x").expect("seed data");
    let mut handle = session
        .add_torrent((*metainfo()).clone(), dir.path())
        .expect("add seed");
    assert!(handle.wait_active_seeding().await.is_active_seeding());

    tokio::time::pause();
    tokio::time::sleep(2 * SECOND).await;
    assert!(handle.changed().await);
    let previous = now();
    assert!(handle.changed().await);
    let elapsed = now() - previous;
    assert!((7 * SECOND..=HEARTBEAT).contains(&elapsed), "{elapsed:?}");

    tokio::time::resume();
    let mut observer = handle.clone();
    handle.shutdown().await;
    assert!(
        observer.changed().await,
        "final transfer clocks are published"
    );
    let last = observer.stats();
    assert!(last.seeding_clock.started_at.is_none());
    assert_eq!(last.seeding_clock.elapsed.as_secs(), last.seeding_secs);
    assert!(!observer.changed().await);
}

#[tokio::test(start_paused = true)]
async fn only_the_unfinished_sparse_torrent_requests_an_early_dht_lookup() {
    let session = session().await;
    let (dht, mut commands) = crate::dht::DhtHandle::test_channel();
    session.shared.network.send_modify(|current| {
        Arc::get_mut(current.as_mut().expect("offline network"))
            .expect("no socket tasks")
            .dhts[0] = Some(dht);
    });
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, _, _) = actor(&session, dir.path());
    seed(&mut actor);
    actor.start_discovery();
    assert!(matches!(
        commands.try_recv(),
        Ok(crate::dht::Cmd::Track(..))
    ));

    advance(Duration::from_secs(15 * 60)).await;
    actor.on_tick(now());
    assert!(commands.try_recv().is_err());

    actor.set_state(TorrentState::Downloading);
    actor.picker = make_picker(&actor.ctx);
    actor.durable = false;
    actor.on_tick(now());
    assert!(matches!(
        commands.try_recv(),
        Ok(crate::dht::Cmd::Refresh(..))
    ));
    actor.on_tick(now());
    assert!(commands.try_recv().is_err());
}
