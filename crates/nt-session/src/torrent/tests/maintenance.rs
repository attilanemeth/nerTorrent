use std::collections::HashSet;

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
    // Publish the payload through the reservation, then establish the same on-disk length
    // invariant that production requires before a complete torrent can checkpoint or finish.
    actor
        .ctx
        .storage
        .write(PieceIndex(0), 0, &[bytes::Bytes::from_static(b"x")])
        .expect("seed data");
    actor
        .ctx
        .storage
        .verify_file_lengths()
        .expect("seed lengths");
    actor.set_state(TorrentState::Seeding);
    actor.picker.set_have(PieceIndex(0));
    actor.durable = true;
    actor.lengths_ok = true;
    actor.paused = false;
    actor.queued = false;
    actor.sync_transfer_clocks();
    actor.ckpt.dirty = true;
}

fn partial_seed(actor: &mut Actor) {
    actor.picker = make_picker(&actor.ctx);
    actor.picker.set_priority(PieceIndex(0), Priority::Skip);
    actor.file_prio[0] = Priority::Skip;
    actor.skip_mask.set(0);
    actor.refresh_wanted_bytes();
    actor.set_state(TorrentState::Finished);
}

async fn select_file(
    actor: &mut Actor,
    io: &mut mpsc::UnboundedReceiver<IoEvent>,
    priority: Priority,
) {
    let (reply, mut applied) = oneshot::channel();
    actor.on_select(Change::One(0, priority), reply);
    // Selection can finish its storage phase and immediately start VerifyLengths. Do not let
    // the next candidate assertion race that verdict or the completion work it triggers.
    while actor.selecting() || actor.lengths_pending {
        actor.on_io(next_disk_event(io).await);
    }
    applied
        .try_recv()
        .expect("selection reply")
        .expect("selection applied");
}

fn defer_known_seed(actor: &mut Actor, addr: SocketAddr, now: Instant) {
    let tracker = crate::trackers::TrackerId::new(0).unwrap();
    actor.add_candidates_from(
        vec![addr],
        Source::Tracker(tracker),
        true,
        actor.ctx.info_hash,
    );
    actor.known.get_mut(&addr).unwrap().known_seed = true;
    actor.connect_peers(now);
    assert_eq!(
        actor.known.get(&addr).unwrap().retry_at(),
        Some(now + SEED_RECHECK)
    );
    assert!(actor.candidates.is_empty());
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
    let stats = running.snapshot();
    assert_eq!((stats.candidates, stats.known_peers), (0, 0));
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
    let stats = running.snapshot();
    assert_eq!((stats.candidates, stats.known_peers), (1, 1));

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
    let stats = running.snapshot();
    assert_eq!((stats.candidates, stats.known_peers), (0, 1));

    advance(short - Duration::from_millis(1)).await;
    running.detail().await;
    running.unchanged();
    advance(Duration::from_millis(1)).await;
    running.detail().await;
    let stats = running.snapshot();
    assert_eq!((stats.candidates, stats.known_peers), (0, 1));

    let actor = running.stop().await;
    assert_eq!(actor.maintenance.total, 2);
    assert_eq!(actor.maintenance.quiet, 1);
    assert_eq!(
        actor.known.get(&addr).unwrap().retry_at(),
        Some(start + short + SEED_RECHECK)
    );
}

#[tokio::test(start_paused = true)]
async fn stats_count_a_deferred_seed_with_no_dials_or_connections() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, rx, io, stats) = actor(&session, dir.path());
    seed(&mut actor);
    let addr = "127.0.0.1:45001".parse().unwrap();
    actor
        .known
        .insert(addr, Source::Manual, actor.ctx.info_hash);
    actor.known.get_mut(&addr).unwrap().known_seed = true;
    let deadline = now() + Duration::from_secs(60);
    actor.known.set_retry(&addr, deadline);

    let mut running = Running::start(actor, rx, io, stats);
    running.detail().await;
    let stats = running.snapshot();
    assert_eq!(stats.peers, 0);
    assert_eq!(stats.connecting, 0);
    assert_eq!(stats.candidates, 0);
    assert_eq!(stats.known_peers, 1);
    assert_eq!(running.stop().await.known.retry_deadline(), Some(deadline));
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
        error: Some(DiskErr::from(std::io::Error::from_raw_os_error(
            if cfg!(unix) { 24 } else { 4 },
        ))),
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
    partial_seed(&mut actor);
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
async fn selection_releases_deferred_seed_immediately() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, mut io, _) = actor(&session, dir.path());
    seed(&mut actor);
    partial_seed(&mut actor);
    let addr = SocketAddr::from(([127, 0, 0, 1], 45001));
    let permits: Vec<_> = std::iter::from_fn(|| actor.shared.admission.try_conn()).collect();
    assert!(!permits.is_empty());
    let t0 = now();
    defer_known_seed(&mut actor, addr, t0);
    assert_eq!(actor.known.retry_deadline(), Some(t0 + SEED_RECHECK));

    select_file(&mut actor, &mut io, Priority::Normal).await;

    assert_eq!(now(), t0);
    assert_eq!(actor.state, TorrentState::Downloading);
    assert_eq!(actor.candidates, [addr]);
    assert!(actor.known.get(&addr).unwrap().retry_at().is_none());
    advance(SEED_RECHECK + SECOND).await;
    actor.on_tick(now());
    assert_eq!(actor.candidates, [addr]);
    assert!(actor.peers.is_empty());
}

#[tokio::test(start_paused = true)]
async fn seed_release_preserves_normal_backoff() {
    let session = Session::new(SessionConfig {
        strict_loopback_per_ip: true,
        ..session_config()
    })
    .await
    .unwrap();
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, mut io, _) = actor(&session, dir.path());
    seed(&mut actor);
    partial_seed(&mut actor);

    let failed = spawn_peer_without_transport(&mut actor);
    let failed_addr = actor.peers[&failed].addr;
    actor
        .known
        .insert(failed_addr, Source::Manual, actor.ctx.info_hash);
    actor.known.get_mut(&failed_addr).unwrap().known_seed = true;
    let t0 = now();
    actor.on_peer(failed, PeerEvent::Disconnected);
    assert_eq!(actor.known.get(&failed_addr).unwrap().fails(), 1);
    let failed_deadline = t0
        + actor
            .known
            .get(&failed_addr)
            .unwrap()
            .retry_delay(actor.shared.cfg.reconnect_backoff);

    let permit = actor.shared.admission.try_conn().unwrap();
    actor.spawn_peer(
        SocketAddr::from(([127, 0, 0, 1], 45003)),
        Conn::Outgoing {
            swarm_id: actor.ctx.info_hash,
            plaintext_only: true,
            order: [None, None],
        },
        permit,
        None,
    );
    let collision_addr = SocketAddr::from(([127, 0, 0, 1], 45002));
    actor.add_candidates_from(
        vec![collision_addr],
        Source::Manual,
        true,
        actor.ctx.info_hash,
    );
    actor.connect_peers(t0);
    let reconnect_deadline = t0 + actor.shared.cfg.reconnect_backoff;
    assert_eq!(
        actor.known.get(&collision_addr).unwrap().retry_at(),
        Some(reconnect_deadline)
    );
    actor.known.get_mut(&collision_addr).unwrap().known_seed = true;

    select_file(&mut actor, &mut io, Priority::Normal).await;

    assert_eq!(actor.state, TorrentState::Downloading);
    assert_eq!(
        actor.known.get(&failed_addr).unwrap().retry_at(),
        Some(failed_deadline)
    );
    assert_eq!(
        actor.known.get(&collision_addr).unwrap().retry_at(),
        Some(reconnect_deadline)
    );
    assert!(actor.candidates.is_empty());
}

/// How the connection to a connected seed of a finished torrent ends.
#[derive(Clone, Copy, Debug, PartialEq)]
enum SeedEnd {
    /// We close it as redundant and the peer task ends cleanly.
    Redundant,
    /// The peer closes the stream cleanly.
    RemoteEof,
    /// The connection fails (protocol, I/O or timeout error).
    Error,
    /// We close it for another reason (here: a rotation-style close).
    OtherClose,
}

/// A finished torrent with one connected seed (known in the address book) whose
/// connection ends as `end`. Admission permits are exhausted so released addresses stay in
/// `candidates`. Returns the seed's address and the time the connection ended.
async fn finished_with_dropped_seed(
    actor: &mut Actor,
    seed_signal: PeerEvent,
    end: SeedEnd,
) -> (SocketAddr, Instant, Vec<ConnPermit>) {
    seed(actor);
    partial_seed(actor);
    let peer = connect_peer(actor, 1);
    let addr = actor.peers[&peer].addr;
    actor
        .known
        .insert(addr, Source::Manual, actor.ctx.info_hash);
    actor.known.get_mut(&addr).unwrap().active = true;
    actor.on_peer(peer, seed_signal);
    let permits: Vec<_> = std::iter::from_fn(|| actor.shared.admission.try_conn()).collect();
    match end {
        SeedEnd::Redundant => {
            advance(REDUNDANT_GRACE).await;
            actor.close_redundant(now());
            assert!(actor.peers[&peer].closing);
        }
        SeedEnd::OtherClose => actor.mark_closing_with(peer, AvailabilityWithdrawal::OnDisconnect),
        SeedEnd::RemoteEof | SeedEnd::Error => {}
    }
    let t0 = now();
    let ev = if end == SeedEnd::Error {
        PeerEvent::Disconnected
    } else {
        PeerEvent::Closed
    };
    actor.on_peer(peer, ev);
    assert!(actor.known.get(&addr).unwrap().known_seed);
    (addr, t0, permits)
}

/// #633: a seed that left a finished torrent only because neither side needed the other
/// waits like any known seed (never sooner than before) and is dialled again as soon as the
/// torrent wants data.
async fn assert_seed_close_released(seed_signal: PeerEvent, end: SeedEnd) {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, mut io, _) = actor(&session, dir.path());
    let (addr, t0, _permits) = finished_with_dropped_seed(&mut actor, seed_signal, end).await;
    assert_eq!(actor.known.retry_deadline(), Some(t0 + SEED_RECHECK));
    assert!(SEED_RECHECK >= actor.shared.cfg.reconnect_backoff);
    assert!(
        actor
            .known
            .due(t0 + actor.shared.cfg.reconnect_backoff)
            .is_empty()
    );

    select_file(&mut actor, &mut io, Priority::Normal).await;

    assert_eq!(now(), t0);
    assert_eq!(actor.state, TorrentState::Downloading);
    // The dropped connection's permit is free again, so the seed is dialled at once.
    assert_eq!(dials(&actor, addr), 1, "{end:?}");
    assert!(actor.candidates.is_empty());
    assert!(actor.known.get(&addr).unwrap().retry_at().is_none());
    assert!(actor.known.due(t0 + SEED_RECHECK).is_empty());
}

/// Connections to `addr` that are queued or being dialled.
fn dials(actor: &Actor, addr: SocketAddr) -> usize {
    actor.candidates.iter().filter(|&&a| a == addr).count()
        + actor
            .peers
            .values()
            .filter(|p| p.addr == addr && !p.closing)
            .count()
}

#[tokio::test(start_paused = true)]
async fn a_seed_we_closed_as_redundant_comes_back_when_the_torrent_downloads() {
    assert_seed_close_released(PeerEvent::HaveAll, SeedEnd::Redundant).await;
}

#[tokio::test(start_paused = true)]
async fn a_seed_that_closed_on_a_finished_torrent_comes_back_when_it_downloads() {
    assert_seed_close_released(PeerEvent::HaveAll, SeedEnd::RemoteEof).await;
    assert_seed_close_released(PeerEvent::UploadOnly(true), SeedEnd::RemoteEof).await;
}

/// A failed connection, or one we closed for another reason, keeps the normal backoff and
/// is not released by a selection change.
async fn assert_seed_drop_keeps_normal_backoff(end: SeedEnd) {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, mut io, _) = actor(&session, dir.path());
    let (addr, t0, _permits) =
        finished_with_dropped_seed(&mut actor, PeerEvent::HaveAll, end).await;
    let deadline = t0 + actor.shared.cfg.reconnect_backoff;
    assert_eq!(actor.known.retry_deadline(), Some(deadline), "{end:?}");

    select_file(&mut actor, &mut io, Priority::Normal).await;

    assert_eq!(actor.state, TorrentState::Downloading);
    assert!(actor.candidates.is_empty(), "{end:?}");
    assert!(actor.known.due(t0).is_empty());
    assert_eq!(actor.known.due(deadline), [addr]);
}

#[tokio::test(start_paused = true)]
async fn a_failed_seed_connection_keeps_normal_backoff_while_finished() {
    assert_seed_drop_keeps_normal_backoff(SeedEnd::Error).await;
}

#[tokio::test(start_paused = true)]
async fn a_seed_closed_for_another_reason_keeps_normal_backoff() {
    assert_seed_drop_keeps_normal_backoff(SeedEnd::OtherClose).await;
}

/// The selection changes after we asked the redundant seed to close but before its task
/// reports the close: the seed is redialled at once instead of after the normal backoff.
#[tokio::test(start_paused = true)]
async fn a_redundant_close_racing_a_selection_change_redials_at_once() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, mut io, _) = actor(&session, dir.path());
    seed(&mut actor);
    partial_seed(&mut actor);
    let peer = connect_peer(&mut actor, 1);
    let addr = actor.peers[&peer].addr;
    actor
        .known
        .insert(addr, Source::Manual, actor.ctx.info_hash);
    actor.known.get_mut(&addr).unwrap().active = true;
    actor.on_peer(peer, PeerEvent::HaveAll);
    advance(REDUNDANT_GRACE).await;
    actor.close_redundant(now());

    select_file(&mut actor, &mut io, Priority::Normal).await;
    assert_eq!(actor.state, TorrentState::Downloading);
    let t0 = now();
    actor.on_peer(peer, PeerEvent::Closed);

    assert_eq!(actor.known.retry_deadline(), Some(t0));
    assert_eq!(actor.known.due(t0), [addr]);
}

/// A seed that closes cleanly while we download is not deferred: normal backoff.
#[tokio::test(start_paused = true)]
async fn a_seed_closing_while_downloading_keeps_normal_backoff() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, _, _) = actor(&session, dir.path());
    seed(&mut actor);
    partial_seed(&mut actor);
    actor.set_state(TorrentState::Downloading);
    assert!(!actor.is_finished());
    let peer = connect_peer(&mut actor, 1);
    let addr = actor.peers[&peer].addr;
    actor
        .known
        .insert(addr, Source::Manual, actor.ctx.info_hash);
    actor.known.get_mut(&addr).unwrap().active = true;
    actor.on_peer(peer, PeerEvent::HaveAll);
    let t0 = now();
    actor.on_peer(peer, PeerEvent::Closed);
    assert_eq!(
        actor.known.retry_deadline(),
        Some(t0 + actor.shared.cfg.reconnect_backoff)
    );
}

/// Toggling the file between Skip and Normal while the seed keeps closing on us never
/// queues the address more than once and never schedules it sooner than the seed recheck
/// while finished.
#[tokio::test(start_paused = true)]
async fn toggling_selection_with_a_closing_seed_does_not_storm() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, mut io, _) = actor(&session, dir.path());
    let (addr, _, _permits) =
        finished_with_dropped_seed(&mut actor, PeerEvent::HaveAll, SeedEnd::RemoteEof).await;
    for _ in 0..5 {
        select_file(&mut actor, &mut io, Priority::Normal).await;
        assert_eq!(actor.state, TorrentState::Downloading);
        assert_eq!(dials(&actor, addr), 1);
        let key = actor
            .peers
            .iter()
            .find(|(_, p)| p.addr == addr)
            .map(|(&k, _)| k)
            .expect("seed dialled");
        actor.on_peer(
            key,
            PeerEvent::Connected {
                peer_id: Id20([1; 20]),
                swarm_id: actor.ctx.info_hash,
                encrypted: false,
                fell_back: false,
                transport: TransportKind::Tcp,
                transport_fell_back: false,
            },
        );
        actor.on_peer(key, PeerEvent::HaveAll);
        // Skip again; finishing waits on disk flushes, so set the finished state directly.
        partial_seed(&mut actor);
        assert!(actor.is_finished());
        // The seed closes on the finished torrent again; it is deferred, not redialled.
        actor.on_peer(key, PeerEvent::Closed);
        actor.connect_peers(now());
        assert_eq!(dials(&actor, addr), 0);
        assert_eq!(actor.known.retry_deadline(), Some(now() + SEED_RECHECK));
        advance(SECOND).await;
    }
    assert_eq!(actor.known.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn seed_release_deduplicates_bounded_candidates() {
    use super::super::addrbook::TOTAL_BUDGET;

    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, mut io, _) = actor(&session, dir.path());
    seed(&mut actor);
    partial_seed(&mut actor);
    let permits: Vec<_> = std::iter::from_fn(|| actor.shared.admission.try_conn()).collect();
    assert!(!permits.is_empty());
    let tracker = Source::Tracker(crate::trackers::TrackerId::new(0).unwrap());
    let swarm = actor.ctx.info_hash;
    let already_queued = SocketAddr::from(([127, 0, 0, 1], 45001));
    let missing = [45002, 45003].map(|port| SocketAddr::from(([127, 0, 0, 1], port)));
    let stale = SocketAddr::from(([127, 0, 0, 1], 45004));
    let seeds = [already_queued, missing[0], missing[1]];
    for seed in seeds {
        defer_known_seed(&mut actor, seed, now());
    }
    actor.add_candidates_from(seeds.to_vec(), tracker, true, swarm);
    assert!(
        actor.candidates.is_empty(),
        "tracker rediscovery leaves the deferrals in place"
    );

    let mut existing = Vec::new();
    for source in [
        tracker,
        Source::Dht,
        Source::Pex,
        Source::Manual,
        Source::Incoming,
        Source::Lsd,
    ] {
        let deferred = if source == tracker { seeds.len() } else { 0 };
        for _ in deferred..source.budget() {
            let addr = SocketAddr::from(([127, 0, 0, 1], 46000 + existing.len() as u16));
            actor.known.insert(addr, source, swarm);
            existing.push(addr);
        }
    }
    assert_eq!(actor.known.len(), TOTAL_BUDGET);
    actor.candidates.extend(existing);
    actor
        .candidates
        .extend([stale, already_queued, already_queued]);
    assert_eq!(actor.candidates.len(), TOTAL_BUDGET);
    let mut prefix = actor.candidates.clone();
    prefix.truncate(TOTAL_BUDGET - seeds.len());
    prefix.push_back(already_queued);

    select_file(&mut actor, &mut io, Priority::Normal).await;
    assert_eq!(actor.candidates.len(), TOTAL_BUDGET);
    assert!(actor.candidates.iter().take(prefix.len()).eq(&prefix));
    let tail: HashSet<_> = actor
        .candidates
        .iter()
        .skip(prefix.len())
        .copied()
        .collect();
    assert_eq!(tail, HashSet::from(missing));
    let expected = actor.candidates.clone();
    for _ in 0..2 {
        select_file(&mut actor, &mut io, Priority::Skip).await;
        while actor.state != TorrentState::Finished {
            actor.on_io(next_disk_event(&mut io).await);
        }
        actor.add_candidates_from(seeds.to_vec(), tracker, true, swarm);
        select_file(&mut actor, &mut io, Priority::Normal).await;
        assert_eq!(actor.candidates, expected);
    }
    assert!(actor.known.retry_deadline().is_none());
    assert!(actor.peers.is_empty());
}

#[tokio::test(start_paused = true)]
async fn paused_selection_does_not_dial() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, mut io, _) = actor(&session, dir.path());
    seed(&mut actor);
    partial_seed(&mut actor);
    let addr = SocketAddr::from(([127, 0, 0, 1], 45001));
    defer_known_seed(&mut actor, addr, now());
    let key = actor.next_key;
    actor.pause();

    select_file(&mut actor, &mut io, Priority::Normal).await;
    assert_eq!(actor.state, TorrentState::Downloading);
    assert!(actor.user_paused && actor.paused);
    assert_eq!(actor.candidates, [addr]);
    assert_eq!(actor.next_key, key);

    actor.resume();
    assert!(!actor.user_paused);
    assert!(actor.queued && actor.paused);
    assert_eq!(actor.next_key, key);

    actor.set_queued(false);
    assert!(!actor.queued && !actor.paused);
    assert!(actor.candidates.is_empty());
    assert_eq!(actor.next_key, key + 1);
    assert_eq!(actor.peers[&key].addr, addr);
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
async fn standby_can_be_quiet_but_pause_and_checking_keep_active_maintenance() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, _, _) = actor(&session, dir.path());
    seed(&mut actor);
    actor.set_queued(true);
    assert!(
        actor.quiet_eligible(),
        "an idle standby seed needs no active polling"
    );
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
