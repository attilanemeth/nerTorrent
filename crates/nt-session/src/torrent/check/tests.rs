use std::collections::VecDeque;
use std::io;
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::Duration;

use nt_bencode::OwnedValue;
use nt_core::{Bitfield, BlockRef, Id20, Id32};
use nt_hash::v2::FileVerifier;
use nt_metainfo::{MAX_PIECE_LENGTH, Metainfo};
use nt_storage::bound::{BoundFilePool, BoundFileStorage, SaveDirectory};
use nt_storage::{DiskPool, LayoutFile, StorageLayout};
use tokio::sync::oneshot;

use super::super::tests::{actor_with_metainfo, session_config, spawn_peer_without_transport};
use super::super::{BanKey, StreamCmd, TorrentMsg, maintenance};
use super::*;
use crate::peer_cmd::{self, PeerRx};
use crate::{Session, SessionConfig};

fn initial_key() -> ReadKey {
    ReadKey {
        purpose: Purpose::Initial,
        attempt: 1,
        pass: Pass::Verify,
        piece: 0,
        offset: 0,
    }
}

fn assert_allocation(read: CheckRead, real: u64, pad: u64, budget: usize, expected: usize) {
    let dir = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(dir.path()).unwrap();
    let file = std::fs::File::create(dir.path().join("payload")).unwrap();
    file.set_len(real).unwrap();
    let mut files = vec![LayoutFile {
        path: "payload".into(),
        length: real,
        pad: false,
    }];
    if pad > 0 {
        files.push(LayoutFile {
            path: ".pad/tail".into(),
            length: pad,
            pad: true,
        });
    }
    let layout = StorageLayout::new(files, MAX_PIECE_LENGTH).unwrap();
    let prepared = layout.output_path_keys_in(&root).unwrap();
    let storage = Arc::new(BoundFileStorage::new(
        prepared,
        Arc::new(BoundFilePool::default()),
    ));
    let store = StoreBuffer::new(budget);
    let permit = store.try_reserve(read.len() as usize).unwrap();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let pool = DiskPool::new(1, 1);
    assert!(
        pool.submit_blocking(read.disk_job(
            storage,
            RangePermit::new(permit, None, Arc::default()),
            None,
            tx,
            None,
        ))
        .is_ok()
    );
    let Some(IoEvent::CheckRead { result, permit, .. }) = rx.blocking_recv() else {
        panic!("disk worker did not return the check range");
    };
    let data = result.unwrap().try_into_mut().unwrap();
    assert_eq!(data.len(), expected);
    assert_eq!(data.capacity(), expected);
    assert_eq!(permit.store.bytes(), data.capacity());
    assert_eq!(store.reserved_bytes(), data.capacity());
    drop(data);
    drop(permit);
    assert_eq!(store.reserved_bytes(), 0);
}

#[test]
fn short_v2_check_allocates_and_reserves_only_real_data() {
    let real = 1037;
    let digest = nt_hash::sha256(&vec![0; real as usize]);
    let geometry = FileVerifier::new(u64::from(real), MAX_PIECE_LENGTH, Some(digest), None)
        .unwrap()
        .piece(0)
        .unwrap();
    let read = CheckState::new(initial_key(), 32 * 1024, PieceCheck::v2(geometry)).read;
    assert_allocation(
        read,
        u64::from(real),
        u64::from(MAX_PIECE_LENGTH - real),
        64 * 1024,
        real as usize,
    );
}

#[test]
fn max_size_v1_check_allocates_exactly_its_range_budget() {
    let real = MAX_PIECE_LENGTH;
    let budget = 64 * 1024;
    let limit = budget / 2;
    let read = CheckState::new(initial_key(), limit, PieceCheck::v1(real, Id20::default())).read;
    assert_allocation(read, u64::from(real), 0, budget, limit);
}

const PIECE: PieceIndex = PieceIndex(0);
const BLOCK: usize = BLOCK_SIZE as usize;
const MIB: usize = 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(10);

async fn session(store_buffer_bytes: usize) -> Session {
    Session::new(SessionConfig {
        store_buffer_bytes,
        disk_threads: 1,
        hasher_threads: 1,
        ..session_config()
    })
    .await
    .unwrap()
}

fn metainfo(piece_len: u32, data: &[u8]) -> Arc<Metainfo> {
    let hashes: Vec<_> = data
        .chunks(piece_len as usize)
        .flat_map(|piece| nt_hash::sha1(piece).0)
        .collect();
    let info = OwnedValue::dict()
        .with("name", "payload")
        .with("length", data.len() as i64)
        .with("piece length", i64::from(piece_len))
        .with("pieces", hashes);
    Arc::new(Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap())
}

fn start_download(actor: &mut Actor) {
    actor.set_queued(false);
    actor.slot_pending = false;
    actor.set_state(TorrentState::Downloading);
}

fn peer(actor: &mut Actor, ip: u8) -> (u32, PeerRx, SocketAddr) {
    let key = spawn_peer_without_transport(actor);
    let (tx, rx) = peer_cmd::channel(&actor.shared.memory);
    let addr = SocketAddr::from(([127, 0, 0, ip], 7000));
    let entry = actor.peers.get_mut(&key).unwrap();
    entry.addr = addr;
    entry.tx = tx;
    (key, rx, addr)
}

async fn block(actor: &mut Actor, peer: u32, offset: usize, data: &[u8]) {
    block_for_piece(actor, peer, PIECE, offset, data).await;
}

async fn block_for_piece(
    actor: &mut Actor,
    peer: u32,
    piece: PieceIndex,
    offset: usize,
    data: &[u8],
) {
    let permit = tokio::time::timeout(TIMEOUT, actor.shared.store.reserve(data.len()))
        .await
        .expect("block admission");
    let block = BlockRef {
        piece,
        offset: offset as u32,
        len: data.len() as u32,
    };
    actor.on_blocks(
        peer,
        vec![(block, Bytes::copy_from_slice(data))],
        permit,
        None,
    );
}

async fn deliver(actor: &mut Actor, peer: u32, data: &[u8]) {
    for (i, data) in data.chunks(BLOCK).enumerate() {
        block(actor, peer, i * BLOCK, data).await;
    }
}

async fn next(io: &mut mpsc::UnboundedReceiver<IoEvent>) -> IoEvent {
    tokio::time::timeout(TIMEOUT, io.recv())
        .await
        .expect("I/O timed out")
        .expect("actor channel closed")
}

async fn finish_initial_probe(actor: &mut Actor, io: &mut mpsc::UnboundedReceiver<IoEvent>) {
    assert!(actor.resume_pending);
    let event = next(io).await;
    assert!(matches!(event, IoEvent::ResumeLoaded(_)));
    observe(actor, event);
}

fn observe(actor: &mut Actor, mut event: IoEvent) {
    if let IoEvent::CheckRead {
        read,
        result: Ok(data),
        permit,
    } = &mut event
    {
        let data_buf = std::mem::take(data).try_into_mut().unwrap();
        assert_eq!(
            data_buf.capacity(),
            read.len() as usize,
            "storage backing capacity"
        );
        match &permit.verify {
            Some(verify) if actor.shared.store.capacity() == 0 => {
                assert_eq!(verify.bytes(), BLOCK);
                assert_eq!(permit.store.bytes(), 0);
            }
            Some(verify) => {
                assert_eq!(verify.bytes(), data_buf.capacity());
                assert_eq!(permit.store.bytes(), data_buf.capacity());
            }
            None => assert_eq!(permit.store.bytes(), data_buf.capacity()),
        }
        *data = data_buf.freeze();
    }
    actor.on_io(event);
    actor.advance_move();
}

async fn drain(actor: &mut Actor, io: &mut mpsc::UnboundedReceiver<IoEvent>) {
    while !actor.reads.idle() || !actor.pieces.is_empty() {
        observe(actor, next(io).await);
    }
}

fn assert_drained(actor: &Actor) {
    assert!(actor.reads.idle());
    assert_eq!(actor.shared.store.reserved_bytes(), 0);
    assert_eq!(actor.shared.verify.0.reserved_bytes(), 0);
    assert_eq!(actor.reads.evidence.reserved_bytes(), 0);
    assert_eq!(actor.reads.range_bytes.live.load(Ordering::Relaxed), 0);
    assert_eq!(actor.shared.memory.get(Gauge::Hash), 0);
    assert_eq!(actor.shared.memory.get(Gauge::Spill), 0);
}

#[derive(Default)]
struct ReadPlan {
    offsets: Vec<(u32, u32)>,
    errors: VecDeque<(u32, io::Error)>,
}

struct ObservedStorage {
    inner: Arc<dyn Storage>,
    plan: Arc<Mutex<ReadPlan>>,
}

impl Storage for ObservedStorage {
    fn layout(&self) -> &StorageLayout {
        self.inner.layout()
    }

    fn read(&self, piece: PieceIndex, offset: u32, len: u32) -> io::Result<Bytes> {
        {
            let mut plan = self.plan.lock().unwrap();
            plan.offsets.push((offset, len));
            if plan.errors.front().is_some_and(|(at, _)| *at == offset) {
                return Err(plan.errors.pop_front().unwrap().1);
            }
        }
        self.inner.read(piece, offset, len)
    }

    fn write(&self, piece: PieceIndex, offset: u32, blocks: &[Bytes]) -> io::Result<()> {
        self.inner.write(piece, offset, blocks)
    }

    fn flush(&self) -> io::Result<()> {
        self.inner.flush()
    }

    fn verify_file_lengths(&self) -> io::Result<()> {
        self.inner.verify_file_lengths()
    }
}

fn observe_storage(actor: &mut Actor, errors: Vec<(u32, io::Error)>) -> Arc<Mutex<ReadPlan>> {
    let plan = Arc::new(Mutex::new(ReadPlan {
        offsets: Vec::new(),
        errors: errors.into(),
    }));
    let ctx = Arc::get_mut(&mut actor.ctx).unwrap();
    ctx.storage = Arc::new(ObservedStorage {
        inner: Arc::clone(&ctx.storage),
        plan: Arc::clone(&plan),
    });
    plan
}

#[tokio::test]
async fn large_reverse_spills_verify_in_exact_ranges_and_wake_stream_reader() {
    for store in [8 * MIB, 16 * MIB] {
        let session = session(store).await;
        let dir = tempfile::tempdir().unwrap();
        let data: Vec<_> = (0..16 * MIB).map(|i| (i / BLOCK) as u8).collect();
        let (mut actor, _, mut io, _) =
            actor_with_metainfo(&session, dir.path(), metainfo(data.len() as u32, &data));
        let plan = observe_storage(&mut actor, Vec::new());
        start_download(&mut actor);
        let (sender, mut mailbox, _) = peer(&mut actor, 1);
        let (ack, acked) = oneshot::channel();
        actor
            .on_msg(TorrentMsg::Stream(
                StreamCmd::Range {
                    file: 0,
                    offset: 0,
                    len: BLOCK as u64,
                    bytes_per_sec: BLOCK as u64,
                },
                ack,
            ))
            .await;
        acked.await.unwrap().unwrap();
        let (reply, mut reader) = oneshot::channel();
        let (ack, _) = oneshot::channel();
        actor
            .on_msg(TorrentMsg::Stream(
                StreamCmd::Read {
                    file: 0,
                    offset: 0,
                    len: BLOCK as u64,
                    reply,
                },
                ack,
            ))
            .await;
        assert!(reader.try_recv().is_err());

        for (i, data) in data.chunks(BLOCK).enumerate().rev() {
            block(&mut actor, sender, i * BLOCK, data).await;
            if i == 17 {
                block(&mut actor, sender, i * BLOCK, &[0xff; BLOCK]).await;
            }
        }
        let grant = next_grant(&mut actor, &mut io).await;
        assert_eq!(actor.reads.evidence.reserved_bytes(), 0);
        let release = hold_hash_worker(&mut actor).await;
        let grant = prefetch_grant(&mut actor, &mut io, grant, Pass::Verify).await;
        observe(&mut actor, grant);
        release.send(()).unwrap();
        drain(&mut actor, &mut io).await;
        assert!(actor.picker.have(PIECE));
        while actor.range_reads != 0 {
            observe(&mut actor, next(&mut io).await);
        }
        assert_eq!(reader.try_recv().unwrap().unwrap(), &data[..BLOCK]);
        assert_eq!(actor.piece_verified_calls, 1);
        assert_eq!(mailbox.take_haves().1.collect::<Vec<_>>(), [PIECE]);
        assert_eq!(actor.spill_readback_bytes, data.len() as u64);
        assert_eq!(actor.wasted, BLOCK as u64);
        assert_eq!(actor.reads.peak(), 2 * MAX_CHUNK);
        let offsets = &plan.lock().unwrap().offsets;
        assert_eq!(
            offsets
                .iter()
                .copied()
                .filter(|(_, len)| *len == MAX_CHUNK as u32)
                .collect::<Vec<_>>(),
            (0..data.len())
                .step_by(MAX_CHUNK)
                .map(|at| (at as u32, MAX_CHUNK as u32))
                .collect::<Vec<_>>()
        );
        assert_drained(&actor);
    }
}

#[tokio::test]
async fn tiny_store_spill_evidence_bans_only_bad_sender_after_verified_retry() {
    let session = session(4093).await;
    let dir = tempfile::tempdir().unwrap();
    let data: Vec<_> = (0..2 * BLOCK + 37).map(|i| (i / BLOCK) as u8).collect();
    std::fs::write(dir.path().join("payload"), &data[..BLOCK]).unwrap();
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(4 * BLOCK_SIZE, &data));
    start_download(&mut actor);
    let (good, _good_mailbox, good_addr) = peer(&mut actor, 1);
    let (bad, _bad_mailbox, bad_addr) = peer(&mut actor, 2);
    let mut restored = Bitfield::new(3);
    restored.set(0);
    actor.restored_partial.insert(PIECE, restored);
    actor.restore_partials();
    block(&mut actor, bad, 2 * BLOCK, &[42; 37]).await;
    // Only one address is known, but the restored first block has no sender.
    block(&mut actor, bad, BLOCK, &data[BLOCK..2 * BLOCK]).await;
    drain(&mut actor, &mut io).await;
    assert!(!actor.picker.have(PIECE));
    assert!(actor.smart.tracks(0));
    assert_eq!(actor.banned.len(), 0);
    assert_eq!(actor.hash_failures, 1);
    assert_drained(&actor);

    deliver(&mut actor, good, &data).await;
    let grant = next_grant(&mut actor, &mut io).await;
    assert_eq!(actor.reads.evidence.reserved_bytes(), 3 * size_of::<u64>());
    observe(&mut actor, grant);
    drain(&mut actor, &mut io).await;
    assert!(actor.picker.have(PIECE));
    assert!(!actor.smart.tracks(0));
    assert!(actor.banned.contains(&BanKey::of(bad_addr)));
    assert!(!actor.banned.contains(&BanKey::of(good_addr)));
    assert_eq!(actor.reads.peak(), 4093);
    assert_eq!(actor.spill_readback_bytes, data.len() as u64 * 2);
    assert_drained(&actor);
}

#[tokio::test]
async fn admitted_solo_failure_confirms_digest_with_full_evidence_budget_after_pruning() {
    let session = session(BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, b"good"));
    start_download(&mut actor);
    let (bad, _mailbox, addr) = peer(&mut actor, 1);
    // Keep the fingerprint budget exhausted through both passes.
    let budget = actor
        .reads
        .evidence
        .try_reserve(MAX_EVIDENCE_BYTES)
        .unwrap();
    deliver(&mut actor, bad, b"evil").await;
    let grant = next_grant(&mut actor, &mut io).await;
    assert_eq!(actor.reads.evidence.reserved_bytes(), MAX_EVIDENCE_BYTES);
    actor.key_addrs.remove(&bad);
    observe(&mut actor, grant);
    let confirmation = next_grant(&mut actor, &mut io).await;
    assert!(matches!(confirmation, IoEvent::CheckGranted { key, .. }
        if key.pass == Pass::Evidence && key.offset == 0));
    assert_eq!(actor.picker.hashing_count(), 1);
    assert_eq!(actor.banned.len(), 0);
    observe(&mut actor, confirmation);
    drain(&mut actor, &mut io).await;
    assert_eq!(actor.hash_failures, 1);
    assert_eq!(actor.banned.len(), 1);
    assert!(actor.banned.contains(&BanKey::of(addr)));
    assert!(!actor.smart.tracks(0));
    assert_eq!(actor.piece_verified_calls, 0);
    drop(budget);
    assert_drained(&actor);
}

#[tokio::test]
async fn untracked_spills_verify_without_fingerprints_regardless_of_sources() {
    for mixed in [false, true] {
        let session = session(BLOCK).await;
        let dir = tempfile::tempdir().unwrap();
        let data = vec![3; 2 * BLOCK];
        let (mut actor, _, mut io, _) =
            actor_with_metainfo(&session, dir.path(), metainfo(2 * BLOCK_SIZE, &data));
        start_download(&mut actor);
        let (first, _mailbox, _) = peer(&mut actor, 1);
        let (other, _other_mailbox, _) = peer(&mut actor, 1);
        block(&mut actor, first, 0, &data[..BLOCK]).await;
        block(
            &mut actor,
            if mixed { other } else { first },
            BLOCK,
            &data[BLOCK..],
        )
        .await;
        if !mixed {
            actor.key_addrs.remove(&first);
        }
        let grant = next_grant(&mut actor, &mut io).await;
        assert_eq!(actor.reads.evidence.reserved_bytes(), 0);
        observe(&mut actor, grant);
        drain(&mut actor, &mut io).await;
        assert_eq!(actor.piece_verified_calls, 1);
        assert_drained(&actor);
    }
}

#[tokio::test]
async fn two_spills_share_a_slot_while_the_first_hash_callback_is_outstanding() {
    let session = session(0).await;
    let dir = tempfile::tempdir().unwrap();
    let data = vec![7; BLOCK + 37];
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, &data));
    start_download(&mut actor);
    for (piece, bytes) in data.chunks(BLOCK).enumerate() {
        let block = BlockRef {
            piece: PieceIndex(piece as u32),
            offset: 0,
            len: bytes.len() as u32,
        };
        actor.on_blocks(
            0,
            vec![(block, Bytes::copy_from_slice(bytes))],
            Permit::empty(),
            None,
        );
    }
    let grant = next_grant(&mut actor, &mut io).await;
    observe(&mut actor, grant);
    loop {
        let event = next(&mut io).await;
        let disk_reply = matches!(event, IoEvent::CheckRead { .. });
        observe(&mut actor, event);
        if disk_reply {
            break;
        }
    }
    // Deliver the second grant before the first hash callback in either send order.
    let (grant, hashed) = match (next(&mut io).await, next(&mut io).await) {
        (grant @ IoEvent::CheckGranted { .. }, hashed @ IoEvent::CheckHashed { .. })
        | (hashed @ IoEvent::CheckHashed { .. }, grant @ IoEvent::CheckGranted { .. }) => {
            (grant, hashed)
        }
        _ => panic!("expected the second grant and the first verdict"),
    };
    observe(&mut actor, grant);
    assert_eq!(actor.reads.flights.len(), 2);
    assert_eq!(actor.shared.verify.0.reserved_bytes(), BLOCK);
    assert_eq!(
        actor.stats_snapshot(maintenance::now()).read_bytes_peak,
        BLOCK as u64
    );
    observe(&mut actor, hashed);
    drain(&mut actor, &mut io).await;
    assert_eq!(actor.piece_verified_calls, 2);
    assert_drained(&actor);
}

async fn next_grant(actor: &mut Actor, io: &mut mpsc::UnboundedReceiver<IoEvent>) -> IoEvent {
    loop {
        let event = next(io).await;
        if matches!(event, IoEvent::CheckGranted { .. }) {
            return event;
        }
        observe(actor, event);
    }
}

async fn hold_hash_worker(actor: &mut Actor) -> std::sync::mpsc::Sender<()> {
    let (entered, waiting) = oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    actor.submit_v2(VerificationJob::check_range(
        PieceCheck::v1(1, Id20::default()),
        Bytes::from_static(b"x"),
        move |_| {
            entered.send(()).unwrap();
            blocked.recv_timeout(TIMEOUT).unwrap();
        },
    ));
    tokio::time::timeout(TIMEOUT, waiting)
        .await
        .unwrap()
        .unwrap();
    release
}

#[tokio::test]
async fn verification_admission_is_visible_at_zero_progress_while_paused() {
    let session = session(BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("payload"), b"good").unwrap();
    let (mut actor, _, mut io, stats) =
        actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, b"good"));
    let held = session.shared.store.try_reserve(BLOCK).unwrap();
    actor.check_deferred = true;
    actor.publish();
    assert_eq!(stats.borrow().verification, VerificationState::Queued);
    assert_eq!(actor.pieces_rechecked, 0);

    // Pause starts this check without granting any transfer or network permission.
    actor.pause();
    finish_initial_probe(&mut actor, &mut io).await;
    assert_eq!(stats.borrow().state, TorrentState::Paused);
    assert_eq!(stats.borrow().verification, VerificationState::Queued);
    assert_eq!(actor.pieces_rechecked, 1, "submission is not admission");
    assert!(actor.reads.waiter.is_some());
    drop(held);
    let granted = next_grant(&mut actor, &mut io).await;
    assert_eq!(actor.verification_state(), VerificationState::Queued);
    observe(&mut actor, granted);
    assert_eq!(stats.borrow().verification, VerificationState::Checking);
    assert_eq!(stats.borrow().pieces_have, 0);
    assert_eq!(stats.borrow().state, TorrentState::Paused);

    // Hold each completion in this test's mailbox: no timer or large payload is needed.
    let read = next(&mut io).await;
    assert!(matches!(read, IoEvent::CheckRead { .. }));
    observe(&mut actor, read);
    assert_eq!(actor.verification_state(), VerificationState::Checking);
    let hashed = next(&mut io).await;
    assert!(matches!(hashed, IoEvent::CheckHashed { .. }));
    observe(&mut actor, hashed);
    assert!(actor.lengths_pending);
    assert_eq!(actor.verification_state(), VerificationState::Checking);
    let lengths = next(&mut io).await;
    assert!(matches!(lengths, IoEvent::LengthsVerified { .. }));
    observe(&mut actor, lengths);
    assert_eq!(stats.borrow().verification, VerificationState::Idle);
    assert_eq!(stats.borrow().state, TorrentState::Paused);
    assert!(actor.user_paused && actor.paused);
    assert_eq!(stats.borrow().downloaded, 0);
    assert_eq!(stats.borrow().peers, 0);
    assert_drained(&actor);
}

#[tokio::test]
async fn pause_publishes_immediate_admission_before_any_completion() {
    let session = session(BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("payload"), b"good").unwrap();
    let (mut actor, _, mut io, stats) =
        actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, b"good"));
    actor.check_deferred = true;
    actor.pause();
    assert_eq!(stats.borrow().state, TorrentState::Paused);
    assert_eq!(stats.borrow().verification, VerificationState::Checking);
    assert_eq!(stats.borrow().pieces_have, 0);
    actor.fail("test cleanup".into());
    observe(&mut actor, next(&mut io).await);
    assert_drained(&actor);
}

#[tokio::test]
async fn selection_holds_unstarted_checks_but_does_not_hide_admitted_work() {
    let session = session(BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("payload"), b"good").unwrap();
    let (mut actor, _, mut io, stats) =
        actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, b"good"));
    // Hold selection completion as the actor would while its worker owns the job.
    actor.select.busy = true;
    actor.start_check();
    finish_initial_probe(&mut actor, &mut io).await;
    assert_eq!(stats.borrow().verification, VerificationState::Queued);
    assert_eq!(actor.check_in_flight, 0);
    actor.select.busy = false;
    actor.pump_check();
    actor.publish_verification_change();
    assert_eq!(stats.borrow().verification, VerificationState::Checking);
    assert_eq!(stats.borrow().pieces_have, 0);

    actor.select.busy = true;
    actor.publish();
    assert_eq!(stats.borrow().verification, VerificationState::Checking);
    observe(&mut actor, next(&mut io).await);
    assert_eq!(stats.borrow().verification, VerificationState::Checking);
    observe(&mut actor, next(&mut io).await);
    assert_eq!(stats.borrow().verification, VerificationState::Checking);
    actor.select.busy = false;
    actor.pump_check();
    assert!(actor.lengths_pending);
    observe(&mut actor, next(&mut io).await);
    assert_eq!(stats.borrow().verification, VerificationState::Idle);
    assert_drained(&actor);
}

#[tokio::test]
async fn granted_range_waits_for_disk_admission_before_reporting_checking() {
    let session = session(BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("payload"), b"good").unwrap();
    let (mut actor, _, mut io, stats) =
        actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, b"good"));
    let (entered, waiting) = oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let shared = Arc::clone(&session.shared);
    assert!(
        tokio::task::spawn_blocking(move || shared.disk.submit_maintenance(0, move || {
            let _ = entered.send(());
            blocked.recv_timeout(TIMEOUT).unwrap();
        }))
        .await
        .unwrap()
    );
    tokio::time::timeout(TIMEOUT, waiting)
        .await
        .unwrap()
        .unwrap();

    // Charge a queued no-op with the full disk byte budget. The worker gate keeps
    // the charge reserved without allocating a large payload or racing a timer.
    let (done, drained) = oneshot::channel();
    let work = move || {
        let _ = done.send(());
    };
    let shared = Arc::clone(&session.shared);
    let charge = shared.disk.maintenance_budget() - size_of_val(&work);
    assert!(
        tokio::task::spawn_blocking(move || shared.disk.submit_maintenance(charge, work))
            .await
            .unwrap()
    );
    actor.start_check();
    finish_initial_probe(&mut actor, &mut io).await;
    assert!(
        actor.reads.waiter.is_none(),
        "the range has its buffer permit"
    );
    assert_eq!(actor.pending_disk.len(), 1);
    assert!(!actor.reads.initial_started);
    assert_eq!(stats.borrow().verification, VerificationState::Queued);

    release.send(()).unwrap();
    tokio::time::timeout(TIMEOUT, drained)
        .await
        .unwrap()
        .unwrap();
    actor.retry_disk_jobs();
    assert!(actor.pending_disk.is_empty());
    assert_eq!(stats.borrow().verification, VerificationState::Checking);
    assert_eq!(stats.borrow().pieces_have, 0);
    actor.fail("test cleanup".into());
    observe(&mut actor, next(&mut io).await);
    assert_drained(&actor);
}

#[tokio::test]
async fn first_grant_during_descriptor_backoff_stays_queued_and_failure_clears_phase() {
    let session = session(BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("payload"), b"good").unwrap();
    let (mut actor, _, mut io, stats) =
        actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, b"good"));
    let held = session.shared.store.try_reserve(BLOCK).unwrap();
    actor.start_check();
    finish_initial_probe(&mut actor, &mut io).await;
    drop(held);
    let granted = next_grant(&mut actor, &mut io).await;
    let retry_at = maintenance::now() + Duration::from_secs(30);
    actor.fd_backoff_until = Some(retry_at);
    observe(&mut actor, granted);
    assert_eq!(actor.verification_state(), VerificationState::Queued);
    assert!(!actor.reads.initial_started);
    assert_eq!(actor.reads.retry.len(), 1);
    actor.retry_check_reads(retry_at);
    actor.publish_verification_change();
    assert_eq!(stats.borrow().verification, VerificationState::Checking);
    let stale = next(&mut io).await;
    assert!(matches!(stale, IoEvent::CheckRead { .. }));
    actor.fail("test verification failure".into());
    assert_eq!(stats.borrow().state, TorrentState::Error);
    assert_eq!(stats.borrow().verification, VerificationState::Idle);
    observe(&mut actor, stale);
    assert_eq!(stats.borrow().verification, VerificationState::Idle);
    assert_drained(&actor);
}

#[tokio::test]
async fn recheck_drain_reports_queued_even_with_old_complete_progress() {
    let session = session(BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _, _, stats) =
        actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, b"good"));
    actor.picker.set_have(PIECE);
    actor.pieces_rechecked = 1;
    actor.set_state(TorrentState::Seeding);
    actor.pause();
    actor.recheck();
    assert!(actor.recheck_drain);
    assert_eq!(stats.borrow().state, TorrentState::Paused);
    assert_eq!(stats.borrow().pieces_have, 1);
    assert_eq!(stats.borrow().verification, VerificationState::Queued);
    actor.fail("test stopped during drain".into());
    assert_eq!(stats.borrow().verification, VerificationState::Idle);
}

async fn prefetch_grant(
    actor: &mut Actor,
    io: &mut mpsc::UnboundedReceiver<IoEvent>,
    first: IoEvent,
    pass: Pass,
) -> IoEvent {
    observe(actor, first);
    let first_read = next(io).await;
    assert!(matches!(first_read, IoEvent::CheckRead { read, .. }
        if read.key.pass == pass && read.key.offset == 0));
    observe(actor, first_read);
    let prefetch = next_grant(actor, io).await;
    assert!(matches!(prefetch, IoEvent::CheckGranted { key, .. }
        if key.pass == pass && key.offset == MAX_CHUNK as u32));
    assert_eq!(actor.shared.verify.0.reserved_bytes(), 2 * MAX_CHUNK);
    assert_eq!(actor.shared.store.reserved_bytes(), 2 * MAX_CHUNK);
    prefetch
}

fn abandon(actor: &mut Actor) {
    actor.picker.on_hash_result(PIECE, false);
    actor.abandon_received_piece(PIECE.0);
}

#[tokio::test]
async fn stale_grant_cannot_issue_a_disk_read_for_its_replacement() {
    let session = session(4 * BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    let data = vec![7; 2 * BLOCK + 37];
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(4 * BLOCK_SIZE, &data));
    let plan = observe_storage(&mut actor, Vec::new());
    start_download(&mut actor);
    deliver(&mut actor, 0, &data).await;
    let stale = next_grant(&mut actor, &mut io).await;
    assert_eq!(actor.shared.store.reserved_bytes(), 2 * BLOCK);
    abandon(&mut actor);

    deliver(&mut actor, 0, &data).await;
    for _ in 0..3 {
        let event = next(&mut io).await;
        assert!(matches!(event, IoEvent::BlocksWritten { .. }));
        observe(&mut actor, event);
    }
    assert!(actor.reads.waiter.is_some());
    observe(&mut actor, stale);
    assert!(
        actor.reads.waiter.is_some(),
        "stale grant stole the new waiter's position"
    );
    drain(&mut actor, &mut io).await;
    assert_eq!(
        plan.lock().unwrap().offsets,
        [(0, 2 * BLOCK_SIZE), (2 * BLOCK_SIZE, 37)]
    );
    assert!(actor.picker.have(PIECE));
    assert_eq!(actor.spill_readback_bytes, data.len() as u64);
    assert_drained(&actor);
}

#[tokio::test]
async fn stale_hash_retains_its_drain_slot_and_has_no_effect_on_replacement() {
    let session = session(BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    let data = b"good";
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, data));
    start_download(&mut actor);
    deliver(&mut actor, 0, b"evil").await;
    let grant = next_grant(&mut actor, &mut io).await;
    observe(&mut actor, grant);
    observe(&mut actor, next(&mut io).await);
    let stale = next(&mut io).await;
    assert!(matches!(stale, IoEvent::CheckHashed { .. }));
    abandon(&mut actor);
    assert!(
        !actor.reads.idle(),
        "the hash callback is still outstanding"
    );
    assert_eq!(actor.reads.evidence.reserved_bytes(), 0);

    deliver(&mut actor, 0, data).await;
    let grant = next_grant(&mut actor, &mut io).await;
    observe(&mut actor, grant);
    observe(&mut actor, stale);
    assert_eq!(actor.hash_failures, 0);
    assert_eq!(actor.spill_readback_bytes, 0);
    assert!(!actor.picker.have(PIECE));
    drain(&mut actor, &mut io).await;
    assert!(actor.picker.have(PIECE));
    assert_eq!(actor.spill_readback_bytes, data.len() as u64);
    assert_drained(&actor);
}

#[cfg(any(unix, windows))]
fn fd_error() -> io::Error {
    io::Error::from_raw_os_error(if cfg!(unix) { 24 } else { 4 })
}

#[cfg(any(unix, windows))]
async fn reach_backoff(actor: &mut Actor, io: &mut mpsc::UnboundedReceiver<IoEvent>) {
    while !actor.fd_starved(maintenance::now()) {
        observe(actor, next(io).await);
    }
    assert_eq!(actor.shared.store.reserved_bytes(), 0);
    assert_eq!(actor.shared.verify.0.reserved_bytes(), 0);
    assert_eq!(actor.spill_readback_bytes, 0);
    assert_eq!(actor.hash_failures, 0);
}

#[cfg(any(unix, windows))]
fn expire_backoff(actor: &mut Actor) {
    let now = maintenance::now();
    actor.fd_backoff_until = Some(now);
    actor.retry_pending(now);
}

#[cfg(any(unix, windows))]
#[tokio::test]
async fn two_mid_piece_fd_failures_keep_hash_and_evidence_on_old_storage_during_move() {
    for corrupt in [false, true] {
        let session = session(2 * BLOCK).await;
        let old = tempfile::tempdir().unwrap();
        let new = tempfile::tempdir().unwrap();
        let data = vec![13; 2 * BLOCK + 37];
        let (mut actor, mut messages, mut io, _) =
            actor_with_metainfo(&session, old.path(), metainfo(4 * BLOCK_SIZE, &data));
        let plan = observe_storage(
            &mut actor,
            vec![(BLOCK_SIZE, fd_error()), (BLOCK_SIZE, fd_error())],
        );
        start_download(&mut actor);
        let (first, _mailbox, first_addr) = peer(&mut actor, 1);
        let (second, _mailbox2, second_addr) = peer(&mut actor, 2);
        let first_block = if corrupt {
            vec![42; BLOCK]
        } else {
            data[..BLOCK].to_vec()
        };
        block(&mut actor, first, 0, &first_block).await;
        block(&mut actor, second, BLOCK, &data[BLOCK..2 * BLOCK]).await;
        block(&mut actor, second, 2 * BLOCK, &data[2 * BLOCK..]).await;
        reach_backoff(&mut actor, &mut io).await;
        assert_eq!(actor.reads.evidence.reserved_bytes(), 0);
        let (reply, moved) = oneshot::channel();
        actor.start_move(new.path().to_path_buf(), None, None, false, None, reply);
        assert!(!new.path().join("payload").exists());
        assert!(!actor.picker.have(PIECE));
        while !actor.peers.is_empty() {
            let msg = tokio::time::timeout(TIMEOUT, messages.recv())
                .await
                .unwrap()
                .unwrap();
            actor.on_msg(msg).await;
        }

        expire_backoff(&mut actor);
        reach_backoff(&mut actor, &mut io).await;
        assert_eq!(actor.reads.evidence.reserved_bytes(), 0);
        assert!(actor.mv.is_some());
        expire_backoff(&mut actor);
        while actor.mv.is_some() {
            observe(&mut actor, next(&mut io).await);
        }
        moved.await.unwrap().unwrap();
        assert_eq!(actor.picker.have(PIECE), !corrupt);
        assert_eq!(actor.piece_verified_calls, usize::from(!corrupt));
        let mut offsets = vec![
            (0, BLOCK_SIZE),
            (BLOCK_SIZE, BLOCK_SIZE),
            (BLOCK_SIZE, BLOCK_SIZE),
            (BLOCK_SIZE, BLOCK_SIZE),
            (2 * BLOCK_SIZE, 37),
        ];
        if corrupt {
            offsets.extend([
                (0, BLOCK_SIZE),
                (BLOCK_SIZE, BLOCK_SIZE),
                (2 * BLOCK_SIZE, 37),
            ]);
        }
        assert_eq!(plan.lock().unwrap().offsets, offsets);
        assert!(!old.path().join("payload").exists());
        assert_eq!(actor.spill_readback_bytes, data.len() as u64);
        if corrupt {
            assert!(actor.smart.tracks(0));
            assert_eq!(actor.banned.len(), 0);
            actor.set_queued(false);
            let (retry_peer, _retry_mailbox, _) = peer(&mut actor, 3);
            let available = Bitfield::full(1);
            actor.picker.add_peer_bitfield(&available);
            let mut requests = Vec::new();
            actor
                .picker
                .pick(nt_picker::PeerKey(retry_peer), &available, 3, &mut requests);
            assert_eq!(requests.len(), 3);
            deliver(&mut actor, retry_peer, &data).await;
            drain(&mut actor, &mut io).await;
            assert!(actor.picker.have(PIECE));
            assert_eq!(actor.piece_verified_calls, 1);
            assert_eq!(actor.spill_readback_bytes, 2 * data.len() as u64);
            assert!(!actor.smart.tracks(0));
            assert_eq!(actor.banned.len(), 1);
            assert!(actor.banned.contains(&BanKey::of(first_addr)));
            assert!(!actor.banned.contains(&BanKey::of(second_addr)));
        }
        assert_eq!(std::fs::read(new.path().join("payload")).unwrap(), data);
        assert_drained(&actor);
    }
}

#[cfg(any(unix, windows))]
#[tokio::test]
async fn recheck_cancels_an_fd_parked_spill_and_checks_landed_data() {
    let session = session(2 * BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    let data = vec![3; 2 * BLOCK + 37];
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(4 * BLOCK_SIZE, &data));
    let plan = observe_storage(&mut actor, vec![(BLOCK_SIZE, fd_error())]);
    start_download(&mut actor);
    deliver(&mut actor, 0, &data).await;
    reach_backoff(&mut actor, &mut io).await;
    actor.recheck();
    assert_drained(&actor);
    expire_backoff(&mut actor);
    actor.restart_check();
    observe(&mut actor, next(&mut io).await);
    assert!(!actor.recheck_drain);
    assert_eq!(actor.check_in_flight, 1);
    // The failed spill used the old storage. Observe the recheck reads on its replacement.
    let mut offsets = Vec::new();
    while !actor.reads.idle() {
        let event = next(&mut io).await;
        if let IoEvent::CheckRead { read, .. } = &event {
            offsets.push((read.key.offset, read.len()));
        }
        observe(&mut actor, event);
    }
    assert!(actor.picker.have(PIECE));
    assert_eq!(actor.spill_readback_bytes, 0);
    assert_eq!(
        plan.lock().unwrap().offsets,
        [(0, BLOCK_SIZE), (BLOCK_SIZE, BLOCK_SIZE)]
    );
    assert_eq!(
        offsets,
        [
            (0, BLOCK_SIZE),
            (BLOCK_SIZE, BLOCK_SIZE),
            (2 * BLOCK_SIZE, 37)
        ]
    );
    assert_drained(&actor);
}

#[tokio::test]
async fn cancelled_initial_read_drains_and_a_prior_generation_cannot_finish_the_recheck() {
    let session = session(2 * BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("payload"), b"good").unwrap();
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, b"good"));
    actor.check_deferred = false;
    actor.start_check();
    finish_initial_probe(&mut actor, &mut io).await;
    let read = next(&mut io).await;
    let IoEvent::CheckRead { read: old, .. } = &read else {
        panic!("initial disk read");
    };
    let stale = old.key;
    actor.recheck();
    actor.restart_check();
    assert_eq!(actor.verification_state(), VerificationState::Queued);
    assert!(
        actor.recheck_drain,
        "the initial disk callback still has a drain slot"
    );
    observe(&mut actor, read);
    actor.restart_check();
    observe(&mut actor, next(&mut io).await);
    assert!(!actor.recheck_drain);
    assert_eq!(actor.check_in_flight, 1);
    observe(&mut actor, next(&mut io).await);
    observe(
        &mut actor,
        IoEvent::CheckHashed {
            key: stale,
            result: CheckProgress::Done(PieceVerdict::Checked(true), None),
        },
    );
    assert_eq!(actor.check_in_flight, 1);
    assert!(!actor.picker.have(PIECE));
    drain(&mut actor, &mut io).await;
    assert!(actor.picker.have(PIECE));
    assert_drained(&actor);
}

#[tokio::test]
async fn zero_store_spill_and_initial_check_share_one_fully_charged_short_tail_slot() {
    let session = session(0).await;
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let (mut spill, _, mut spill_io, _) =
        actor_with_metainfo(&session, a.path(), metainfo(BLOCK_SIZE, b"spill"));
    std::fs::write(b.path().join("payload"), b"check").unwrap();
    let (mut initial, _, mut initial_io, _) =
        actor_with_metainfo(&session, b.path(), metainfo(BLOCK_SIZE, b"check"));
    start_download(&mut spill);
    deliver(&mut spill, 0, b"spill").await;

    let first = next_grant(&mut spill, &mut spill_io).await;
    observe(&mut spill, first);
    let first_read = next(&mut spill_io).await;
    assert_eq!(session.shared.verify.0.reserved_bytes(), BLOCK);
    assert_eq!(spill.verification_state(), VerificationState::Idle);
    initial.start_check();
    finish_initial_probe(&mut initial, &mut initial_io).await;
    assert!(initial.reads.waiter.is_some());
    tokio::task::yield_now().await;
    assert!(initial_io.try_recv().is_err());

    observe(&mut spill, first_read);
    observe(&mut spill, next(&mut spill_io).await);
    let second = next_grant(&mut initial, &mut initial_io).await;
    assert_eq!(session.shared.verify.0.reserved_bytes(), BLOCK);
    observe(&mut initial, second);
    drain(&mut initial, &mut initial_io).await;
    assert!(spill.picker.have(PIECE));
    assert!(initial.picker.have(PIECE));
    assert_eq!(spill.reads.peak(), BLOCK);
    assert_eq!(initial.reads.peak(), BLOCK);
    assert_drained(&initial);
    assert_drained(&spill);
}

#[tokio::test]
async fn spill_storage_failures_and_hybrid_disagreement_do_not_attribute_to_peers() {
    let session = session(BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    let data = b"local";
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, data));
    start_download(&mut actor);
    observe_storage(&mut actor, vec![(0, io::ErrorKind::UnexpectedEof.into())]);
    let (sender, _mailbox, _) = peer(&mut actor, 1);
    deliver(&mut actor, sender, data).await;
    drain(&mut actor, &mut io).await;
    assert_eq!(actor.spill_readback_bytes, data.len() as u64);
    assert!(!actor.picker.have(PIECE));
    assert_eq!(actor.hash_failures, 0);
    assert_eq!(actor.banned.len(), 0);
    assert_eq!(actor.smart.len(), 0);
    assert_drained(&actor);

    let mut raw = b"d9:file treed7:payloadd0:d6:lengthi5e11:pieces root32:".to_vec();
    raw.extend_from_slice(Id32([1; 32]).as_bytes());
    raw.extend_from_slice(
        b"eee6:lengthi5e12:meta versioni2e4:name7:payload12:piece lengthi16384e6:pieces20:",
    );
    raw.extend_from_slice(nt_hash::sha1(data).as_bytes());
    raw.push(b'e');
    let dir = tempfile::tempdir().unwrap();
    let meta = Arc::new(Metainfo::from_info_bytes(&raw).unwrap());
    let (mut actor, _, mut io, _) = actor_with_metainfo(&session, dir.path(), meta);
    start_download(&mut actor);
    let (sender, _mailbox, _) = peer(&mut actor, 1);
    deliver(&mut actor, sender, data).await;
    drain(&mut actor, &mut io).await;
    assert_eq!(actor.state, TorrentState::Error);
    assert_eq!(actor.picker.hash_failures(PIECE), 0);
    assert_eq!(actor.hash_failures, 0);
    assert_eq!(actor.banned.len(), 0);
    assert_eq!(actor.smart.len(), 0);
    assert_eq!(actor.spill_readback_bytes, data.len() as u64);
    assert_drained(&actor);
}

#[tokio::test]
async fn contention_spills_share_four_mib_while_positive_store_initial_check_reads_whole() {
    let session = session(8 * MIB).await;
    // A buffered partial in another torrent can force these small pieces to spill.
    let partial = session.shared.partial.try_admit(4 * MIB).unwrap();
    let root = tempfile::tempdir().unwrap();
    let in_flight = MAX_VERIFY_BYTES / MAX_CHUNK;
    let mut actors = Vec::new();
    let mut first_reads = Vec::new();
    for i in 0..=in_flight {
        let dir = root.path().join(i.to_string());
        std::fs::create_dir(&dir).unwrap();
        let data = vec![i as u8; 2 * MAX_CHUNK];
        let (mut actor, _, mut io, _) =
            actor_with_metainfo(&session, &dir, metainfo(data.len() as u32, &data));
        start_download(&mut actor);
        deliver(&mut actor, 0, &data).await;
        assert_eq!(actor.pieces_spilled, 1);
        if i < in_flight {
            let grant = next_grant(&mut actor, &mut io).await;
            observe(&mut actor, grant);
            let event = next(&mut io).await;
            assert!(
                matches!(event, IoEvent::CheckRead { result: Ok(ref data), .. } if data.len() == MAX_CHUNK)
            );
            first_reads.push(event);
        } else {
            for _ in data.chunks(BLOCK) {
                let event = next(&mut io).await;
                assert!(matches!(event, IoEvent::BlocksWritten { .. }));
                observe(&mut actor, event);
            }
            assert!(actor.reads.waiter.is_some());
            tokio::task::yield_now().await;
            assert!(io.try_recv().is_err());
        }
        actors.push((actor, io));
    }
    assert_eq!(session.shared.store.reserved_bytes(), MAX_VERIFY_BYTES);
    assert_eq!(session.shared.verify.0.reserved_bytes(), MAX_VERIFY_BYTES);

    let dir = root.path().join("initial");
    std::fs::create_dir(&dir).unwrap();
    let data = vec![42; 2 * MIB];
    std::fs::write(dir.join("payload"), &data).unwrap();
    let (mut initial, _, mut io, _) =
        actor_with_metainfo(&session, &dir, metainfo(data.len() as u32, &data));
    initial.start_check();
    finish_initial_probe(&mut initial, &mut io).await;
    let whole = next(&mut io).await;
    assert!(
        matches!(whole, IoEvent::CheckRead { result: Ok(ref data), ref permit, .. }
        if data.len() == 2 * MIB && permit.verify.is_none())
    );
    observe(&mut initial, whole);
    drain(&mut initial, &mut io).await;
    assert!(initial.picker.have(PIECE));

    // Keep every other first range pinned. Only the first actor's hash can free
    // the slot for the already-waiting actor. Neither can overlap its two ranges.
    let mut first_reads = first_reads.into_iter();
    let ((last, last_io), earlier) = actors.split_last_mut().unwrap();
    let ((first, first_io), others) = earlier.split_first_mut().unwrap();
    observe(first, first_reads.next().unwrap());
    let grant = next_grant(last, last_io).await;
    observe(last, grant);
    tokio::join!(drain(first, first_io), drain(last, last_io));
    assert_eq!(first.reads.peak(), MAX_CHUNK);
    assert_eq!(last.reads.peak(), MAX_CHUNK);

    // With headroom again, hold each first hash until its prefetch is charged.
    for ((actor, io), event) in others.iter_mut().zip(first_reads) {
        let release = hold_hash_worker(actor).await;
        observe(actor, event);
        let prefetch = next_grant(actor, io).await;
        assert!(matches!(prefetch, IoEvent::CheckGranted { key, .. }
            if key.offset == MAX_CHUNK as u32));
        observe(actor, prefetch);
        release.send(()).unwrap();
        drain(actor, io).await;
        assert_eq!(actor.reads.peak(), 2 * MAX_CHUNK);
    }
    drop(partial);
    assert_drained(&initial);
    for (actor, _) in &actors {
        assert!(actor.picker.have(PIECE));
        assert_drained(actor);
    }
}

#[tokio::test]
async fn spill_waiter_queues_behind_a_peer_and_wakes_without_a_tick() {
    let session = session(2 * BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    let data = vec![47; 2 * BLOCK];
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(2 * BLOCK_SIZE, &data));
    start_download(&mut actor);
    deliver(&mut actor, 0, &data).await;
    let mut held = session.shared.store.reserve(2 * BLOCK).await;
    let store = session.shared.store.clone();
    let peer = tokio::spawn(async move { store.reserve(BLOCK).await });
    tokio::task::yield_now().await;
    for _ in 0..2 {
        let event = next(&mut io).await;
        assert!(matches!(event, IoEvent::BlocksWritten { .. }));
        observe(&mut actor, event);
    }
    assert!(actor.reads.waiter.is_some());
    drop(held.split(BLOCK));
    let peer = tokio::time::timeout(TIMEOUT, peer).await.unwrap().unwrap();
    assert!(io.try_recv().is_err());
    drop(peer);
    let grant = next_grant(&mut actor, &mut io).await;
    observe(&mut actor, grant);
    drop(held);
    drain(&mut actor, &mut io).await;
    assert!(actor.picker.have(PIECE));
    assert_drained(&actor);
}

#[tokio::test]
async fn move_drains_cancelled_read_before_accepting_a_retry_at_the_new_path() {
    let session = session(BLOCK).await;
    let old = tempfile::tempdir().unwrap();
    let new = tempfile::tempdir().unwrap();
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, old.path(), metainfo(BLOCK_SIZE, b"good"));
    start_download(&mut actor);
    deliver(&mut actor, 0, b"evil").await;
    let grant = next_grant(&mut actor, &mut io).await;
    observe(&mut actor, grant);
    let stale = next(&mut io).await;
    assert!(matches!(stale, IoEvent::CheckRead { .. }));
    abandon(&mut actor);

    let (reply, result) = oneshot::channel();
    actor.start_move(new.path().to_path_buf(), None, None, false, None, reply);
    assert!(!actor.reads.idle());
    assert!(
        io.try_recv().is_err(),
        "move started before the cancelled read drained"
    );
    observe(&mut actor, stale);
    while actor.mv.is_some() {
        observe(&mut actor, next(&mut io).await);
    }
    result.await.unwrap().unwrap();
    assert!(!actor.picker.have(PIECE));
    assert_eq!(actor.spill_readback_bytes, 0);

    actor.set_queued(false);
    deliver(&mut actor, 0, b"good").await;
    drain(&mut actor, &mut io).await;
    assert!(actor.picker.have(PIECE));
    assert_eq!(std::fs::read(new.path().join("payload")).unwrap(), b"good");
    assert_eq!(actor.spill_readback_bytes, 4);
    assert_drained(&actor);
}

#[tokio::test]
async fn aborting_a_store_waiter_returns_its_verify_budget() {
    let session = session(BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, b"data"));
    start_download(&mut actor);
    deliver(&mut actor, 0, b"data").await;
    let store = session.shared.store.reserve(BLOCK).await;
    observe(&mut actor, next(&mut io).await);
    tokio::time::timeout(TIMEOUT, async {
        while session.shared.verify.0.reserved_bytes() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("waiter did not reserve verification budget");
    assert_eq!(session.shared.verify.0.reserved_bytes(), 4);
    assert!(
        io.try_recv().is_err(),
        "the store reservation is still blocked"
    );

    abandon(&mut actor);
    // Taking the full verification budget synchronizes with dropping the aborted future.
    let verify = &session.shared.verify.0;
    let reused = tokio::time::timeout(TIMEOUT, verify.reserve(verify.capacity()))
        .await
        .expect("aborted waiter retained its permit");
    assert!(io.try_recv().is_err());
    drop(reused);
    drop(store);
    assert_drained(&actor);
}

mod spill_evidence;

#[tokio::test]
async fn file_table_counts_held_blocks_across_file_boundaries() {
    let session = session(4 * BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    let data = vec![3; 2 * BLOCK + 37];
    let files = [("a", 3), ("b", data.len() as i64 - 3)]
        .into_iter()
        .map(|(name, len)| {
            OwnedValue::dict()
                .with("length", len)
                .with("path", OwnedValue::List(vec![name.into()]))
        })
        .collect();
    let info = OwnedValue::dict()
        .with("name", "collection")
        .with("files", OwnedValue::List(files))
        .with("piece length", 4 * BLOCK as i64)
        .with("pieces", nt_hash::sha1(&data).0.to_vec());
    let meta = Arc::new(Metainfo::from_info_bytes(&info.to_bytes()).unwrap());
    let (mut actor, _, mut io, _) = actor_with_metainfo(&session, dir.path(), meta);
    start_download(&mut actor);
    let (sender, _, _) = peer(&mut actor, 1);
    let sample = |actor: &Actor| {
        let table = actor.file_table(crate::FileTableRequest {
            max_rows: 2,
            completed_bytes: true,
            ..Default::default()
        });
        table
            .rows
            .into_iter()
            .map(|row| row.completed_bytes)
            .collect::<Vec<_>>()
    };
    assert_eq!(sample(&actor), [0, 0]);
    block(&mut actor, sender, 2 * BLOCK, &data[2 * BLOCK..]).await;
    assert_eq!(sample(&actor), [0, 37]);
    block(&mut actor, sender, 0, &data[..BLOCK]).await;
    assert!(!actor.picker.have(PIECE));
    assert_eq!(sample(&actor), [3, BLOCK as u64 - 3 + 37]);
    block(&mut actor, sender, BLOCK, &data[BLOCK..2 * BLOCK]).await;
    assert_eq!(sample(&actor), [3, data.len() as u64 - 3]);
    drain(&mut actor, &mut io).await;
    assert!(actor.picker.have(PIECE));
    assert_eq!(sample(&actor), [3, data.len() as u64 - 3]);
}

#[tokio::test]
async fn priority_edit_preserves_a_native_skip_still_in_flight() {
    use super::super::Change;
    use crate::{FilePriority, FileSelectionAction, FileSelectionEdit};

    let session = session(BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, b"data"));
    let budget = Arc::new(tokio::sync::Semaphore::new(1));
    let (native, native_reply) = oneshot::channel();
    actor
        .on_msg(TorrentMsg::Select(
            Change::One(0, FilePriority::Skip),
            budget.clone().try_acquire_many_owned(0).unwrap(),
            native,
        ))
        .await;
    // The native change has entered the selection pipeline but is absent from readback.
    assert_eq!(actor.file_prio, [FilePriority::Normal]);
    assert!(actor.select.busy);

    let (rpc, rpc_reply) = oneshot::channel();
    let (resolved, result) = oneshot::channel();
    actor
        .on_msg(TorrentMsg::Select(
            Change::Edit {
                edits: vec![FileSelectionEdit {
                    action: FileSelectionAction::High,
                    indices: vec![0],
                }],
                report_changes: true,
                resolved,
            },
            budget.try_acquire_many_owned(0).unwrap(),
            rpc,
        ))
        .await;
    while actor.selecting() {
        observe(&mut actor, next(&mut io).await);
    }
    native_reply.await.unwrap().unwrap();
    rpc_reply.await.unwrap().unwrap();
    assert!(result.await.unwrap().changed.is_empty());
    assert_eq!(actor.file_prio, [FilePriority::Skip]);
}

#[cfg(unix)]
fn gone_error() -> io::Error {
    io::Error::from_raw_os_error(6) // ENXIO: "Device not configured" after a remount
}

#[cfg(unix)]
#[tokio::test]
async fn a_check_read_on_a_gone_volume_fails_the_torrent_instead_of_finishing_partial() {
    let session = session(2 * BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    let data = vec![7; 3 * BLOCK];
    std::fs::write(dir.path().join("payload"), &data).unwrap();
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, &data));
    actor
        .ctx
        .storage_check
        .as_ref()
        .unwrap()
        .fault
        .store(6, Ordering::Relaxed);
    observe_storage(&mut actor, vec![(0, gone_error())]);
    actor.start_check();
    while actor.state == TorrentState::Checking {
        observe(&mut actor, next(&mut io).await);
    }
    assert_eq!(actor.state, TorrentState::Error);
    let error = actor.error.clone().unwrap();
    assert!(error.starts_with("Save location unavailable: "), "{error}");
    assert!(error.contains(&dir.path().display().to_string()), "{error}");
    // A failed torrent never checkpoints, so the old record (and its have-set) survives.
    actor.ckpt.dir = Some(dir.path().join("resume"));
    assert!(!actor.can_checkpoint());
}

#[cfg(unix)]
#[tokio::test]
async fn a_write_on_a_gone_volume_fails_at_once_but_other_faults_are_counted() {
    let session = session(2 * BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _, _io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, b"x"));
    start_download(&mut actor);
    // ENOSPC is a disk fault that is retried up to MAX_DISK_ERRORS.
    actor.disk_error(&crate::fdlimit::DiskErr::from(
        io::Error::from_raw_os_error(28),
    ));
    assert_eq!(actor.state, TorrentState::Downloading);
    assert!(actor.error.is_none());
    actor
        .ctx
        .storage_check
        .as_ref()
        .unwrap()
        .fault
        .store(6, Ordering::Relaxed);
    let error = actor
        .ctx
        .disk_payload()
        .error("write spill", None, &gone_error(), false);
    actor.disk_error(&error);
    assert_eq!(actor.state, TorrentState::Error);
    let error = actor.error.clone().unwrap();
    assert!(error.starts_with("Save location unavailable: "), "{error}");
    assert_eq!(actor.disk_errors, 1);
}

#[tokio::test]
async fn a_torrent_without_any_data_leaves_its_deferred_check_without_a_slot() {
    let session = session(2 * BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    let data = vec![3; 2 * BLOCK];
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, &data));
    // Added from a file: held back, waiting for a checking slot that never comes here.
    actor.check_deferred = true;
    assert!(actor.queued);
    actor.probe_empty_storage();
    loop {
        let event = next(&mut io).await;
        let probe = matches!(event, IoEvent::NothingOnDisk(_));
        observe(&mut actor, event);
        if probe {
            break;
        }
    }
    assert!(!actor.check_deferred);
    while actor.state == TorrentState::Checking {
        observe(&mut actor, next(&mut io).await);
    }
    assert_eq!(actor.state, TorrentState::Downloading);
    assert!(actor.picker.we_have().count_ones() == 0);
}

#[tokio::test]
async fn a_torrent_with_an_existing_file_keeps_waiting_for_its_slot() {
    let session = session(2 * BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    let data = vec![3; 2 * BLOCK];
    std::fs::write(dir.path().join("payload"), &data).unwrap();
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, &data));
    actor.check_deferred = true;
    actor.probe_empty_storage();
    assert!(
        tokio::time::timeout(Duration::from_millis(300), io.recv())
            .await
            .is_err()
    );
    assert!(actor.check_deferred);
    assert_eq!(actor.state, TorrentState::Checking);
}
