#![allow(clippy::unwrap_used)]

mod move_verification;
#[cfg(any(unix, windows))]
mod stall;

use std::sync::mpsc as thread_channel;

use nt_core::BLOCK_SIZE;
use nt_storage::StorageLayout;

use super::*;
use crate::peer_cmd::PeerRx;
use crate::torrent::verify_write::Outcome;

const PIECE: PieceIndex = PieceIndex(0);
const TIMEOUT: Duration = Duration::from_secs(5);

async fn single_worker_session() -> Session {
    Session::new(SessionConfig {
        disk_threads: 1,
        hasher_threads: 1,
        ..session_config()
    })
    .await
    .unwrap()
}

fn start_downloading(actor: &mut Actor) {
    actor.set_queued(false);
    actor.slot_pending = false;
    actor.set_state(TorrentState::Downloading);
}

fn encode(info: OwnedValue) -> Arc<Metainfo> {
    let torrent = OwnedValue::dict().with("info", info).to_bytes();
    Arc::new(Metainfo::from_bytes(&torrent).unwrap())
}

fn single_file(piece_len: u32, data: &[u8]) -> Arc<Metainfo> {
    encode(
        OwnedValue::dict()
            .with("name", "payload")
            .with("length", data.len() as i64)
            .with("piece length", i64::from(piece_len))
            .with(
                "pieces",
                data.chunks(piece_len as usize)
                    .flat_map(|piece| nt_hash::sha1(piece).0)
                    .collect::<Vec<_>>(),
            ),
    )
}

fn receive_block(actor: &mut Actor, peer: u32, index: u32, data: Bytes) {
    let block = BlockRef {
        piece: PIECE,
        offset: index * BLOCK_SIZE,
        len: data.len() as u32,
    };
    let permit = actor.shared.store.try_reserve(data.len()).unwrap();
    actor.on_blocks(peer, vec![(block, data)], permit, None);
}

fn receive_piece(actor: &mut Actor, peer: u32, data: &[u8]) {
    for (index, block) in data.chunks(BLOCK_SIZE as usize).enumerate() {
        receive_block(actor, peer, index as u32, Bytes::copy_from_slice(block));
    }
}

fn peer_mailbox(actor: &mut Actor, port: u16) -> (u32, PeerRx, SocketAddr) {
    let key = spawn_peer_without_transport(actor);
    let (tx, rx) = peer_cmd::channel(&actor.shared.memory);
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let peer = actor.peers.get_mut(&key).unwrap();
    peer.addr = addr;
    peer.tx = tx;
    (key, rx, addr)
}

async fn next_io(io: &mut mpsc::UnboundedReceiver<IoEvent>) -> IoEvent {
    tokio::time::timeout(TIMEOUT, io.recv())
        .await
        .expect("I/O timed out")
        .expect("I/O channel closed")
}

struct Gate {
    entered: oneshot::Sender<()>,
    release: thread_channel::Receiver<()>,
}

impl Gate {
    fn new() -> (Self, oneshot::Receiver<()>, thread_channel::Sender<()>) {
        let (entered, waiting) = oneshot::channel();
        let (release, blocked) = thread_channel::channel();
        (
            Self {
                entered,
                release: blocked,
            },
            waiting,
            release,
        )
    }

    fn wait(self) {
        self.entered.send(()).unwrap();
        self.release.recv_timeout(TIMEOUT).unwrap();
    }
}

struct GatedStorage {
    inner: Arc<dyn Storage>,
    gate: Mutex<Option<(Gate, Option<io::Error>)>>,
}

impl Storage for GatedStorage {
    fn layout(&self) -> &StorageLayout {
        self.inner.layout()
    }

    fn read(&self, piece: PieceIndex, offset: u32, len: u32) -> io::Result<Bytes> {
        self.inner.read(piece, offset, len)
    }

    fn write(&self, piece: PieceIndex, offset: u32, blocks: &[Bytes]) -> io::Result<()> {
        let gate = self.gate.lock().unwrap().take();
        if let Some((gate, error)) = gate {
            gate.wait();
            if let Some(error) = error {
                return Err(error);
            }
        }
        self.inner.write(piece, offset, blocks)
    }

    fn flush(&self) -> io::Result<()> {
        self.inner.flush()
    }
}

fn gate_next_write(
    actor: &mut Actor,
    write_error: Option<io::Error>,
) -> (oneshot::Receiver<()>, thread_channel::Sender<()>) {
    let (gate, entered, release) = Gate::new();
    let ctx = Arc::get_mut(&mut actor.ctx).unwrap();
    ctx.storage = Arc::new(GatedStorage {
        inner: Arc::clone(&ctx.storage),
        gate: Mutex::new(Some((gate, write_error))),
    });
    (entered, release)
}

async fn entered(gate: oneshot::Receiver<()>) {
    tokio::time::timeout(TIMEOUT, gate)
        .await
        .expect("worker did not reach gate")
        .unwrap();
}

fn assert_memory(session: &Session, store: u64, buffered: u64, hashing: u64) {
    let mem = session.memory_stats();
    assert_eq!(mem.store_reserved_bytes, store, "{mem:?}");
    assert_eq!(mem.piece_buffer_bytes, buffered, "{mem:?}");
    assert_eq!(mem.hash_job_bytes, hashing, "{mem:?}");
    assert_eq!(mem.spill_buffer_bytes, 0, "{mem:?}");
}

#[tokio::test]
async fn full_16_and_256_kib_pieces_complete_with_one_verify_write() {
    for piece_len in [BLOCK_SIZE, 16 * BLOCK_SIZE] {
        let session = single_worker_session().await;
        let dir = tempfile::tempdir().unwrap();
        let clean: Vec<_> = (0..piece_len).map(|i| (i / BLOCK_SIZE) as u8).collect();
        let meta = single_file(piece_len, &clean);
        let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, dir.path(), meta);
        start_downloading(&mut actor);
        receive_piece(&mut actor, 0, &clean);

        let write = next_io(&mut io).await;
        assert!(matches!(
            write,
            IoEvent::VerifyWritten {
                outcome: Outcome::Written(Ok(())),
                ..
            }
        ));
        actor.on_io(write);
        let lengths = next_io(&mut io).await;
        assert!(matches!(
            lengths,
            IoEvent::LengthsVerified { result: Ok(()), .. }
        ));
        actor.on_io(lengths);
        let flushed = next_io(&mut io).await;
        assert!(matches!(
            flushed,
            IoEvent::CompleteSynced { error: None, .. }
        ));
        actor.on_io(flushed);

        assert!(actor.durable);
        assert_eq!(actor.write_jobs, 1);
        assert_eq!(actor.write_bytes, u64::from(piece_len));
        assert_eq!(std::fs::read(dir.path().join("payload")).unwrap(), clean);
        assert_memory(&session, 0, 0, 0);
    }
}

#[tokio::test]
async fn padded_short_piece_announces_have_only_after_write() {
    let session = single_worker_session().await;
    let dir = tempfile::tempdir().unwrap();
    let block = BLOCK_SIZE as usize;
    let mut clean = vec![7; block + 9];
    let pad = block - 3..block + 5;
    clean[pad.clone()].fill(0);
    let mut received = clean.clone();
    received[pad].fill(0xa5);
    let file = |name, len| {
        OwnedValue::dict()
            .with("length", len)
            .with("path", vec![OwnedValue::from(name)])
    };
    let meta = encode(
        OwnedValue::dict()
            .with("name", "padded")
            .with(
                "files",
                vec![
                    file("a", (block - 3) as i64),
                    file("pad", 8).with("attr", "p"),
                    file("b", 4),
                ],
            )
            .with("piece length", i64::from(2 * BLOCK_SIZE))
            .with("pieces", nt_hash::sha1(&clean).0.to_vec()),
    );
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, dir.path(), meta);
    start_downloading(&mut actor);
    let (writing, allow_write) = gate_next_write(&mut actor, None);
    let (peer, mut mailbox, _) = peer_mailbox(&mut actor, 7001);

    receive_piece(&mut actor, peer, &received);
    entered(writing).await;
    assert!(matches!(
        actor.pieces.get(&0),
        Some(PieceState::VerifyWriting { .. })
    ));
    assert!(!actor.picker.have(PIECE));
    assert_eq!(mailbox.take_haves().1.count(), 0);
    assert!(io.try_recv().is_err());
    assert_memory(&session, received.len() as u64, received.len() as u64, 0);

    allow_write.send(()).unwrap();
    let event = next_io(&mut io).await;
    assert!(matches!(
        event,
        IoEvent::VerifyWritten {
            outcome: Outcome::Written(Ok(())),
            ..
        }
    ));
    assert_memory(&session, 0, 0, 0);
    assert_eq!(mailbox.take_haves().1.count(), 0);
    actor.on_io(event);
    assert!(actor.picker.have(PIECE));
    assert_eq!(mailbox.take_haves().1.collect::<Vec<_>>(), [PIECE]);
    assert_eq!(actor.write_jobs, 1);
    assert_eq!(actor.write_bytes, clean.len() as u64);
    assert_eq!(
        std::fs::read(dir.path().join("padded/a")).unwrap(),
        clean[..block - 3]
    );
    assert_eq!(
        std::fs::read(dir.path().join("padded/b")).unwrap(),
        clean[block + 5..]
    );
    assert!(!dir.path().join("padded/pad").exists());
}

#[tokio::test]
async fn failed_first_attempt_keeps_reservation_and_attributes_original_blocks() {
    let session = single_worker_session().await;
    let dir = tempfile::tempdir().unwrap();
    let block = BLOCK_SIZE as usize;
    let clean = vec![7; 2 * block];
    let corrupt = Bytes::from(vec![8; block]);
    let meta = single_file(2 * BLOCK_SIZE, &clean);
    let (mut actor, mut mailbox, mut io, _) = actor_with_metainfo(&session, dir.path(), meta);
    start_downloading(&mut actor);
    let payload = Arc::new(tokio::sync::Semaphore::new(2 * crate::MAX_READ_CHUNK));
    let reader = open_verified_reader(&mut actor, &mut mailbox, payload, None).await;
    let mut verified = std::pin::pin!(reader.pull(0, 8));
    dispatch_reader_request(&mut actor, &mut mailbox, verified.as_mut()).await;
    assert_eq!(actor.range_reads, 0);
    let (bad, mut bad_mailbox, bad_addr) = peer_mailbox(&mut actor, 7001);
    let (good, mut good_mailbox, good_addr) = peer_mailbox(&mut actor, 7002);

    let (disk_gate, disk_waiting, allow_disk) = Gate::new();
    actor
        .shared
        .disk
        .try_submit(DiskJob::Flush {
            storage: Arc::clone(&actor.ctx.storage),
            on_done: Box::new(move |_| disk_gate.wait()),
        })
        .unwrap();
    let (hash_gate, hash_waiting, allow_digests) = Gate::new();
    actor.submit_hash(HashJob {
        data: vec![],
        algo: HashAlgo::Sha1,
        on_done: Box::new(move |_| hash_gate.wait()),
    });
    entered(disk_waiting).await;
    entered(hash_waiting).await;
    receive_block(&mut actor, bad, 0, corrupt.clone());
    receive_block(&mut actor, good, 1, Bytes::copy_from_slice(&clean[block..]));
    let bytes = clean.len() as u64;
    assert_memory(&session, bytes, bytes, bytes);

    allow_disk.send(()).unwrap();
    let event = next_io(&mut io).await;
    assert!(matches!(
        event,
        IoEvent::VerifyWritten {
            outcome: Outcome::HashFailed { .. },
            ..
        }
    ));
    assert_memory(&session, bytes, bytes, 0);
    actor.on_io(event);
    assert!(actor.smart.tracks(0));
    assert_eq!(actor.range_reads, 0);
    tokio::select! {
        biased;
        result = &mut verified => panic!("read before the clean write: {result:?}"),
        () = std::future::ready(()) => {}
    }
    assert_eq!(actor.hash_failures, 1);
    assert_eq!(actor.write_jobs, 0);
    assert!(!dir.path().join("payload").exists());
    assert!(!actor.picker.have(PIECE));
    assert_eq!(bad_mailbox.take_haves().1.count(), 0);
    assert_eq!(good_mailbox.take_haves().1.count(), 0);
    assert_memory(&session, bytes, bytes, bytes);

    // A barrier on the same hash worker observes both digest jobs after they drop their data.
    let (drained, done) = oneshot::channel();
    actor.submit_hash(HashJob {
        data: vec![],
        algo: HashAlgo::Sha1,
        on_done: Box::new(move |_| drained.send(()).unwrap()),
    });
    allow_digests.send(()).unwrap();
    let failure = next_io(&mut io).await;
    let digest = |data: &[u8]| u64::from_be_bytes(nt_hash::sha1(data).0[..8].try_into().unwrap());
    assert!(matches!(&failure,
        IoEvent::BlockDigests { piece: 0, kind: DigestKind::Failed(_), digests }
        if *digests == [digest(&corrupt), digest(&clean[block..])]
    ));
    actor.on_io(failure);
    entered(done).await;
    assert_memory(&session, 0, 0, 0);

    // A clean solo retry takes the regular hash path and identifies the corrupt contributor.
    let available = Bitfield::full(1);
    actor.picker.add_peer_bitfield(&available);
    let mut requests = Vec::new();
    actor
        .picker
        .pick(PeerKey(good), &available, 2, &mut requests);
    assert_eq!(requests.len(), 2);
    receive_piece(&mut actor, good, &clean);
    assert!(matches!(
        actor.pieces.get(&0),
        Some(PieceState::Hashing { .. })
    ));
    let verdict = next_io(&mut io).await;
    assert!(matches!(verdict, IoEvent::Hashed { .. }));
    actor.on_io(verdict);
    while actor.smart.tracks(0) || !actor.picker.have(PIECE) {
        actor.on_io(next_io(&mut io).await);
    }
    // The verified read for the waiting reader starts once the piece is stored. On a slow machine
    // its completion can already have been handled by the loop above, so it is 1 or 0 here; the
    // reader's reply below proves that it ran.
    assert!(
        actor.range_reads <= 1,
        "range_reads = {}",
        actor.range_reads
    );
    while actor.range_reads != 0 {
        actor.on_io(next_io(&mut io).await);
    }
    assert_eq!(&verified.await.unwrap()[..], &clean[..8]);
    assert!(actor.banned.contains(&BanKey::of(bad_addr)));
    assert!(!actor.banned.contains(&BanKey::of(good_addr)));
    assert_eq!(std::fs::read(dir.path().join("payload")).unwrap(), clean);
}

#[tokio::test]
async fn each_recheck_renews_a_deleted_payload_reservation_before_repair() {
    for capacity in [1, 0] {
        let session = Session::new(SessionConfig {
            max_open_files: capacity,
            ..session_config()
        })
        .await
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("payload");
        let (mut actor, _rx, mut io, _) = actor(&session, dir.path());
        start_downloading(&mut actor);
        for round in 0..=2 {
            if round > 0 {
                assert_eq!(session.shared.bound.open_files(), capacity);
                std::fs::remove_file(&file).unwrap();
                let generation = actor.storage_generation;
                actor.recheck();
                actor.restart_check();
                while actor.state == TorrentState::Checking {
                    actor.on_io(next_io(&mut io).await);
                }
                assert_eq!(actor.storage_generation, generation + 1);
                assert_eq!(actor.state, TorrentState::Downloading);
                assert!(actor.picker.we_have().none());
                actor.set_queued(false);
            }
            receive_piece(&mut actor, 0, b"x");
            while !actor.durable {
                assert_ne!(actor.state, TorrentState::Error, "{:?}", actor.error);
                actor.on_io(next_io(&mut io).await);
            }
            assert_eq!(actor.state, TorrentState::Seeding);
            assert_eq!(std::fs::read(&file).unwrap(), b"x");
        }
    }
}

#[tokio::test]
async fn recheck_waits_for_combined_write_and_uses_check_pipeline() {
    let session = single_worker_session().await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _rx, mut io, _) = actor(&session, dir.path());
    start_downloading(&mut actor);
    let (writing, allow_write) = gate_next_write(&mut actor, None);
    receive_piece(&mut actor, 0, b"x");
    entered(writing).await;

    actor.recheck();
    actor.restart_check();
    assert!(actor.recheck_drain);
    assert_eq!(actor.check_in_flight, 0);
    assert_memory(&session, 1, 1, 0);
    allow_write.send(()).unwrap();
    let event = next_io(&mut io).await;
    assert!(matches!(event, IoEvent::VerifyWritten { .. }));
    actor.on_io(event);
    assert!(
        !actor.picker.have(PIECE),
        "old attempt must not verify the piece"
    );
    assert_memory(&session, 0, 0, 0);
    actor.restart_check();
    actor.on_io(next_io(&mut io).await);
    assert!(!actor.recheck_drain);
    let read = next_io(&mut io).await;
    assert!(matches!(read, IoEvent::CheckRead { .. }));
    actor.on_io(read);
    let verdict = next_io(&mut io).await;
    assert!(matches!(verdict, IoEvent::CheckHashed { .. }));
    actor.on_io(verdict);
    assert!(actor.picker.have(PIECE));
    assert_eq!(actor.write_jobs, 1);
}

#[tokio::test]
async fn abandoned_write_drains_and_stale_completion_leaves_retry_alone() {
    let session = single_worker_session().await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _rx, mut io, _) = actor(&session, dir.path());
    start_downloading(&mut actor);
    let (writing, allow_write) = gate_next_write(&mut actor, None);
    let (peer, mut mailbox, _) = peer_mailbox(&mut actor, 7001);
    receive_piece(&mut actor, peer, b"x");
    entered(writing).await;

    actor.picker.on_hash_result(PIECE, false);
    actor.abandon_received_piece(0);
    let available = Bitfield::full(1);
    actor.picker.add_peer_bitfield(&available);
    let mut requests = Vec::new();
    actor
        .picker
        .pick(PeerKey(peer), &available, 1, &mut requests);
    assert_eq!(requests.len(), 1);
    receive_piece(&mut actor, peer, b"x");
    assert!(matches!(
        actor.pieces.get(&0),
        Some(PieceState::VerifyWriting { senders: None, .. })
    ));
    assert_memory(&session, 1, 1, 0);

    allow_write.send(()).unwrap();
    let event = next_io(&mut io).await;
    let IoEvent::VerifyWritten { attempt, .. } = event else {
        panic!("unexpected completion: {event:?}");
    };
    actor.on_io(event);
    assert!(!actor.picker.have(PIECE));
    assert_eq!(mailbox.take_haves().1.count(), 0);
    assert_memory(&session, 0, 0, 0);

    requests.clear();
    actor
        .picker
        .pick(PeerKey(peer), &available, 1, &mut requests);
    assert_eq!(requests.len(), 1, "draining released the discarded request");
    receive_piece(&mut actor, peer, b"x");
    actor.on_io(IoEvent::VerifyWritten {
        piece: 0,
        attempt,
        outcome: Outcome::Written(Ok(())),
    });
    assert!(!actor.picker.have(PIECE));
    assert_eq!(mailbox.take_haves().1.count(), 0);
    actor.on_io(next_io(&mut io).await);
    assert!(actor.picker.have(PIECE));
    assert_eq!(mailbox.take_haves().1.collect::<Vec<_>>(), [PIECE]);
    assert_eq!(actor.write_jobs, 2);
    assert_memory(&session, 0, 0, 0);
}

#[tokio::test]
async fn write_error_uses_piece_written_error_path() {
    let session = single_worker_session().await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, mut commands, mut io, _) = actor(&session, dir.path());
    start_downloading(&mut actor);
    let payload = Arc::new(tokio::sync::Semaphore::new(2 * crate::MAX_READ_CHUNK));
    let reader = open_verified_reader(&mut actor, &mut commands, payload, None).await;
    let mut verified = std::pin::pin!(reader.pull(0, 1));
    dispatch_reader_request(&mut actor, &mut commands, verified.as_mut()).await;
    let (writing, allow_write) =
        gate_next_write(&mut actor, Some(io::ErrorKind::PermissionDenied.into()));
    let (peer, mut mailbox, _) = peer_mailbox(&mut actor, 7001);
    receive_piece(&mut actor, peer, b"x");
    entered(writing).await;
    allow_write.send(()).unwrap();
    let event = next_io(&mut io).await;
    assert!(matches!(
        event,
        IoEvent::VerifyWritten {
            outcome: Outcome::Written(Err(_)),
            ..
        }
    ));
    actor.on_io(event);

    assert_eq!(actor.range_reads, 0);
    tokio::select! {
        biased;
        result = &mut verified => assert!(result.is_err(), "replied with the failed write"),
        () = std::future::ready(()) => {}
    }
    assert_eq!(actor.disk_errors, 1);
    assert_eq!(actor.hash_failures, 0);
    assert!(!actor.smart.tracks(0));
    assert!(!actor.picker.have(PIECE));
    assert_eq!(mailbox.take_haves().1.count(), 0);
    assert_eq!(actor.write_jobs, 1);
    let available = Bitfield::full(1);
    actor.picker.add_peer_bitfield(&available);
    let mut requests = Vec::new();
    actor
        .picker
        .pick(PeerKey(peer), &available, 1, &mut requests);
    assert_eq!(requests.len(), 1, "write error must reopen the piece");
    assert_memory(&session, 0, 0, 0);
}

#[tokio::test]
async fn large_piece_torrents_hybrid_and_v2_use_the_hasher_pool() {
    let large = 32 * BLOCK_SIZE;
    let full = vec![0x55; large as usize];
    let hybrid = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../nt-metainfo/tests/fixtures/builder/single-hybrid.torrent"
    ));
    let v2 = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../nt-metainfo/tests/fixtures/builder/single-v2.torrent"
    ));
    for (meta, input) in [
        (single_file(large, &full), full),
        (single_file(large, b"x"), b"x".to_vec()),
        (Arc::new(Metainfo::from_bytes(hybrid).unwrap()), vec![]),
        (Arc::new(Metainfo::from_bytes(v2).unwrap()), vec![]),
    ] {
        let session = single_worker_session().await;
        let dir = tempfile::tempdir().unwrap();
        let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, dir.path(), meta);
        start_downloading(&mut actor);
        let input = if input.is_empty() {
            vec![0x55; actor.ctx.piece_len(0) as usize]
        } else {
            input
        };
        receive_piece(&mut actor, 0, &input);
        assert!(matches!(
            actor.pieces.get(&0),
            Some(PieceState::Hashing { .. })
        ));
        loop {
            let event = next_io(&mut io).await;
            match event {
                IoEvent::Hashed { piece: 0, .. } => break,
                IoEvent::LeafHashed { .. } => actor.on_io(event),
                _ => panic!("unexpected verification path: {event:?}"),
            }
        }
        assert_eq!(actor.write_jobs, 0);
    }
}

#[tokio::test]
async fn recheck_counts_corrupt_and_missing_verdicts_as_completed_work() {
    let session = single_worker_session().await;
    for missing in [false, true] {
        let source = tempfile::tempdir().unwrap();
        let size = 2 * BLOCK_SIZE as usize;
        let good: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
        let meta = single_file(BLOCK_SIZE, &good);
        let (mut actor, _, mut io, stats) = actor_with_metainfo(&session, source.path(), meta);
        if !missing {
            std::fs::write(source.path().join("payload"), vec![0u8; size]).unwrap();
        }
        actor.set_queued(false);
        actor.slot_pending = false;
        actor.full_recheck = true;
        actor.start_check();
        let mut saw_partial = false;
        while actor.state == TorrentState::Checking {
            let sample = actor.stats_snapshot(crate::torrent::maintenance::now());
            assert_eq!(sample.pieces_check_total, 2);
            assert!(sample.pieces_checked <= 2);
            if actor.check_in_flight > 0 {
                assert!(
                    sample.pieces_checked < 2,
                    "submitted work must not look complete"
                );
            }
            saw_partial |= sample.pieces_checked == 1;
            let event = next_io(&mut io).await;
            actor.on_io(event);
            actor.advance_move();
        }
        assert!(
            saw_partial,
            "two pieces expose partial progress (missing={missing})"
        );
        assert_eq!(stats.borrow().pieces_checked, 2);
        assert_eq!(stats.borrow().pieces_have, 0, "no piece verified");
        assert_eq!(stats.borrow().pieces_check_total, 0);
    }
}

#[tokio::test]
async fn check_progress_includes_skipped_and_trusted_decisions_with_overlapping_masks() {
    let session = single_worker_session().await;
    let source = tempfile::tempdir().unwrap();
    let meta = single_file(BLOCK_SIZE, &vec![42u8; 6 * BLOCK_SIZE as usize]);
    let (mut actor, _, mut io, stats) = actor_with_metainfo(&session, source.path(), meta);
    let mut mask = Bitfield::new(6);
    mask.set(1);
    mask.set(2);
    actor.check_mask = Some(mask);
    for piece in [0, 1, 4] {
        actor.skip_mask.set(piece);
    }
    let mut candidates = Bitfield::new(6);
    candidates.set(1); // Candidate overrides a skipped piece.
    candidates.set(3); // Candidate outside the ordinary check mask.
    actor.check_candidates = Some(candidates);
    actor.set_queued(false);
    actor.slot_pending = false;
    actor.start_check();
    let initial = actor.stats_snapshot(crate::torrent::maintenance::now());
    assert_eq!(initial.pieces_check_total, 6);
    assert_eq!(
        initial.pieces_checked, 3,
        "pieces 0, 4, and 5 settle without I/O"
    );
    assert_eq!(actor.check_in_flight, 3);
    while actor.state == TorrentState::Checking {
        let sample = actor.stats_snapshot(crate::torrent::maintenance::now());
        assert_eq!(sample.pieces_check_total, 6);
        assert!((3..=6).contains(&sample.pieces_checked));
        let event = next_io(&mut io).await;
        actor.on_io(event);
        actor.advance_move();
    }
    assert_eq!(stats.borrow().pieces_checked, 6);
    assert_eq!(
        stats.borrow().pieces_rechecked,
        3,
        "only pieces 1, 2, and 3 need reads"
    );
    assert_eq!(stats.borrow().pieces_have, 0);
}

#[tokio::test]
async fn recheck_drain_does_not_count_cancelled_checks_as_settled() {
    let session = single_worker_session().await;
    let source = tempfile::tempdir().unwrap();
    let meta = single_file(BLOCK_SIZE, &vec![42u8; 2 * BLOCK_SIZE as usize]);
    let (mut actor, _, mut io, stats) = actor_with_metainfo(&session, source.path(), meta);
    actor.set_queued(false);
    actor.slot_pending = false;
    actor.full_recheck = true;
    actor.start_check();
    assert_eq!(actor.check_next, 2);
    assert_eq!(actor.check_in_flight, 2);
    actor.recheck();
    assert!(actor.recheck_drain);
    assert_eq!(stats.borrow().pieces_checked, 0);
    assert_eq!(stats.borrow().pieces_check_total, 2);
    while !actor.reads.idle() {
        actor.on_io(next_io(&mut io).await);
        assert_eq!(
            actor
                .stats_snapshot(crate::torrent::maintenance::now())
                .pieces_checked,
            0
        );
    }
    actor.restart_check();
    while actor.state == TorrentState::Checking {
        actor.on_io(next_io(&mut io).await);
        if actor.recheck_drain {
            actor.restart_check();
        }
    }
    assert_eq!(
        stats.borrow().pieces_checked,
        2,
        "only the new generation counts"
    );
    assert_eq!(stats.borrow().pieces_have, 0);
}
