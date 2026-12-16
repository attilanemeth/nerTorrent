use super::*;

async fn evidence_grant(actor: &mut Actor, io: &mut mpsc::UnboundedReceiver<IoEvent>) -> IoEvent {
    loop {
        let event = next(io).await;
        if let IoEvent::CheckHashed {
            key,
            result: CheckProgress::Capture(_),
        } = &event
        {
            assert_eq!(key.pass, Pass::Verify);
            assert_eq!(actor.reads.evidence.reserved_bytes(), 0);
            observe(actor, event);
            break;
        }
        observe(actor, event);
    }
    let grant = next_grant(actor, io).await;
    assert!(matches!(grant, IoEvent::CheckGranted { key, .. }
        if key.pass == Pass::Evidence && key.offset == 0));
    assert_eq!(actor.picker.hashing_count(), 1);
    assert_eq!(actor.spill_readback_bytes, 0);
    grant
}

#[tokio::test]
async fn mixed_spill_remembers_evicted_sender_only_after_matching_evidence_pass() {
    let session = session(2 * BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    let data = vec![3; 2 * BLOCK];
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(2 * BLOCK_SIZE, &data));
    start_download(&mut actor);
    let (bad, _bad_mailbox, bad_addr) = peer(&mut actor, 1);
    let (good, _good_mailbox, good_addr) = peer(&mut actor, 2);
    block(&mut actor, bad, 0, &[7; BLOCK]).await;
    block(&mut actor, good, BLOCK, &data[BLOCK..]).await;
    // The contributor cache can lose an address before verification. The spill's
    // sender map must still be available after the evidence pass.
    assert_eq!(actor.key_addrs.remove(&bad), Some(bad_addr));

    let grant = evidence_grant(&mut actor, &mut io).await;
    let Some(PieceState::Spill(spill)) = actor.pieces.get(&PIECE.0) else {
        panic!("completed spill lost before evidence read");
    };
    assert!(spill.complete && spill.hashing);
    assert_eq!(spill.senders.get(0), Some(bad_addr));
    assert_eq!(actor.reads.evidence.reserved_bytes(), 2 * size_of::<u64>());
    assert!(!actor.smart.tracks(0));
    assert_eq!(actor.banned.len(), 0);

    block(&mut actor, good, 0, &data[..BLOCK]).await;
    assert_eq!(actor.wasted, BLOCK as u64);
    observe(&mut actor, grant);
    drain(&mut actor, &mut io).await;
    assert!(!actor.picker.have(PIECE));
    assert!(actor.smart.tracks(0));
    assert_eq!(actor.banned.len(), 0);
    assert_eq!(actor.hash_failures, 1);
    assert_eq!(actor.spill_readback_bytes, data.len() as u64);
    assert_drained(&actor);

    let available = Bitfield::full(1);
    actor.picker.add_peer_bitfield(&available);
    let mut requests = Vec::new();
    actor
        .picker
        .pick(nt_picker::PeerKey(good), &available, 2, &mut requests);
    assert_eq!(requests.len(), 2);
    deliver(&mut actor, good, &data).await;
    let grant = next_grant(&mut actor, &mut io).await;
    assert!(matches!(grant, IoEvent::CheckGranted { key, .. }
        if key.pass == Pass::Verify && key.offset == 0));
    assert_eq!(actor.reads.evidence.reserved_bytes(), 2 * size_of::<u64>());
    observe(&mut actor, grant);
    drain(&mut actor, &mut io).await;
    assert!(actor.picker.have(PIECE));
    assert_eq!(actor.piece_verified_calls, 1);
    assert!(!actor.smart.tracks(0));
    assert_eq!(actor.banned.len(), 1);
    assert!(actor.banned.contains(&BanKey::of(bad_addr)));
    assert!(!actor.banned.contains(&BanKey::of(good_addr)));
    assert_eq!(actor.spill_readback_bytes, 2 * data.len() as u64);
    assert_drained(&actor);
}

#[tokio::test]
async fn solo_sender_evicted_before_verification_is_banned_only_after_a_clean_retry() {
    for repeat_corruption in [false, true] {
        let session = session(BLOCK).await;
        let dir = tempfile::tempdir().unwrap();
        let data = b"good";
        let (mut actor, _, mut io, _) =
            actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, data));
        start_download(&mut actor);
        let (bad, _bad_mailbox, bad_addr) = peer(&mut actor, 1);
        let (good, _good_mailbox, good_addr) = peer(&mut actor, 2);

        deliver(&mut actor, bad, b"fail").await;
        // The write completion that admits pass one is still in the actor mailbox.
        assert_eq!(actor.key_addrs.remove(&bad), Some(bad_addr));
        let grant = evidence_grant(&mut actor, &mut io).await;
        assert_eq!(actor.reads.evidence.reserved_bytes(), size_of::<u64>());
        observe(&mut actor, grant);
        drain(&mut actor, &mut io).await;
        assert_eq!(actor.banned.len(), 0);
        assert!(actor.smart.tracks(0));
        assert!(!actor.picker.have(PIECE));

        if repeat_corruption {
            // A tracked solo retry computes fingerprints in pass one. Even a cache
            // entry present at admission cannot supply a saved ban address later.
            deliver(&mut actor, bad, b"evil").await;
            let grant = next_grant(&mut actor, &mut io).await;
            assert!(matches!(grant, IoEvent::CheckGranted { key, .. } if key.pass == Pass::Verify));
            assert_eq!(actor.reads.evidence.reserved_bytes(), size_of::<u64>());
            assert_eq!(actor.key_addrs.remove(&bad), Some(bad_addr));
            observe(&mut actor, grant);
            drain(&mut actor, &mut io).await;
            assert_eq!(actor.banned.len(), 0);
            assert!(actor.smart.tracks(0));
            assert!(!actor.picker.have(PIECE));
        }

        deliver(&mut actor, good, data).await;
        drain(&mut actor, &mut io).await;
        assert!(actor.picker.have(PIECE));
        assert_eq!(actor.banned.len(), 1);
        assert!(actor.banned.contains(&BanKey::of(bad_addr)));
        assert!(!actor.banned.contains(&BanKey::of(good_addr)));
        assert!(!actor.smart.tracks(0));
        assert_drained(&actor);
    }
}

#[tokio::test]
async fn changed_or_truncated_evidence_cannot_attribute_even_a_solo_failure() {
    for (changed, evict) in [
        (b"evil".as_slice(), false),
        (b"good", false),
        (b"x", false),
        (b"evil", true),
        (b"x", true),
    ] {
        let session = session(BLOCK).await;
        let dir = tempfile::tempdir().unwrap();
        let data = b"good";
        let (mut actor, _, mut io, _) =
            actor_with_metainfo(&session, dir.path(), metainfo(BLOCK_SIZE, data));
        start_download(&mut actor);
        let (sender, _mailbox, _) = peer(&mut actor, 1);
        deliver(&mut actor, sender, b"fail").await;
        if evict {
            actor.key_addrs.remove(&sender);
        }
        let grant = evidence_grant(&mut actor, &mut io).await;
        assert_eq!(
            actor.reads.evidence.reserved_bytes(),
            if evict { size_of::<u64>() } else { 0 }
        );
        std::fs::write(dir.path().join("payload"), changed).unwrap();
        observe(&mut actor, grant);
        drain(&mut actor, &mut io).await;

        assert!(!actor.picker.have(PIECE));
        assert_eq!(actor.hash_failures, 1);
        assert_eq!(actor.banned.len(), 0);
        assert_eq!(actor.smart.len(), 0);
        assert_eq!(actor.spill_readback_bytes, data.len() as u64);
        assert_drained(&actor);
        deliver(&mut actor, sender, data).await;
        drain(&mut actor, &mut io).await;
        assert!(actor.picker.have(PIECE));
        assert_eq!(actor.banned.len(), 0);
        assert_drained(&actor);
    }
}

#[tokio::test]
async fn prefetch_can_finish_before_hash_and_still_verifies_in_order() {
    let session = session(4 * MAX_CHUNK).await;
    let dir = tempfile::tempdir().unwrap();
    let data: Vec<_> = (0..3 * MAX_CHUNK).map(|i| (i / BLOCK) as u8).collect();
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(data.len() as u32, &data));
    start_download(&mut actor);
    deliver(&mut actor, 0, &data).await;

    let first = next_grant(&mut actor, &mut io).await;
    let release = hold_hash_worker(&mut actor).await;
    let grant = prefetch_grant(&mut actor, &mut io, first, Pass::Verify).await;
    observe(&mut actor, grant);
    observe(&mut actor, next(&mut io).await);
    assert_eq!(actor.reads.flights.len(), 2);
    assert!(
        actor
            .reads
            .flights
            .values()
            .any(|f| matches!(f.stage, Stage::Buffered(..)))
    );
    assert!(actor.reads.waiter.is_none());
    assert_eq!(actor.shared.verify.0.reserved_bytes(), 2 * MAX_CHUNK);

    release.send(()).unwrap();
    drain(&mut actor, &mut io).await;
    assert!(actor.picker.have(PIECE));
    assert_eq!(actor.reads.peak(), 2 * MAX_CHUNK);
    assert_eq!(actor.piece_verified_calls, 1);
    assert_drained(&actor);
}

#[tokio::test]
async fn recheck_cancels_pass_two_with_prefetch_buffered_and_hash_still_running() {
    let session = session(4 * MAX_CHUNK).await;
    let dir = tempfile::tempdir().unwrap();
    let data = vec![3; 3 * MAX_CHUNK];
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(data.len() as u32, &data));
    start_download(&mut actor);
    deliver(&mut actor, 0, &vec![7; data.len()]).await;
    let first = evidence_grant(&mut actor, &mut io).await;
    let release = hold_hash_worker(&mut actor).await;
    let grant = prefetch_grant(&mut actor, &mut io, first, Pass::Evidence).await;
    observe(&mut actor, grant);
    observe(&mut actor, next(&mut io).await);
    assert!(
        actor
            .reads
            .flights
            .values()
            .any(|f| matches!(f.stage, Stage::Buffered(..)))
    );

    actor.recheck();
    actor.restart_check();
    assert!(actor.recheck_drain);
    assert_eq!(actor.reads.flights.len(), 1);
    assert_eq!(actor.shared.verify.0.reserved_bytes(), MAX_CHUNK);
    assert_eq!(actor.shared.store.reserved_bytes(), MAX_CHUNK);
    release.send(()).unwrap();
    observe(&mut actor, next(&mut io).await);
    assert_drained(&actor);

    std::fs::write(dir.path().join("payload"), &data).unwrap();
    actor.restart_check();
    observe(&mut actor, next(&mut io).await);
    assert!(!actor.recheck_drain);
    drain(&mut actor, &mut io).await;
    assert!(actor.picker.have(PIECE));
    assert_eq!(actor.spill_readback_bytes, 0);
    assert_eq!(actor.hash_failures, 0);
    assert_eq!(actor.smart.len(), 0);
    assert_eq!(actor.banned.len(), 0);
    assert_drained(&actor);
}

#[cfg(any(unix, windows))]
#[tokio::test]
async fn fd_exhaustion_on_evidence_prefetch_retries_same_offset_during_move() {
    let session = session(4 * MAX_CHUNK).await;
    let old = tempfile::tempdir().unwrap();
    let new = tempfile::tempdir().unwrap();
    let data = vec![3; 3 * MAX_CHUNK];
    let mut corrupt = data.clone();
    corrupt[0] = 7;
    let (mut actor, mut messages, mut io, _) =
        actor_with_metainfo(&session, old.path(), metainfo(data.len() as u32, &data));
    let plan = observe_storage(&mut actor, Vec::new());
    start_download(&mut actor);
    let (bad, _bad_mailbox, bad_addr) = peer(&mut actor, 1);
    let (good, _good_mailbox, _) = peer(&mut actor, 2);
    block(&mut actor, bad, 0, &corrupt[..BLOCK]).await;
    for (i, bytes) in data[BLOCK..].chunks(BLOCK).enumerate() {
        block(&mut actor, good, (i + 1) * BLOCK, bytes).await;
    }
    let first = evidence_grant(&mut actor, &mut io).await;
    let release = hold_hash_worker(&mut actor).await;
    let grant = prefetch_grant(&mut actor, &mut io, first, Pass::Evidence).await;
    plan.lock()
        .unwrap()
        .errors
        .push_back((MAX_CHUNK as u32, fd_error()));
    observe(&mut actor, grant);
    observe(&mut actor, next(&mut io).await);
    assert!(actor.fd_starved(maintenance::now()));
    assert_eq!(actor.shared.verify.0.reserved_bytes(), MAX_CHUNK);
    assert_eq!(actor.shared.store.reserved_bytes(), MAX_CHUNK);
    assert_eq!(actor.reads.retry.len(), 1);
    assert_eq!(actor.reads.retry[0].key.pass, Pass::Evidence);
    assert_eq!(actor.reads.retry[0].key.offset, MAX_CHUNK as u32);
    let (reply, moved) = oneshot::channel();
    actor.start_move(new.path().to_path_buf(), None, None, false, None, reply);
    while !actor.peers.is_empty() {
        let msg = tokio::time::timeout(TIMEOUT, messages.recv())
            .await
            .unwrap()
            .unwrap();
        actor.on_msg(msg).await;
    }
    release.send(()).unwrap();
    observe(&mut actor, next(&mut io).await);
    assert_eq!(actor.shared.verify.0.reserved_bytes(), 0);
    assert_eq!(actor.shared.store.reserved_bytes(), 0);
    assert_eq!(
        actor.reads.evidence.reserved_bytes(),
        data.len() / BLOCK * size_of::<u64>()
    );
    assert_eq!(actor.spill_readback_bytes, 0);
    assert!(!new.path().join("payload").exists());
    assert!(actor.mv.is_some());

    expire_backoff(&mut actor);
    while actor.mv.is_some() {
        observe(&mut actor, next(&mut io).await);
    }
    moved.await.unwrap().unwrap();
    let chunk = MAX_CHUNK as u32;
    assert_eq!(
        plan.lock().unwrap().offsets,
        [0, chunk, 2 * chunk, 0, chunk, chunk, 2 * chunk].map(|offset| (offset, chunk)),
    );
    assert_eq!(std::fs::read(new.path().join("payload")).unwrap(), corrupt);
    assert!(actor.smart.tracks(0));
    assert_eq!(actor.hash_failures, 1);
    assert_eq!(actor.banned.len(), 0);
    assert_eq!(actor.spill_readback_bytes, data.len() as u64);
    assert_drained(&actor);

    actor.set_queued(false);
    let (retry_peer, _retry_mailbox, _) = peer(&mut actor, 3);
    let available = Bitfield::full(1);
    actor.picker.add_peer_bitfield(&available);
    let mut requests = Vec::new();
    actor.picker.pick(
        nt_picker::PeerKey(retry_peer),
        &available,
        data.len() / BLOCK,
        &mut requests,
    );
    assert_eq!(requests.len(), data.len() / BLOCK);
    deliver(&mut actor, retry_peer, &data).await;
    drain(&mut actor, &mut io).await;
    assert!(actor.picker.have(PIECE));
    assert_eq!(actor.banned.len(), 1);
    assert!(actor.banned.contains(&BanKey::of(bad_addr)));
    assert_drained(&actor);
}

/// Hold the first grant until the other completed pieces have joined the actor's ready queue.
async fn first_grant_with_ready_pieces(
    actor: &mut Actor,
    io: &mut mpsc::UnboundedReceiver<IoEvent>,
    other_pieces: usize,
) -> IoEvent {
    let first = next_grant(actor, io).await;
    assert!(
        matches!(first, IoEvent::CheckGranted { key, .. } if key.piece == 0 && key.offset == 0)
    );
    while actor.reads.ready.len() < other_pieces {
        observe(actor, next(io).await);
    }
    first
}

#[tokio::test]
async fn same_actor_serves_ready_piece_before_prefetch_with_one_range_of_budget() {
    let session = session(2 * BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    let data: Vec<_> = (0..4 * BLOCK).map(|i| (i / BLOCK) as u8).collect();
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, dir.path(), metainfo(2 * BLOCK_SIZE, &data));
    start_download(&mut actor);
    assert_eq!(actor.shared.verify.0.capacity(), BLOCK);
    for (piece, payload) in data.chunks(2 * BLOCK).enumerate() {
        for (i, bytes) in payload.chunks(BLOCK).enumerate() {
            block_for_piece(&mut actor, 0, PieceIndex(piece as u32), i * BLOCK, bytes).await;
        }
    }

    let first = first_grant_with_ready_pieces(&mut actor, &mut io, 1).await;
    let release = hold_hash_worker(&mut actor).await;
    observe(&mut actor, first);
    let read = next(&mut io).await;
    assert!(matches!(read, IoEvent::CheckRead { read, .. } if read.key.piece == 0));
    observe(&mut actor, read);
    let waiter = actor.reads.waiter.as_ref().unwrap().read.key;
    assert_eq!((waiter.piece, waiter.offset), (1, 0));
    assert!(matches!(actor.reads.ready.front(), Some(Ready::Range(read))
        if read.key.piece == 0 && read.key.offset == BLOCK_SIZE));
    assert_eq!(actor.shared.verify.0.reserved_bytes(), BLOCK);
    release.send(()).unwrap();

    let mut grants = Vec::new();
    while !actor.reads.idle() || !actor.pieces.is_empty() {
        let event = next(&mut io).await;
        if let IoEvent::CheckGranted { key, .. } = &event {
            grants.push((key.piece, key.offset));
        }
        observe(&mut actor, event);
    }
    assert_eq!(grants, [(1, 0), (0, BLOCK_SIZE), (1, BLOCK_SIZE)]);
    assert!(actor.picker.have(PIECE));
    assert!(actor.picker.have(PieceIndex(1)));
    assert_eq!(actor.reads.peak(), BLOCK);
    assert_drained(&actor);
}

#[tokio::test]
async fn evidence_waiter_gets_the_full_budget_before_later_small_reservations() {
    // One v2 piece per file gives the same actor both full-size and short pieces.
    let mut tree = OwnedValue::dict();
    let sizes = [BLOCK, 4 * BLOCK, BLOCK, BLOCK, BLOCK];
    let mut payloads = Vec::new();
    for (piece, len) in sizes.into_iter().enumerate() {
        let data = vec![piece as u8; len];
        let leaves = nt_metainfo::merkle::leaf_hashes(&data);
        let root = nt_metainfo::merkle::file_root(&leaves);
        let file = OwnedValue::dict()
            .with("length", len as i64)
            .with("pieces root", root.as_bytes().to_vec());
        tree = tree.with(piece.to_string(), OwnedValue::dict().with("", file));
        payloads.push(data);
    }
    let info = OwnedValue::dict()
        .with("name", "payload")
        .with("meta version", 2i64)
        .with("piece length", i64::from(4 * BLOCK_SIZE))
        .with("file tree", tree);
    let meta = Arc::new(Metainfo::from_info_bytes(&info.to_bytes()).unwrap());
    let session = session(BLOCK).await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _, mut io, _) = actor_with_metainfo(&session, dir.path(), meta);
    start_download(&mut actor);
    actor.reads.evidence = StoreBuffer::new(4 * size_of::<u64>());
    for (piece, payload) in payloads.iter().enumerate() {
        // The last piece is clean and untracked. It can start past the evidence queue.
        if piece < 4 {
            let attempt = actor.smart.failed(piece as u32, Default::default());
            assert!(
                actor
                    .smart
                    .failed_digests(piece as u32, attempt, vec![0; payload.len() / BLOCK])
                    .is_empty()
            );
        }
        for (i, bytes) in payload.chunks(BLOCK).enumerate() {
            block_for_piece(&mut actor, 0, PieceIndex(piece as u32), i * BLOCK, bytes).await;
        }
    }

    let first = first_grant_with_ready_pieces(&mut actor, &mut io, 4).await;
    assert_eq!(actor.reads.evidence.reserved_bytes(), size_of::<u64>());
    observe(&mut actor, first);
    assert_eq!(
        actor
            .reads
            .evidence_wait
            .iter()
            .map(|s| s.key.piece)
            .collect::<Vec<_>>(),
        [1, 2, 3],
    );
    assert_eq!(actor.reads.waiter.as_ref().unwrap().read.key.piece, 4);

    let mut starts = Vec::new();
    while !actor.reads.idle() || !actor.pieces.is_empty() {
        let event = next(&mut io).await;
        if let IoEvent::CheckGranted { key, .. } = &event
            && key.offset == 0
        {
            starts.push(key.piece);
            if key.piece == 1 {
                assert_eq!(actor.reads.evidence.reserved_bytes(), 4 * size_of::<u64>());
            }
        }
        observe(&mut actor, event);
    }
    assert_eq!(starts, [4, 1, 2, 3]);
    assert_eq!(actor.piece_verified_calls, 5);
    assert_drained(&actor);
}
