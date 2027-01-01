//! Drive the established peer loop without OS sockets and observe transport I/O.
#![allow(clippy::unwrap_used)]

use super::*;
use crate::{Session, SessionConfig, peer_cmd};
use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_storage::{FileStorage, StorageLayout};
use tokio::time::{advance, sleep};

const PIECES: u32 = 2048;
const UPLOAD_ONLY_ID: u8 = 42;

const WRITE_CAPACITY: usize = 8;

struct Recorder {
    incoming: mpsc::Receiver<Bytes>,
    writes: mpsc::Sender<Bytes>,
}

impl PeerIo for Recorder {
    async fn read_buf(&mut self, buf: &mut BytesMut) -> io::Result<usize> {
        let Some(bytes) = self.incoming.recv().await else {
            return Ok(0);
        };
        buf.extend_from_slice(&bytes);
        Ok(bytes.len())
    }

    fn try_read_tcp_buf(&mut self, buf: &mut BytesMut) -> io::Result<usize> {
        match self.incoming.try_recv() {
            Ok(bytes) => {
                buf.extend_from_slice(&bytes);
                Ok(bytes.len())
            }
            Err(mpsc::error::TryRecvError::Empty) => Err(io::ErrorKind::WouldBlock.into()),
            Err(mpsc::error::TryRecvError::Disconnected) => Ok(0),
        }
    }

    async fn write_bytes(&mut self, data: Bytes) -> io::Result<()> {
        self.writes.send(data).await.map_err(io::Error::other)
    }
}

struct Setup {
    session: Session,
    peer: Peer<Recorder>,
    incoming: mpsc::Sender<Bytes>,
    writes: mpsc::Receiver<Bytes>,
    ctx: Arc<TorrentCtx>,
    events: mpsc::Receiver<TorrentMsg>,
}

impl Setup {
    async fn new(metadata_known: bool, lowat: Option<RecvLowat>) -> Self {
        let session = Session::new(SessionConfig {
            listen_addr: None,
            enable_trackers: false,
            enable_dht: false,
            utp: UtpPolicy::Disabled,
            ..SessionConfig::default()
        })
        .await
        .unwrap();
        let info = OwnedValue::dict()
            .with("name", "pieces")
            .with("piece length", BLOCK_SIZE as i64)
            .with("length", i64::from(PIECES) * i64::from(BLOCK_SIZE))
            .with("pieces", vec![0; PIECES as usize * 20]);
        let meta = Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap();
        let storage = FileStorage::new(
            ".",
            StorageLayout::new(vec![], 1).unwrap(),
            session.shared.files.clone(),
        );
        let id = meta.info_hash.wire_id();
        let (events, actor) = mpsc::channel(16);
        let storage = Arc::new(storage);
        let make_ctx = |meta| {
            crate::torrent::make_ctx(
                &session.shared,
                id,
                meta,
                storage.clone(),
                Arc::new(|_| Ok(None)),
                events.clone(),
                mpsc::unbounded_channel().0,
            )
        };
        let ctx = make_ctx(Some(&meta));
        let initial = if metadata_known {
            ctx.clone()
        } else {
            make_ctx(None)
        };
        let (incoming, reads) = mpsc::channel(2);
        let (record, writes) = mpsc::channel(WRITE_CAPACITY);
        let mut buf = BytesMut::new();
        encode(
            &ExtendedHandshake {
                m: vec![(UPLOAD_ONLY.to_owned(), UPLOAD_ONLY_ID)],
                ..Default::default()
            }
            .to_message(),
            &mut buf,
        );
        let mut peer = Peer::new(
            initial,
            1,
            Established {
                stream: Recorder {
                    incoming: reads,
                    writes: record,
                },
                swarm_id: id,
                remote: Handshake {
                    reserved: Reserved::NONE
                        .with_fast_extension(true)
                        .with_extension_protocol(true),
                    info_hash: id,
                    peer_id: session.shared.cfg.peer_id,
                },
                buf,
                crypto: Crypto::plain(),
                fell_back: false,
                transport_fell_back: false,
                proxied: false,
            },
            "127.0.0.1:6881".parse().unwrap(),
            Bitfield::new(PIECES),
            Arc::default(),
            Arc::default(),
            false,
        )
        .unwrap();
        if let Some(lowat) = lowat {
            peer.recv_lowat = lowat;
        }
        Self {
            session,
            peer,
            incoming,
            writes,
            ctx,
            events: actor,
        }
    }
}

struct Fixture {
    session: Session,
    tx: peer_cmd::PeerTx,
    incoming: mpsc::Sender<Bytes>,
    allowed: Vec<PieceIndex>,
    writes: mpsc::Receiver<Bytes>,
    ctx: Arc<TorrentCtx>,
    _events: mpsc::Receiver<TorrentMsg>,
    task: tokio::task::JoinHandle<Result<(), Exit>>,
}

#[tokio::test]
async fn standby_upload_gate_blocks_allowed_fast_and_discards_late_reads() {
    let Setup { mut peer, .. } = Setup::new(true, None).await;
    let block = BlockRef {
        piece: PieceIndex(0),
        offset: 0,
        len: BLOCK_SIZE,
    };
    peer.have.set(0);
    peer.allowed_out = vec![(0, true)];
    peer.counters
        .upload_suspended
        .store(true, Ordering::Release);
    peer.on_request(block);
    assert!(peer.requests.is_empty());
    assert_eq!(
        decode(peer.wbuf.split().freeze()),
        [Message::RejectRequest(block)]
    );

    peer.requests.push_back(block);
    peer.in_flight.push((block, false));
    peer.read_bytes_in_flight = BLOCK_SIZE as usize;
    peer.suspend_uploads();
    assert!(peer.requests.is_empty());
    assert!(peer.in_flight[0].1);
    peer.wbuf.clear();
    peer.on_read_done(
        &[block],
        Ok(vec![Bytes::from(vec![7; BLOCK_SIZE as usize])]),
    );
    assert_eq!(peer.wbuf_payload, 0);
    assert!(
        peer.wbuf.is_empty(),
        "a late read must not produce payload or a second rejection"
    );

    peer.counters
        .upload_suspended
        .store(false, Ordering::Release);
    peer.on_request(block);
    assert_eq!(peer.requests.front(), Some(&block));
}

#[tokio::test]
async fn standby_ack_waits_for_buffered_payload_without_closing_the_peer() {
    let Setup {
        session,
        mut peer,
        incoming: _incoming,
        mut writes,
        mut events,
        ..
    } = Setup::new(true, None).await;
    let counters = Arc::clone(&peer.counters);
    for _ in 0..WRITE_CAPACITY {
        peer.io.writes.try_send(Bytes::new()).unwrap();
    }
    encode_piece_header(PieceIndex(0), 0, 1, &mut peer.wbuf);
    peer.wbuf.extend_from_slice(b"x");
    peer.wbuf_payload = 1;
    let (tx, rx) = peer_cmd::channel(&session.shared.memory);
    let task = tokio::spawn(async move { peer.run(rx).await });
    counters.upload_suspended.store(true, Ordering::Release);
    assert!(tx.send(PeerCmd::SuspendUploads(7)));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), events.recv())
            .await
            .is_err()
    );
    for _ in 0..WRITE_CAPACITY {
        assert!(writes.recv().await.unwrap().is_empty());
    }
    let sent = decode(writes.recv().await.unwrap());
    assert!(
        sent.iter()
            .any(|message| matches!(message, Message::Piece { .. }))
    );
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if let Some(TorrentMsg::Peer(_, PeerEvent::UploadSuspended(7))) = events.recv().await {
                break;
            }
        }
    })
    .await
    .expect("upload suspension acknowledged after the pending write");
    assert!(!task.is_finished(), "standby must retain the connection");
    assert_eq!(counters.upload_work.load(Ordering::Acquire), 0);
    tx.send(PeerCmd::Close);
    task.await.unwrap().unwrap();
}

impl Fixture {
    async fn new() -> Self {
        Self::start(true).await
    }

    async fn start(metadata_known: bool) -> Self {
        Self::with_lowat(metadata_known, None).await
    }

    async fn with_lowat(metadata_known: bool, lowat: Option<RecvLowat>) -> Self {
        let Setup {
            session,
            mut peer,
            incoming,
            writes,
            ctx,
            events,
        } = Setup::new(metadata_known, lowat).await;
        let allowed =
            nt_wire::fast::allowed_fast_set(peer.addr.ip(), peer.swarm_id, PIECES, ALLOWED_FAST_K);
        let (tx, rx) = peer_cmd::channel(&session.shared.memory);
        let task = tokio::spawn(async move { peer.run(rx).await });
        let mut f = Self {
            session,
            tx,
            incoming,
            allowed,
            writes,
            ctx,
            _events: events,
            task,
        };
        let hello = f.next_write().await;
        assert!(matches!(
            hello.first(),
            Some(Message::Extended {
                id: EXT_HANDSHAKE_ID,
                ..
            })
        ));
        if metadata_known {
            assert_eq!(hello[1..], [Message::HaveNone]);
        }
        // Consume the interval's immediate first tick before starting a scenario.
        sleep(Duration::from_millis(2)).await;
        f
    }

    async fn next_write(&mut self) -> Vec<Message> {
        decode(self.writes.recv().await.unwrap())
    }

    fn have(&self, i: u32) {
        assert!(self.tx.send(PeerCmd::Have(PieceIndex(i))));
    }

    fn announcements(&self, pieces: impl IntoIterator<Item = u32>) -> Vec<Message> {
        let mut messages = Vec::new();
        for i in pieces {
            let piece = PieceIndex(i);
            messages.push(Message::Have(piece));
            if self.allowed.contains(&piece) {
                messages.push(Message::AllowedFast(piece));
            }
        }
        messages
    }
}

#[tokio::test(start_paused = true)]
async fn full_store_stops_peer_reads_until_a_reservation_is_released() {
    let Setup {
        session,
        mut peer,
        incoming,
        writes: _writes,
        mut events,
        ..
    } = Setup::new(true, None).await;
    let store = &session.shared.store;
    let held = store.try_reserve(store.capacity()).unwrap();
    let block = BlockRef {
        piece: PieceIndex(0),
        offset: 0,
        len: BLOCK_SIZE,
    };
    peer.outstanding.push(block);
    let payload = Bytes::from_static(&[42; BLOCK_SIZE as usize]);
    let mut frame = BytesMut::new();
    encode(
        &Message::Piece {
            piece: block.piece,
            offset: block.offset,
            data: payload.clone(),
        },
        &mut frame,
    );
    incoming.try_send(frame.split().freeze()).unwrap();
    encode(&Message::KeepAlive, &mut frame);
    incoming.try_send(frame.freeze()).unwrap();

    let (_tx, rx) = peer_cmd::channel(&session.shared.memory);
    // Both reads are ready. Poll the peer directly so progress depends only on the permit.
    let mut run = std::pin::pin!(peer.run(rx));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());

    assert!(run.as_mut().poll(&mut cx).is_pending());
    assert_eq!(incoming.capacity(), 1, "the second read must wait");
    assert!(matches!(
        events.try_recv().unwrap(),
        TorrentMsg::Peer(1, PeerEvent::Ext { .. })
    ));
    assert!(matches!(
        events.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    drop(held);
    assert!(run.as_mut().poll(&mut cx).is_pending());
    assert_eq!(incoming.capacity(), 2, "reads must resume");
    let TorrentMsg::Peer(1, PeerEvent::Blocks { blocks, permit, .. }) = events.try_recv().unwrap()
    else {
        panic!("expected the accepted block");
    };
    assert_eq!(blocks, [(block, payload)]);
    let (_, data) = blocks.into_iter().next().unwrap();
    assert!(
        data.try_into_mut().is_ok(),
        "the emitted payload must own its allocation, not a view of the receive buffer"
    );
    assert_eq!(permit.bytes(), block.len as usize);
    assert_eq!(store.reserved_bytes(), block.len as usize);
}

#[tokio::test(start_paused = true)]
async fn burst_transport_writes() {
    let mut f = Fixture::new().await;
    for i in 0..14 {
        f.have(i);
        advance(Duration::from_millis(7)).await;
        tokio::task::yield_now().await;
    }
    assert!(f.writes.try_recv().is_err());
    // Before batching this exact workload produced 14 calls to write_bytes.
    assert_eq!(f.next_write().await, f.announcements(0..14));
    assert!(f.tx.send(PeerCmd::Close));
    f.task.await.unwrap().unwrap();
    assert!(f.writes.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn idle_deadline_is_anchored_to_the_first_have() {
    let mut f = Fixture::new().await;
    let start = tokio::time::Instant::now();
    f.have(1);
    sleep(peer_cmd::HAVE_WINDOW - Duration::from_millis(5)).await;
    assert!(f.writes.try_recv().is_err());
    // Force staging without producing a wire frame, then add another piece.
    assert!(f.tx.send(PeerCmd::Retry));
    tokio::task::yield_now().await;
    f.have(2);
    assert_eq!(f.next_write().await, f.announcements([1, 2]));
    assert_eq!(tokio::time::Instant::now() - start, peer_cmd::HAVE_WINDOW);
}

#[tokio::test(start_paused = true)]
async fn urgent_frame_piggybacks_pending_haves_and_fast_grants() {
    let mut f = Fixture::new().await;
    let start = tokio::time::Instant::now();
    let piece = f.allowed[0].0;
    f.have(piece);
    assert!(f.tx.send(PeerCmd::Interested(true)));
    let mut expected = f.announcements([piece]);
    expected.push(Message::Interested);
    assert_eq!(f.next_write().await, expected);
    assert_eq!(tokio::time::Instant::now(), start);

    for i in (0..PIECES).filter(|&i| i != piece) {
        f.have(i);
    }
    assert!(f.tx.send(PeerCmd::UploadOnly(true)));
    let mut frames = Vec::new();
    while frames
        .last()
        .is_none_or(|m| !matches!(m, Message::Extended { .. }))
    {
        frames.extend(f.next_write().await);
    }
    let mut expected = f.announcements((0..PIECES).filter(|&i| i != piece));
    expected.push(Message::Extended {
        id: UPLOAD_ONLY_ID,
        payload: Bytes::from_static(&[1]),
    });
    assert_eq!(frames, expected);
    assert_eq!(tokio::time::Instant::now(), start);
}

#[tokio::test(start_paused = true)]
async fn full_queue_retains_every_have_until_sender_shutdown() {
    let mut f = Fixture::new().await;
    let payload = Bytes::from(vec![0; 4096]);
    while f.tx.send(PeerCmd::Pex(payload.clone())) {}
    let expected = f.announcements(0..PIECES);
    for i in (0..PIECES).rev() {
        f.have(i);
        f.have(i);
    }
    drop(f.tx);
    f.task.await.unwrap().unwrap();
    let mut frames = Vec::new();
    while let Some(write) = f.writes.recv().await {
        // Bounded encoding even for a peer coming out of a long handshake.
        assert!(write.len() < WBUF_START + 18);
        frames.extend(decode(write));
    }
    assert_eq!(frames, expected);
}

#[tokio::test(start_paused = true)]
async fn tick_flushes_a_recent_have() {
    let mut f = Fixture::new().await;
    sleep(Duration::from_millis(970)).await;
    let start = tokio::time::Instant::now();
    f.have(3);
    assert_eq!(f.next_write().await, f.announcements([3]));
    assert!(start.elapsed() < peer_cmd::HAVE_WINDOW);
}

#[tokio::test(start_paused = true)]
async fn closing_magnet_sends_snapshot_then_pending_haves() {
    let mut f = Fixture::start(false).await;
    let mut have = Bitfield::new(PIECES);
    have.set(0);
    assert!(f.tx.send(PeerCmd::MetadataReady {
        ctx: f.ctx.clone(),
        have: have.clone()
    }));
    f.have(0); // Already in the snapshot.
    f.have(1);
    assert!(f.tx.send(PeerCmd::Close));
    let snapshot = f.next_write().await;
    assert_eq!(snapshot.get(1), Some(&Message::bitfield(&have)));
    let mut tail = f.announcements([1]);
    if f.allowed.contains(&PieceIndex(0)) {
        tail.insert(0, Message::AllowedFast(PieceIndex(0)));
    }
    assert_eq!(snapshot[2..], tail);
    f.task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn graceful_close_finishes_a_backpressured_have_write() {
    let mut f = Fixture::new().await;
    for i in 0..WRITE_CAPACITY {
        assert!(f.tx.send(PeerCmd::Interested(i % 2 == 0)));
        tokio::task::yield_now().await;
    }
    assert_eq!(f.writes.len(), WRITE_CAPACITY);
    f.have(4);
    assert!(f.tx.send(PeerCmd::Close));
    sleep(CLOSE_WRITE_GRACE / 2).await;
    assert!(!f.task.is_finished());
    for _ in 0..WRITE_CAPACITY {
        f.next_write().await;
    }
    assert_eq!(f.next_write().await, f.announcements([4]));
    f.task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn piece_body_raises_and_then_resets_the_receive_watermark() {
    let (called, mut calls) = mpsc::channel(4);
    let lowat =
        RecvLowat::with_setter(move |bytes| called.try_send(bytes).map_err(io::Error::other));
    let f = Fixture::with_lowat(true, Some(lowat)).await;
    let body = Bytes::from_static(&[0; 128]);
    let mut header = BytesMut::new();
    encode_piece_header(PieceIndex(0), 0, body.len() as u32, &mut header);
    f.incoming.send(header.freeze()).await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), calls.recv())
            .await
            .unwrap(),
        Some(body.len() as u32)
    );
    f.incoming.send(body).await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), calls.recv())
            .await
            .unwrap(),
        Some(1)
    );
    assert!(f.tx.send(PeerCmd::Close));
    f.task.await.unwrap().unwrap();
    assert_eq!(calls.recv().await, None);
}

#[tokio::test(start_paused = true)]
async fn overdue_tick_drains_queued_bytes_without_a_readiness_event() {
    let (called, mut calls) = mpsc::channel(4);
    let lowat =
        RecvLowat::with_setter(move |bytes| called.try_send(bytes).map_err(io::Error::other));
    let mut setup = Setup::new(true, Some(lowat)).await;
    let peer = &mut setup.peer;
    peer.process_buffer().await.unwrap();
    let body = Bytes::from_static(&[0; 128]);
    encode_piece_header(PieceIndex(0), 0, body.len() as u32, &mut peer.rbuf);
    peer.read_sizing.prepare(&mut peer.rbuf, &peer.decoder);
    peer.set_recv_lowat(piece_recv_lowat(&peer.decoder, &peer.rbuf))
        .unwrap();
    assert_eq!(calls.try_recv().unwrap(), body.len() as u32);

    let second_tick = Instant::now();
    let first_tick = second_tick - Duration::from_secs(1);
    peer.last_recv = first_tick - peer.ctx.shared.cfg.peer_timeout - Duration::from_millis(1);
    setup.incoming.try_send(body.clone()).unwrap();
    peer.check_inactivity(first_tick, peer.rbuf.len())
        .await
        .unwrap();
    assert_eq!(calls.try_recv().unwrap(), 1);
    assert!(peer.recv_lowat.is_suspended());
    assert_eq!(setup.ctx.unrequested.load(Ordering::Relaxed), 0);

    // Let the next tick run before any async read sees the queued body.
    peer.check_inactivity(second_tick, peer.rbuf.len())
        .await
        .unwrap();
    assert_eq!(
        setup.ctx.unrequested.load(Ordering::Relaxed),
        body.len() as u64
    );
    assert!(peer.rbuf.is_empty());
    assert!(peer.last_recv >= second_tick);
    assert!(peer.recv_lowat.should_batch());
}

#[tokio::test(start_paused = true)]
async fn download_block_resets_the_watermark_until_the_grant() {
    let (called, mut calls) = mpsc::channel(4);
    let lowat =
        RecvLowat::with_setter(move |bytes| called.try_send(bytes).map_err(io::Error::other));
    let f = Fixture::with_lowat(true, Some(lowat)).await;
    let mut header = BytesMut::new();
    encode_piece_header(PieceIndex(0), 0, 128, &mut header);
    f.incoming.send(header.freeze()).await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), calls.recv())
            .await
            .unwrap(),
        Some(128)
    );

    f.session.set_limits(None, Some(0));
    // The read completes the first Piece and includes a second Piece header. Without the
    // limiter the next read would use 64; while blocked the old 128 must be reset to one.
    let mut first_body_and_next_header = BytesMut::zeroed(128);
    encode_piece_header(PieceIndex(1), 0, 64, &mut first_body_and_next_header);
    f.incoming
        .send(first_body_and_next_header.freeze())
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), calls.recv())
            .await
            .unwrap(),
        Some(1)
    );
    assert!(calls.try_recv().is_err());

    f.session.set_limits(None, None);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), calls.recv())
            .await
            .unwrap(),
        Some(64)
    );
    assert!(f.tx.send(PeerCmd::Close));
    f.task.await.unwrap().unwrap();
    assert_eq!(calls.recv().await, None);
}

#[tokio::test(start_paused = true)]
async fn a_failed_receive_watermark_reset_exits_the_peer_loop() {
    let (called, mut calls) = mpsc::channel(4);
    let lowat = RecvLowat::with_setter(move |bytes| {
        called.try_send(bytes).map_err(io::Error::other)?;
        if bytes == 1 {
            Err(io::ErrorKind::PermissionDenied.into())
        } else {
            Ok(())
        }
    });
    let f = Fixture::with_lowat(true, Some(lowat)).await;
    let body = Bytes::from_static(&[0; 128]);
    let mut header = BytesMut::new();
    encode_piece_header(PieceIndex(0), 0, body.len() as u32, &mut header);
    f.incoming.send(header.freeze()).await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), calls.recv())
            .await
            .unwrap(),
        Some(body.len() as u32)
    );
    f.incoming.send(body).await.unwrap();
    let exit = tokio::time::timeout(Duration::from_secs(1), f.task)
        .await
        .unwrap()
        .unwrap()
        .expect_err("the peer must exit after a failed restore");
    assert!(matches!(exit, Exit::Io(err) if err.kind() == io::ErrorKind::PermissionDenied));
    assert_eq!(calls.try_recv().unwrap(), 1);
    assert_eq!(calls.try_recv().unwrap(), 1);
    assert_eq!(calls.recv().await, None);
}

fn decode(write: Bytes) -> Vec<Message> {
    let mut bytes = BytesMut::from(write.as_ref());
    let mut messages = Vec::new();
    let decoder = Decoder::for_pieces(PIECES);
    while let Some(m) = decoder.decode(&mut bytes).unwrap() {
        messages.push(m);
    }
    assert!(bytes.is_empty());
    messages
}
