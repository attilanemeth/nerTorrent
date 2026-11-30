//! Drive the established peer loop without OS sockets and retain transport write boundaries.
#![allow(clippy::unwrap_used)]

use super::*;
use crate::{Session, SessionConfig, peer_cmd};
use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_storage::{FileStorage, StorageLayout};
use std::future::pending;
use tokio::time::{advance, sleep};

const PIECES: u32 = 2048;
const UPLOAD_ONLY_ID: u8 = 42;

const WRITE_CAPACITY: usize = 8;

struct Recorder(mpsc::Sender<Bytes>);

impl PeerIo for Recorder {
    async fn read_buf(&mut self, _: &mut BytesMut) -> io::Result<usize> {
        pending().await
    }

    async fn write_bytes(&mut self, data: Bytes) -> io::Result<()> {
        self.0.send(data).await.map_err(io::Error::other)
    }
}

struct Fixture {
    _session: Session,
    tx: peer_cmd::PeerTx,
    allowed: Vec<PieceIndex>,
    writes: mpsc::Receiver<Bytes>,
    ctx: Arc<TorrentCtx>,
    _events: mpsc::Receiver<TorrentMsg>,
    task: tokio::task::JoinHandle<Result<(), Exit>>,
}

impl Fixture {
    async fn new() -> Self {
        Self::start(true).await
    }

    async fn start(metadata_known: bool) -> Self {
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
                stream: Recorder(record),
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
        let allowed = nt_wire::fast::allowed_fast_set(peer.addr.ip(), id, PIECES, ALLOWED_FAST_K);
        let (tx, rx) = peer_cmd::channel(&session.shared.memory);
        let task = tokio::spawn(async move { peer.run(rx).await });
        let mut f = Self {
            _session: session,
            tx,
            allowed,
            writes,
            ctx,
            _events: actor,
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
