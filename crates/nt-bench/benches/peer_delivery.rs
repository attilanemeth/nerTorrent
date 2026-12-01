//! Run `cargo bench -p nt-bench --bench peer_delivery -- --quick`
//! on a host that permits loopback TCP.
//!
//! `have_delivery` measures one 64-piece v1 download from a synthetic seed, from
//! advertising availability to receiving every HAVE on the seed and all idle observers.
//! The 0- and 200-observer cases share the same payload and engine settings. Divide
//! the time per iteration by 64 for end-to-end time per verified piece. The difference
//! includes command dispatch, peer scheduling, TCP and wire decoding of the extra HAVEs.
//! The existing peer_commands bench isolates mailbox fan-out with no concurrent consumer.
//!
//! `spill_delivery` uses the same workload with a one-block store. This forces all
//! pieces through write-through, one verification range each, and SHA-1 verification
//! with a block fingerprint.
//! The 64 initial missing-file probe jobs, peer setup and the final durability wait
//! are excluded from both delivery timings.
//!
//! `peer_control_delivery` times a real endgame cancellation until the losing peer
//! decodes Cancel, and an abort until the same request is reissued after Choke/Unchoke.
//! These cases use the public Session API and measure delivery with active consumers.
//! Measuring peak mailbox bytes or holding a consumer to saturate its ordered queue
//! requires internal instrumentation. The existing nt-session mailbox unit tests
//! exercise both caps.
//!
//! `fragmented_tcp_delivery` compares TCP receive low-water batching on and off on Linux.
//! The synthetic seed writes 3,000 bytes at a time with a pause between writes.

#![forbid(unsafe_code)]

use std::cell::OnceCell;
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use nt_bencode::OwnedValue;
use nt_core::{BLOCK_SIZE, Bitfield, BlockRef, Id20, PieceIndex};
use nt_metainfo::Metainfo;
use nt_session::{
    EncryptionPolicy, Session, SessionConfig, TorrentHandle, TorrentState, UtpPolicy,
};
use nt_wire::{Decoder, Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::runtime::{Builder, Runtime};
use tokio::task::JoinSet;
use tokio::time::timeout;

const OBSERVERS: usize = 200;
const PIECES: u32 = 64;
const BUFFERED_STORE: usize = 32 * 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(5);

fn runtime() -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("create delivery runtime")
}

async fn session(store_buffer_bytes: usize, tcp_recv_lowat: bool) -> io::Result<Session> {
    Session::new(SessionConfig {
        listen_addr: Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))),
        encryption: EncryptionPolicy::Disabled,
        utp: UtpPolicy::Disabled,
        tcp_recv_lowat,
        enable_dht: false,
        enable_trackers: false,
        enable_pex: false,
        enable_portmap: false,
        state_dir: None,
        max_peers_per_torrent: OBSERVERS + 2,
        max_connections: OBSERVERS + 2,
        max_inflight_handshakes: OBSERVERS + 2,
        outbound_reserve: 0,
        disk_threads: 4,
        hasher_threads: 2,
        store_buffer_bytes,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    })
    .await
}

struct Payload {
    meta: Metainfo,
    frames: Vec<Bytes>,
}

impl Payload {
    fn new(pieces: u32) -> Self {
        let mut hashes = Vec::with_capacity(pieces as usize * 20);
        let frames = (0..pieces)
            .map(|piece| {
                let data = Bytes::from(vec![piece as u8; BLOCK_SIZE as usize]);
                hashes.extend_from_slice(&nt_hash::sha1(&data).0);
                let mut frame = BytesMut::new();
                encode(
                    &Message::Piece {
                        piece: PieceIndex(piece),
                        offset: 0,
                        data,
                    },
                    &mut frame,
                );
                frame.freeze()
            })
            .collect();
        let info = OwnedValue::dict()
            .with("name", "delivery.bin")
            .with("length", i64::from(pieces) * i64::from(BLOCK_SIZE))
            .with("piece length", i64::from(BLOCK_SIZE))
            .with("pieces", hashes);
        let torrent = OwnedValue::dict().with("info", info).to_bytes();
        let meta = Metainfo::from_bytes(&torrent).expect("parse delivery fixture");
        Self { meta, frames }
    }

    async fn reply(
        &self,
        peer: &mut FakePeer,
        request: BlockRef,
        fragmented: bool,
    ) -> io::Result<()> {
        let frame = self
            .frames
            .get(request.piece.0 as usize)
            .filter(|_| request.offset == 0 && request.len == BLOCK_SIZE)
            .ok_or_else(|| io::Error::other("unexpected block geometry in request"))?;
        if !fragmented {
            return peer.socket.write_all(frame).await;
        }
        for (index, chunk) in frame.chunks(3000).enumerate() {
            if index != 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            peer.socket.write_all(chunk).await?;
        }
        Ok(())
    }
}

struct FakePeer {
    socket: TcpStream,
    input: BytesMut,
    decoder: Decoder,
}

impl FakePeer {
    async fn connect(addr: SocketAddr, meta: &Metainfo, index: usize) -> io::Result<Self> {
        let socket = TcpStream::connect(addr).await?;
        socket.set_nodelay(true)?;
        let mut peer = Self {
            socket,
            input: BytesMut::with_capacity(1024),
            decoder: Decoder::for_pieces(meta.num_pieces()),
        };
        let mut id = *b"-NTBNCH-000000000000";
        id[12..].copy_from_slice(&(index as u64).to_be_bytes());
        let info_hash = meta.info_hash.wire_id();
        let hello = Handshake {
            reserved: Reserved::NONE.with_fast_extension(true),
            peer_id: Id20(id),
            info_hash,
        };
        peer.socket.write_all(&hello.to_bytes()).await?;
        let remote = loop {
            if let Some(remote) = Handshake::decode(&mut peer.input).map_err(io::Error::other)? {
                break remote;
            }
            peer.read_more().await?;
        };
        if remote.info_hash != info_hash || !matches!(peer.next().await?, Message::HaveNone) {
            return Err(io::Error::other("expected an empty leecher"));
        }
        Ok(peer)
    }

    async fn read_more(&mut self) -> io::Result<()> {
        if self.socket.read_buf(&mut self.input).await? == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "peer closed"));
        }
        Ok(())
    }

    async fn next(&mut self) -> io::Result<Message> {
        loop {
            if let Some(msg) = self
                .decoder
                .decode(&mut self.input)
                .map_err(io::Error::other)?
            {
                return Ok(msg);
            }
            self.read_more().await?;
        }
    }

    async fn send(&mut self, messages: &[Message]) -> io::Result<()> {
        let mut frame = BytesMut::new();
        for msg in messages {
            encode(msg, &mut frame);
        }
        self.socket.write_all(&frame).await
    }

    async fn request(&mut self) -> io::Result<BlockRef> {
        loop {
            if let Message::Request(block) = self.next().await? {
                return Ok(block);
            }
        }
    }
}

async fn start_torrent(
    session: &Session,
    payload: &Payload,
    root: &tempfile::TempDir,
) -> TorrentHandle {
    let mut torrent = session
        .add_torrent(payload.meta.clone(), root.path())
        .expect("add empty delivery torrent");
    timeout(TIMEOUT, async {
        while torrent.stats().state == TorrentState::Checking {
            assert!(
                torrent.changed().await,
                "delivery torrent stopped during check"
            );
        }
    })
    .await
    .expect("empty torrent check timed out");
    let stats = torrent.stats();
    assert_eq!(stats.state, TorrentState::Downloading, "{stats:?}");
    assert_eq!(stats.pieces_have, 0, "{stats:?}");
    torrent
}

async fn wait_haves(mut peer: FakePeer, pieces: u32) -> io::Result<FakePeer> {
    let mut have = Bitfield::new(pieces);
    while !have.is_full() {
        if let Message::Have(piece) = peer.next().await?
            && !have.set(piece.0)
        {
            return Err(io::Error::other("duplicate or invalid HAVE"));
        }
    }
    Ok(peer)
}

async fn serve(mut seed: FakePeer, payload: &Payload, fragmented: bool) -> io::Result<FakePeer> {
    seed.send(&[Message::HaveAll, Message::Unchoke]).await?;
    let mut have = Bitfield::new(payload.meta.num_pieces());
    while !have.is_full() {
        match seed.next().await? {
            Message::Request(block) => payload.reply(&mut seed, block, fragmented).await?,
            Message::Have(piece) if !have.set(piece.0) => {
                return Err(io::Error::other("duplicate or invalid HAVE at seed"));
            }
            _ => {}
        }
    }
    Ok(seed)
}

async fn delivery_sample(
    session: &Session,
    payload: &Payload,
    observers: usize,
    fragmented: bool,
) -> Duration {
    let root = tempfile::tempdir().expect("create delivery directory");
    let mut torrent = start_torrent(session, payload, &root).await;
    let addr = session.local_addr().expect("get session loopback address");
    let (mut receivers, seed) = timeout(TIMEOUT, async {
        let mut receivers = JoinSet::new();
        for index in 0..observers {
            let peer = FakePeer::connect(addr, &payload.meta, index).await?;
            receivers.spawn(wait_haves(peer, payload.meta.num_pieces()));
        }
        // Start the source last. The observers have received their initial HaveNone, sent
        // by the peer task after enqueuing its Connected event to the torrent actor.
        let seed = FakePeer::connect(addr, &payload.meta, observers).await?;
        Ok::<_, io::Error>((receivers, seed))
    })
    .await
    .expect("delivery peer setup timed out")
    .expect("connect delivery peers");

    let start = Instant::now();
    let _connected = timeout(TIMEOUT, async {
        let mut connected = Vec::with_capacity(observers + 1);
        connected.push(serve(seed, payload, fragmented).await?);
        while let Some(result) = receivers.join_next().await {
            connected.push(result.map_err(io::Error::other)??);
        }
        Ok::<_, io::Error>(connected)
    })
    .await
    .expect("HAVE delivery timed out")
    .expect("deliver every HAVE");
    let elapsed = start.elapsed();

    let stats = timeout(TIMEOUT, torrent.wait_complete())
        .await
        .expect("delivery final flush timed out");
    assert!(stats.is_durable_complete(), "{stats:?}");
    assert_eq!(stats.hash_failures, 0, "{stats:?}");
    torrent.shutdown().await;
    elapsed
}

#[derive(Clone, Copy)]
enum Control {
    Cancel,
    Abort,
}

async fn control_sample(session: &Session, payload: &Payload, control: Control) -> Duration {
    let root = tempfile::tempdir().expect("create control directory");
    let mut torrent = start_torrent(session, payload, &root).await;
    let addr = session.local_addr().expect("get session loopback address");
    let elapsed = timeout(TIMEOUT, async {
        let mut first = FakePeer::connect(addr, &payload.meta, 0).await?;
        first.send(&[Message::HaveAll, Message::Unchoke]).await?;
        let requested = first.request().await?;
        let (elapsed, mut winner) = match control {
            Control::Cancel => {
                // Every block is now reserved, so the second source joins in endgame.
                let mut second = FakePeer::connect(addr, &payload.meta, 1).await?;
                second.send(&[Message::HaveAll, Message::Unchoke]).await?;
                if second.request().await? != requested {
                    return Err(io::Error::other("expected an endgame duplicate request"));
                }

                let start = Instant::now();
                payload.reply(&mut second, requested, false).await?;
                loop {
                    if let Message::Cancel(cancelled) = first.next().await? {
                        if cancelled != requested {
                            return Err(io::Error::other("cancelled the wrong block"));
                        }
                        break (start.elapsed(), second);
                    }
                }
            }
            Control::Abort => {
                let start = Instant::now();
                first.send(&[Message::Choke, Message::Unchoke]).await?;
                if first.request().await? != requested {
                    return Err(io::Error::other("aborted request was not reissued"));
                }
                let elapsed = start.elapsed();
                payload.reply(&mut first, requested, false).await?;
                (elapsed, first)
            }
        };
        // Keep the winning source alive until its block is verified and acknowledged.
        loop {
            if matches!(winner.next().await?, Message::Have(PieceIndex(0))) {
                return Ok(elapsed);
            }
        }
    })
    .await
    .expect("peer control timed out")
    .expect("deliver peer control command");
    let stats = timeout(TIMEOUT, torrent.wait_complete())
        .await
        .expect("peer control final flush timed out");
    assert!(stats.is_durable_complete(), "{stats:?}");
    torrent.shutdown().await;
    elapsed
}

fn have_delivery(c: &mut Criterion) {
    let runtime = runtime();
    let payload = Payload::new(PIECES);
    let buffered = OnceCell::new();
    let mut group = c.benchmark_group("have_delivery");
    group.sample_size(10);
    group.measurement_time(Duration::from_secs(1));
    group.throughput(Throughput::Elements(u64::from(PIECES)));
    for observers in [0, OBSERVERS] {
        group.bench_function(BenchmarkId::new("observers", observers), |b| {
            let session = buffered.get_or_init(|| {
                runtime
                    .block_on(session(BUFFERED_STORE, true))
                    .expect("bind TCP loopback session")
            });
            b.iter_custom(|iterations| {
                runtime.block_on(async {
                    let mut total = Duration::ZERO;
                    for _ in 0..iterations {
                        total += delivery_sample(session, &payload, observers, false).await;
                    }
                    total
                })
            });
        });
    }
    group.finish();

    let spill = OnceCell::new();
    let mut group = c.benchmark_group("spill_delivery");
    group.sample_size(10);
    group.measurement_time(Duration::from_secs(1));
    group.throughput(Throughput::BytesDecimal(
        u64::from(PIECES) * u64::from(BLOCK_SIZE),
    ));
    group.bench_function("64_read_jobs", |b| {
        let session = spill.get_or_init(|| {
            runtime
                .block_on(session(BLOCK_SIZE as usize, true))
                .expect("bind spill loopback session")
        });
        b.iter_custom(|iterations| {
            runtime.block_on(async {
                let mut total = Duration::ZERO;
                for _ in 0..iterations {
                    total += delivery_sample(session, &payload, 0, false).await;
                }
                total
            })
        });
    });
    group.finish();
}

fn control_delivery(c: &mut Criterion) {
    let runtime = runtime();
    let payload = Payload::new(1);
    let fixture = OnceCell::new();
    let mut group = c.benchmark_group("peer_control_delivery");
    group.sample_size(10);
    group.measurement_time(Duration::from_secs(1));
    for (name, control) in [
        ("endgame_cancel", Control::Cancel),
        ("abort_reissue", Control::Abort),
    ] {
        group.bench_function(name, |b| {
            let session = fixture.get_or_init(|| {
                runtime
                    .block_on(session(BUFFERED_STORE, true))
                    .expect("bind control loopback session")
            });
            b.iter_custom(|iterations| {
                runtime.block_on(async {
                    let mut total = Duration::ZERO;
                    for _ in 0..iterations {
                        total += control_sample(session, &payload, control).await;
                    }
                    total
                })
            });
        });
    }
    group.finish();
}

fn fragmented_tcp_delivery(c: &mut Criterion) {
    if !cfg!(target_os = "linux") {
        return;
    }

    let runtime = runtime();
    let payload = Payload::new(PIECES);
    let mut group = c.benchmark_group("fragmented_tcp_delivery");
    group.sample_size(10);
    group.throughput(Throughput::Bytes(u64::from(PIECES) * u64::from(BLOCK_SIZE)));
    for (name, enabled) in [("lowat_off", false), ("lowat_on", true)] {
        let fixture = OnceCell::new();
        group.bench_function(name, |b| {
            let session = fixture.get_or_init(|| {
                runtime
                    .block_on(session(BUFFERED_STORE, enabled))
                    .expect("bind fragmented loopback session")
            });
            b.iter_custom(|iterations| {
                runtime.block_on(async {
                    let mut total = Duration::ZERO;
                    for _ in 0..iterations {
                        total += delivery_sample(session, &payload, 0, true).await;
                    }
                    total
                })
            });
        });
    }
    group.finish();
}

criterion_group!(
    benches,
    have_delivery,
    control_delivery,
    fragmented_tcp_delivery
);
criterion_main!(benches);
