#![allow(clippy::unwrap_used)]

use super::*;
use nt_net::udp::{self, UdpMux};
use nt_utp::pmtu::MAX_PAYLOAD_SIZE;

struct End {
    handle: UtpHandle,
    accept: mpsc::Receiver<UtpStream>,
    addr: SocketAddr,
}

fn end() -> End {
    end_with(Config::default())
}

fn end_with(config: Config) -> End {
    let (mux, receivers) =
        UdpMux::bind("127.0.0.1:0".parse().unwrap(), udp::Config::default()).unwrap();
    let addr = mux.local_addr();
    let sender = mux.sender();
    tokio::spawn(mux.run());
    let (handle, accept) = spawn(sender, receivers.utp, config, false, false);
    End {
        handle,
        accept,
        addr,
    }
}

fn pattern(len: usize) -> Bytes {
    Bytes::from(
        (0..len)
            .map(|i| (i * 7 + i / 251) as u8)
            .collect::<Vec<u8>>(),
    )
}

async fn read_all(s: &mut UtpStream, len: usize) -> Vec<u8> {
    let mut out = BytesMut::new();
    while out.len() < len {
        let n = s.read_buf(&mut out).await.unwrap();
        assert!(n > 0, "stream ended after {} of {len} bytes", out.len());
    }
    out.to_vec()
}

impl UtpStream {
    /// A socket-free incoming stream that reaches EOF after the supplied chunks.
    pub(crate) fn with_test_input(chunks: impl IntoIterator<Item = Bytes>) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut queued = 0;
        for data in chunks {
            queued += data.len();
            assert!(tx.send(Item::Data(data)).is_ok());
        }
        assert!(tx.send(Item::End(None)).is_ok());
        Self {
            id: Ref {
                key: ConnectionKey {
                    remote: "127.0.0.1:1".parse().unwrap(),
                    recv_id: 0,
                },
                gen_id: 0,
            },
            rx,
            stash: Bytes::new(),
            ended: None,
            shared: Arc::new(ConnShared {
                rx_queued: AtomicUsize::new(queued),
                rx_blocked: AtomicBool::new(false),
                tx: Arc::new(Semaphore::new(TX_LIMIT)),
                pmtu_reset: AtomicBool::new(false),
            }),
            counters: Arc::new(Counters {
                rx_queued: AtomicUsize::new(queued),
                ..Counters::default()
            }),
            cmds: mpsc::unbounded_channel().0,
        }
    }
}

#[tokio::test]
async fn limited_read_preserves_queued_bytes_and_eof() {
    let mut stream =
        UtpStream::with_test_input([Bytes::from_static(b"abc"), Bytes::from_static(b"def")]);
    let mut buf = BytesMut::new();
    assert_eq!(stream.read_buf_limited(&mut buf, 4).await.unwrap(), 4);
    assert_eq!(&buf[..], b"abcd");
    assert_eq!(stream.read_buf_limited(&mut buf, 2).await.unwrap(), 2);
    assert_eq!(&buf[..], b"abcdef");
    assert_eq!(stream.read_buf(&mut buf).await.unwrap(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_reader_stops_the_driver_from_buffering() {
    const LEN: usize = 3 * 1024 * 1024;
    let a = end();
    let mut b = end();
    let mut sa = tokio::time::timeout(Duration::from_secs(5), a.handle.connect(b.addr))
        .await
        .unwrap()
        .unwrap();
    let mut sb = tokio::time::timeout(Duration::from_secs(5), b.accept.recv())
        .await
        .unwrap()
        .unwrap();
    let data = pattern(LEN);
    let expect = data.clone();
    let writer = tokio::spawn(async move {
        sa.write_bytes(data).await.unwrap();
        sa
    });
    // The reader does not read: the writer must stall, and B's driver must hold at most the
    // limit (plus one payload) for it.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!writer.is_finished(), "the whole write was absorbed");
    let st = b.handle.stats();
    assert!(
        st.rx_queued_max <= RX_LIMIT + MAX_PAYLOAD_SIZE,
        "driver buffered {} bytes for a stalled reader",
        st.rx_queued_max
    );
    assert!(a.handle.stats().tx_pending_max <= TX_LIMIT);
    // Reading resumes the flow and everything arrives in order.
    let got = read_all(&mut sb, LEN).await;
    assert_eq!(got.as_slice(), &expect[..]);
    let mut sa = writer.await.unwrap();
    // Both directions work, and the end of the stream is seen.
    sb.write_bytes(Bytes::from_static(b"pong")).await.unwrap();
    assert_eq!(read_all(&mut sa, 4).await, b"pong");
    let st = b.handle.stats();
    assert!(st.rx_queued_max <= RX_LIMIT + MAX_PAYLOAD_SIZE, "{st:?}");
    drop(sa);
    let mut buf = BytesMut::new();
    let n = tokio::time::timeout(Duration::from_secs(10), sb.read_buf(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(n, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_connect_is_given_up() {
    let a = end();
    // Nobody listens there.
    let dead: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let r = tokio::time::timeout(Duration::from_millis(300), a.handle.connect(dead)).await;
    assert!(r.is_err());
    // The driver aborts the half-open connection at its next timer turn (the SYN is
    // retransmitted after 3 s at the latest).
    let mut gone = false;
    for _ in 0..80 {
        if a.handle.stats().connections == 0 {
            gone = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(gone, "{:?}", a.handle.stats());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn eof_arrives_with_the_fin_and_finished_connections_are_reaped() {
    // A short FIN linger: the side that receives the last FIN keeps the connection that long.
    let short = Config {
        close_linger: Duration::from_millis(300),
        ..Config::default()
    };
    let a = end_with(short.clone());
    let mut b = end_with(short);
    let mut sa = a.handle.connect(b.addr).await.unwrap();
    let mut sb = tokio::time::timeout(Duration::from_secs(5), b.accept.recv())
        .await
        .unwrap()
        .unwrap();
    sa.write_bytes(Bytes::from_static(b"hello")).await.unwrap();
    assert_eq!(read_all(&mut sb, 5).await, b"hello");
    // A closes; B's reader must see the end right away: B has not closed its own side, so
    // the connection is not finished and no linger timer is involved.
    drop(sa);
    let mut buf = BytesMut::new();
    let started = Instant::now();
    let n = tokio::time::timeout(Duration::from_secs(2), sb.read_buf(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(n, 0);
    assert!(started.elapsed() < Duration::from_secs(1));
    drop(sb);
    // Both drivers drop the connection once it is finished and the linger is over, without
    // any further input.
    for end in [&a, &b] {
        let mut gone = false;
        for _ in 0..100 {
            if end.handle.stats().connections == 0 {
                gone = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(gone, "{:?}", end.handle.stats());
    }
}

#[test]
fn pmtu_memory_grants_one_retry_per_address_and_stays_bounded() {
    let now = Instant::now();
    let retry = PmtuConfig::new(MAX_PAYLOAD_SIZE);
    let a: SocketAddr = "10.0.0.1:6881".parse().unwrap();
    let mut mem = PmtuMemory::default();
    assert_eq!(mem.config_for(a, now), None);
    assert_eq!(mem.black_hole(a, retry, now), Some(retry));
    assert_eq!(mem.config_for(a, now), Some(retry));
    // A repeat: one more retry, without probing for this address; then none.
    let clamped = mem.black_hole(a, retry, now).unwrap();
    assert_eq!(clamped.max_payload_size, retry.initial_payload_size);
    assert_eq!(mem.config_for(a, now), Some(clamped));
    assert_eq!(mem.black_hole(a, retry, now), None);
    assert_eq!(mem.config_for(a, now), Some(clamped));
    // Expiry forgets it.
    let later = now + PMTU_MEMORY_TTL + Duration::from_secs(1);
    assert_eq!(mem.config_for(a, later), None);
    assert_eq!(mem.black_hole(a, retry, later), Some(retry));
    // A full table of live entries grants nothing.
    let mut full = PmtuMemory::default();
    for i in 0..PMTU_MEMORY_CAP {
        let addr = SocketAddr::from(([10, 1, (i >> 8) as u8, i as u8], 1));
        assert!(full.black_hole(addr, retry, now).is_some());
    }
    assert_eq!(full.black_hole(a, retry, now), None);
    assert_eq!(full.map.len(), PMTU_MEMORY_CAP);
    assert!(full.black_hole(a, retry, later).is_some());
}
