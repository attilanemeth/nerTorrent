#![allow(clippy::unwrap_used)]

use std::cell::Cell;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use super::*;
use nt_net::udp::{self, UdpMux};
use nt_utp::pmtu::MAX_PAYLOAD_SIZE;

mod cleanup;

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

fn stream_pair() -> (UtpStream, Fwd, mpsc::UnboundedReceiver<Cmd>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let (cmds, commands) = mpsc::unbounded_channel();
    let shared = Arc::new(ConnShared {
        rx_queued: AtomicUsize::new(0),
        rx_blocked: AtomicBool::new(false),
        tx: Arc::new(Semaphore::new(TX_LIMIT)),
        pmtu_reset: AtomicBool::new(false),
    });
    let stream = UtpStream {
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
        shared: Arc::clone(&shared),
        counters: Arc::new(Counters::default()),
        cmds,
    };
    (stream, Fwd { tx, shared }, commands)
}

impl UtpStream {
    /// A socket-free incoming stream that reaches EOF after the supplied chunks.
    pub(crate) fn with_test_input(chunks: impl IntoIterator<Item = Bytes>) -> Self {
        let (stream, forward, _commands) = stream_pair();
        let mut queued = 0;
        for data in chunks {
            queued += data.len();
            assert!(forward.tx.send(Item::Data(data)).is_ok());
        }
        assert!(forward.tx.send(Item::End(None)).is_ok());
        stream.shared.rx_queued.store(queued, Ordering::SeqCst);
        stream.counters.rx_queued.store(queued, Ordering::Relaxed);
        stream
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

#[tokio::test]
async fn receive_forwarding_stops_at_the_limit_and_resumes_below_half() {
    const CHUNK: usize = 1400;
    let (mut stream, forward, mut commands) = stream_pair();
    let counters = Arc::clone(&stream.counters);
    let chunks_to_limit = RX_LIMIT.div_ceil(CHUNK);
    let queued = chunks_to_limit * CHUNK;
    let expected = pattern(queued + CHUNK);
    let mut input = (0..expected.len())
        .step_by(CHUNK)
        .map(|start| expected.slice(start..start + CHUNK));
    let reads = Cell::new(0);
    let mut read = || {
        reads.set(reads.get() + 1);
        input.next()
    };
    let mut rx_dead = false;

    assert!(!forward.forward_received(&counters, &mut rx_dead, &mut read, || {}));
    let stats = counters.snapshot();
    assert!(stats.rx_queued_max > RX_LIMIT);
    assert!(stats.rx_queued_max <= RX_LIMIT + CHUNK);
    assert_eq!(stats.rx_queued_max, queued);
    assert_eq!(reads.get(), chunks_to_limit);
    assert!(!forward.forward_received(&counters, &mut rx_dead, &mut read, || {}));
    assert_eq!(reads.get(), chunks_to_limit, "the extra chunk must wait");

    let mut data = BytesMut::with_capacity(expected.len());
    let before_resume = (queued - RX_LIMIT / 2) / CHUNK * CHUNK;
    assert_eq!(
        stream
            .read_buf_limited(&mut data, before_resume)
            .await
            .unwrap(),
        before_resume
    );
    assert!(matches!(
        commands.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert_eq!(
        stream.read_buf_limited(&mut data, CHUNK).await.unwrap(),
        CHUNK
    );
    assert!(stream.shared.rx_queued.load(Ordering::SeqCst) < RX_LIMIT / 2);
    let Cmd::Resume(id) = commands.try_recv().unwrap() else {
        panic!("expected a resume after draining below half the receive limit");
    };
    assert_eq!((id.key, id.gen_id), (stream.id.key, stream.id.gen_id));

    assert!(forward.forward_received(&counters, &mut rx_dead, &mut read, || {}));
    assert_eq!(
        reads.get(),
        chunks_to_limit + 2,
        "one chunk plus the empty read"
    );
    let remaining = expected.len() - data.len();
    assert_eq!(
        stream.read_buf_limited(&mut data, remaining).await.unwrap(),
        remaining
    );
    assert_eq!(data.as_ref(), expected.as_ref());
    assert_eq!(counters.rx_queued.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn receive_forwarding_continues_when_reader_drains_before_blocked_flag() {
    const CHUNK: usize = 1024;
    let (mut stream, forward, mut commands) = stream_pair();
    let counters = Arc::clone(&stream.counters);
    let queued = RX_LIMIT.div_ceil(CHUNK) * CHUNK;
    let expected = pattern(queued + CHUNK);
    let mut input = (0..expected.len())
        .step_by(CHUNK)
        .map(|start| expected.slice(start..start + CHUNK));
    let mut data = BytesMut::with_capacity(expected.len());
    let drain = queued - RX_LIMIT / 2 + 1;
    let mut cx = Context::from_waker(Waker::noop());
    let mut rx_dead = false;

    let drained = forward.forward_received(
        &counters,
        &mut rx_dead,
        || input.next(),
        || {
            // Consume queued data after the driver sees a full queue, before it marks it blocked.
            let Poll::Ready(Ok(n)) = pin!(stream.read_buf_limited(&mut data, drain)).poll(&mut cx)
            else {
                panic!("the full receive queue must be readable immediately");
            };
            assert_eq!(n, drain);
            assert!(stream.shared.rx_queued.load(Ordering::SeqCst) < RX_LIMIT / 2);
            assert!(matches!(
                commands.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
        },
    );
    assert!(
        drained,
        "forwarding should finish without waiting for Resume"
    );
    assert_eq!(data.len(), drain);
    let remaining = expected.len() - data.len();
    assert_eq!(
        stream.read_buf_limited(&mut data, remaining).await.unwrap(),
        remaining
    );
    assert_eq!(data.as_ref(), expected.as_ref());
}

#[tokio::test]
async fn stream_write_waits_for_send_capacity_at_the_limit() {
    let (mut stream, _forward, mut commands) = stream_pair();
    let counters = Arc::clone(&stream.counters);
    let mut cx = Context::from_waker(Waker::noop());
    let payload = pattern(TX_LIMIT);
    assert!(matches!(
        pin!(stream.write_bytes(payload)).poll(&mut cx),
        Poll::Ready(Ok(()))
    ));

    let mut held = Vec::new();
    let mut outstanding = 0;
    while let Ok(command) = commands.try_recv() {
        let Cmd::Write { data, permit, .. } = command else {
            panic!("expected a write command");
        };
        assert_eq!(permit.num_permits(), data.len());
        outstanding += data.len();
        held.push(permit);
    }
    assert_eq!(outstanding, TX_LIMIT);
    assert_eq!(counters.snapshot().tx_pending_max, TX_LIMIT);

    let mut write = pin!(stream.write_bytes(Bytes::from_static(b"x")));
    assert!(write.as_mut().poll(&mut cx).is_pending());
    assert!(matches!(
        commands.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    // The driver accepts one queued write and returns its permits.
    let permit = held.pop().unwrap();
    counters
        .tx_pending
        .fetch_sub(permit.num_permits(), Ordering::Relaxed);
    drop(permit);
    assert!(matches!(write.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
    let Cmd::Write { data, permit, .. } = commands.try_recv().unwrap() else {
        panic!("expected the write that waited for capacity");
    };
    assert_eq!(data.as_ref(), b"x");
    assert_eq!(permit.num_permits(), 1);
    assert_eq!(counters.snapshot().tx_pending_max, TX_LIMIT);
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
