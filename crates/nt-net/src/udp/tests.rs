use std::future::Future;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::pin::{Pin, pin};
use std::sync::atomic::AtomicUsize;
use std::task::{Context, Wake, Waker};
use std::time::Duration;

use tokio::net::UdpSocket;
use tokio::time::timeout;

use super::*;

const WAIT: Duration = Duration::from_secs(3);
const V4: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
const V6: SocketAddr = SocketAddr::new(std::net::IpAddr::V6(Ipv6Addr::LOCALHOST), 0);
const UTP: [u8; 20] = [
    0x41, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
];

fn test_sender(config: &Config) -> (UdpSender, queue::SendQueues) {
    let (outbound, queues) = Outbound::new(config);
    let (tracker, _) = mpsc::channel(1);
    (
        UdpSender {
            outbound,
            tracker,
            stats: Stats::default(),
            is_ipv6: false,
            may_fragment: true,
        },
        queues,
    )
}

fn assert_pending(future: Pin<&mut impl Future>) {
    assert_pending_with_waker(future, Waker::noop());
}

fn assert_pending_with_waker(future: Pin<&mut impl Future>, waker: &Waker) {
    assert!(future.poll(&mut Context::from_waker(waker)).is_pending());
}

#[derive(Default)]
struct WakeCount(AtomicUsize);

impl WakeCount {
    fn recording_waker() -> (Arc<Self>, Waker) {
        let count = Arc::new(Self::default());
        let waker = Waker::from(count.clone());
        (count, waker)
    }

    fn get(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

impl Wake for WakeCount {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn response(action: u32, id: u32, len: usize) -> Vec<u8> {
    let mut data = Vec::with_capacity(len);
    data.extend_from_slice(&action.to_be_bytes());
    data.extend_from_slice(&id.to_be_bytes());
    data.resize(len, 0);
    data
}

async fn receive(receiver: &mut Receiver) -> Datagram {
    timeout(WAIT, receiver.recv())
        .await
        .expect("timely receive")
        .expect("mux running")
}

async fn wait_for(mut ready: impl FnMut() -> bool) {
    timeout(WAIT, async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("timely stats update");
}

#[test]
fn classifies_only_supported_header_shapes() {
    for ty in 0..=4 {
        let mut packet = UTP;
        packet[0] = ty << 4 | 1;
        assert_eq!(classify(&packet), Some(Protocol::Utp));
        assert_eq!(classify(&packet[..19]), None);
    }
    for hdr in [0x51, 0x12, 0x10] {
        let mut packet = UTP;
        packet[0] = hdr;
        assert_eq!(classify(&packet), None);
    }
    for (action, len) in [(0, 16), (1, 20), (2, 8), (3, 8)] {
        assert_eq!(
            classify(&response(action, 42, len)),
            Some(Protocol::Tracker(42))
        );
        assert_eq!(classify(&response(action, 42, len - 1)), None);
    }
    assert_eq!(classify(&response(4, 42, 20)), None);
    assert_eq!(classify(&response(0x0100, 42, 20)), None);
    assert_eq!(classify(b"de"), Some(Protocol::Dht));
    assert_eq!(classify(&[]), None);
}

#[tokio::test]
async fn tracker_registrations_are_scoped_and_bounded() {
    let (tx, mut rx) = mpsc::channel(1);
    let mut transactions = TrackerTransactions::new(1);
    let source = SocketAddr::from((Ipv4Addr::LOCALHOST, 9000));
    let other = SocketAddr::from((Ipv4Addr::LOCALHOST, 9001));

    async fn register(
        tx: &mpsc::Sender<Registration>,
        rx: &mut mpsc::Receiver<Registration>,
        entries: &mut TrackerTransactions,
        source: SocketAddr,
        id: u32,
    ) -> Result<TrackerTransaction, RegisterTrackerError> {
        let (result, ()) = tokio::join!(Registration::register(tx, source, id), async {
            entries.register(rx.recv().await.expect("registration request"));
        });
        result
    }

    let guard = register(&tx, &mut rx, &mut transactions, source, 1)
        .await
        .expect("register");
    assert_eq!(
        incoming_class(&response(0, 1, 16), source, &transactions),
        Some(Class::Tracker)
    );
    assert_eq!(
        incoming_class(&response(0, 1, 16), other, &transactions),
        None
    );
    assert_eq!(
        incoming_class(&response(0, 2, 16), source, &transactions),
        None
    );
    assert!(matches!(
        register(&tx, &mut rx, &mut transactions, source, 1).await,
        Err(RegisterTrackerError::AlreadyRegistered),
    ));
    assert!(matches!(
        register(&tx, &mut rx, &mut transactions, source, 2).await,
        Err(RegisterTrackerError::TooManyTransactions),
    ));
    drop(guard);
    assert!(!transactions.contains(source, 1));
    let _guard = register(&tx, &mut rx, &mut transactions, source, 2)
        .await
        .expect("reclaimed entry");
    assert!(transactions.contains(source, 2));
}

#[tokio::test]
async fn outgoing_bytes_reservation_and_round_robin() {
    let config = Config {
        send_queue_bytes: 32,
        send_reserved_bytes: 8,
        ..Config::default()
    };
    let (sender, mut queues) = test_sender(&config);
    let payload = Bytes::from_static(b"12345678");
    for _ in 0..2 {
        sender
            .try_send(Class::Dht, V4, payload.clone())
            .expect("DHT consumes reserve plus shared");
    }
    assert_eq!(
        sender.try_send(Class::Dht, V4, payload.clone()),
        Err(TrySendError::Full(payload.clone()))
    );
    sender
        .try_send(Class::Utp, V4, payload.clone())
        .expect("uTP reservation");
    sender
        .try_send(Class::Tracker, V4, payload.clone())
        .expect("tracker reservation");

    let mut batch = Vec::new();
    assert_eq!(queues.next_batch(&mut batch).await, Class::Utp);
    assert_eq!(batch.len(), 1);
    assert_eq!(
        sender.try_send(Class::Utp, V4, payload.clone()),
        Err(TrySendError::Full(payload.clone()))
    );
    batch.clear();
    sender
        .try_send(Class::Utp, V4, payload.clone())
        .expect("uTP permit returned");
    assert_eq!(queues.next_batch(&mut batch).await, Class::Dht);
    assert_eq!(batch.len(), 2);
    batch.clear();
    assert_eq!(queues.next_batch(&mut batch).await, Class::Tracker);
    batch.clear();
    assert_eq!(queues.next_batch(&mut batch).await, Class::Utp);
    batch.clear();

    for _ in 0..5 {
        sender
            .try_send(Class::Utp, V4, Bytes::new())
            .expect("zero-length queue charge");
    }
    assert_eq!(queues.next_batch(&mut batch).await, Class::Utp);
    assert_eq!(batch.len(), 4);
    batch.clear();
    assert_eq!(queues.next_batch(&mut batch).await, Class::Utp);
    assert_eq!(batch.len(), 1);
    drop(queues);
    assert_eq!(
        sender.try_send(Class::Utp, V4, payload.clone()),
        Err(TrySendError::Closed(payload))
    );
    let stats = sender.stats.snapshot();
    assert_eq!(stats.class(Class::Dht).send_backpressure, 1);
    assert_eq!(stats.class(Class::Utp).send_backpressure, 1);
}

#[tokio::test]
async fn awaitable_send_waits_for_in_flight_bytes() {
    let (sender, mut queues) = test_sender(&Config {
        send_queue_bytes: 8,
        send_reserved_bytes: 0,
        ..Config::default()
    });
    let payload = Bytes::from_static(b"12345678");
    for _ in 0..2 {
        sender
            .try_send(Class::Utp, V4, payload.slice(..4))
            .expect("fill budget");
    }
    let [
        (utp_count, utp_waker),
        (dht_count, dht_waker),
        (tracker_count, tracker_waker),
    ] = array::from_fn(|_| WakeCount::recording_waker());
    let mut dht = pin!(sender.send(Class::Dht, V4, payload.clone()));
    let mut tracker = pin!(sender.send(Class::Tracker, V4, payload.clone()));
    assert_pending_with_waker(dht.as_mut(), &dht_waker);
    assert_pending_with_waker(tracker.as_mut(), &tracker_waker);

    let mut batch = Vec::new();
    assert_eq!(queues.next_batch(&mut batch).await, Class::Utp);
    assert_eq!(batch.len(), 2);
    assert_eq!(dht_count.get(), 0);
    assert_eq!(tracker_count.get(), 0);
    let mut utp = pin!(sender.send(Class::Utp, V4, payload.clone()));
    assert_pending_with_waker(utp.as_mut(), &utp_waker);

    queues.release_prefix(Class::Utp, &mut batch, 2);
    assert_eq!(utp_count.get(), 1);
    assert_eq!(dht_count.get(), 1);
    assert_eq!(tracker_count.get(), 1);

    timeout(WAIT, dht)
        .await
        .expect("timely enqueue")
        .expect("enqueue");
    assert_eq!(queues.next_batch(&mut batch).await, Class::Dht);
    assert_eq!(batch[0].payload, payload);
}

#[tokio::test]
async fn releasing_reserved_bytes_wakes_only_the_owning_class() {
    let (sender, mut queues) = test_sender(&Config {
        send_queue_bytes: 24,
        send_reserved_bytes: 8,
        ..Config::default()
    });
    let payload = Bytes::from_static(b"12345678");
    for _ in 0..2 {
        sender
            .try_send(Class::Dht, V4, payload.slice(..4))
            .expect("fill DHT reservation");
    }
    let mut batch = Vec::new();
    assert_eq!(queues.next_batch(&mut batch).await, Class::Dht);
    assert_eq!(batch.len(), 2);
    for class in [Class::Utp, Class::Tracker] {
        sender
            .try_send(class, V4, payload.clone())
            .expect("fill other reservation");
    }

    let [
        (utp_count, utp_waker),
        (dht_count, dht_waker),
        (tracker_count, tracker_waker),
    ] = array::from_fn(|_| WakeCount::recording_waker());
    let mut utp = pin!(sender.send(Class::Utp, V4, payload.clone()));
    let mut dht = pin!(sender.send(Class::Dht, V4, payload.clone()));
    let mut tracker = pin!(sender.send(Class::Tracker, V4, payload.clone()));
    assert_pending_with_waker(utp.as_mut(), &utp_waker);
    assert_pending_with_waker(dht.as_mut(), &dht_waker);
    assert_pending_with_waker(tracker.as_mut(), &tracker_waker);

    queues.release_prefix(Class::Dht, &mut batch, 2);
    assert_eq!(utp_count.get(), 0);
    assert_eq!(dht_count.get(), 1);
    assert_eq!(tracker_count.get(), 0);
    timeout(WAIT, dht)
        .await
        .expect("timely enqueue")
        .expect("enqueue");
}

#[tokio::test]
async fn cancelling_send_leaves_capacity_for_a_slot_waiter() {
    let (sender, mut queues) = test_sender(&Config {
        send_queue_bytes: 2,
        send_reserved_bytes: 0,
        queue_datagrams_per_class: 1,
        ..Config::default()
    });
    sender
        .try_send(Class::Dht, V4, Bytes::new())
        .expect("occupy slot and one byte");
    {
        let mut cancelled = pin!(sender.send(Class::Dht, V4, Bytes::from_static(b"x")));
        assert_pending(cancelled.as_mut());
    }
    let wanted = Bytes::from_static(b"y");
    let (wake_count, waker) = WakeCount::recording_waker();
    let mut send = pin!(sender.send(Class::Dht, V4, wanted.clone()));
    assert_pending_with_waker(send.as_mut(), &waker);

    let mut batch = Vec::new();
    assert_eq!(queues.next_batch(&mut batch).await, Class::Dht);
    assert_eq!(wake_count.get(), 1);
    timeout(WAIT, send)
        .await
        .expect("slot release wakes sender")
        .expect("enqueue");
    assert_eq!(queues.next_batch(&mut batch).await, Class::Dht);
    assert_eq!(batch.len(), 2);
    assert!(batch[0].payload.is_empty());
    assert_eq!(batch[1].payload, wanted);
}

#[tokio::test]
async fn awaitable_send_respects_reservations_and_rejects_impossible_sizes() {
    let (sender, mut queues) = test_sender(&Config {
        send_queue_bytes: 32,
        send_reserved_bytes: 8,
        ..Config::default()
    });
    let payload = Bytes::from_static(b"12345678");
    for _ in 0..2 {
        sender
            .try_send(Class::Dht, V4, payload.clone())
            .expect("use DHT reserve and shared bytes");
    }
    let mut dht = pin!(sender.send(Class::Dht, V4, payload.clone()));
    assert_pending(dht.as_mut());
    timeout(WAIT, sender.send(Class::Utp, V4, payload))
        .await
        .expect("uTP reservation available")
        .expect("enqueue");
    assert_pending(dht.as_mut());

    let too_large = Bytes::from_static(&[0; 17]);
    assert_eq!(
        timeout(WAIT, sender.send(Class::Tracker, V4, too_large.clone()))
            .await
            .expect("permanent capacity violation returns immediately"),
        Err(TrySendError::TooLarge(too_large))
    );
    let mut batch = Vec::new();
    assert_eq!(queues.next_batch(&mut batch).await, Class::Utp);
    assert_eq!(queues.next_batch(&mut batch).await, Class::Dht);
    batch.clear();
    timeout(WAIT, dht)
        .await
        .expect("capacity released")
        .expect("enqueue");
}

#[tokio::test]
async fn closing_send_queues_wakes_waiters_with_original_payload() {
    let (sender, mut queues) = test_sender(&Config {
        send_queue_bytes: 1,
        send_reserved_bytes: 0,
        ..Config::default()
    });
    let payload = Bytes::from_static(b"d");
    sender
        .try_send(Class::Dht, V4, payload.clone())
        .expect("fill budget");
    let mut batch = Vec::new();
    assert_eq!(queues.next_batch(&mut batch).await, Class::Dht);
    let mut send = pin!(sender.send(Class::Dht, V4, payload.clone()));
    assert_pending(send.as_mut());
    drop(queues);
    assert_eq!(
        timeout(WAIT, send).await.expect("closure wakes sender"),
        Err(TrySendError::Closed(payload))
    );
}

#[test]
fn receive_queue_releases_byte_budget_at_dequeue() {
    let config = Config {
        receive_queue_bytes: 4,
        ..Config::default()
    };
    let (sender, mut receiver) = Inbound::new(&config);
    let datagram = || Datagram {
        source: V4,
        payload: Bytes::from_static(b"de"),
    };
    assert!(sender.try_send(2, datagram));
    assert!(sender.try_send(2, datagram));
    assert!(!sender.try_send(2, || panic!(
        "a dropped packet must not take a buffer slice"
    )));
    let packet = receiver.try_recv().expect("queued datagram");
    assert!(sender.try_send(2, datagram));
    assert_eq!(packet.payload, b"de".as_slice());
}

#[tokio::test]
async fn loopback_demultiplexes_and_counts_unknown() {
    let (mux, mut receivers) = UdpMux::bind(V4, Config::default()).expect("IPv4 mux");
    let addr = mux.local_addr();
    let sender = mux.sender();
    let stats = mux.stats();
    let mux_task = tokio::spawn(mux.run());
    let peer = UdpSocket::bind(V4).await.expect("UDP peer");
    let source = peer.local_addr().expect("peer address");
    let _registered = sender
        .register_tracker(source, 42)
        .await
        .expect("setup tracker");
    let correct = response(0, 42, 16);
    let unmatched = response(0, 43, 16);
    for packet in [b"de", &UTP[..], &correct, &unmatched, b"unknown", b""] {
        peer.send_to(packet, addr).await.expect("send to mux");
    }
    for (receiver, expected) in [
        (&mut receivers.dht, b"de".as_slice()),
        (&mut receivers.utp, &UTP),
        (&mut receivers.tracker, &correct),
    ] {
        let packet = receive(receiver).await;
        assert_eq!(packet.payload, expected);
        assert_eq!(packet.source, source);
    }
    wait_for(|| stats.snapshot().unknown_dropped == 3).await;
    assert_eq!(stats.snapshot().class(Class::Tracker).received, 1);
    mux_task.abort();
}

#[tokio::test]
async fn loopback_consumer_backpressure_drops_newest_per_class() {
    let config = Config {
        receive_queue_bytes: 24,
        ..Config::default()
    };
    let (mux, mut receivers) = UdpMux::bind(V4, config).expect("IPv4 mux");
    let addr = mux.local_addr();
    let stats = mux.stats();
    let peer = UdpSocket::bind(V4).await.expect("UDP peer");
    let mux_task = tokio::spawn(mux.run());
    let first = b"d123456789abcde";
    let second = b"d123456789bcdef";
    peer.send_to(first, addr).await.expect("first DHT packet");
    wait_for(|| stats.snapshot().class(Class::Dht).received == 1).await;
    peer.send_to(second, addr).await.expect("second DHT packet");
    peer.send_to(&UTP, addr)
        .await
        .expect("uTP alongside full DHT");
    assert_eq!(receive(&mut receivers.utp).await.payload, &UTP[..]);
    wait_for(|| stats.snapshot().class(Class::Dht).receive_dropped == 1).await;
    assert_eq!(receive(&mut receivers.dht).await.payload, &first[..]);
    assert!(matches!(
        receivers.dht.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    peer.send_to(second, addr)
        .await
        .expect("DHT packet after dequeue");
    assert_eq!(receive(&mut receivers.dht).await.payload, &second[..]);
    mux_task.abort();
}

#[tokio::test]
async fn loopback_utp_reservation_survives_full_dht_send_queue() {
    let config = Config {
        send_queue_bytes: 80,
        send_reserved_bytes: 20,
        ..Config::default()
    };
    let (mux, _) = UdpMux::bind(V4, config).expect("IPv4 mux");
    let source = mux.local_addr();
    let peer = UdpSocket::bind(V4).await.expect("UDP peer");
    let dest = peer.local_addr().expect("peer address");
    let sender = mux.sender();
    let dht = Bytes::from_static(b"d0123456789abcdefghi");
    for _ in 0..2 {
        sender
            .try_send(Class::Dht, dest, dht.clone())
            .expect("DHT reserve and shared budget");
    }
    assert_eq!(
        sender.try_send(Class::Dht, dest, dht.clone()),
        Err(TrySendError::Full(dht.clone()))
    );
    sender
        .try_send(Class::Utp, dest, Bytes::from_static(&UTP))
        .expect("uTP reserve");

    let mux_task = tokio::spawn(mux.run());
    timeout(WAIT, async {
        let mut buffer = [0; 64];
        let (mut utp_received, mut dht_received) = (0, 0);
        for _ in 0..3 {
            let (len, addr) = peer.recv_from(&mut buffer).await.expect("outbound packet");
            assert_eq!(addr, source);
            if buffer[..len] == UTP {
                utp_received += 1;
            } else {
                assert_eq!(&buffer[..len], dht.as_ref());
                dht_received += 1;
            }
        }
        assert_eq!((utp_received, dht_received), (1, 2));
    })
    .await
    .expect("uTP and DHT delivered");
    mux_task.abort();
}

#[tokio::test]
async fn loopback_outgoing_batches_preserve_packet_boundaries() {
    let (mux, _) = UdpMux::bind(V4, Config::default()).expect("IPv4 mux");
    let source = mux.local_addr();
    let stats = mux.stats();
    let peer = UdpSocket::bind(V4).await.expect("first peer");
    let other = UdpSocket::bind(V4).await.expect("second peer");
    let dest = peer.local_addr().expect("first peer address");
    let other_dest = other.local_addr().expect("second peer address");
    let sender = mux.sender();
    for (addr, bytes) in [
        (dest, b"da".as_slice()),
        (dest, b"db"),
        (other_dest, b"different length"),
        (dest, b""),
    ] {
        sender
            .try_send(Class::Dht, addr, Bytes::copy_from_slice(bytes))
            .expect("enqueue");
    }
    let mux_task = tokio::spawn(mux.run());
    timeout(WAIT, async {
        let mut buf = [0; 64];
        for (socket, expected) in [
            (&peer, b"da".as_slice()),
            (&peer, b"db"),
            (&peer, b""),
            (&other, b"different length"),
        ] {
            let (len, addr) = socket.recv_from(&mut buf).await.expect("receive outbound");
            assert_eq!(&buf[..len], expected);
            assert_eq!(addr, source);
        }
    })
    .await
    .expect("outgoing batch received");
    assert_eq!(stats.snapshot().class(Class::Dht).sent, 4);
    mux_task.abort();
}

#[tokio::test]
async fn loopback_ipv6_when_available() {
    // IPv6 is optional: hosts without it fail the bind with varying errors
    // (EAFNOSUPPORT, EADDRNOTAVAIL, ...), so any bind error skips the test.
    let bind = || UdpMux::bind(V6, Config::default());
    let ((tx, _), (rx, mut receivers)) = match (bind(), bind()) {
        (Ok(tx), Ok(rx)) => (tx, rx),
        (Err(err), _) | (_, Err(err)) => {
            eprintln!("IPv6 loopback unavailable, skipping: {err}");
            return;
        }
    };
    let source = tx.local_addr();
    let dest = rx.local_addr();
    let sender = tx.sender();
    sender
        .try_send(Class::Utp, dest, Bytes::from_static(&UTP))
        .expect("enqueue IPv6 datagram");
    let tx_task = tokio::spawn(tx.run());
    let rx_task = tokio::spawn(rx.run());
    let received = receive(&mut receivers.utp).await;
    assert_eq!(received.source, source);
    assert_eq!(received.payload, &UTP[..]);
    tx_task.abort();
    rx_task.abort();
}

#[test]
fn udp_queues_admit_exact_byte_budget_per_direction() {
    let config = Config {
        receive_queue_bytes: 8,
        send_queue_bytes: 8,
        send_reserved_bytes: 0,
        ..Config::default()
    };
    for len in [7, 8, 9] {
        let (inbound, _receiver) = Inbound::new(&config);
        let (outbound, _queues) = test_sender(&config);
        let payload = Bytes::from(vec![0; len]);
        assert_eq!(
            inbound.try_send(len, || Datagram {
                source: V4,
                payload: payload.clone()
            }),
            len <= 8
        );
        assert_eq!(outbound.try_send(Class::Dht, V4, payload).is_ok(), len <= 8);
    }
}
