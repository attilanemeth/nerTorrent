#![forbid(unsafe_code)]

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use nt_core::{Id20, Id32, InfoHash};
use nt_net::udp::{Class, Config, Stats, UdpMux};
use nt_tracker::client::UdpTracker;
use nt_tracker::udp::{
    ACTION_ANNOUNCE, ACTION_SCRAPE, RetransmitSchedule, UdpRequest, decode_request,
    encode_announce_response_v4, encode_connect_response, encode_error_response,
};
use nt_tracker::udp_client::{
    UdpTrackerClient, UdpTrackerConfig, UdpTrackerError, UdpTrackerHandle,
};
use nt_tracker::{
    AnnounceRequest, ClientConfig, ClientLimits, ResponseLimits, ScrapeEntry, TrackerClient,
    TrackerError, TrackerPolicy,
};
use rand::{Rng, SeedableRng, rngs::StdRng};
use tokio::net::UdpSocket;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use url::Url;

const TEST_TIMEOUT: Duration = Duration::from_secs(3);
const CONN_ID: u64 = 0x0102_0304_0506_0708;
const RNG_SEED: u64 = 52;

struct Harness {
    tracker: UdpSocket,
    tracker_addr: SocketAddr,
    mux_addr: SocketAddr,
    stats: Stats,
    client: UdpTrackerHandle,
    task: JoinHandle<io::Result<()>>,
}

impl Harness {
    async fn new(localhost: IpAddr, config: UdpTrackerConfig, mux: Config) -> io::Result<Self> {
        let tracker = UdpSocket::bind((localhost, 0)).await?;
        let tracker_addr = tracker.local_addr()?;
        let (mux, receivers) = UdpMux::bind((localhost, 0).into(), mux)?;
        let mux_addr = mux.local_addr();
        let stats = mux.stats();
        let client = UdpTrackerClient::spawn_with_rng(
            mux.sender(),
            receivers.tracker,
            config,
            StdRng::seed_from_u64(RNG_SEED),
        )
        .expect("valid tracker client configuration");
        let task = tokio::spawn(mux.run());

        Ok(Self {
            tracker,
            tracker_addr,
            mux_addr,
            stats,
            client,
            task,
        })
    }

    async fn v4(config: UdpTrackerConfig) -> Self {
        Self::new(Ipv4Addr::LOCALHOST.into(), config, Config::default())
            .await
            .expect("bind IPv4 fake tracker and UDP mux")
    }

    async fn receive(&self) -> (UdpRequest, Vec<u8>) {
        let mut buffer = [0; 1500];
        let (len, source) = timeout(TEST_TIMEOUT, self.tracker.recv_from(&mut buffer))
            .await
            .expect("fake tracker did not receive a datagram")
            .expect("receive UDP request");
        assert_eq!(source, self.mux_addr);
        let bytes = buffer[..len].to_vec();
        (decode_request(&bytes).expect("decode client packet"), bytes)
    }

    async fn reply(&self, payload: &[u8]) {
        assert_eq!(
            self.tracker
                .send_to(payload, self.mux_addr)
                .await
                .expect("send fake tracker reply"),
            payload.len()
        );
    }

    async fn connect_request(&self) -> u32 {
        let (request, _) = self.receive().await;
        let UdpRequest::Connect { transaction_id } = request else {
            panic!("expected connect, got {request:?}");
        };
        transaction_id
    }

    async fn connect(&self, connection_id: u64) -> u32 {
        let transaction_id = self.connect_request().await;
        self.reply(&encode_connect_response(transaction_id, connection_id))
            .await;
        transaction_id
    }

    async fn announce_request(&self, expected_id: u64, expected_hash: Id20) -> (u32, Vec<u8>) {
        let (request, bytes) = self.receive().await;
        let UdpRequest::Announce {
            connection_id,
            transaction_id,
            info_hash,
            port,
            ..
        } = request
        else {
            panic!("expected announce, got {request:?}");
        };
        assert_eq!(connection_id, expected_id);
        assert_eq!(info_hash, expected_hash);
        assert_eq!(port, 6881);
        (transaction_id, bytes)
    }

    async fn reply_v4(&self, transaction_id: u32) {
        self.reply(&encode_announce_response_v4(
            transaction_id,
            300,
            2,
            3,
            &[SocketAddrV4::new(Ipv4Addr::LOCALHOST, 7000)],
        ))
        .await;
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn config() -> UdpTrackerConfig {
    UdpTrackerConfig {
        retransmit: RetransmitSchedule::new(Duration::from_millis(500), 2),
        tick: Duration::from_millis(5),
        ..UdpTrackerConfig::default()
    }
}

fn announce(hash_byte: u8) -> AnnounceRequest {
    AnnounceRequest::new(Id20([hash_byte; 20]), Id20([20; 20]), 6881)
}

fn address_client(udp_schedule: RetransmitSchedule) -> TrackerClient {
    TrackerClient::new_with_limits(
        ClientConfig {
            udp_schedule,
            ..ClientConfig::default()
        },
        ClientLimits {
            dns_lookups: 0,
            ..ClientLimits::default()
        },
    )
    .expect("build tracker client with DNS disabled")
}

fn lan_client() -> TrackerClient {
    TrackerClient::new_with_policy(
        ClientConfig::default(),
        TrackerPolicy {
            allow_local_trackers: true,
        },
    )
    .expect("build tracker client with local trackers enabled")
}

async fn receive_standalone(socket: &UdpSocket) -> (UdpRequest, SocketAddr, Vec<u8>) {
    let mut buffer = [0; 1500];
    let (len, source) = timeout(TEST_TIMEOUT, socket.recv_from(&mut buffer))
        .await
        .expect("fake tracker did not receive a datagram")
        .expect("receive UDP request");
    (
        decode_request(&buffer[..len]).expect("decode client packet"),
        source,
        buffer[..len].to_vec(),
    )
}

async fn connect_client(socket: &UdpSocket) -> SocketAddr {
    let (request, source, _) = receive_standalone(socket).await;
    let UdpRequest::Connect { transaction_id } = request else {
        panic!("expected connect, got {request:?}");
    };
    socket
        .send_to(&encode_connect_response(transaction_id, CONN_ID), source)
        .await
        .expect("send connect response");
    source
}

async fn receive_standalone_announce(socket: &UdpSocket) -> (u32, SocketAddr, Vec<u8>) {
    let source = connect_client(socket).await;
    let (request, announce_source, packet) = receive_standalone(socket).await;
    assert_eq!(announce_source, source);
    let UdpRequest::Announce {
        transaction_id,
        connection_id,
        ..
    } = request
    else {
        panic!("expected announce, got {request:?}");
    };
    assert_eq!(connection_id, CONN_ID);
    (transaction_id, source, packet)
}

async fn assert_announce_to_ipv4(socket: &UdpSocket, addr: SocketAddr, url: &Url) {
    let client = address_client(RetransmitSchedule::BEP15);
    let request = announce(1);
    let peer = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 7000);
    let serve = async {
        let (transaction, source, packet) = receive_standalone_announce(socket).await;
        assert_eq!(&packet[98..], b"\x02\x09/announce");
        socket
            .send_to(
                &encode_announce_response_v4(transaction, 300, 2, 3, &[peer]),
                source,
            )
            .await
            .expect("send announce response");
    };
    let (result, ()) = timeout(TEST_TIMEOUT, async {
        tokio::join!(client.announce_to(addr, url, &request), serve)
    })
    .await
    .expect("announce finishes before the first retry");
    let response = result.expect("IPv4 announce succeeds");
    assert_eq!(response.peers, [SocketAddr::V4(peer)]);
    assert_eq!(response.interval, 300);
}

#[tokio::test]
async fn announce_to_ipv4_loopback() {
    let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = socket.local_addr().unwrap();
    let url = Url::parse(&format!("udp://{addr}/announce")).unwrap();
    assert_announce_to_ipv4(&socket, addr, &url).await;
}

#[tokio::test]
async fn announce_to_ipv6_loopback() {
    let socket = match UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await {
        Ok(socket) => socket,
        Err(error) => {
            eprintln!("IPv6 loopback unavailable, skipping: {error}");
            return;
        }
    };
    let addr = socket.local_addr().unwrap();
    let url = Url::parse(&format!("udp://{addr}/announce?pk=a%23b#ignored")).unwrap();
    let client = lan_client();
    let mut request = announce(1);
    request.ip = Some(Ipv4Addr::LOCALHOST.into());
    let peer = SocketAddr::from((Ipv6Addr::LOCALHOST, 7001));
    let serve = async {
        let (transaction, source, packet) = receive_standalone_announce(&socket).await;
        assert_eq!(&packet[84..88], &[0; 4]);
        assert_eq!(&packet[98..], b"\x02\x12/announce?pk=a%23b");
        let mut reply = encode_announce_response_v4(transaction, 300, 2, 3, &[]);
        reply.extend_from_slice(&Ipv6Addr::LOCALHOST.octets());
        reply.extend_from_slice(&peer.port().to_be_bytes());
        socket.send_to(&reply, source).await.unwrap();
    };
    let (result, ()) = timeout(TEST_TIMEOUT, async {
        tokio::join!(client.announce_to(addr, &url, &request), serve)
    })
    .await
    .expect("announce finishes before the first retry");
    assert_eq!(result.expect("IPv6 announce succeeds").peers, [peer]);
}

#[tokio::test]
async fn announce_to_uses_supplied_address_without_dns() {
    let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = socket.local_addr().unwrap();
    let url = Url::parse("udp://tracker.invalid:1/announce").unwrap();
    assert_announce_to_ipv4(&socket, addr, &url).await;
}

#[tokio::test]
async fn announce_to_ignores_replies_from_another_source_port() {
    let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let other = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = socket.local_addr().unwrap();
    let url = Url::parse(&format!("udp://{addr}/announce")).unwrap();
    let client = address_client(RetransmitSchedule::new(Duration::from_millis(500), 0));
    let request = announce(1);
    let serve = async {
        let (transaction, source, _) = receive_standalone_announce(&socket).await;
        let reply = encode_announce_response_v4(transaction, 300, 2, 3, &[]);
        other.send_to(&reply, source).await.unwrap();
    };
    let (result, ()) = tokio::join!(client.announce_to(addr, &url, &request), serve);
    assert_eq!(result, Err(TrackerError::Timeout));
}

#[tokio::test]
async fn announce_to_times_out_after_retransmitting() {
    let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = socket.local_addr().unwrap();
    let url = Url::parse(&format!("udp://{addr}/announce")).unwrap();
    let client = address_client(RetransmitSchedule::new(Duration::from_millis(100), 1));
    let request = announce(1);
    let serve = async {
        let (first, first_source, _) = receive_standalone(&socket).await;
        let (retry, retry_source, _) = receive_standalone(&socket).await;
        assert!(matches!(first, UdpRequest::Connect { .. }));
        assert!(matches!(retry, UdpRequest::Connect { .. }));
        assert_eq!(retry_source, first_source);
    };
    let (result, ()) = tokio::join!(client.announce_to(addr, &url, &request), serve);
    assert_eq!(result, Err(TrackerError::Timeout));
}

#[tokio::test]
async fn announce_to_rejects_a_malformed_response() {
    let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = socket.local_addr().unwrap();
    let url = Url::parse(&format!("udp://{addr}/announce")).unwrap();
    let client = address_client(RetransmitSchedule::new(Duration::from_millis(500), 0));
    let request = announce(1);
    let serve = async {
        let (transaction, source, _) = receive_standalone_announce(&socket).await;
        let mut reply = encode_announce_response_v4(transaction, 300, 2, 3, &[]);
        reply.push(0); // An incomplete compact peer entry.
        socket.send_to(&reply, source).await.unwrap();
    };
    let (result, ()) = tokio::join!(client.announce_to(addr, &url, &request), serve);
    assert_eq!(result, Err(TrackerError::Timeout));
}

#[tokio::test]
async fn announce_to_enforces_local_policy_and_reports_only_the_origin() {
    let client = address_client(RetransmitSchedule::BEP15);
    let addr = (Ipv4Addr::LOCALHOST, 6969).into();
    let url = Url::parse("udp://user:password@tracker.invalid:6969/private?key=secret").unwrap();
    assert_eq!(
        client.announce_to(addr, &url, &announce(1)).await,
        Err(TrackerError::Network(
            "no permitted UDP tracker address for udp://tracker.invalid:6969".into(),
        ))
    );
}

const ANNOUNCE_REPLY_HEADER: usize = 20;
const COMPACT_V4_PEER: usize = 6;

fn sized_reply(transaction: u32, bytes: usize) -> Vec<u8> {
    let peer = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 7000);
    let peers = vec![peer; (bytes - ANNOUNCE_REPLY_HEADER) / COMPACT_V4_PEER];
    let reply = encode_announce_response_v4(transaction, 300, 2, 3, &peers);
    assert_eq!(reply.len(), bytes);
    reply
}

#[tokio::test]
async fn standalone_client_ends_matching_exchanges_above_the_udp_reply_cap() {
    let cap = ResponseLimits::default().udp_reply_bytes;
    for bytes in [cap - COMPACT_V4_PEER, cap, cap + COMPACT_V4_PEER] {
        let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = socket.local_addr().unwrap();
        let tracker = UdpTracker::new(&format!("udp://{addr}/announce")).unwrap();
        let request = announce(1);
        let serve = async {
            let (transaction_id, source, _) = receive_standalone_announce(&socket).await;
            socket
                .send_to(
                    &sized_reply(transaction_id ^ 1, cap + COMPACT_V4_PEER),
                    source,
                )
                .await
                .unwrap();
            socket
                .send_to(&sized_reply(transaction_id, bytes), source)
                .await
                .unwrap();
        };
        let (result, ()) = timeout(TEST_TIMEOUT, async {
            tokio::join!(tracker.announce(&request), serve)
        })
        .await
        .expect("exchange finishes before the first BEP 15 retry");
        if bytes > cap {
            assert_eq!(result, Err(TrackerError::ResponseTooLarge));
        } else {
            assert_eq!(
                result.unwrap().peers.len(),
                (bytes - ANNOUNCE_REPLY_HEADER) / COMPACT_V4_PEER
            );
        }
    }
}

#[tokio::test]
async fn mux_client_ends_matching_exchanges_above_the_udp_reply_cap() {
    let cap = ResponseLimits::default().udp_reply_bytes;
    for bytes in [cap - COMPACT_V4_PEER, cap, cap + COMPACT_V4_PEER] {
        let harness = Harness::v4(UdpTrackerConfig::default()).await;
        let serve = async {
            harness.connect(CONN_ID).await;
            let (transaction, _) = harness.announce_request(CONN_ID, Id20([1; 20])).await;
            harness
                .reply(&sized_reply(transaction ^ 1, cap + COMPACT_V4_PEER))
                .await;
            harness.reply(&sized_reply(transaction, bytes)).await;
        };
        let (result, ()) = timeout(TEST_TIMEOUT, async {
            tokio::join!(
                harness.client.announce(harness.tracker_addr, announce(1)),
                serve
            )
        })
        .await
        .expect("exchange finishes before the first BEP 15 retry");
        assert_eq!(harness.stats.snapshot().class(Class::Tracker).sent, 2);
        if bytes > cap {
            assert_eq!(
                result,
                Err(UdpTrackerError::Protocol(TrackerError::ResponseTooLarge))
            );
        } else {
            assert_eq!(
                result.unwrap().peers.len(),
                (bytes - ANNOUNCE_REPLY_HEADER) / COMPACT_V4_PEER
            );
        }
    }
}

#[tokio::test]
async fn announce_ipv4_reuses_connection_across_cloned_handles() {
    let harness = Harness::v4(config()).await;
    let other = harness.client.clone();
    let url = Url::parse(&format!("udp://{}/", harness.tracker_addr)).unwrap();
    let first = async {
        let first = harness
            .client
            .announce(harness.tracker_addr, announce(1))
            .await;
        let second = other
            .announce_with_url(harness.tracker_addr, &url, announce(2))
            .await;
        (
            first.expect("first announce succeeds"),
            second.expect("second announce succeeds"),
        )
    };
    let server = async {
        let mut rng = StdRng::seed_from_u64(RNG_SEED);
        let connect_id = harness.connect(CONN_ID).await;
        assert_eq!(connect_id, rng.next_u32());
        for (hash, extension) in [(1, &b""[..]), (2, &b"\x02\x01/"[..])] {
            let (transaction, packet) = harness.announce_request(CONN_ID, Id20([hash; 20])).await;
            assert_eq!(transaction, rng.next_u32());
            assert_eq!(&packet[98..], extension);
            harness.reply_v4(transaction).await;
        }
    };
    let ((first, second), ()) = tokio::join!(first, server);
    assert_eq!(first, second);
    assert_eq!(first.interval, 300);
    assert_eq!(first.complete, Some(3));
    assert_eq!(first.incomplete, Some(2));
    assert_eq!(first.peers, [SocketAddr::from((Ipv4Addr::LOCALHOST, 7000))]);
}

#[tokio::test]
async fn both_announce_clients_reject_oversized_url_data_before_sending() {
    let harness = Harness::v4(config()).await;
    let addr = harness.tracker_addr;
    let url = Url::parse(&format!("udp://{addr}/?key={}", "x".repeat(1400))).unwrap();
    let direct = lan_client();
    let request = announce(1);
    let (direct_result, mux_result) = timeout(TEST_TIMEOUT, async {
        tokio::join!(
            direct.announce_to(addr, &url, &request),
            harness
                .client
                .announce_with_url(addr, &url, request.clone()),
        )
    })
    .await
    .expect("oversized request is rejected without a connect response");
    assert_eq!(direct_result, Err(TrackerError::RequestTooLarge));
    assert_eq!(
        mux_result,
        Err(UdpTrackerError::Protocol(TrackerError::RequestTooLarge))
    );
    assert_eq!(
        harness
            .tracker
            .try_recv_from(&mut [0; 1500])
            .unwrap_err()
            .kind(),
        io::ErrorKind::WouldBlock
    );
    let tracker = UdpTracker::new(&format!("udp://{addr}/announce?key=secret")).unwrap();
    assert!(!format!("{tracker:?}").contains("key="));
}

#[tokio::test]
async fn announce_ipv6_parses_eighteen_byte_peers_and_clears_ip_override() {
    let harness = match Harness::new(Ipv6Addr::LOCALHOST.into(), config(), Config::default()).await
    {
        Ok(harness) => harness,
        // IPv6 is optional: any bind error (EAFNOSUPPORT, EADDRNOTAVAIL, ...) skips the test.
        Err(error) => {
            eprintln!("IPv6 loopback unavailable, skipping: {error}");
            return;
        }
    };
    let peer = SocketAddr::from((Ipv6Addr::LOCALHOST, 7001));
    let mut request = announce(1);
    request.ip = Some(Ipv4Addr::LOCALHOST.into());
    let url = Url::parse(&format!(
        "udp://{}/?key=a%2Fb#ignored",
        harness.tracker_addr
    ))
    .unwrap();
    let server = async {
        harness.connect(CONN_ID).await;
        let (transaction, packet) = harness.announce_request(CONN_ID, request.info_hash).await;
        assert_eq!(&packet[84..88], &[0; 4]);
        assert_eq!(&packet[98..], b"\x02\x0b/?key=a%2Fb");
        let mut response = Vec::new();
        for value in [ACTION_ANNOUNCE, transaction, 300, 2, 3] {
            response.extend_from_slice(&value.to_be_bytes());
        }
        response.extend_from_slice(&Ipv6Addr::LOCALHOST.octets());
        response.extend_from_slice(&peer.port().to_be_bytes());
        harness.reply(&response).await;
    };
    let (response, ()) = tokio::join!(
        harness
            .client
            .announce_with_url(harness.tracker_addr, &url, request.clone()),
        server
    );
    assert_eq!(response.expect("IPv6 announce succeeds").peers, [peer]);
}

#[tokio::test]
async fn scrape_batches_wire_hashes_and_preserves_request_order() {
    let harness = Harness::v4(config()).await;
    let hashes = [
        InfoHash::V1(Id20([1; 20])),
        InfoHash::V2(Id32([2; 32])),
        InfoHash::Hybrid {
            v1: Id20([3; 20]),
            v2: Id32([4; 32]),
        },
    ];
    let server = async {
        harness.connect(CONN_ID).await;
        let (request, _) = harness.receive().await;
        let UdpRequest::Scrape {
            connection_id,
            transaction_id,
            hashes: wire_hashes,
        } = request
        else {
            panic!("expected scrape, got {request:?}");
        };
        assert_eq!(connection_id, CONN_ID);
        assert_eq!(wire_hashes, [Id20([1; 20]), Id20([2; 20]), Id20([3; 20])]);

        // Different transaction, wrong action and partial entries are ignored.
        harness
            .reply(&encode_error_response(
                transaction_id.wrapping_add(1),
                "wrong id",
            ))
            .await;
        harness
            .reply(&encode_connect_response(transaction_id, CONN_ID))
            .await;
        let mut response = Vec::new();
        for value in [ACTION_SCRAPE, transaction_id, 1, 2, 3] {
            response.extend_from_slice(&value.to_be_bytes());
        }
        for value in [4u32, 5, 6, 7, 8, 9] {
            response.extend_from_slice(&value.to_be_bytes());
        }
        harness.reply(&response[..response.len() - 1]).await;
        harness.reply(&response).await;
    };
    let (response, ()) = tokio::join!(harness.client.scrape(harness.tracker_addr, &hashes), server);
    let result = response.expect("scrape succeeds");
    assert_eq!(result.len(), hashes.len());
    for (index, (hash, entry)) in result.into_iter().enumerate() {
        assert_eq!(hash, hashes[index]);
        let n = u32::try_from(index).unwrap() * 3;
        assert_eq!(
            entry,
            ScrapeEntry {
                complete: Some(n + 1),
                downloaded: n + 2,
                incomplete: Some(n + 3),
            }
        );
    }
}

async fn serve_scrape_batches(socket: &UdpSocket, hashes: &[Id20], batches: &[(usize, usize)]) {
    let source = connect_client(socket).await;
    let mut offset = 0;
    for &(requested, returned) in batches {
        let (request, batch_source, packet) = receive_standalone(socket).await;
        assert_eq!(batch_source, source);
        let UdpRequest::Scrape {
            connection_id,
            transaction_id,
            hashes: wire_hashes,
        } = request
        else {
            panic!("expected scrape, got {request:?}");
        };
        assert_eq!(connection_id, CONN_ID);
        assert_eq!(packet.len(), 16 + requested * 20);
        assert_eq!(wire_hashes, hashes[offset..offset + requested]);
        let mut reply = ACTION_SCRAPE.to_be_bytes().to_vec();
        reply.extend_from_slice(&transaction_id.to_be_bytes());
        for index in offset..offset + returned {
            let count = u32::try_from(index).expect("test scrape count fits u32");
            reply.extend_from_slice(&count.to_be_bytes());
            reply.extend_from_slice(&[0; 8]);
        }
        socket
            .send_to(&reply, source)
            .await
            .expect("send scrape response");
        offset += requested;
    }
    assert_eq!(offset, hashes.len());
}

async fn assert_scrape_batches(ip: IpAddr, batch_size: usize, last_count: usize) {
    let harness = match Harness::new(ip, config(), Config::default()).await {
        Ok(harness) => harness,
        Err(error) if ip.is_ipv6() => {
            eprintln!("IPv6 loopback unavailable, skipping: {error}");
            return;
        }
        Err(error) => panic!("bind IPv4 tracker and mux: {error}"),
    };
    let hashes: Vec<_> = (0..=u8::try_from(batch_size).expect("test batch fits u8"))
        .map(|i| Id20([i; 20]))
        .collect();
    let info_hashes: Vec<_> = hashes.iter().copied().map(InfoHash::V1).collect();
    let batches = [(batch_size, batch_size), (1, last_count)];
    let direct = UdpTracker::new(&format!("udp://{}/announce", harness.tracker_addr))
        .expect("construct loopback UDP tracker")
        .with_schedule(config().retransmit);
    let (direct_result, ()) = tokio::join!(
        direct.scrape(&hashes),
        serve_scrape_batches(&harness.tracker, &hashes, &batches),
    );
    let (mux_result, ()) = tokio::join!(
        harness.client.scrape(harness.tracker_addr, &info_hashes),
        serve_scrape_batches(&harness.tracker, &hashes, &batches),
    );
    if last_count == 1 {
        let expected: Vec<_> = hashes
            .iter()
            .enumerate()
            .map(|(index, &hash)| {
                (
                    hash,
                    ScrapeEntry {
                        complete: Some(u32::try_from(index).expect("test scrape count fits u32")),
                        downloaded: 0,
                        incomplete: Some(0),
                    },
                )
            })
            .collect();
        assert_eq!(direct_result, Ok(expected.clone()));
        assert_eq!(
            mux_result,
            Ok(expected
                .into_iter()
                .map(|(hash, entry)| (InfoHash::V1(hash), entry))
                .collect())
        );
    } else {
        let error = TrackerError::ScrapeCountMismatch {
            expected: 1,
            actual: last_count,
        };
        assert_eq!(direct_result, Err(error.clone()));
        assert_eq!(mux_result, Err(UdpTrackerError::Protocol(error)));
    }
}

#[tokio::test]
async fn both_scrape_clients_batch_at_ipv4_and_ipv6_mtu_boundaries() {
    assert_scrape_batches(Ipv4Addr::LOCALHOST.into(), 72, 1).await;
    assert_scrape_batches(Ipv6Addr::LOCALHOST.into(), 71, 1).await;
}

#[tokio::test]
async fn both_scrape_clients_reject_short_and_overlong_batches() {
    for count in [0, 2] {
        assert_scrape_batches(Ipv4Addr::LOCALHOST.into(), 72, count).await;
    }
}

#[tokio::test]
async fn lost_connect_reply_retransmits_and_concurrent_calls_share_connection() {
    let harness = Harness::v4(UdpTrackerConfig {
        retransmit: RetransmitSchedule::new(Duration::from_millis(40), 2),
        ..config()
    })
    .await;
    let server = async {
        let first_id = harness.connect_request().await;
        assert_eq!(harness.connect(CONN_ID).await, first_id);
        let mut announced = Vec::new();
        for _ in 0..2 {
            let (request, _) = harness.receive().await;
            let UdpRequest::Announce {
                connection_id,
                transaction_id,
                info_hash,
                ..
            } = request
            else {
                panic!("expected announce, got {request:?}");
            };
            assert_eq!(connection_id, CONN_ID);
            announced.push(info_hash.0[0]);
            harness.reply_v4(transaction_id).await;
        }
        announced.sort_unstable();
        assert_eq!(announced, [1, 2]);
    };
    let (first, second, ()) = tokio::join!(
        harness.client.announce(harness.tracker_addr, announce(1)),
        harness.client.announce(harness.tracker_addr, announce(2)),
        server
    );
    assert_eq!(first.expect("first announce succeeds").peers.len(), 1);
    assert_eq!(second.expect("second announce succeeds").peers.len(), 1);
    assert_eq!(harness.stats.snapshot().class(Class::Tracker).sent, 4);
}

#[tokio::test]
async fn expired_connection_id_reconnects_before_retransmitting_announce() {
    let harness = Harness::v4(UdpTrackerConfig {
        connection_id_ttl: Duration::from_millis(100),
        retransmit: RetransmitSchedule::new(Duration::from_millis(150), 2),
        ..config()
    })
    .await;
    let server = async {
        harness.connect(CONN_ID).await;
        let (original, _) = harness.announce_request(CONN_ID, Id20([1; 20])).await;
        harness.connect(CONN_ID + 1).await;
        let (replacement, _) = harness.announce_request(CONN_ID + 1, Id20([1; 20])).await;
        assert_ne!(original, replacement);
        harness.reply_v4(replacement).await;
    };
    let (result, ()) = tokio::join!(
        harness.client.announce(harness.tracker_addr, announce(1)),
        server
    );
    assert_eq!(
        result.expect("announce succeeds after reconnect").interval,
        300
    );
}

#[tokio::test]
async fn repeatedly_expired_connection_ids_time_out_and_release_the_slot() {
    let harness = Harness::v4(UdpTrackerConfig {
        max_in_flight: 1,
        connection_id_ttl: Duration::from_nanos(1),
        ..config()
    })
    .await;
    let server = async {
        for offset in 0..=config().retransmit.max_n {
            harness.connect(CONN_ID + u64::from(offset)).await;
        }
    };
    let (result, ()) = tokio::join!(
        timeout(
            TEST_TIMEOUT,
            harness.client.announce(harness.tracker_addr, announce(1))
        ),
        server
    );
    assert_eq!(
        result.expect("reconnect budget terminates"),
        Err(UdpTrackerError::Timeout)
    );
    assert_eq!(harness.stats.snapshot().class(Class::Tracker).sent, 3);

    let server = async {
        let id = harness.connect_request().await;
        harness.reply(&encode_error_response(id, "done")).await;
    };
    let (result, ()) = tokio::join!(
        harness.client.announce(harness.tracker_addr, announce(2)),
        server
    );
    assert_eq!(result, Err(UdpTrackerError::TrackerFailure("done".into())));
}

#[tokio::test]
async fn tracker_error_is_typed_and_invalidates_the_rejected_connection() {
    let harness = Harness::v4(config()).await;
    let server = async {
        harness.connect(CONN_ID).await;
        let (transaction, _) = harness.announce_request(CONN_ID, Id20([1; 20])).await;
        harness
            .reply(&encode_error_response(transaction, "access denied"))
            .await;
        harness.connect(CONN_ID + 1).await;
        let (transaction, _) = harness.announce_request(CONN_ID + 1, Id20([2; 20])).await;
        harness.reply_v4(transaction).await;
    };
    let client = async {
        assert_eq!(
            harness
                .client
                .announce(harness.tracker_addr, announce(1))
                .await,
            Err(UdpTrackerError::TrackerFailure("access denied".into()))
        );
        assert!(
            harness
                .client
                .announce(harness.tracker_addr, announce(2))
                .await
                .is_ok()
        );
    };
    tokio::join!(client, server);
}

#[tokio::test]
async fn bounded_in_flight_limit_releases_slot_on_cancellation() {
    let harness = Harness::v4(UdpTrackerConfig {
        max_in_flight: 1,
        ..config()
    })
    .await;
    let handle = harness.client.clone();
    let addr = harness.tracker_addr;
    let pending = tokio::spawn(async move { handle.announce(addr, announce(1)).await });
    harness.connect_request().await;
    assert_eq!(
        harness.client.announce(addr, announce(2)).await,
        Err(UdpTrackerError::Busy)
    );
    pending.abort();
    assert!(
        pending
            .await
            .expect_err("pending task was aborted")
            .is_cancelled()
    );

    let client = async {
        timeout(TEST_TIMEOUT, async {
            loop {
                match harness.client.announce(addr, announce(2)).await {
                    Err(UdpTrackerError::Busy) => sleep(Duration::from_millis(5)).await,
                    result => break result,
                }
            }
        })
        .await
        .expect("cancellation releases request slot")
    };
    let server = async {
        harness.connect(CONN_ID).await;
        let (transaction, _) = harness.announce_request(CONN_ID, Id20([2; 20])).await;
        harness.reply_v4(transaction).await;
    };
    let (result, ()) = tokio::join!(client, server);
    assert!(result.is_ok());
}

#[tokio::test]
async fn cancelled_announce_drains_before_shared_connect_completes() {
    let harness = Harness::v4(UdpTrackerConfig {
        max_in_flight: 2,
        retransmit: RetransmitSchedule::new(Duration::from_secs(60), 2),
        ..config()
    })
    .await;
    let addr = harness.tracker_addr;
    let url = Url::parse(&format!("udp://{addr}/announce?key=fixture")).unwrap();
    let mut receipt = None;
    let mut cancelled = Box::pin(harness.client.announce_with_url_and_receipt(
        addr,
        &url,
        announce(1),
        &mut receipt,
    ));
    let mut surviving = std::pin::pin!(harness.client.announce(addr, announce(2)));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(cancelled.as_mut().poll(&mut cx).is_pending());
    assert!(surviving.as_mut().poll(&mut cx).is_pending());
    let connect = harness.connect_request().await;
    assert_eq!(
        harness.client.announce(addr, announce(3)).await,
        Err(UdpTrackerError::Busy)
    );

    drop(cancelled);
    timeout(
        TEST_TIMEOUT,
        receipt.expect("cancellable command was admitted"),
    )
    .await
    .expect("actor released the cancelled command")
    .expect_err("receipt closes when the command is dropped");
    // Admission returns Pending only after acquiring a permit. Cancel this probe in
    // the same turn so the only remaining operation on the wire is the survivor.
    {
        let mut probe = std::pin::pin!(harness.client.announce(addr, announce(3)));
        assert_eq!(probe.as_mut().poll(&mut cx), Poll::Pending);
    }

    harness
        .reply(&encode_connect_response(connect, CONN_ID))
        .await;
    let (transaction, _) = harness.announce_request(CONN_ID, Id20([2; 20])).await;
    harness.reply_v4(transaction).await;
    assert!(
        timeout(TEST_TIMEOUT, surviving)
            .await
            .expect("survivor finished")
            .is_ok()
    );
    assert_eq!(harness.stats.snapshot().class(Class::Tracker).sent, 2);
}

#[tokio::test]
async fn oversized_datagram_for_mux_queue_fails_fast() {
    let harness = Harness::new(
        Ipv4Addr::LOCALHOST.into(),
        UdpTrackerConfig {
            tick: Duration::from_millis(10),
            backpressure_timeout: Duration::from_millis(100),
            ..config()
        },
        Config {
            send_queue_bytes: 16,
            send_reserved_bytes: 0,
            ..Config::default()
        },
    )
    .await
    .expect("bind fake tracker and UDP mux with small queue");
    let (result, _) = tokio::join!(
        timeout(
            TEST_TIMEOUT,
            harness.client.announce(harness.tracker_addr, announce(1))
        ),
        harness.connect(CONN_ID),
    );
    assert_eq!(
        result.expect("oversized request terminates"),
        Err(UdpTrackerError::PacketTooLarge)
    );
    // The awaitable mux send rejects a datagram that can never fit the queue at once,
    // instead of retrying it until the backpressure timeout.
    let tracker = harness.stats.snapshot().class(Class::Tracker);
    assert_eq!(tracker.sent, 1);
}
