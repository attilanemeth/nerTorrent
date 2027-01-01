use super::*;
use nt_utp::conn::{Connection, State};
use nt_utp::packet::Packet;

/// Benchmarks leave the local mux unstarted; transport tests can run it explicitly.
fn driver(config: Config) -> (Driver, UdpMux) {
    driver_with_udp(config, udp::Config::default())
}

fn driver_with_udp(config: Config, udp_config: udp::Config) -> (Driver, UdpMux) {
    let (mux, receivers) = UdpMux::bind("127.0.0.1:0".parse().unwrap(), udp_config).unwrap();
    let (cmd_tx, cmds) = mpsc::unbounded_channel();
    let (accept_tx, _accept_rx) = mpsc::channel(ACCEPT_QUEUE);
    let now = Instant::now();
    let driver = Driver {
        socket: Socket::new(config),
        sender: mux.sender(),
        udp: receivers.utp,
        cmds,
        cmd_tx,
        accept_tx,
        conns: HashMap::new(),
        touched: HashSet::new(),
        unreaped: Vec::new(),
        counters: Arc::new(Counters::default()),
        pmtu_mem: PmtuMemory::default(),
        started: now,
        next_gen: 1,
        out: None,
        more: false,
        v6: false,
        last_timeout: now,
        nat: None,
    };
    (driver, mux)
}

fn take(connection: &mut Connection, time: Time) -> Bytes {
    connection.poll_transmit(time).unwrap().datagram
}

/// Complete an ordinary handshake and FIN exchange, leaving the last ACK pending.
fn closing_pair(config: Config, time: Time) -> (Connection, Connection, Bytes) {
    closing_pair_with_data(config, time, Bytes::new())
}

fn closing_pair_with_data(
    config: Config,
    time: Time,
    unread: Bytes,
) -> (Connection, Connection, Bytes) {
    let mut client = Connection::connect(config.clone(), 10, 20, time.now);
    let syn = take(&mut client, time);
    let mut server = Connection::accept(config, Packet::decode(&syn).unwrap(), 30, time).unwrap();
    client
        .handle_datagram(take(&mut server, time), time)
        .unwrap();
    server
        .handle_datagram(take(&mut client, time), time)
        .unwrap();
    assert_eq!(client.poll_event(), Some(Event::Connected));
    assert_eq!(server.poll_event(), Some(Event::Connected));
    if !unread.is_empty() {
        assert_eq!(server.write(unread.clone()), unread.len());
        client
            .handle_datagram(take(&mut server, time), time)
            .unwrap();
    }
    client.close();
    server
        .handle_datagram(take(&mut client, time), time)
        .unwrap();
    client
        .handle_datagram(take(&mut server, time), time)
        .unwrap();
    let fin = take(&mut server, time);
    client.handle_datagram(fin.clone(), time).unwrap();
    assert_eq!(client.state(), State::Closed);
    (client, server, fin)
}

fn register(driver: &mut Driver, connection: Connection, port: u16) -> ConnectionKey {
    register_state(driver, connection, port, ConnState::new(Phase::Open))
}

fn register_state(
    driver: &mut Driver,
    connection: Connection,
    port: u16,
    state: ConnState,
) -> ConnectionKey {
    let key = driver
        .socket
        .connect(
            SocketAddr::from(([127, 0, 0, 1], port)),
            10,
            20,
            driver.started,
        )
        .unwrap();
    *driver.socket.connection_mut(key).unwrap() = connection;
    driver.conns.insert(key, state);
    driver.counters.connections.fetch_add(1, Ordering::Relaxed);
    driver.service(key);
    key
}

/// The post-input portion of the production driver's loop.
fn output_turn(driver: &mut Driver) {
    assert!(driver.transmit());
    if driver.out.is_none() && !driver.unreaped.is_empty() {
        for key in std::mem::take(&mut driver.unreaped) {
            driver.service(key);
        }
    }
}

#[tokio::test]
async fn linger_waits_for_its_deadline_and_late_fin_still_gets_an_ack() {
    let config = Config::default();
    let (mut driver, _mux) = driver(config.clone());
    let time = driver.time();
    let (mut client, _server, fin) = closing_pair(config.clone(), time);
    let _ack = take(&mut client, time);
    let key = register(&mut driver, client, 1);
    assert!(
        driver.unreaped.is_empty(),
        "linger alone needs no output retry"
    );
    for _ in 0..10 {
        output_turn(&mut driver);
        assert_eq!(driver.conns.len(), 1);
        assert!(driver.unreaped.is_empty());
        assert_eq!(
            driver.socket.poll_timeout(),
            Some(time.now + config.close_linger)
        );
    }

    driver.on_datagram(key.remote, fin);
    assert!(driver.touched.remove(&key));
    driver.service(key);
    assert_eq!(driver.unreaped, vec![key]);
    let ack = driver.socket.poll_transmit(driver.time()).unwrap();
    assert_eq!(
        Packet::decode(&ack.datagram).unwrap().header.packet_type,
        nt_utp::packet::PacketType::State
    );
    output_turn(&mut driver);
    assert!(driver.unreaped.is_empty());
    assert_eq!(driver.conns.len(), 1);

    let expired = time.now + config.close_linger;
    let changed = driver.socket.handle_timeout_with_changes(expired).to_vec();
    assert_eq!(changed, vec![key]);
    for key in changed {
        driver.service(key);
    }
    assert!(driver.conns.is_empty());
    assert_eq!(driver.counters.snapshot().connections, 0);
    assert_eq!(driver.socket.poll_timeout(), None);
}

#[tokio::test]
async fn final_acks_cross_output_batches_before_connections_are_reaped() {
    let config = Config {
        close_linger: Duration::ZERO,
        ..Config::default()
    };
    let (mut driver, _mux) = driver(config.clone());
    let time = driver.time();
    let population = OUTPUT_BATCH * 2 + 1;
    for port in 1..=population {
        let (mut client, _server, _fin) = closing_pair(config.clone(), time);
        client.handle_timeout(time.now);
        register(&mut driver, client, u16::try_from(port).unwrap());
    }
    assert_eq!(driver.unreaped.len(), population);
    for remaining in [OUTPUT_BATCH + 1, 1, 0] {
        driver.more = false;
        output_turn(&mut driver);
        assert_eq!(driver.conns.len(), remaining);
        assert_eq!(driver.unreaped.len(), remaining);
        assert_eq!(driver.counters.snapshot().connections, remaining);
        assert_eq!(driver.more, remaining > 0);
    }
    assert_eq!(driver.socket.poll_timeout(), None);
}

#[tokio::test]
async fn full_mux_preserves_final_output_until_capacity_returns() {
    let remote = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let config = Config {
        close_linger: Duration::ZERO,
        ..Config::default()
    };
    let (mut driver, mux) = driver_with_udp(
        config.clone(),
        udp::Config {
            queue_datagrams_per_class: 1,
            ..udp::Config::default()
        },
    );
    let time = driver.time();
    let (mut client, _server, _fin) = closing_pair(config, time);
    client.handle_timeout(time.now);
    let key = register(&mut driver, client, remote.local_addr().unwrap().port());
    driver
        .sender
        .try_send(Class::Utp, key.remote, Bytes::from_static(b"occupied"))
        .unwrap();
    output_turn(&mut driver);
    assert!(driver.out.is_some());
    assert!(driver.conns.contains_key(&key));
    assert_eq!(driver.unreaped, vec![key]);

    let mux_task = tokio::spawn(mux.run());
    tokio::time::timeout(
        Duration::from_secs(2),
        send_out(&driver.sender, driver.out.as_ref()),
    )
    .await
    .unwrap()
    .unwrap();
    driver.out = None;
    output_turn(&mut driver);
    assert!(driver.conns.is_empty());
    assert!(driver.unreaped.is_empty());
    let mut buffer = [0; 128];
    for index in 0..2 {
        let len = tokio::time::timeout(Duration::from_secs(2), remote.recv(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        if index == 0 {
            assert_eq!(&buffer[..len], b"occupied");
        } else {
            assert_eq!(
                Packet::decode(&buffer[..len]).unwrap().header.packet_type,
                nt_utp::packet::PacketType::State
            );
        }
    }
    mux_task.abort();
}

#[tokio::test]
async fn terminal_buffered_data_waits_for_the_reader_to_resume_or_close() {
    for drop_reader in [false, true] {
        let config = Config {
            close_linger: Duration::ZERO,
            ..Config::default()
        };
        let (mut driver, _mux) = driver(config.clone());
        let time = driver.time();
        let tail = Bytes::from_static(b"last buffered bytes");
        let (mut client, _server, _fin) = closing_pair_with_data(config, time, tail.clone());
        let _ack = take(&mut client, time);
        client.handle_timeout(time.now);

        let (mut stream, forward, mut commands) = stream_pair();
        driver.counters = Arc::clone(&stream.counters);
        let queued = pattern(RX_LIMIT);
        forward.tx.send(Item::Data(queued.clone())).unwrap();
        forward.shared.rx_queued.store(RX_LIMIT, Ordering::SeqCst);
        driver.counters.rx_queued.store(RX_LIMIT, Ordering::Relaxed);
        let mut state = ConnState::new(Phase::Open);
        state.fwd = Some(forward);
        let key = register_state(&mut driver, client, 1, state);
        stream.id = Ref { key, gen_id: 0 };
        for _ in 0..3 {
            output_turn(&mut driver);
            assert!(driver.unreaped.is_empty());
            assert!(driver.conns.contains_key(&key));
            assert!(!driver.conns[&key].end_sent);
            assert_eq!(driver.socket.poll_timeout(), None);
        }

        let mut received = BytesMut::with_capacity(RX_LIMIT);
        if drop_reader {
            drop(stream);
            let command = commands.try_recv().unwrap();
            assert!(matches!(command, Cmd::Close(_)));
            driver.on_cmd(command);
            assert!(driver.touched.remove(&key));
            driver.service(key);
        } else {
            assert_eq!(stream.read_buf(&mut received).await.unwrap(), RX_LIMIT);
            assert_eq!(received.as_ref(), queued.as_ref());
            let command = commands.try_recv().unwrap();
            assert!(matches!(command, Cmd::Resume(_)));
            driver.on_cmd(command);
            assert!(driver.touched.remove(&key));
            driver.service(key);
            received.clear();
            assert_eq!(stream.read_buf(&mut received).await.unwrap(), tail.len());
            assert_eq!(received.as_ref(), tail.as_ref());
            assert_eq!(stream.read_buf(&mut received).await.unwrap(), 0);
        }
        assert!(driver.conns.is_empty());
        assert!(driver.unreaped.is_empty());
        assert_eq!(driver.counters.snapshot().connections, 0);
        assert_eq!(driver.counters.snapshot().rx_queued, 0);
    }
}

#[tokio::test]
#[ignore = "local CPU microbenchmark; run with --release --ignored --nocapture"]
async fn benchmark_lingering_cleanup() {
    const TURNS: u32 = 256;
    for population in [0_u16, 64, 512] {
        let config = Config::default();
        let (mut driver, _mux) = driver(config.clone());
        let time = driver.time();
        for port in 1..=population {
            let (mut client, _server, _fin) = closing_pair(config.clone(), time);
            let _ack = take(&mut client, time);
            register(&mut driver, client, port);
        }
        let deadline = (population > 0).then_some(time.now + config.close_linger);
        assert_eq!(driver.socket.poll_timeout(), deadline);
        for _ in 0..TURNS {
            output_turn(&mut driver);
        }
        for sample in 0..31 {
            let start = Instant::now();
            for _ in 0..TURNS {
                output_turn(std::hint::black_box(&mut driver));
            }
            let nanos = start.elapsed().as_nanos();
            println!(
                "{{\"population\":{population},\"sample\":{sample},\"turns\":{TURNS},\"ns\":{nanos}}}"
            );
        }
        assert_eq!(driver.conns.len(), usize::from(population));
        assert_eq!(driver.socket.poll_timeout(), deadline);
        assert!(deadline.is_none_or(|at| at > Instant::now()));
    }
}
