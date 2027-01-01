use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::Bytes;
use nt_utp::conn::{CloseReason, Connection, Event, State, StreamEvent};
use nt_utp::packet::{Packet, PacketType, SelectiveAck};
use nt_utp::pmtu::SAFE_PAYLOAD_SIZE;
use nt_utp::socket::{ConnectError, Received, Socket};
use nt_utp::{Config, Time};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn at(start: Instant, ms: u32) -> Time {
    Time {
        now: start + Duration::from_millis(u64::from(ms)),
        timestamp_microseconds: 3000 + 1000 * ms,
    }
}

fn take(peer: &mut Connection, time: Time) -> Result<Bytes, &'static str> {
    peer.poll_transmit(time)
        .map(|tx| tx.datagram)
        .ok_or("expected an outgoing packet")
}

fn pair(
    config: Config,
    start: Instant,
) -> Result<(Connection, Connection), Box<dyn std::error::Error>> {
    let mut client = Connection::connect(config.clone(), 10, u16::MAX, start);
    let syn = take(&mut client, at(start, 0))?;
    let mut server = Connection::accept(config, Packet::decode(&syn)?, u16::MAX, at(start, 5))
        .ok_or("expected the SYN to be accepted")?;
    let response = take(&mut server, at(start, 5))?;
    client.handle_datagram(response, at(start, 10))?;
    let confirm = take(&mut client, at(start, 10))?;
    server.handle_datagram(confirm, at(start, 15))?;
    assert_eq!(client.poll_event(), Some(Event::Connected));
    assert_eq!(server.poll_event(), Some(Event::Connected));
    Ok((client, server))
}

#[test]
fn syn_retries_double_without_consuming_new_sequence_numbers() -> TestResult {
    let start = Instant::now();
    let mut conn = Connection::connect(Config::default(), u16::MAX, 1234, start);
    let first = take(&mut conn, at(start, 0))?;
    let header = Packet::decode(&first)?.header;
    assert_eq!(header.connection_id, u16::MAX);
    assert_eq!(conn.send_id(), 0);
    assert_eq!(conn.poll_timeout(), Some(at(start, 3000).now));
    conn.handle_timeout(at(start, 3000).now);
    let second = take(&mut conn, at(start, 3000))?;
    assert_eq!(Packet::decode(&second)?.header.seq_nr, header.seq_nr);
    assert_eq!(conn.poll_timeout(), Some(at(start, 9000).now));
    Ok(())
}

#[test]
fn duplicate_acks_trigger_fast_resend_before_rto() -> TestResult {
    let start = Instant::now();
    let (mut client, mut server) = pair(
        Config {
            delayed_ack_timeout: Duration::ZERO,
            ..Config::default()
        },
        start,
    )?;
    server.write(Bytes::from_static(b"reverse direction"));
    let data = take(&mut server, at(start, 16))?;
    let seq = Packet::decode(&data)?.header.seq_nr;
    client.handle_datagram(data, at(start, 20))?;
    assert_eq!(
        client.read().as_deref(),
        Some(b"reverse direction".as_slice())
    );
    let ack = take(&mut client, at(start, 20))?;
    server.handle_datagram(ack, at(start, 25))?;

    client.write(Bytes::from_static(b"forward direction"));
    let lost = take(&mut client, at(start, 26))?;
    let lost_header = Packet::decode(&lost)?.header;
    assert_eq!(lost_header.seq_nr, 0);

    for ms in 27..=29 {
        let duplicate = Packet {
            header: nt_utp::packet::Header {
                packet_type: PacketType::State,
                connection_id: client.recv_id(),
                timestamp_microseconds: at(start, ms).timestamp_microseconds,
                timestamp_difference_microseconds: 0,
                wnd_size: Config::default().receive_buffer_bytes,
                seq_nr: seq.wrapping_add(1),
                ack_nr: lost_header.seq_nr.wrapping_sub(1),
            },
            payload: &[],
            selective_ack: None,
        }
        .encode()?;
        client.handle_datagram(duplicate, at(start, ms))?;
        if ms < 29 {
            assert!(client.poll_transmit(at(start, ms)).is_none());
        }
    }
    let retransmit = take(&mut client, at(start, 29))?;
    assert_eq!(
        Packet::decode(&retransmit)?.header.seq_nr,
        lost_header.seq_nr
    );
    assert_eq!(Packet::decode(&retransmit)?.payload, b"forward direction");
    Ok(())
}

#[test]
fn a_libtorrent_style_short_sack_triggers_fast_resend() -> TestResult {
    let start = Instant::now();
    let (mut client, _server) = pair(Config::default(), start)?;
    assert_eq!(
        client.write(Bytes::from(vec![7; 4 * SAFE_PAYLOAD_SIZE])),
        4 * SAFE_PAYLOAD_SIZE
    );
    let mut seqs = Vec::new();
    for ms in 16..20 {
        seqs.push(
            Packet::decode(&take(&mut client, at(start, ms))?)?
                .header
                .seq_nr,
        );
    }
    assert_eq!(seqs, [0, 1, 2, 3]);

    // The first packet is lost; the next three arrive. libtorrent describes them with a
    // one-byte mask (ceil(span / 8)), which BEP 29's multiple-of-four rule would reject.
    let mut state = Packet {
        header: nt_utp::packet::Header {
            packet_type: PacketType::State,
            connection_id: client.recv_id(),
            timestamp_microseconds: at(start, 30).timestamp_microseconds,
            timestamp_difference_microseconds: 1000,
            wnd_size: Config::default().receive_buffer_bytes,
            seq_nr: u16::MAX,
            ack_nr: u16::MAX,
        },
        payload: &[],
        selective_ack: None,
    }
    .encode()?
    .to_vec();
    state[1] = 1;
    state.extend([0, 1, 0b111]);
    client.handle_packet(&state, at(start, 30))?;

    let retransmit = take(&mut client, at(start, 30))?;
    let header = Packet::decode(&retransmit)?.header;
    assert_eq!(header.packet_type, PacketType::Data);
    assert_eq!(header.seq_nr, 0);
    Ok(())
}

#[test]
fn a_timeout_resends_every_lost_packet_under_slow_start() -> TestResult {
    let start = Instant::now();
    let (mut client, _server) = pair(Config::default(), start)?;
    assert_eq!(
        client.write(Bytes::from(vec![7; 4 * SAFE_PAYLOAD_SIZE])),
        4 * SAFE_PAYLOAD_SIZE
    );
    for ms in 16..20 {
        take(&mut client, at(start, ms))?;
    }
    // The whole flight is lost. The timeout resends the oldest packet at one MSS.
    let deadline = client.poll_timeout().ok_or("missing RTO")?;
    let rto_ms = u32::try_from(deadline.duration_since(start).as_millis())?;
    client.handle_timeout(deadline);
    let first = Packet::decode(&take(&mut client, at(start, rto_ms))?)?.header;
    assert_eq!(first.seq_nr, 0);
    assert!(client.poll_transmit(at(start, rto_ms)).is_none());

    let ack = |ack_nr: u16, ms: u32| -> Result<Bytes, nt_utp::packet::PacketError> {
        Packet {
            header: nt_utp::packet::Header {
                packet_type: PacketType::State,
                connection_id: client.recv_id(),
                timestamp_microseconds: at(start, ms).timestamp_microseconds,
                timestamp_difference_microseconds: 1000,
                wnd_size: Config::default().receive_buffer_bytes,
                seq_nr: u16::MAX,
                ack_nr,
            },
            payload: &[],
            selective_ack: None,
        }
        .encode()
    };
    let ms = rto_ms + 10;
    client.handle_datagram(ack(0, ms)?, at(start, ms))?;
    // Slow start doubles the window and the next lost packets follow at once instead of
    // waiting for a timeout each.
    let mut resent = Vec::new();
    while let Some(tx) = client.poll_transmit(at(start, ms)) {
        resent.push(Packet::decode(&tx.datagram)?.header.seq_nr);
    }
    assert_eq!(resent, [1, 2]);
    Ok(())
}

#[test]
fn timeout_resends_respect_a_closed_peer_window() -> TestResult {
    let start = Instant::now();
    let (mut client, _server) = pair(Config::default(), start)?;
    client.write(Bytes::from(vec![7; 4 * SAFE_PAYLOAD_SIZE]));
    for ms in 16..20 {
        take(&mut client, at(start, ms))?;
    }
    let deadline = client.poll_timeout().ok_or("missing RTO")?;
    let rto_ms = u32::try_from(deadline.duration_since(start).as_millis())?;
    client.handle_timeout(deadline);
    assert_eq!(
        Packet::decode(&take(&mut client, at(start, rto_ms))?)?
            .header
            .seq_nr,
        0
    );
    let ms = rto_ms + 10;
    let ack = Packet {
        header: nt_utp::packet::Header {
            packet_type: PacketType::State,
            connection_id: client.recv_id(),
            timestamp_microseconds: at(start, ms).timestamp_microseconds,
            timestamp_difference_microseconds: 1000,
            wnd_size: 0,
            seq_nr: u16::MAX,
            ack_nr: 0,
        },
        payload: &[],
        selective_ack: None,
    }
    .encode()?;
    client.handle_datagram(ack, at(start, ms))?;
    // The oldest packet may still probe the window; the others wait for credit.
    let resent: Vec<_> = std::iter::from_fn(|| client.poll_transmit(at(start, ms)))
        .map(|tx| Packet::decode(&tx.datagram).map(|p| p.header.seq_nr))
        .collect::<Result<_, _>>()?;
    assert_eq!(resent, [1]);
    Ok(())
}

#[test]
fn a_small_receive_buffer_delivers_reordered_data_without_a_retry() -> TestResult {
    const MSS: usize = SAFE_PAYLOAD_SIZE;
    let start = Instant::now();
    let (mut client, mut server) = pair(
        Config {
            receive_buffer_bytes: (3 * MSS) as u32,
            max_payload_size: MSS,
            ..Config::default()
        },
        start,
    )?;
    let input = Bytes::from((0..3 * MSS).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    assert_eq!(client.write(input.clone()), input.len());
    let head = take(&mut client, at(start, 16))?;
    let second = take(&mut client, at(start, 16))?;
    let third = take(&mut client, at(start, 16))?;
    server.handle_datagram(third, at(start, 17))?;
    server.handle_datagram(second, at(start, 18))?;
    assert!(server.read().is_none());
    let ack = take(&mut server, at(start, 18))?;
    assert_eq!(Packet::decode(&ack)?.header.wnd_size, MSS as u32);

    server.handle_datagram(head, at(start, 19))?;
    for chunk in input.chunks(MSS) {
        assert_eq!(server.read().as_deref(), Some(chunk));
    }
    assert!(server.read().is_none());
    client.handle_datagram(take(&mut server, at(start, 19))?, at(start, 20))?;
    assert!(client.poll_transmit(at(start, 20)).is_none());
    Ok(())
}

#[test]
fn zero_window_probe_recovers_a_lost_window_update() -> TestResult {
    let start = Instant::now();
    let config = Config {
        receive_buffer_bytes: 4,
        send_buffer_bytes: 8,
        ..Config::default()
    };
    let (mut client, mut server) = pair(config, start)?;
    let data = Bytes::from_static(b"abcdefghij");
    assert_eq!(client.write(data.clone()), 8);
    assert_eq!(client.poll_event(), None);
    let tx = take(&mut client, at(start, 16))?;
    let wire_payload = Packet::decode(&tx)?.payload.as_ptr();
    server.handle_datagram(tx, at(start, 20))?;
    let full = take(&mut server, at(start, 20))?;
    assert_eq!(Packet::decode(&full)?.header.wnd_size, 0);
    client.handle_datagram(full, at(start, 22))?;
    assert_eq!(client.poll_event(), Some(Event::Writable));
    assert_eq!(client.write(data.slice(8..)), 2);
    assert!(client.poll_transmit(at(start, 22)).is_none());

    let received = server.read().ok_or("missing first chunk")?;
    assert_eq!(received.as_ref(), b"abcd");
    assert_eq!(received.as_ptr(), wire_payload);
    let _lost_update = take(&mut server, at(start, 25))?;
    let deadline = client.poll_timeout().ok_or("missing zero-window timer")?;
    client.handle_timeout(deadline);
    let probe_time = at(start, 516);
    assert_eq!(deadline, probe_time.now);
    let probe = take(&mut client, probe_time)?;
    assert_eq!(Packet::decode(&probe)?.payload, b"e");
    server.handle_datagram(probe, at(start, 521))?;
    let reopened = take(&mut server, at(start, 521))?;
    assert_eq!(Packet::decode(&reopened)?.header.wnd_size, 3);
    client.handle_datagram(reopened, at(start, 526))?;
    let resumed = take(&mut client, at(start, 526))?;
    assert_eq!(Packet::decode(&resumed)?.payload, b"fgh");
    Ok(())
}

#[test]
fn final_ack_is_repeated_after_loss() -> TestResult {
    let start = Instant::now();
    let (mut client, mut server) = pair(Config::default(), start)?;
    client.close();
    let fin = take(&mut client, at(start, 16))?;
    server.handle_datagram(fin, at(start, 20))?;
    let ack = take(&mut server, at(start, 20))?;
    let server_fin = take(&mut server, at(start, 20))?;
    client.handle_datagram(ack, at(start, 25))?;
    client.handle_datagram(server_fin, at(start, 25))?;
    assert!(client.has_pending_terminal_output());
    let _lost_ack = take(&mut client, at(start, 25))?;
    assert!(!client.has_pending_terminal_output());
    assert_eq!(client.state(), State::Closed);
    assert!(!client.is_reapable());

    server.handle_timeout(at(start, 1020).now);
    let retransmitted_fin = take(&mut server, at(start, 1020))?;
    assert_eq!(
        Packet::decode(&retransmitted_fin)?.header.packet_type,
        PacketType::Fin
    );
    client.handle_datagram(retransmitted_fin, at(start, 1025))?;
    assert!(client.has_pending_terminal_output());
    let final_ack = take(&mut client, at(start, 1025))?;
    assert!(!client.has_pending_terminal_output());
    server.handle_datagram(final_ack, at(start, 1030))?;
    assert_eq!(server.state(), State::Closed);
    for peer in [&mut client, &mut server] {
        assert_eq!(
            peer.poll_event(),
            Some(Event::Closed {
                reason: CloseReason::Finished
            })
        );
        assert!(!peer.is_reapable());
        peer.handle_timeout(at(start, 62_000).now);
        assert!(peer.is_reapable());
    }
    Ok(())
}

#[test]
fn in_order_fin_notifies_readers_before_closed_and_final_ack_is_due() -> TestResult {
    let start = Instant::now();
    let config = Config {
        close_linger: Duration::ZERO,
        ..Config::default()
    };
    let (mut client, mut server) = pair(config, start)?;
    assert_eq!(
        server.poll_stream_event(),
        Some(StreamEvent::Connection(Event::Writable))
    );
    assert_eq!(client.write(Bytes::from_static(b"last bytes")), 10);
    let data = take(&mut client, at(start, 16))?;
    client.close();
    let fin = take(&mut client, at(start, 17))?;

    server.handle_datagram(fin.clone(), at(start, 20))?;
    assert_eq!(server.poll_stream_event(), None);
    server.handle_datagram(data, at(start, 21))?;
    assert_eq!(
        server.poll_stream_event(),
        Some(StreamEvent::Connection(Event::Readable))
    );
    assert_eq!(server.poll_stream_event(), Some(StreamEvent::ReadClosed));
    assert_eq!(server.state(), State::Connected);
    assert_eq!(server.read().as_deref(), Some(b"last bytes".as_slice()));
    assert!(server.read().is_none());
    server.handle_datagram(fin, at(start, 22))?;
    assert_eq!(server.poll_stream_event(), None);

    let ack = take(&mut server, at(start, 22))?;
    let server_fin = take(&mut server, at(start, 23))?;
    client.handle_datagram(ack, at(start, 25))?;
    let final_time = at(start, 26);
    client.handle_datagram(server_fin, final_time)?;
    assert_eq!(client.poll_stream_event(), Some(StreamEvent::ReadClosed));
    assert_eq!(
        client.poll_stream_event(),
        Some(StreamEvent::Connection(Event::Closed {
            reason: CloseReason::Finished
        }))
    );
    assert_eq!(client.poll_timeout(), Some(final_time.now));
    client.handle_timeout(final_time.now);
    assert_eq!(client.poll_timeout(), Some(final_time.now));
    assert!(!client.is_reapable());

    let final_ack = take(&mut client, final_time)?;
    assert_eq!(
        Packet::decode(&final_ack)?.header.packet_type,
        PacketType::State
    );
    assert_eq!(client.poll_timeout(), None);
    assert!(client.is_reapable());
    server.handle_datagram(final_ack, at(start, 30))?;
    assert_eq!(
        server.poll_stream_event(),
        Some(StreamEvent::Connection(Event::Closed {
            reason: CloseReason::Finished
        }))
    );
    assert_eq!(server.poll_stream_event(), None);
    Ok(())
}

#[test]
fn keepalive_gets_a_reply_and_idle_expiry_stops_the_stream() -> TestResult {
    let start = Instant::now();
    let config = Config {
        keepalive_interval: Duration::from_millis(25),
        idle_timeout: Duration::from_millis(100),
        ..Config::default()
    };
    let (mut client, mut server) = pair(config, start)?;
    client.handle_timeout(at(start, 35).now);
    let probe = take(&mut client, at(start, 35))?;
    server.handle_datagram(probe, at(start, 40))?;
    let response = take(&mut server, at(start, 40))?;
    client.handle_datagram(response, at(start, 45))?;
    assert!(client.poll_transmit(at(start, 45)).is_none());
    client.handle_timeout(at(start, 144).now);
    assert_eq!(client.state(), State::Connected);
    client.handle_timeout(at(start, 145).now);
    assert_eq!(client.state(), State::Closed);
    assert_eq!(
        client.poll_event(),
        Some(Event::Closed {
            reason: CloseReason::TimedOut
        })
    );
    Ok(())
}

#[test]
fn socket_delivers_the_owned_payload_after_extensions() -> TestResult {
    let start = Instant::now();
    let remote = SocketAddr::from(([192, 0, 2, 1], 1234));
    let mut socket = Socket::new(Config::default());
    let mut client = Connection::connect(Config::default(), 7, 2, start);
    let syn = take(&mut client, at(start, 0))?;
    let Received::Accepted(key) = socket.handle_datagram(remote, syn, at(start, 5), || 10)? else {
        return Err("SYN was not accepted".into());
    };
    let response = socket
        .poll_transmit(at(start, 5))
        .ok_or("missing handshake response")?;
    client.handle_datagram(response.datagram, at(start, 10))?;
    let confirm = take(&mut client, at(start, 10))?;
    socket.handle_datagram(remote, confirm, at(start, 15), || 0)?;

    assert_eq!(client.write(Bytes::from_static(b"payload")), 7);
    let data = take(&mut client, at(start, 16))?;
    let data = Packet {
        selective_ack: Some(SelectiveAck::new(&[0; 4])?),
        ..Packet::decode(&data)?
    }
    .encode()?;
    let payload_start = Packet::decode(&data)?.payload.as_ptr();
    assert_eq!(
        socket.handle_datagram(remote, data, at(start, 20), || 0)?,
        Received::Routed(key)
    );
    let received = socket
        .connection_mut(key)
        .and_then(Connection::read)
        .ok_or("missing DATA payload")?;
    assert_eq!(received.as_ref(), b"payload");
    assert_eq!(received.as_ptr(), payload_start);
    Ok(())
}

#[test]
fn demux_enforces_incoming_cap_and_rotates_transmits() -> TestResult {
    let start = Instant::now();
    let remote = SocketAddr::from(([192, 0, 2, 1], 1234));
    let other_remote = SocketAddr::from(([192, 0, 2, 1], 1235));
    let config = Config {
        max_incoming_connections: 1,
        ..Config::default()
    };
    let mut mux = Socket::new(config.clone());
    let mut source = Connection::connect(config, 7, 2, start);
    let syn = take(&mut source, at(start, 0))?;

    let Received::Accepted(incoming) =
        mux.handle_datagram(remote, syn.clone(), at(start, 5), || 10)?
    else {
        return Err("SYN was not accepted".into());
    };
    assert_eq!(incoming.recv_id, 8);
    assert_eq!(
        mux.handle_datagram(remote, syn.clone(), at(start, 5), || 99)?,
        Received::Routed(incoming)
    );
    assert_eq!(
        mux.connect(remote, 6, 10, start),
        Err(ConnectError::IdInUse)
    );
    mux.connect(other_remote, 20, 10, start)?;

    let response = mux
        .poll_transmit(at(start, 5))
        .ok_or("missing handshake response")?;
    assert_eq!(response.remote, remote);
    assert_eq!(
        mux.handle_datagram(remote, syn.clone(), at(start, 5), || 99)?,
        Received::Routed(incoming)
    );
    assert_eq!(
        mux.poll_transmit(at(start, 5))
            .ok_or("missing outgoing SYN")?
            .remote,
        other_remote
    );
    assert_eq!(
        mux.poll_transmit(at(start, 5))
            .ok_or("missing repeated response")?
            .remote,
        remote
    );

    source.handle_datagram(response.datagram, at(start, 5))?;
    assert_eq!(source.poll_event(), Some(Event::Connected));
    assert_eq!(source.poll_event(), Some(Event::Writable));
    let confirmation = take(&mut source, at(start, 5))?;
    assert_eq!(
        mux.handle_datagram(remote, confirmation, at(start, 5), || 10)?,
        Received::Routed(incoming)
    );
    assert_eq!(
        mux.handle_datagram(other_remote, syn.clone(), at(start, 5), || 10)?,
        Received::Ignored
    );

    let mut incoming = mux.remove(incoming).ok_or("connection not found")?;
    incoming.abort();
    let reset = take(&mut incoming, at(start, 6))?;
    source.handle_datagram(reset, at(start, 10))?;
    assert_eq!(
        source.poll_event(),
        Some(Event::Closed {
            reason: CloseReason::PeerReset
        })
    );
    assert!(matches!(
        mux.handle_datagram(other_remote, syn, at(start, 10), || 12)?,
        Received::Accepted(_)
    ));
    Ok(())
}
