use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

use bytes::Bytes;
use nt_utp::conn::{CloseReason, Connection, Event, State};
use nt_utp::ledbat::Ledbat;
use nt_utp::packet::{Packet, PacketType};
use nt_utp::{Config, Time};
use proptest::prelude::*;
use rand::{RngExt, SeedableRng, rngs::StdRng};

type Link = BTreeMap<(Instant, u64), (usize, Bytes)>;

fn clock(start: Instant, now: Instant, side: usize) -> Time {
    Time {
        now,
        timestamp_microseconds: (now.duration_since(start).as_micros() as u32)
            .wrapping_add([u32::MAX - 15_000, 500_000][side]),
    }
}

fn transfer(seed: u64, size: usize) -> Result<(), TestCaseError> {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut payload = vec![0_u8; size];
    rng.fill(&mut payload);
    let payload = Bytes::from(payload);
    let config = Config {
        send_buffer_bytes: 16 * 1024,
        max_retries: 8,
        ..Config::default()
    };
    let start = Instant::now();
    let mut peers = [
        Some(Connection::connect(
            config.clone(),
            u16::MAX,
            u16::MAX - 10,
            start,
        )),
        None,
    ];
    let mut frames = Link::new();
    let mut frame_id = 0;
    let mut now = start;
    let mut submitted = 0;
    let mut received = 0;
    let mut closed = [None; 2];

    while now.duration_since(start) < Duration::from_secs(300) {
        while frames
            .first_key_value()
            .is_some_and(|((arrival, _), _)| *arrival <= now)
        {
            let Some((_, (dst, datagram))) = frames.pop_first() else {
                break;
            };
            let time = clock(start, now, dst);
            if let Some(peer) = &mut peers[dst] {
                peer.handle_datagram(datagram, time)
                    .map_err(|error| TestCaseError::fail(error.to_string()))?;
            } else {
                let syn = Packet::decode(&datagram)
                    .map_err(|error| TestCaseError::fail(error.to_string()))?;
                if syn.header.packet_type == PacketType::Syn {
                    peers[dst] = Connection::accept(config.clone(), syn, rng.random(), time);
                }
            }
        }

        for (side, slot) in peers.iter_mut().enumerate() {
            let Some(peer) = slot else { continue };
            let listening = peer.state() == State::SynRecv;
            if peer.poll_timeout().is_some_and(|deadline| deadline <= now) {
                peer.handle_timeout(now);
            }
            if listening && peer.state() == State::Closed {
                // Like Socket, a listener releases an unconfirmed handshake and
                // accepts a fresh SYN if the initiator retransmits later.
                *slot = None;
                continue;
            }
            if side == 0 {
                submitted += peer.write(payload.slice(submitted..));
                if submitted == size {
                    peer.close();
                }
            } else {
                while let Some(bytes) = peer.read() {
                    prop_assert!(received + bytes.len() <= payload.len());
                    prop_assert_eq!(bytes.as_ref(), &payload[received..received + bytes.len()]);
                    received += bytes.len();
                }
            }

            while let Some(event) = peer.poll_event() {
                if let Event::Closed { reason } = event {
                    closed[side] = Some(reason);
                    prop_assert_eq!(reason, CloseReason::Finished);
                }
            }

            while let Some(tx) = peer.poll_transmit(clock(start, now, side)) {
                if rng.random_ratio(1, 20) {
                    continue;
                }
                let copies = if rng.random_ratio(1, 12) { 2 } else { 1 };
                for _ in 0..copies {
                    let arrival = now + Duration::from_millis(rng.random_range(1..=21));
                    frames.insert((arrival, frame_id), (1 - side, tx.datagram.clone()));
                    frame_id += 1;
                }
            }
        }

        if closed == [Some(CloseReason::Finished); 2] {
            prop_assert_eq!(received, size);
            return Ok(());
        }

        now = frames
            .first_key_value()
            .map(|(&(arrival, _), _)| arrival)
            .into_iter()
            .chain(peers.iter().flatten().filter_map(Connection::poll_timeout))
            .min()
            .ok_or_else(|| TestCaseError::fail("link and protocol have no pending work"))?;
    }
    Err(TestCaseError::fail(format!(
        "transfer stalled after {received} of {size} bytes"
    )))
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]
    #[test]
    fn lossy_reordering_link_preserves_stream(
        seed in any::<u64>(),
        size in 0_usize..=1024 * 1024,
    ) {
        transfer(seed, size)?;
    }
}

#[test]
fn one_mebibyte_with_loss_and_sequence_wrap() -> Result<(), TestCaseError> {
    transfer(0x4a2b_5729, 1024 * 1024)
}

#[test]
fn retransmitted_syn_recovers_after_both_handshake_responses_are_lost() -> Result<(), TestCaseError>
{
    transfer(17_014_393_452_389_213_081, 34_157)
}

#[test]
fn bulk_transfer_uses_at_least_half_of_a_100_mbit_link() -> Result<(), Box<dyn std::error::Error>> {
    const SIZE: usize = 16 * 1024 * 1024;
    const RATE: u64 = 100_000_000;
    const PROPAGATION: Duration = Duration::from_millis(50);
    const QUEUE_BYTES: u64 = 512 * 1024;
    const IP_UDP_OVERHEAD: u64 = 48;

    let serialize = |bytes: u64| Duration::from_nanos((bytes * 8 * 1_000_000_000).div_ceil(RATE));
    let queue_capacity = serialize(QUEUE_BYTES);
    let config = Config::default();
    let start = Instant::now();
    let mut now = start;
    let mut peers = [
        Some(Connection::connect(config.clone(), 7, u16::MAX - 10, start)),
        None,
    ];
    let mut frames = Link::new();
    let mut frame_id = 0;
    let mut forward_ready = start;
    let payload = Bytes::from(vec![0x5a; SIZE]);
    let mut submitted = 0;
    let mut received = 0;
    let mut steady_samples = 0;
    let mut steady_max_delay = Duration::ZERO;
    let mut steady_drops = 0;

    while now.duration_since(start) < Duration::from_secs(10) {
        while let Some(frame) = frames.first_entry().filter(|frame| frame.key().0 <= now) {
            let (dst, datagram) = frame.remove();
            let time = clock(start, now, dst);
            if let Some(peer) = &mut peers[dst] {
                peer.handle_datagram(datagram, time)?;
            } else {
                let syn = Packet::decode(&datagram)?;
                assert_eq!(syn.header.wnd_size, 1024 * 1024);
                peers[dst] = Some(
                    Connection::accept(config.clone(), syn, 42, time)
                        .ok_or("SYN was not accepted")?,
                );
            }
        }

        for (side, peer) in peers.iter_mut().enumerate() {
            let Some(peer) = peer else { continue };
            if peer.poll_timeout().is_some_and(|deadline| deadline <= now) {
                peer.handle_timeout(now);
            }
            if side == 0 {
                submitted += peer.write(payload.slice(submitted..));
            } else {
                while let Some(bytes) = peer.read() {
                    assert_eq!(bytes.as_ref(), &payload[received..received + bytes.len()]);
                    received += bytes.len();
                }
            }

            while let Some(tx) = peer.poll_transmit(clock(start, now, side)) {
                let size = tx.datagram.len() as u64 + IP_UDP_OVERHEAD;
                let serialization = serialize(size);
                let mut departure = now + serialization;
                if side == 0 {
                    // The forward FIFO drops arrivals that would overflow its byte budget.
                    // The return path adds serialization and propagation but has no backlog.
                    let queued = forward_ready.saturating_duration_since(now);
                    let steady = (SIZE / 4..3 * SIZE / 4).contains(&received);
                    if queued + serialization > queue_capacity {
                        steady_drops += usize::from(steady);
                        continue;
                    }
                    if steady {
                        steady_samples += 1;
                        steady_max_delay = steady_max_delay.max(queued);
                    }
                    departure += queued;
                    forward_ready = departure;
                }
                frames.insert((departure + PROPAGATION, frame_id), (1 - side, tx.datagram));
                frame_id += 1;
            }
        }

        if received == SIZE {
            let elapsed = now.duration_since(start);
            let throughput = SIZE as f64 * 8.0 / elapsed.as_secs_f64();
            println!(
                "16 MiB in {:.3} s: {:.2} Mbit/s, max steady queue delay {:.2} ms, {steady_drops} steady drops",
                elapsed.as_secs_f64(),
                throughput / 1_000_000.0,
                steady_max_delay.as_secs_f64() * 1000.0,
            );
            assert!(throughput >= RATE as f64 / 2.0);
            assert!(steady_samples > 1000);
            assert!(steady_max_delay < 2 * config.target_delay);
            assert_eq!(steady_drops, 0);
            return Ok(());
        }
        now = frames
            .first_key_value()
            .map(|(&(arrival, _), _)| arrival)
            .into_iter()
            .chain(peers.iter().flatten().filter_map(Connection::poll_timeout))
            .min()
            .ok_or("link and protocol have no pending work")?;
    }
    Err(format!("transfer stalled after {received} of {SIZE} bytes").into())
}

#[test]
fn ledbat_queue_converges_near_target() {
    const MSS: usize = 1000;
    const SERIAL_US: u64 = 5_000;
    const PROPAGATION_US: u64 = 10_000;
    let target = Duration::from_millis(100);
    let mut cc = Ledbat::new(target, 3000, MSS, 256 * 1024);
    let start = Instant::now();
    let mut pending = VecDeque::from([(2 * PROPAGATION_US + SERIAL_US, 0)]);
    let mut queue_end = SERIAL_US;
    let mut late_delays = Vec::new();
    while let Some((ack_at, queue_delay)) = pending.pop_front() {
        if ack_at >= 45_000_000 {
            break;
        }
        let now = start + Duration::from_micros(ack_at);
        cc.observe_delay(now, (400_000 + queue_delay) as u32);
        let rtt = Duration::from_micros(queue_delay + 2 * PROPAGATION_US + SERIAL_US);
        cc.on_ack(now, rtt, MSS, true);
        if ack_at >= 30_000_000 {
            late_delays.push(queue_delay);
        }
        while (pending.len() + 1) * MSS <= cc.cwnd() {
            let queued = queue_end.saturating_sub(ack_at);
            queue_end = queue_end.max(ack_at) + SERIAL_US;
            pending.push_back((queue_end + 2 * PROPAGATION_US, queued));
        }
    }
    assert!(
        late_delays.len() > 1000,
        "the link did not sustain throughput"
    );
    late_delays.sort_unstable();
    let p10 = late_delays[late_delays.len() / 10];
    let p90 = late_delays[late_delays.len() * 9 / 10];
    assert!(
        (75_000..=130_000).contains(&p10),
        "p10 queue delay was {p10} µs"
    );
    assert!(
        (75_000..=130_000).contains(&p90),
        "p90 queue delay was {p90} µs"
    );
}
