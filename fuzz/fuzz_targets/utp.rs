#![no_main]

use std::time::{Duration, Instant};

use libfuzzer_sys::fuzz_target;
use nt_utp::conn::Connection;
use nt_utp::packet::{Packet, PacketType};
use nt_utp::{Config, Time};

fuzz_target!(|input: &[u8]| {
    let now = Instant::now();
    let time = Time {
        now,
        timestamp_microseconds: 100,
    };
    let config = Config::default();
    let decoded = Packet::decode(input);
    let mut connection = Connection::connect(config.clone(), 0, 1, now);
    let _ = connection.poll_transmit(time);
    let _ = connection.handle_packet(input, time);

    if let Ok(packet) = decoded {
        let header = packet.header;
        if header.packet_type == PacketType::Syn {
            if let Some(mut responder) = Connection::accept(config, packet, 1, time) {
                let _ = responder.poll_transmit(time);
                let _ = responder.handle_packet(input, time);
            }
            return;
        }

        // Match the parsed packet's ID and sequence so fuzzing can also reach
        // established receive and ACK processing with unchanged input bytes.
        let mut peer = Connection::connect(config, header.connection_id, header.ack_nr, now);
        let _ = peer.poll_transmit(time);
        let handshake = Packet {
            header: nt_utp::packet::Header {
                packet_type: PacketType::State,
                seq_nr: header.seq_nr,
                ..header
            },
            selective_ack: None,
            payload: &[],
        };
        if let Ok(datagram) = handshake.encode() {
            let _ = peer.handle_datagram(datagram, time);
            let _ = peer.handle_packet(input, time);
            let _ = peer.read();
            let _ = peer.poll_transmit(time);
            peer.handle_timeout(now + Duration::from_secs(180));
        }
    }
});
