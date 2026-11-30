#![no_main]
#![forbid(unsafe_code)]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};

use libfuzzer_sys::fuzz_target;
use nt_wire::bytes::BytesMut;
use nt_wire::holepunch::{
    ErrorCode, HolepunchMessage, Relay, RelayConfig, Target, TargetConfig, TargetStatus,
};

const RELAY_CONFIG: RelayConfig = RelayConfig {
    max_initiators: 4,
    max_requests_per_window: 2,
    window: Duration::from_secs(60),
};
const TARGET_CONFIG: TargetConfig = TargetConfig {
    max_pending: 2,
    max_tracked: 4,
    dedupe_window: Duration::from_secs(10),
};

fuzz_target!(|data: &[u8]| {
    if let Ok(message) = HolepunchMessage::decode(data) {
        let mut encoded = BytesMut::new();
        message.encode(&mut encoded);
        // The decoder also accepts libtorrent's short rendezvous/connect form (no error
        // code) and ignores the code's value there, while the encoder always writes the
        // canonical BEP 55 form, so compare decoded values rather than raw bytes.
        assert_eq!(HolepunchMessage::decode(&encoded), Ok(message));
    }

    let mut relay = Relay::with_config(RELAY_CONFIG).unwrap();
    let mut target = Target::with_config(TARGET_CONFIG).unwrap();
    let mut now = Instant::now();
    for chunk in data.chunks(21).take(128) {
        let &[flags, peer, advance, port_hi, port_lo, ref ip @ ..] = chunk else {
            break;
        };
        now += Duration::from_millis(u64::from(advance) * 500);
        let initiator = SocketAddr::from(([192, 0, 2, peer], 6881));
        let endpoint = if flags & 128 != 0 {
            let port = u16::from_be_bytes([port_hi, port_lo]);
            let address = match <[u8; 16]>::try_from(ip) {
                Ok(v6) if flags & 64 != 0 => IpAddr::from(v6),
                _ => Ipv4Addr::new(port_hi, port_lo, advance, peer).into(),
            };
            SocketAddr::new(address, port)
        } else {
            // A small pool of endpoints also exercises repeated connects.
            SocketAddr::from(([192, 0, 2, port_hi % 6], 6881))
        };
        let message = match flags & 3 {
            0 => HolepunchMessage::Rendezvous(endpoint),
            1 | 2 => HolepunchMessage::Connect(endpoint),
            _ => HolepunchMessage::Error {
                target: endpoint,
                code: ErrorCode::NotConnected,
            },
        };
        let status = match (flags >> 2) & 7 {
            0 => TargetStatus::Invalid,
            1 => TargetStatus::SelfEndpoint,
            2 => TargetStatus::Disconnected,
            3 => TargetStatus::Connected {
                supports_holepunch: false,
            },
            _ => TargetStatus::Connected {
                supports_holepunch: true,
            },
        };
        let strict_family = flags & 32 != 0;
        let _ = relay.on_message(peer % 6, initiator, message, status, strict_family, now);
        let _ = target.on_message(
            message,
            peer & 128 != 0,
            strict_family.then_some(initiator.ip()),
            now,
        );
        if port_lo & 1 != 0 {
            target.finish(endpoint, now);
        }
        assert!(relay.tracked_initiators() <= RELAY_CONFIG.max_initiators);
        assert!(target.pending_count() <= TARGET_CONFIG.max_pending);
        assert!(target.pending_count() <= target.tracked_count());
        assert!(target.tracked_count() <= TARGET_CONFIG.max_tracked);
    }
});
