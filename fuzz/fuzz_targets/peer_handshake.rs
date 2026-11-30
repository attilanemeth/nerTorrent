#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use nt_core::{Id20, Id32, InfoHash, SwarmKind};
use nt_wire::bytes::BytesMut;
use nt_wire::{Handshake, HandshakeMatch};

fuzz_target!(|data: &[u8]| {
    let mut input = BytesMut::from(&data[..data.len().min(Handshake::LEN + 1)]);
    let Ok(Some(peer)) = Handshake::decode(&mut input) else {
        return;
    };
    assert_eq!(peer.to_bytes(), data[..Handshake::LEN]);
    assert_eq!(
        &input[..],
        &data[Handshake::LEN..data.len().min(Handshake::LEN + 1)]
    );

    let v1 = peer.info_hash;
    let mut other = v1;
    other.0[0] ^= 1;
    let v2 = |prefix: Id20| {
        let mut full_hash = [0; 32];
        full_hash[..20].copy_from_slice(prefix.as_bytes());
        Id32(full_hash)
    };
    let v2_bit = data[27] & 0x10 != 0;
    assert_eq!(peer.reserved.supports_v2(), v2_bit);
    for (local, swarm, upgrade_to_v2) in [
        (InfoHash::V1(v1), SwarmKind::V1, false),
        (InfoHash::V2(v2(v1)), SwarmKind::V2, false),
        (
            InfoHash::Hybrid { v1, v2: v2(other) },
            SwarmKind::V1,
            v2_bit,
        ),
        (
            InfoHash::Hybrid {
                v1: other,
                v2: v2(v1),
            },
            SwarmKind::V2,
            false,
        ),
    ] {
        assert_eq!(
            peer.match_swarm(&local),
            Some(HandshakeMatch {
                swarm,
                upgrade_to_v2
            })
        );
    }
    assert_eq!(peer.match_swarm(&InfoHash::V1(other)), None);
});
