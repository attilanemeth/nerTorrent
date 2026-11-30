#![no_main]

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use libfuzzer_sys::fuzz_target;
use nt_core::{BlockRef, Id20, PieceIndex};
use nt_wire::bytes::{Bytes, BytesMut};
use nt_wire::fast::{FastPeer, Limits, allowed_fast_set};
use nt_wire::{
    Decoder, ExtendedHandshake, Handshake, Message, QueuedDecodeError, Reserved, encode,
};

fuzz_target!(|data: &[u8]| {
    // The first byte picks how the rest is chunked, so incremental paths get exercised.
    let (chunk, data) = match data.split_first() {
        Some((c, rest)) => (usize::from(*c) + 1, rest),
        None => return,
    };
    let decoder = Decoder::default()
        .with_max_message_len(1 << 20)
        .with_max_incoming_requests(1);
    let mut raw = BytesMut::from(data);
    let mut queued = raw.clone();
    let _ = decoder.reservation_hint(&queued);
    if matches!(
        decoder.decode_with_queued_requests(&mut queued, chunk & 1),
        Err(QueuedDecodeError::QueueFull { .. })
    ) {
        assert_eq!(queued, raw);
    }
    let mut fast = FastPeer::new(reserved(true), reserved(chunk & 1 == 1));
    while let Ok(Some(msg)) = decoder.decode(&mut raw) {
        let _ = fast.on_received(&msg);
    }
    fuzz_fast(data);

    let mut buf = BytesMut::new();
    let mut fast = None;
    for part in data.chunks(chunk) {
        buf.extend_from_slice(part);
        let fast = match &mut fast {
            Some(fast) => fast,
            slot @ None => match Handshake::decode(&mut buf) {
                Ok(Some(peer)) => slot.insert(FastPeer::new(reserved(true), peer.reserved)),
                Ok(None) => continue,
                Err(_) => return,
            },
        };
        loop {
            let _ = decoder.bytes_needed(&buf);
            match decoder.decode(&mut buf) {
                Ok(Some(msg)) => {
                    let _ = fast.on_received(&msg);
                    if let Message::Extended { id: 0, payload } = &msg {
                        let _ = ExtendedHandshake::decode(payload);
                    }
                    // Re-encoding a decoded message must not panic.
                    let mut out = BytesMut::new();
                    encode(&msg, &mut out);
                }
                Ok(None) => break,
                Err(_) => return,
            }
        }
    }
});

fn reserved(fast: bool) -> Reserved {
    Reserved::NONE.with_fast_extension(fast)
}

fn fuzz_fast(data: &[u8]) {
    // Compact events reach state transitions without requiring a valid wire prefix.
    let Some(([mode, size, k], events)) = data.split_first_chunk::<3>() else {
        return;
    };
    let mut peer = FastPeer::with_limits(
        reserved(mode & 1 != 0),
        reserved(mode & 2 != 0),
        Limits {
            uploads: 4,
            downloads: 4,
            allowed_pieces: 4,
        },
    );
    for &event in events {
        let block = BlockRef {
            piece: PieceIndex(u32::from(event >> 5)),
            offset: 0,
            len: 1,
        };
        let msg = match event & 15 {
            0 => Message::Choke,
            1 => Message::Unchoke,
            2 => Message::HaveAll,
            3 => Message::HaveNone,
            4 => Message::Bitfield(Bytes::new()),
            5 => Message::Extended {
                id: 0,
                payload: Bytes::from_static(b"de"),
            },
            6 => Message::AllowedFast(block.piece),
            7 => Message::SuggestPiece(block.piece),
            8 => Message::Request(block),
            9 => Message::Cancel(block),
            10 => Message::RejectRequest(block),
            11 => Message::Piece {
                piece: block.piece,
                offset: block.offset,
                data: Bytes::from_static(b"x"),
            },
            12 => Message::Have(block.piece),
            _ => Message::KeepAlive,
        };
        let _ = if event & 16 != 0 {
            peer.on_sent(&msg)
        } else {
            peer.on_received(&msg)
        };
    }
    let ip = if mode & 4 == 0 {
        IpAddr::V4(Ipv4Addr::new(80, 4, *mode, *k))
    } else {
        IpAddr::V6(Ipv6Addr::LOCALHOST)
    };
    let _ = allowed_fast_set(ip, Id20([*mode; 20]), u32::from(*size), u32::from(*k & 31));
}
