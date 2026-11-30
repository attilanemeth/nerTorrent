#![no_main]
#![forbid(unsafe_code)]

use std::time::{Duration, Instant};

use libfuzzer_sys::fuzz_target;
use nt_core::{Id20, InfoHash};
use nt_wire::bytes::Bytes;
use nt_wire::ut_metadata::{
    Decoded, DownloadEvent, MetadataDownload, MetadataError, MetadataMessage, PIECE_SIZE, decode,
    serve_request,
};

fuzz_target!(|data: &[u8]| {
    let payload = Bytes::copy_from_slice(data);
    let expected = decode(payload.clone(), u32::MAX).and_then(|decoded| match decoded {
        Decoded::Known(message) => Ok(message),
        Decoded::Unknown(kind) => Err(MetadataError::UnknownMessageType(kind)),
    });
    assert_eq!(MetadataMessage::decode(payload), expected);
    if let Ok(message) = expected {
        let encoded = message
            .encode()
            .expect("decoded metadata message must encode");
        assert_eq!(MetadataMessage::decode(encoded), Ok(message));
    }
    let Some(([size, mode], frames)) = data.split_first_chunk::<2>() else {
        return;
    };
    let size = 1 + u32::from(*size) + u32::from(mode & 1) * PIECE_SIZE;
    let info = Bytes::from(vec![*mode; size as usize]);
    let hash = InfoHash::V1(Id20([*mode; 20]));
    let Ok(mut download) = MetadataDownload::new(hash, size) else {
        return;
    };
    for peer in 0..4 {
        let _ = download.on_peer(peer, size);
    }

    let mut now = Instant::now();
    for frame in frames.chunks(64) {
        let Some(([control, parameter], payload)) = frame.split_first_chunk::<2>() else {
            break;
        };
        let peer = (control >> 3) & 3;
        let piece = u32::from(*parameter);
        let event = match control & 7 {
            0 => {
                let _ = download.on_peer(peer, if parameter & 1 == 0 { size } else { piece });
                Ok(None)
            }
            1 => {
                download.on_peer_gone(peer);
                Ok(None)
            }
            2 => {
                download.tick(now);
                Ok(None)
            }
            3 => {
                let _ = download.next_request(peer, now);
                Ok(None)
            }
            4 => {
                download.on_reject(peer, piece);
                Ok(None)
            }
            5 => download.on_data(peer, piece, size, Bytes::copy_from_slice(payload), now),
            6 => {
                if let Some(piece) = download.next_request(peer, now)
                    && let MetadataMessage::Data { bytes, .. } = serve_request(&info, piece)
                {
                    download.on_data(peer, piece, size, bytes, now)
                } else {
                    Ok(None)
                }
            }
            _ => match decode(Bytes::copy_from_slice(payload), size) {
                Ok(Decoded::Known(MetadataMessage::Data {
                    piece,
                    total_size,
                    bytes,
                })) => download.on_data(peer, piece, total_size, bytes, now),
                Ok(Decoded::Known(MetadataMessage::Reject { piece })) => {
                    download.on_reject(peer, piece);
                    Ok(None)
                }
                _ => Ok(None),
            },
        };
        if let Ok(Some(DownloadEvent::Assembled { info, attempt })) = event {
            let ok = download.metadata_hash().matches(&info);
            let _ = download.on_verified(attempt, ok);
        }
        now += Duration::from_secs(u64::from(control >> 5) * 5);
    }
});
