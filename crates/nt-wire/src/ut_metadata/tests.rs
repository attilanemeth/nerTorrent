use std::collections::HashSet;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use nt_core::{Id20, Id32, InfoHash};
use proptest::prelude::*;
use sha1::{Digest, Sha1};
use sha2::Sha256;

use super::*;

const SHORT_INFO: &[u8] = b"d4:name4:teste";

fn v1(info: &[u8]) -> InfoHash {
    InfoHash::V1(Id20(Sha1::digest(info).into()))
}

fn large_info(name_len: usize) -> Bytes {
    let mut info = format!("d4:name{name_len}:").into_bytes();
    info.resize(info.len() + name_len, b'x');
    info.push(b'e');
    info.into()
}

#[test]
fn message_vectors() {
    let request = b"d8:msg_typei0e5:piecei1ee";
    let reject = b"d8:msg_typei2e5:piecei1ee";
    let data = b"d8:msg_typei1e5:piecei1e10:total_sizei16388ee\x00e\xff!";
    for (raw, message) in [
        (request.as_slice(), MetadataMessage::Request { piece: 1 }),
        (reject.as_slice(), MetadataMessage::Reject { piece: 1 }),
        (
            data.as_slice(),
            MetadataMessage::Data {
                piece: 1,
                total_size: PIECE_SIZE + 4,
                bytes: Bytes::from_static(b"\x00e\xff!"),
            },
        ),
    ] {
        assert_eq!(
            MetadataMessage::decode(Bytes::from_static(raw)),
            Ok(message.clone())
        );
        assert_eq!(message.encode().unwrap().as_ref(), raw);
    }

    let raw = Bytes::from_static(data);
    let MetadataMessage::Data { bytes, .. } = MetadataMessage::decode(raw.clone()).unwrap() else {
        panic!("expected a data piece");
    };
    assert_eq!(bytes.as_ptr(), raw[raw.len() - bytes.len()..].as_ptr());

    let mut full = b"d8:msg_typei1e5:piecei0e10:total_sizei16388ee".to_vec();
    full.resize(full.len() + PIECE_SIZE as usize, 0x80);
    let encoded = Bytes::from(full);
    let decoded = MetadataMessage::decode(encoded.clone()).unwrap();
    assert_eq!(decoded.encode().unwrap(), encoded);
}

#[test]
fn metadata_size_and_header_budgets() {
    let max = DEFAULT_MAX_METADATA_SIZE;
    for size in [max - 1, max, max + 1] {
        let msg = MetadataMessage::Data {
            piece: 0,
            total_size: size,
            bytes: Bytes::from(vec![0; PIECE_SIZE as usize]),
        };
        let payload = msg.encode().unwrap();
        assert_eq!(
            MetadataMessage::decode_with_max_size(payload.clone(), max),
            if size <= max {
                Ok(msg.clone())
            } else {
                Err(MetadataError::InvalidSize { size, max })
            }
        );
        assert_eq!(
            MetadataMessage::decode_with_max_size(payload, max + 1),
            Ok(msg)
        );
        assert_eq!(
            MetadataDownload::<u8>::new(v1(SHORT_INFO), size).is_ok(),
            size <= max
        );
    }
    for len in [MAX_HEADER_LEN - 1, MAX_HEADER_LEN, MAX_HEADER_LEN + 1] {
        let mut raw =
            format!("d8:msg_typei1e5:piecei0e10:total_sizei{PIECE_SIZE}e1:x").into_bytes();
        let padding = vec![0; len - raw.len() - 5];
        nt_bencode::encode_bytes(&mut raw, &padding);
        raw.push(b'e');
        assert_eq!(raw.len(), len);
        if len > MAX_HEADER_LEN {
            assert!(matches!(
                MetadataMessage::decode(Bytes::from(raw.clone())),
                Err(MetadataError::Bencode(_))
            ));
        }
        raw.resize(len + PIECE_SIZE as usize - 1, 0);
        assert!(MetadataMessage::decode(Bytes::from(raw.clone())).is_err());
        raw.push(0);
        assert_eq!(
            MetadataMessage::decode(Bytes::from(raw)).is_ok(),
            len <= MAX_HEADER_LEN
        );
    }
}

#[test]
fn metadata_decoder_honors_download_size_override() {
    let size = 20 * 1024 * 1024;
    let mut download = MetadataDownload::with_config(
        v1(SHORT_INFO),
        size,
        DownloadConfig {
            max_metadata_size: 32 * 1024 * 1024,
            ..DownloadConfig::default()
        },
    )
    .unwrap();
    let now = Instant::now();
    download.on_peer(1, size).unwrap();
    let piece = download.next_request(1, now).unwrap();
    let payload = MetadataMessage::Data {
        piece,
        total_size: size,
        bytes: Bytes::from(vec![0; PIECE_SIZE as usize]),
    }
    .encode()
    .unwrap();
    let mut buf = BytesMut::new();
    crate::encode(&crate::Message::Extended { id: 1, payload }, &mut buf);
    let Some(crate::Message::Extended { id: 1, payload }) =
        crate::Decoder::new().decode(&mut buf).unwrap()
    else {
        panic!("expected the metadata extension frame");
    };
    let MetadataMessage::Data {
        piece,
        total_size,
        bytes,
    } = MetadataMessage::decode(payload).unwrap()
    else {
        panic!("expected a metadata data piece");
    };
    assert_eq!(total_size, size);
    assert_eq!(download.on_data(1, piece, total_size, bytes, now), Ok(None));
}

#[test]
fn metadata_decoder_accepts_the_u32_protocol_bound() {
    let total_size = u32::MAX;
    let piece = (total_size - 1) / PIECE_SIZE;
    let message = MetadataMessage::Data {
        piece,
        total_size,
        bytes: Bytes::from(vec![0; (total_size % PIECE_SIZE) as usize]),
    };
    assert_eq!(
        MetadataMessage::decode(message.encode().unwrap()),
        Ok(message)
    );
    assert_eq!(
        MetadataMessage::decode(Bytes::from_static(
            b"d8:msg_typei1e5:piecei0e10:total_sizei4294967296ee"
        )),
        Err(MetadataError::InvalidField("total_size"))
    );
}

#[test]
fn partial_download_releases_socket_slab_backing() {
    let total = PIECE_SIZE + 1;
    let mut download = MetadataDownload::new(v1(SHORT_INFO), total).unwrap();
    let now = Instant::now();
    download.on_peer(1, total).unwrap();
    assert_eq!(download.next_request(1, now), Some(0));
    let slab = Bytes::from(vec![0; MAX_PAYLOAD_LEN * 4]);
    let piece = slab.slice(..PIECE_SIZE as usize);
    assert!(!slab.is_unique());
    assert_eq!(download.on_data(1, 0, total, piece, now), Ok(None));
    assert!(slab.is_unique());
}

#[test]
fn rejects_malformed_messages_and_ignores_extensions() {
    for raw in [
        b"li1ee".as_slice(),
        b"d5:piecei0ee",
        b"d8:msg_typei0ee",
        b"d8:msg_typei0e5:piecei-1ee",
        b"d8:msg_typei0e5:piecei4294967296ee",
        b"d8:msg_typei0e5:piecei0eex",
        b"d8:msg_typei2e5:piecei0eex",
        b"d8:msg_typei1e5:piecei0ee",
        b"d8:msg_typei1e5:piecei0e10:total_sizei0ee",
        b"d8:msg_typei1e5:piecei1e10:total_sizei16384eex",
        b"d8:msg_typei1e5:piecei0e10:total_sizei2eex",
        b"d8:msg_typei1e5:piecei0e10:total_sizei1eexx",
    ] {
        assert!(
            MetadataMessage::decode(Bytes::from_static(raw)).is_err(),
            "{raw:?}"
        );
    }
    assert_eq!(
        MetadataMessage::decode(Bytes::from_static(b"d8:msg_typei0e5:piecei0e1:xi1ee")),
        Ok(MetadataMessage::Request { piece: 0 })
    );
    assert!(
        MetadataMessage::Data {
            piece: 0,
            total_size: 4,
            bytes: Bytes::new(),
        }
        .encode()
        .is_err()
    );
}

#[test]
fn unknown_types_ignore_known_message_fields() {
    for (raw, kind) in [
        (b"d8:msg_typei3eeextra".as_slice(), 3),
        (b"d8:msg_typei-1e5:piece3:bad10:total_sizei0ee", -1),
    ] {
        assert_eq!(
            decode(Bytes::from_static(raw), 0),
            Ok(Decoded::Unknown(kind))
        );
    }
    assert_eq!(
        decode(Bytes::from_static(b"d8:msg_typei0e5:piecei-1ee"), 1),
        Err(MetadataError::InvalidField("piece")),
    );
    assert_eq!(
        decode(
            Bytes::from_static(b"d8:msg_typei1e5:piecei0e10:total_sizei2eeab"),
            1
        ),
        Err(MetadataError::InvalidSize { size: 2, max: 1 }),
    );
}

#[test]
fn uploader_checks_range_and_shares_storage() {
    let info = large_info(PIECE_SIZE as usize);
    let size = info.len() as u32;
    for piece in 0..2 {
        let message = serve_request(&info, piece);
        let (_, encoded_tail) = message.encode_parts().unwrap();
        let MetadataMessage::Data {
            total_size, bytes, ..
        } = message
        else {
            panic!("expected a data piece");
        };
        let offset = (piece * PIECE_SIZE) as usize;
        let expected = &info[offset..(offset + PIECE_SIZE as usize).min(info.len())];
        assert_eq!(total_size, size);
        assert_eq!(bytes.as_ref(), expected);
        assert_eq!(bytes.as_ptr(), expected.as_ptr());
        assert_eq!(encoded_tail.as_ptr(), expected.as_ptr());
    }
    for piece in [2, u32::MAX] {
        assert_eq!(
            serve_request(&info, piece),
            MetadataMessage::Reject { piece }
        );
    }
    assert_eq!(
        serve_request(&Bytes::new(), 0),
        MetadataMessage::Reject { piece: 0 }
    );
}

#[test]
fn three_peers_restart_after_corrupt_metadata() {
    let info = large_info(2 * PIECE_SIZE as usize);
    let size = info.len() as u32;
    let now = Instant::now();
    let mut download = MetadataDownload::new(v1(&info), size).unwrap();
    for peer in 0..3 {
        download.on_peer(peer, size).unwrap();
        assert_eq!(download.next_request(peer, now), Some(peer));
    }

    assert_eq!(download.on_data(2, 2, size, piece(&info, 2), now), Ok(None));
    // A source that disconnects after sending its data is still a contributor.
    download.on_peer_gone(2);
    assert_eq!(
        download.on_data(0, 0, size, Bytes::from(vec![0; PIECE_SIZE as usize]), now),
        Ok(None)
    );
    let Some(DownloadEvent::Assembled {
        info: corrupt,
        attempt: failed_attempt,
    }) = download.on_data(1, 1, size, piece(&info, 1), now).unwrap()
    else {
        panic!("expected assembled metadata");
    };
    download.on_peer(2, size).unwrap();
    assert_eq!(download.next_request(2, now), None);
    assert_eq!(
        download.on_data(1, 1, size + 1, Bytes::new(), now),
        Ok(None)
    );
    let ok = download.metadata_hash().matches(&corrupt);
    let DownloadEvent::HashMismatch { suspects } = download.on_verified(failed_attempt, ok) else {
        panic!("expected a hash mismatch");
    };
    assert_eq!(suspects.len(), 3);
    assert_eq!(
        suspects.into_iter().collect::<HashSet<_>>(),
        HashSet::from([0, 1, 2])
    );

    download.on_peer_gone(0);
    assert_eq!(
        download.on_verified(failed_attempt, true),
        DownloadEvent::Ignored
    );
    for (index, peer) in [(0, 1), (1, 2), (2, 1)] {
        assert_eq!(download.next_request(peer, now), Some(index));
    }
    assert_eq!(download.on_data(2, 1, size, piece(&info, 1), now), Ok(None));
    assert_eq!(download.on_data(1, 2, size, piece(&info, 2), now), Ok(None));
    let Some(DownloadEvent::Assembled {
        info: assembled,
        attempt,
    }) = download.on_data(1, 0, size, piece(&info, 0), now).unwrap()
    else {
        panic!("expected assembled metadata after retry");
    };
    assert_ne!(attempt, failed_attempt);
    assert_eq!(
        download.on_verified(failed_attempt, true),
        DownloadEvent::Ignored
    );
    let ok = download.metadata_hash().matches(&assembled);
    assert_eq!(
        download.on_verified(attempt, ok),
        DownloadEvent::Complete(info.clone())
    );
    assert_eq!(download.on_data(1, 0, size, piece(&info, 0), now), Ok(None));
    assert_eq!(download.next_request(1, now), None);
}

#[test]
fn rejects_timeouts_and_disconnects_release_requests() {
    let info = large_info(2 * PIECE_SIZE as usize);
    let size = info.len() as u32;
    let timeout = Duration::from_secs(2);
    let mut download = MetadataDownload::with_config(
        v1(&info),
        size,
        DownloadConfig {
            max_outstanding_per_peer: 1,
            request_timeout: timeout,
            ..DownloadConfig::default()
        },
    )
    .unwrap();
    let now = Instant::now();
    for peer in 0..3 {
        download.on_peer(peer, size).unwrap();
        assert_eq!(download.next_request(peer, now), Some(peer));
    }

    assert!(!download.on_reject(1, 0));
    assert_eq!(download.next_request(1, now), None);
    assert!(download.on_reject(0, 0));
    assert!(!download.on_reject(0, 0));
    assert_eq!(download.next_request(0, now), None);
    download.on_peer_gone(1);
    assert_eq!(download.next_request(1, now), None);

    download.tick(now + timeout - Duration::from_millis(1));
    assert_eq!(download.next_request(2, now), None);
    assert_eq!(download.on_data(0, 0, size, piece(&info, 0), now), Ok(None));
    assert_eq!(
        download.on_data(2, 2, size + 1, piece(&info, 2), now),
        Err(MetadataError::SizeMismatch {
            expected: size,
            actual: size + 1
        })
    );
    assert!(matches!(
        download.on_data(2, 2, size, Bytes::new(), now),
        Err(MetadataError::InvalidPieceLength { .. })
    ));
    download.tick(now + timeout);
    assert_eq!(download.next_request(2, now + timeout), Some(0));
    assert_eq!(
        download.on_data(2, 2, size, piece(&info, 2), now + timeout),
        Ok(None)
    );
    assert_eq!(download.next_request(0, now + timeout), Some(1));
    // An expired reply also releases its request when it arrives before tick.
    assert_eq!(
        download.on_data(2, 0, size, piece(&info, 0), now + timeout * 2),
        Ok(None)
    );
    assert_eq!(download.next_request(2, now + timeout * 2), Some(2));
}

#[test]
fn validates_advertised_sizes() {
    let hash = v1(SHORT_INFO);
    assert!(matches!(
        MetadataDownload::<u8>::new(hash, 0),
        Err(MetadataError::InvalidSize { .. })
    ));
    assert!(matches!(
        MetadataDownload::<u8>::new(hash, DEFAULT_MAX_METADATA_SIZE + 1),
        Err(MetadataError::InvalidSize { .. })
    ));
    assert!(
        MetadataDownload::<u8>::with_config(
            hash,
            10,
            DownloadConfig {
                max_metadata_size: 9,
                ..DownloadConfig::default()
            }
        )
        .is_err()
    );
    let mut download = MetadataDownload::new(hash, 10).unwrap();
    let now = Instant::now();
    assert_eq!(download.next_request(0, now), None);
    download.on_peer(0, 10).unwrap();
    assert_eq!(download.next_request(0, now), Some(0));
    assert_eq!(
        download.on_peer(0, 11),
        Err(MetadataError::SizeMismatch {
            expected: 10,
            actual: 11
        })
    );
    assert_eq!(download.next_request(0, now), None);
    download.on_peer(1, 10).unwrap();
    assert_eq!(download.next_request(1, now), Some(0));
}

#[test]
fn verifies_full_v2_hybrid_and_explicit_truncated_v2() {
    let info = Bytes::from_static(SHORT_INFO);
    let size = info.len() as u32;
    let good = Id32(Sha256::digest(&info).into());
    let mut bad_tail = good;
    bad_tail.0[31] ^= 1;
    let wrong_v1 = Id20([0; 20]);
    let good_v1 = v1(&info).v1().unwrap();
    let now = Instant::now();

    for (hash, verified) in [
        (MetadataHash::from(InfoHash::V2(good)), true),
        (MetadataHash::from(InfoHash::V2(bad_tail)), false),
        (
            MetadataHash::V2Truncated(InfoHash::V2(good).wire_id()),
            true,
        ),
        (MetadataHash::V2Truncated(wrong_v1), false),
        (
            MetadataHash::from(InfoHash::Hybrid {
                v1: wrong_v1,
                v2: good,
            }),
            true,
        ),
        (
            MetadataHash::from(InfoHash::Hybrid {
                v1: good_v1,
                v2: bad_tail,
            }),
            true,
        ),
        (
            MetadataHash::from(InfoHash::Hybrid {
                v1: wrong_v1,
                v2: bad_tail,
            }),
            false,
        ),
    ] {
        let mut download = MetadataDownload::new(hash, size).unwrap();
        download.on_peer(0, size).unwrap();
        assert_eq!(download.next_request(0, now), Some(0));
        let Some(DownloadEvent::Assembled {
            info: assembled,
            attempt,
        }) = download.on_data(0, 0, size, info.clone(), now).unwrap()
        else {
            panic!("expected assembled metadata");
        };
        assert_eq!(assembled.as_ptr(), info.as_ptr());
        let event = download.on_verified(attempt, hash.matches(&assembled));
        if verified {
            let DownloadEvent::Complete(bytes) = event else {
                panic!("expected verified metadata");
            };
            assert_eq!(bytes, info);
            assert_eq!(bytes.as_ptr(), info.as_ptr());
        } else {
            assert_eq!(event, DownloadEvent::HashMismatch { suspects: vec![0] });
        }
    }
}

#[test]
fn hybrid_download_requires_both_magnet_digests() {
    let info = Bytes::from_static(SHORT_INFO);
    let sha1 = Id20(Sha1::digest(&info).into());
    let sha256 = Id32(Sha256::digest(&info).into());
    let mut wrong_sha256 = sha256;
    wrong_sha256.0[31] ^= 1;
    let size = info.len() as u32;
    let now = Instant::now();

    for (v2, expected) in [(sha256, true), (wrong_sha256, false)] {
        let hash = MetadataHash::All(InfoHash::Hybrid { v1: sha1, v2 });
        let mut download = MetadataDownload::new(hash, size).unwrap();
        download.on_peer(0, size).unwrap();
        assert_eq!(download.next_request(0, now), Some(0));
        let Some(DownloadEvent::Assembled {
            info: assembled,
            attempt,
        }) = download.on_data(0, 0, size, info.clone(), now).unwrap()
        else {
            panic!("expected assembled metadata");
        };

        let hash = download.metadata_hash();
        assert_eq!(hash.matches(&assembled), expected);
        let verified = hash.matches_digests(sha1, sha256);
        assert_eq!(verified, expected);
        assert_eq!(
            download.on_verified(attempt, verified),
            if expected {
                DownloadEvent::Complete(info.clone())
            } else {
                DownloadEvent::HashMismatch { suspects: vec![0] }
            }
        );
    }
}

fn piece(info: &Bytes, index: u32) -> Bytes {
    match serve_request(info, index) {
        MetadataMessage::Data { bytes, .. } => bytes,
        _ => panic!("expected test piece {index}"),
    }
}

proptest! {
    #[test]
    fn strict_metadata_hash_checks_every_supplied_digest(
        info in prop::collection::vec(any::<u8>(), 0..256),
        v1_byte in 0..Id20::LEN,
        v2_byte in 0..Id32::LEN,
        v1_matches in any::<bool>(),
        v2_matches in any::<bool>(),
    ) {
        let sha1 = Id20(Sha1::digest(&info).into());
        let sha256 = Id32(Sha256::digest(&info).into());
        let mut v1 = sha1;
        let mut v2 = sha256;
        v1.0[v1_byte] ^= u8::from(!v1_matches);
        v2.0[v2_byte] ^= u8::from(!v2_matches);

        for (identity, expected) in [
            (InfoHash::V1(v1), v1_matches),
            (InfoHash::V2(v2), v2_matches),
            (InfoHash::Hybrid { v1, v2 }, v1_matches && v2_matches),
        ] {
            let hash = MetadataHash::All(identity);
            prop_assert_eq!(hash.matches(&info), expected);
            prop_assert_eq!(hash.matches_digests(sha1, sha256), expected);
        }
    }

    #[test]
    fn decode_never_panics(raw in proptest::collection::vec(any::<u8>(), 0..2048)) {
        let _ = MetadataMessage::decode(raw.into());
    }

    #[test]
    fn download_completes_once_in_any_order(
        name_len in 1..(PIECE_SIZE as usize * 6),
        order in proptest::array::uniform7(any::<u32>()),
    ) {
        let info = large_info(name_len);
        let size = info.len() as u32;
        let mut download = MetadataDownload::new(v1(&info), size).unwrap();
        let now = Instant::now();
        let count = size.div_ceil(PIECE_SIZE);
        let mut requests = Vec::new();
        for index in 0..count {
            let peer = index % 3;
            download.on_peer(peer, size).unwrap();
            prop_assert_eq!(download.next_request(peer, now), Some(index));
            requests.push((peer, index));
        }
        requests.sort_by_key(|(_, index)| order[*index as usize]);

        let mut completed = 0;
        for (peer, index) in requests {
            if let Some(event) = download.on_data(peer, index, size, piece(&info, index), now).unwrap() {
                let DownloadEvent::Assembled { info: assembled, attempt } = event else {
                    panic!("expected assembled metadata");
                };
                prop_assert_eq!(download.next_request(peer, now), None);
                prop_assert_eq!(download.on_data(peer, index, size, piece(&info, index), now), Ok(None));
                let ok = download.metadata_hash().matches(&assembled);
                prop_assert_eq!(download.on_verified(attempt, ok), DownloadEvent::Complete(info.clone()));
                prop_assert_eq!(download.on_verified(attempt, ok), DownloadEvent::Ignored);
                completed += 1;
            }
            prop_assert_eq!(download.on_data(peer, index, size, piece(&info, index), now), Ok(None));
        }
        prop_assert_eq!(completed, 1);
    }
}
