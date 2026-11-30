use std::time::{Duration, Instant};

use nt_metainfo::merkle::{file_root, hash_pair, sha256, zero_hash};
use proptest::prelude::*;

use super::*;
use crate::{Decoder, Message};

fn request() -> HashRequest {
    HashRequest {
        pieces_root: Id32([0xaa; 32]),
        base_layer: 3,
        index: 0x0102_0304,
        length: 4,
        proof_layers: 2,
    }
}

fn encoded(message: &HashMessage) -> BytesMut {
    let mut buf = BytesMut::new();
    encode(message, &mut buf).unwrap();
    buf
}

fn response(tree: &HashTree, request: HashRequest) -> Hashes {
    let HashMessage::Hashes(response) = tree.respond(request) else {
        panic!("expected a hashes response");
    };
    response
}

#[test]
fn hash_proof_and_piece_layer_budgets() {
    let max = MAX_TREE_DEPTH - 1;
    for proof_layers in [max - 1, max, max + 1] {
        let request = HashRequest {
            base_layer: 0,
            index: 0,
            length: MAX_REQUEST_HASHES,
            proof_layers,
            ..request()
        };
        let mut payload = BytesMut::new();
        payload.put_slice(request.pieces_root.as_bytes());
        for v in [
            request.base_layer,
            request.index,
            request.length,
            request.proof_layers,
        ] {
            payload.put_u32(v);
        }
        payload.resize(HEADER_LEN + request.hashes_len(), 0);
        let payload = payload.freeze();
        if proof_layers > max {
            assert_eq!(
                decode(HASHES, payload),
                Err(HashError::InvalidProofLayers { proof_layers, max })
            );
        } else {
            assert!(decode(HASHES, payload.slice(..payload.len() - 1)).is_err());
            assert!(decode(HASHES, payload).is_ok());
        }
    }
    for length in [
        MAX_REQUEST_HASHES / 2,
        MAX_REQUEST_HASHES,
        MAX_REQUEST_HASHES + 1,
    ] {
        let request = HashRequest {
            base_layer: 0,
            index: 0,
            length,
            ..request()
        };
        assert_eq!(
            request.validate_for_tree(MAX_TREE_DEPTH).is_ok(),
            length <= MAX_REQUEST_HASHES
        );
    }
    let max_hashes = DEFAULT_MAX_PIECE_LAYER_HASHES;
    for count in [max_hashes - 1, max_hashes, max_hashes + 1] {
        let planner = PieceLayerPlanner::<u8>::new(
            Id32::default(),
            u64::from(count) * u64::from(BLOCK_SIZE),
            BLOCK_SIZE,
            1,
            Duration::from_secs(1),
        );
        assert_eq!(planner.is_ok(), count <= max_hashes);
    }
}

#[test]
fn golden_frames_and_zero_copy_dispatch() {
    let req = request();
    let common = [
        &[0xaa; 32][..],
        &[0, 0, 0, 3, 1, 2, 3, 4, 0, 0, 0, 4, 0, 0, 0, 2],
    ]
    .concat();
    let hashes = [0x11, 0x22, 0x33, 0x44, 0x55]
        .map(|byte| [byte; 32])
        .concat();
    let response = Hashes {
        request: req,
        hashes: Bytes::copy_from_slice(&hashes),
    };
    for (message, golden) in [
        (
            HashMessage::Request(req),
            [&[0, 0, 0, 49, 21], &common[..]].concat(),
        ),
        (
            HashMessage::Hashes(response.clone()),
            [&[0, 0, 0, 209, 22], &common[..], &hashes].concat(),
        ),
        (
            HashMessage::Reject(req),
            [&[0, 0, 0, 49, 23], &common[..]].concat(),
        ),
    ] {
        let mut buf = encoded(&message);
        assert_eq!(&buf[..], &golden[..]);
        let list_ptr = buf.as_ptr().wrapping_add(53);
        let Some(Message::Unknown { id, payload }) = Decoder::default().decode(&mut buf).unwrap()
        else {
            panic!("expected the peer decoder to pass through the message");
        };
        assert!(buf.is_empty());
        let decoded = decode(id, payload).unwrap();
        assert_eq!(decoded, message);
        if let HashMessage::Hashes(value) = decoded {
            assert_eq!(value.hashes.as_ptr(), list_ptr);
        }
    }

    let mut header = BytesMut::new();
    encode_hashes_header(&response, &mut header).unwrap();
    assert_eq!(header.len(), 53);
    header.extend_from_slice(&response.hashes);
    assert_eq!(header, encoded(&HashMessage::Hashes(response)));
}

#[test]
fn malformed_headers_and_lengths_are_rejected() {
    let req = request();
    let frame = encoded(&HashMessage::Request(req)).freeze();
    assert_eq!(decode(20, frame.slice(5..)), Err(HashError::UnknownId(20)));
    assert_eq!(
        decode(21, frame.slice(5..52)),
        Err(HashError::ShortHeader(47))
    );
    assert_eq!(
        decode(22, frame.slice(5..)),
        Err(HashError::BadPayloadLength {
            expected: 160,
            actual: 0
        })
    );
    let extended = Bytes::from([&frame[5..], &[0]].concat());
    assert_eq!(
        decode(23, extended),
        Err(HashError::BadPayloadLength {
            expected: 0,
            actual: 1
        })
    );
    // For length four, an implied proof hash must not be present in the frame.
    let extra_hash = Bytes::from([&frame[5..], &[0; 192]].concat());
    assert_eq!(
        decode(22, extra_hash),
        Err(HashError::BadPayloadLength {
            expected: 160,
            actual: 192
        })
    );
    for (offset, value, error) in [
        (40, 0, HashError::InvalidLength(0)),
        (40, 1, HashError::InvalidLength(1)),
        (40, 3, HashError::InvalidLength(3)),
        (40, 1024, HashError::InvalidLength(1024)),
        (
            36,
            5,
            HashError::UnalignedIndex {
                index: 5,
                length: 4,
            },
        ),
        (
            32,
            MAX_TREE_DEPTH,
            HashError::InvalidBaseLayer {
                base_layer: MAX_TREE_DEPTH,
                tree_depth: MAX_TREE_DEPTH,
            },
        ),
        (
            44,
            u32::MAX,
            HashError::InvalidProofLayers {
                proof_layers: u32::MAX,
                max: MAX_TREE_DEPTH - 4,
            },
        ),
    ] {
        let mut payload = frame[5..].to_vec();
        payload[offset..offset + 4].copy_from_slice(&value.to_be_bytes());
        assert_eq!(decode(21, Bytes::from(payload)), Err(error));
    }

    let mut out = BytesMut::from(&b"existing frame"[..]);
    let invalid = HashMessage::Request(HashRequest { length: 1, ..req });
    assert_eq!(encode(&invalid, &mut out), Err(HashError::InvalidLength(1)));
    assert_eq!(&out[..], b"existing frame");
}

#[test]
fn largest_frame_stays_within_bounds() {
    let req = HashRequest {
        base_layer: 0,
        index: u32::MAX - (MAX_REQUEST_HASHES - 1),
        length: MAX_REQUEST_HASHES,
        proof_layers: MAX_TREE_DEPTH - 1,
        ..request()
    };
    assert_eq!(
        req.validate_for_tree(32),
        Err(HashError::InvalidProofLayers {
            proof_layers: MAX_TREE_DEPTH - 1,
            max: 31,
        })
    );
    let message = HashMessage::Hashes(Hashes {
        request: req,
        hashes: Bytes::from(vec![0; 553 * 32]),
    });
    let frame = encoded(&message).freeze();
    assert_eq!(frame.len(), MAX_FRAME_LEN);
    assert_eq!(decode(frame[4], frame.slice(5..)), Ok(message));
}

#[test]
fn responder_validates_geometry_and_availability() {
    let layer = [Id32([1; 32]), Id32([2; 32]), Id32([3; 32])];
    let tree = HashTree::from_layer(2, &layer).unwrap();
    let req = HashRequest {
        pieces_root: tree.pieces_root(),
        base_layer: 2,
        index: 2,
        length: 2,
        proof_layers: 1,
    };
    for invalid in [
        HashRequest {
            pieces_root: Id32::default(),
            ..req
        },
        HashRequest {
            base_layer: 0,
            ..req
        },
        HashRequest { index: 4, ..req },
        HashRequest {
            proof_layers: 2,
            ..req
        },
    ] {
        assert_eq!(tree.respond(invalid), HashMessage::Reject(invalid));
    }
    let valid = response(&tree, req);
    assert_eq!(
        verify(&valid, req.pieces_root, 3).unwrap(),
        vec![layer[2].0, zero_hash(2).0],
    );
    assert_eq!(
        verify(&valid, Id32::default(), 3),
        Err(HashError::RootMismatch)
    );
    assert_eq!(
        verify(
            &response(
                &tree,
                HashRequest {
                    proof_layers: 0,
                    ..req
                }
            ),
            req.pieces_root,
            3
        ),
        Err(HashError::IncompleteProof),
    );
}

#[test]
fn verification_rejects_noncanonical_padding_even_if_the_root_matches() {
    let leaves = [Id32([1; 32]), Id32([2; 32]), Id32([3; 32]), Id32([4; 32])];
    let tree = HashTree::from_layer(0, &leaves).unwrap();
    let req = HashRequest {
        pieces_root: tree.pieces_root(),
        base_layer: 0,
        index: 2,
        length: 2,
        proof_layers: 1,
    };
    assert_eq!(
        verify(&response(&tree, req), req.pieces_root, 3),
        Err(HashError::InvalidPadding)
    );

    let leaves = [Id32([1; 32]); 8];
    let tree = HashTree::from_layer(0, &leaves).unwrap();
    let req = HashRequest {
        pieces_root: tree.pieces_root(),
        index: 4,
        proof_layers: 2,
        ..req
    };
    assert_eq!(
        verify(&response(&tree, req), req.pieces_root, 6),
        Err(HashError::InvalidPadding)
    );
}

#[test]
fn planner_retries_out_of_order_and_discards_lying_peer() {
    let seed = 1;
    let liar = 2;
    let rejecter = 3;
    let silent = 4;
    let timeout = Duration::from_secs(2);
    let now = Instant::now();
    let piece_length = 4 * BLOCK_SIZE;
    let layer: Vec<Id32> = (0..1537u32).map(|i| sha256(&i.to_be_bytes())).collect();
    let tree = HashTree::from_layer(2, &layer).unwrap();
    let mut planner = PieceLayerPlanner::new(
        tree.pieces_root(),
        1536 * u64::from(piece_length) + 1,
        piece_length,
        2,
        timeout,
    )
    .unwrap();

    let first = planner.next_request(liar, now).unwrap();
    let second = planner.next_request(seed, now).unwrap();
    assert_eq!((first.index, second.index), (0, 512));
    assert!(planner.next_request(seed, now).is_none());
    assert!(!planner.on_reject(seed, first, now));
    let wrong_header = HashRequest {
        proof_layers: first.proof_layers - 1,
        ..first
    };
    assert!(
        planner
            .on_hashes(liar, response(&tree, wrong_header), now)
            .is_none()
    );
    assert!(
        planner
            .on_hashes(liar, response(&tree, second), now)
            .is_none()
    );

    let mut tampered = response(&tree, first);
    let mut bytes = tampered.hashes.to_vec();
    bytes[0] ^= 1;
    tampered.hashes = Bytes::from(bytes);
    let job = planner.on_hashes(liar, tampered, now).unwrap();
    assert!(planner.next_request(seed, now).is_none());
    assert!(!planner.on_reject(liar, first, now));
    assert_eq!(
        planner.finish_verification(job.verify(), now),
        Some((liar, Err(HashError::RootMismatch)))
    );
    assert!(planner.next_request(liar, now).is_none());
    assert_eq!(planner.next_request(rejecter, now), Some(first));
    assert!(planner.on_reject(rejecter, first, now));
    assert_eq!(planner.next_request(silent, now), Some(first));

    let job = planner
        .on_hashes(seed, response(&tree, second), now)
        .unwrap();
    assert_eq!(
        planner.finish_verification(job.verify(), now),
        Some((seed, Ok(())))
    );
    assert!(planner.piece_layer().is_none());
    let third = planner.next_request(seed, now).unwrap();
    assert_eq!(third.index, 1024);
    let buffered_job = planner
        .on_hashes(seed, response(&tree, third), now)
        .unwrap();

    let later = now + timeout;
    planner.expire(later);
    assert!(
        planner
            .on_hashes(silent, response(&tree, first), later)
            .is_none()
    );
    assert_eq!(planner.next_request(seed, later), Some(first));
    assert_eq!(planner.next_request(rejecter, later), Some(third));
    let third_again = planner
        .on_hashes(rejecter, response(&tree, third), later)
        .unwrap();
    assert!(
        planner
            .finish_verification(buffered_job.verify(), later)
            .is_none()
    );
    assert_eq!(
        planner.finish_verification(third_again.verify(), later),
        Some((rejecter, Ok(())))
    );

    let last = planner.next_request(seed, later).unwrap();
    assert_eq!((last.index, last.length), (1536, 2));
    for req in [last, first] {
        let job = planner
            .on_hashes(seed, response(&tree, req), later)
            .unwrap();
        assert_eq!(
            planner.finish_verification(job.verify(), later),
            Some((seed, Ok(())))
        );
    }
    assert!(planner.next_request(seed, later).is_none());
    assert_eq!(
        planner.into_piece_layer().unwrap(),
        layer.into_iter().map(|hash| hash.0).collect::<Vec<_>>(),
    );
}

#[test]
fn planner_can_retry_a_single_peer_after_cooldown() {
    let now = Instant::now();
    let timeout = Duration::from_secs(1);
    let mut planner = PieceLayerPlanner::new(
        Id32::default(),
        u64::from(BLOCK_SIZE) + 1,
        BLOCK_SIZE,
        1,
        timeout,
    )
    .unwrap();
    let req = planner.next_request(0, now).unwrap();
    assert!(planner.on_reject(0, req, now));
    assert!(planner.next_request(0, now).is_none());
    assert_eq!(planner.next_request(0, now + timeout), Some(req));

    let single = PieceLayerPlanner::<u8>::new(
        Id32::default(),
        u64::from(BLOCK_SIZE),
        BLOCK_SIZE,
        1,
        timeout,
    )
    .unwrap();
    assert_eq!(single.into_piece_layer(), Some(Vec::new()));
    assert!(matches!(
        PieceLayerPlanner::<u8>::new(Id32::default(), u64::MAX, BLOCK_SIZE, 1, timeout),
        Err(PlannerError::TooManyPieces(_))
    ));
}

proptest! {
    #[test]
    fn proofs_match_independently_built_trees(
        raw_leaves in prop::collection::vec(any::<[u8; 32]>(), 2..257),
        base in any::<u32>(),
        range in any::<u32>(),
        index in any::<u32>(),
        proof in any::<u32>(),
        tamper in any::<usize>(),
    ) {
        let count = raw_leaves.len();
        let leaves: Vec<Id32> = raw_leaves.into_iter().map(Id32).collect();
        let trusted_root = file_root(&leaves);
        let tree = HashTree::from_layer(0, &leaves).unwrap();
        prop_assert_eq!(tree.pieces_root(), trusted_root);
        let depth = count.next_power_of_two().ilog2();
        let mut reference = vec![leaves];
        reference[0].resize(count.next_power_of_two(), Id32::default());
        for level in 0..depth as usize {
            let parents = reference[level].as_chunks::<2>().0.iter()
                .map(|[left, right]| hash_pair(left, right)).collect();
            reference.push(parents);
        }

        let base_layer = base % depth;
        let base_depth = depth - base_layer;
        let range_depth = 1 + range % base_depth;
        let length = 1 << range_depth;
        let position = index % (1 << (base_depth - range_depth));
        let index = position * length;
        let mut req = HashRequest {
            pieces_root: trusted_root,
            base_layer,
            index,
            length,
            proof_layers: proof % base_depth,
        };

        let expected_layer = &reference[base_layer as usize][index as usize..(index + length) as usize];
        let mut expected = expected_layer.to_vec();
        let mut current_position = position;
        for height in base_layer + range_depth..base_layer + req.proof_layers + 1 {
            expected.push(reference[height as usize][(current_position ^ 1) as usize]);
            current_position >>= 1;
        }
        let wire = response(&tree, req);
        let expected_bytes: Vec<_> = expected.iter().flat_map(|hash| hash.0).collect();
        prop_assert_eq!(&wire.hashes[..], expected_bytes.as_slice());

        let layer_count = (count as u64).div_ceil(1 << base_layer);
        if range_depth < base_depth && req.proof_layers < base_depth - 1 {
            prop_assert_eq!(verify(&wire, trusted_root, layer_count), Err(HashError::IncompleteProof));
        }
        req.proof_layers = base_depth - 1;
        let mut full = response(&tree, req);
        prop_assert_eq!(
            verify(&full, trusted_root, layer_count).unwrap(),
            expected_layer.iter().map(|hash| hash.0).collect::<Vec<_>>()
        );
        let mut altered = full.hashes.to_vec();
        let byte = tamper % altered.len();
        altered[byte] ^= 1;
        full.hashes = Bytes::from(altered);
        let result = verify(&full, trusted_root, layer_count);
        prop_assert!(matches!(result, Err(HashError::RootMismatch | HashError::InvalidPadding)));
    }

    #[test]
    fn messages_round_trip(
        root in any::<[u8; 32]>(),
        layer in 0u32..15,
        start in any::<u32>(),
        shift in 1u32..=9,
        proof in 0u32..MAX_TREE_DEPTH,
        fill in any::<u8>(),
    ) {
        let length = 1 << shift;
        let req = HashRequest {
            pieces_root: Id32(root),
            base_layer: layer,
            index: start & !(length - 1),
            length,
            proof_layers: proof % (MAX_TREE_DEPTH - layer),
        };
        for msg in [
            HashMessage::Request(req),
            HashMessage::Hashes(Hashes { request: req, hashes: Bytes::from(vec![fill; req.hashes_len()]) }),
            HashMessage::Reject(req),
        ] {
            let frame = encoded(&msg).freeze();
            prop_assert_eq!(decode(frame[4], frame.slice(5..)), Ok(msg));
        }
    }

    #[test]
    fn decoder_never_panics(
        id in prop_oneof![Just(HASH_REQUEST), Just(HASHES), Just(HASH_REJECT), any::<u8>()],
        payload in prop::collection::vec(any::<u8>(), 0..MAX_FRAME_LEN),
    ) {
        let _ = decode(id, Bytes::from(payload));
    }
}
