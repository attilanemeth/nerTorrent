#![allow(clippy::unwrap_used)]

use proptest::{
    prelude::*,
    test_runner::{RngAlgorithm, RngSeed},
};

use super::*;
use crate::v2hash::{HASH_REQUEST, HashMessage, MAX_FRAME_LEN, MAX_REQUEST_HASHES, decode};

const SECOND: Duration = Duration::from_secs(1);
const LAST_MS: Duration = Duration::from_millis(999);

fn request_payload(request: HashRequest) -> Bytes {
    let mut frame = BytesMut::new();
    write_header(&request, HASH_REQUEST, 0, &mut frame);
    frame.freeze().slice(5..)
}

fn fixture(quota: NonZeroU32) -> (HashServer, HashRequest) {
    let tree = HashTree::from_layer(1, &[Id32([0x52; 32]); 513]).unwrap();
    let request = HashRequest {
        pieces_root: tree.pieces_root(),
        base_layer: 1,
        index: 0,
        length: MAX_REQUEST_HASHES,
        proof_layers: 9,
    };
    let mut server = HashServer::new(quota);
    server.insert_tree(tree);
    (server, request)
}

fn assert_response(frame: Bytes, expected: HashRequest, serves: bool) {
    assert!(frame.len() <= MAX_FRAME_LEN);
    assert_eq!(
        u32::from_be_bytes(*frame.first_chunk::<4>().unwrap()) as usize,
        frame.len() - 4,
    );
    match decode(frame[4], frame.slice(5..)).unwrap() {
        HashMessage::Hashes(hashes) => {
            assert!(serves);
            assert_eq!(hashes.request, expected);
            assert_eq!(hashes.hashes.len(), expected.hashes_len());
        }
        HashMessage::Reject(request) => {
            assert!(!serves);
            assert_eq!(request, expected);
        }
        HashMessage::Request(_) => panic!("server returned a request"),
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 64,
        rng_seed: RngSeed::Fixed(0x52_5e7de),
        rng_algorithm: RngAlgorithm::ChaCha,
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn flood_respects_independent_fixed_windows(
        quota in 1u32..=32,
        excess in 1u32..=48,
        offset_ms in 1u64..=998,
    ) {
        let (server, request) = fixture(NonZeroU32::new(quota).unwrap());
        let payload = request_payload(request);
        let mut a = HashServePeer::default();
        let mut b = HashServePeer::default();
        let start = Instant::now();
        let offset = Duration::from_millis(offset_ms);
        for window in 0..3 {
            let now = start + SECOND * window;
            // Stagger first requests so A refills while B's old window is still exhausted.
            let first = server.on_request(&mut a, payload.clone(), now).unwrap();
            assert_response(first, request, true);
            if window > 0 {
                let before_b_refill = server.on_request(&mut b, payload.clone(), now).unwrap();
                assert_response(before_b_refill, request, false);
            }
            for nth in 0..quota + excess {
                let reply = server.on_request(&mut b, payload.clone(), now + offset).unwrap();
                assert_response(reply, request, nth < quota);
            }
            for nth in 1..quota + excess {
                let reply = server.on_request(&mut a, payload.clone(), now + LAST_MS).unwrap();
                assert_response(reply, request, nth < quota);
            }
        }
    }

    #[test]
    fn malformed_requests_are_dropped_or_rejected(
        short in 0usize..HEADER_LEN,
        extra in prop::collection::vec(any::<u8>(), 1..=96),
        garbage in prop::collection::vec(any::<u8>(), 0..=96),
        invalid_length in prop::sample::select(vec![0, 1, 3, 511, 513, u32::MAX]),
        unaligned in 1u32..MAX_REQUEST_HASHES,
        base_layer in MAX_TREE_DEPTH..=u32::MAX,
        proof_layers in MAX_TREE_DEPTH..=u32::MAX,
    ) {
        let (server, request) = fixture(NonZeroU32::new(4).unwrap());
        let now = Instant::now();
        let mut peer = HashServePeer::default();
        let payload = request_payload(request);
        let oversized = [payload.as_ref(), &extra].concat();
        for malformed in [
            payload.slice(..short),
            Bytes::from(oversized),
            request_payload(HashRequest { length: invalid_length, ..request }),
            request_payload(HashRequest { index: unaligned, ..request }),
            request_payload(HashRequest { base_layer, ..request }),
            request_payload(HashRequest { proof_layers, ..request }),
        ] {
            prop_assert!(server.on_request(&mut peer, malformed, now).is_err());
        }
        // These headers are legal on the wire, but cannot be served for this tree.
        for unservable in [
            HashRequest { index: 1024, ..request },
            HashRequest { base_layer: 0, ..request },
            HashRequest { proof_layers: 10, ..request },
        ] {
            let reply = server.on_request(&mut peer, request_payload(unservable), now).unwrap();
            assert_response(reply, unservable, false);
        }
        let reply = server.on_request(&mut peer, payload, now).unwrap();
        assert_response(reply, request, true);

        let garbage = Bytes::from(garbage);
        if let Ok(reply) = server.on_request(&mut peer, garbage.clone(), now + SECOND) {
            let Ok(HashMessage::Request(header)) = decode(HASH_REQUEST, garbage) else {
                panic!("server accepted a payload the hash codec rejected");
            };
            assert_response(reply, header, false);
        }
    }
}
