#![allow(clippy::unwrap_used)]

use std::{sync::mpsc::sync_channel, time::Instant};

use nt_core::BLOCK_SIZE;
use nt_metainfo::merkle;
use nt_wire::v2hash::{FetchConfig, FetchEvent, HashMessage, Hashes, PieceLayerFetcher};
use proptest::{
    prelude::*,
    test_runner::{RngAlgorithm, RngSeed},
};

use super::*;

#[test]
fn hybrid_job_checks_both_hashes_and_excludes_padding_from_merkle_leaves() {
    let block = BLOCK_SIZE as usize;
    let real = block + 123;
    let mut data = vec![0x5a; real];
    let piece_length = 4 * BLOCK_SIZE;
    let leaves: Vec<_> = data.chunks(block).map(sha256).collect();
    let root = merkle::piece_hash(&leaves, 2).unwrap();
    let piece =
        crate::v2::FileVerifier::from_verified_layer(real as u64, piece_length, Some(root), None)
            .unwrap()
            .piece(0)
            .unwrap();
    data.resize(piece_length as usize, 0);
    let good = Bytes::from(data.clone());
    data[block] ^= 1;
    let changed = Bytes::from(data);
    let v1 = crate::sha1(&good);
    let changed_v1 = crate::sha1(&changed);
    let pool = crate::HasherPool::new(1, 1);

    for (data, expected_v1, verdict) in [
        (&good, v1, (true, true)),
        (&changed, changed_v1, (true, false)),
        (&good, changed_v1, (false, true)),
        (&changed, v1, (false, false)),
    ] {
        let blocks = (0..data.len())
            .step_by(block)
            .map(|start| data.slice(start..start + block))
            .collect();
        for input in [vec![data.clone()], blocks] {
            let (tx, rx) = sync_channel(1);
            let job = VerificationJob::hybrid_piece(piece, input, expected_v1, move |v1, v2| {
                tx.send((v1, v2)).unwrap();
            });
            assert_eq!(job.queued_bytes(), data.len());
            pool.try_submit_v2(job).unwrap();
            assert_eq!(
                rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap(),
                verdict
            );
        }
    }
}

fn run_tree_job(base: u32, layer: Vec<Id32>) -> HashTree {
    let expected_bytes = layer.capacity() * Id32::LEN;
    let (tx, rx) = sync_channel(1);
    let work =
        VerificationJob::build_hash_tree(base, layer, move |result| tx.send(result).unwrap());
    assert_eq!(work.queued_bytes(), expected_bytes);
    work.run();
    rx.try_recv().unwrap().unwrap()
}

fn run_layer_job(job: v2hash::VerificationJob) -> v2hash::VerificationResult {
    let payload_bytes = job.payload_len();
    let (tx, rx) = sync_channel(1);
    let work = VerificationJob::piece_layer(job, move |result| tx.send(result).unwrap());
    assert_eq!(work.queued_bytes(), payload_bytes);
    work.run();
    rx.try_recv().unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 48,
        rng_seed: RngSeed::Fixed(0x52_1055),
        rng_algorithm: RngAlgorithm::ChaCha,
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn tree_and_proof_jobs_preserve_byte_charges_and_verdicts(
        width in 513u32..=1025,
        base in 0u32..=4,
        tail in 1u64..=u64::from(BLOCK_SIZE),
        salt in any::<u32>(),
        mask in 1u8..=u8::MAX,
        corrupt_uncle in any::<bool>(),
    ) {
        let piece_length = BLOCK_SIZE << base;
        let file_length = u64::from(width - 1) * u64::from(piece_length) + tail;
        let mut layer = Vec::with_capacity(width as usize + 128);
        for index in 0..width {
            let input = (u64::from(salt) << u32::BITS) | u64::from(index);
            layer.push(merkle::sha256(&input.to_be_bytes()));
        }
        let root = merkle::file_root_from_layer(&layer, piece_length).unwrap();
        let expected = layer.clone();
        let tree = run_tree_job(base, layer);
        prop_assert_eq!(tree.pieces_root(), root);

        let mut fetcher = PieceLayerFetcher::new(
            piece_length, [(0, root, file_length)], FetchConfig::default(),
        ).unwrap();
        let now = Instant::now();
        fetcher.register_peer(0, true);
        fetcher.register_peer(1, true);
        let request = fetcher.next_request(0, now).unwrap();
        let HashMessage::Hashes(honest) = tree.respond(request) else {
            panic!("the tree job produced a cache that cannot serve the requested range");
        };
        let mut hashes = honest.hashes.to_vec();
        let offset = if corrupt_uncle { request.length as usize * Id32::LEN } else { 0 };
        hashes[offset] ^= mask;
        let forged = Hashes { request, hashes: hashes.into() };
        prop_assert!(v2hash::verify(&forged, root, u64::from(width)).is_err());
        let job = fetcher.on_hashes(0, forged, now).unwrap();
        prop_assert_eq!(
            fetcher.on_verified(run_layer_job(job), now),
            [FetchEvent::PeerMisbehaved { peer: 0 }],
        );
        prop_assert!(fetcher.next_request(0, now).is_none());
        prop_assert!(!fetcher.is_complete());

        prop_assert_eq!(fetcher.next_request(1, now), Some(request));
        let job = fetcher.on_hashes(1, honest, now).unwrap();
        let mut events = fetcher.on_verified(run_layer_job(job), now);
        for _ in 1..width.div_ceil(v2hash::MAX_REQUEST_HASHES) {
            let request = fetcher.next_request(1, now).unwrap();
            let HashMessage::Hashes(response) = tree.respond(request) else {
                panic!("cache rejected a planned request");
            };
            let job = fetcher.on_hashes(1, response, now).unwrap();
            events.extend(fetcher.on_verified(run_layer_job(job), now));
        }
        prop_assert_eq!(
            events,
            [FetchEvent::LayerComplete {
                file: 0, piece_layer: expected.into_iter().map(|hash| hash.0).collect(),
            }],
        );
        prop_assert!(fetcher.is_complete());
    }
}
