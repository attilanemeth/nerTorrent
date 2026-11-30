#![allow(clippy::unwrap_used)]

use bytes::Bytes;
use nt_core::BLOCK_SIZE;
use proptest::{
    prelude::*,
    test_runner::{RngAlgorithm, RngSeed},
};

use super::*;
use crate::v2hash::{HashMessage, HashTree};

mod swarm;

use swarm::{Behaviour, Swarm, TIMEOUT};

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 64,
        rng_seed: RngSeed::Fixed(0x52_f37c4),
        rng_algorithm: RngAlgorithm::ChaCha,
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn honest_servers_reconstruct_random_file_trees(
        base_layer in 0u32..=4,
        trim in prop_oneof![Just(0), 1..=(BLOCK_SIZE << 4)],
        seed in any::<[u8; Id32::LEN]>(),
        exact_power in 1u32..=10,
        odd in 1u32..=600,
        extras in prop::collection::vec(0u32..=1025, 0..=3),
        peers in 1usize..=16,
        global in 1usize..=8,
        per_peer in 1usize..=4,
    ) {
        let mut widths = vec![0, 1, 1 << exact_power, 2 * odd + 1];
        widths.extend(extras);
        let mut swarm = Swarm::new(&widths, base_layer, trim, seed, &vec![Behaviour::Honest; peers], global, per_peer);
        for peer in 0..peers {
            swarm.connect(peer);
        }
        swarm.finish(Instant::now());
    }

    #[test]
    fn one_honest_peer_completes_with_adversaries(
        base_layer in 0u32..=4,
        trim in 0..=(BLOCK_SIZE << 4),
        mask in any::<[u8; Id32::LEN]>(),
        width in 513u32..=1100,
        extra in 2u32..=32,
        attacks in prop::collection::vec(prop::sample::select(Behaviour::ADVERSARIAL.to_vec()), 0..=15),
        honest_slot in 0usize..16,
        delay_honest in any::<bool>(),
        global in 1usize..=8,
        per_peer in 1usize..=4,
    ) {
        let mut behaviours = attacks;
        let honest = honest_slot % (behaviours.len() + 1);
        behaviours.insert(honest, Behaviour::Honest);
        let mut swarm = Swarm::new(&[width, 1, extra], base_layer, trim, mask, &behaviours, global, per_peer);
        for peer in 0..behaviours.len() {
            if peer != honest {
                swarm.connect(peer);
            }
        }
        let start = Instant::now();
        // Some cases start without the honest connection to check safety independently.
        let delay = if delay_honest { behaviours.len() as u32 } else { 0 };
        for round in 0..delay {
            swarm.run_round(round as usize, start + round * TIMEOUT);
            prop_assert!(!swarm.has_completion());
        }
        swarm.connect(honest);
        swarm.finish(start + delay * TIMEOUT);
    }
}

#[test]
fn every_fault_recovers_when_it_gets_the_only_request_slot() {
    for behaviour in Behaviour::ADVERSARIAL {
        let mut swarm = Swarm::new(
            &[513],
            1,
            13,
            [42; 32],
            &[behaviour, Behaviour::Honest],
            1,
            1,
        );
        swarm.connect(0);
        swarm.connect(1);
        let start = Instant::now();
        swarm.run_round(0, start);
        assert!(!swarm.has_completion(), "{behaviour:?}");
        assert_eq!(
            swarm.is_banned(0),
            matches!(
                behaviour,
                Behaviour::WrongHashes | Behaviour::WrongProof | Behaviour::Duplicate
            ),
        );
        swarm.finish(start + TIMEOUT);
    }
}

#[test]
#[ignore = "large multi-file transfer with the full 16-peer swarm"]
fn large_adversarial_swarm() {
    let mut behaviours = Behaviour::ADVERSARIAL.to_vec();
    behaviours.extend(Behaviour::ADVERSARIAL[..6].iter().copied());
    behaviours.push(Behaviour::Honest);
    let mut swarm = Swarm::new(
        &[16_385, 4096, 1025, 513, 1],
        4,
        37,
        [52; 32],
        &behaviours,
        8,
        4,
    );
    for peer in 0..behaviours.len() {
        swarm.connect(peer);
    }
    swarm.finish(Instant::now());
}

#[test]
fn failed_proof_bans_the_key_even_if_the_connection_is_closed() {
    let hashes = [Id32([1; 32]), Id32([2; 32])];
    let tree = HashTree::from_layer(0, &hashes).unwrap();
    for disconnect_first in [false, true] {
        let mut fetcher = PieceLayerFetcher::new(
            BLOCK_SIZE,
            [(0, tree.pieces_root(), 2 * u64::from(BLOCK_SIZE))],
            FetchConfig {
                max_outstanding: 1,
                max_per_peer: 1,
                timeout: TIMEOUT,
                ..FetchConfig::default()
            },
        )
        .unwrap();
        let start = Instant::now();
        fetcher.register_peer(0, true);
        let request = fetcher.next_request(0, start).unwrap();
        let HashMessage::Hashes(honest) = tree.respond(request) else {
            panic!("expected a proof");
        };
        let forged = Hashes {
            request,
            hashes: Bytes::from_static(&[0; 2 * Id32::LEN]),
        };
        let job = fetcher.on_hashes(0, forged, start).unwrap();
        if disconnect_first {
            fetcher.on_peer_gone(0);
        }
        assert_eq!(
            fetcher.on_verified(job.verify(), start),
            [FetchEvent::PeerMisbehaved { peer: 0 }],
        );
        if !disconnect_first {
            fetcher.on_peer_gone(0);
        }
        let later = start + 2 * TIMEOUT;
        fetcher.register_peer(0, true);
        assert!(
            fetcher.next_request(0, later).is_none(),
            "disconnect_first={disconnect_first}"
        );
        assert!(fetcher.on_hashes(0, honest.clone(), later).is_none());

        fetcher.register_peer(1, true);
        assert_eq!(fetcher.next_request(1, later), Some(request));
        let job = fetcher.on_hashes(1, honest, later).unwrap();
        assert_eq!(
            fetcher.on_verified(job.verify(), later),
            [FetchEvent::LayerComplete {
                file: 0,
                piece_layer: hashes.map(|hash| hash.0).into()
            }],
        );
    }
}
