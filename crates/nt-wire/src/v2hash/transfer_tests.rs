use std::time::{Duration, Instant};

use proptest::prelude::*;

use super::*;

fn response(tree: &HashTree, request: HashRequest) -> Hashes {
    let HashMessage::Hashes(response) = tree.respond(request) else {
        panic!("expected a hashes response");
    };
    response
}

#[test]
fn serving_quota_is_per_connection_and_recovers_at_window_end() {
    let tree = HashTree::from_layer(2, &[Id32([1; 32]), Id32([2; 32]), Id32([3; 32])]).unwrap();
    let req = HashRequest {
        pieces_root: tree.pieces_root(),
        base_layer: 2,
        index: 0,
        length: 4,
        proof_layers: 1,
    };
    let mut server = HashServer::new(std::num::NonZeroU32::MIN);
    server.insert_tree(tree);
    let mut a = HashServePeer::default();
    let mut b = HashServePeer::default();
    let now = Instant::now();
    let id = |frame: Bytes| frame[4];
    assert_eq!(id(server.respond(&mut a, req, now).unwrap()), HASHES);
    assert_eq!(id(server.respond(&mut b, req, now).unwrap()), HASHES);
    assert_eq!(
        id(server
            .respond(&mut a, req, now + Duration::from_millis(999))
            .unwrap()),
        HASH_REJECT
    );
    assert_eq!(
        id(server
            .respond(&mut a, req, now + Duration::from_secs(1))
            .unwrap()),
        HASHES
    );
}

#[test]
fn fetcher_ignores_stale_jobs_and_retries_disconnected_peers() {
    let tree = HashTree::from_layer(0, &[Id32([1; 32]), Id32([2; 32])]).unwrap();
    let now = Instant::now();
    let config = FetchConfig {
        max_outstanding: 1,
        max_per_peer: 1,
        timeout: Duration::from_secs(1),
        ..FetchConfig::default()
    };
    let mut fetcher = PieceLayerFetcher::new(
        BLOCK_SIZE,
        [(0, tree.pieces_root(), 2 * u64::from(BLOCK_SIZE))],
        config,
    )
    .unwrap();
    fetcher.register_peer(10, true);
    fetcher.register_peer(11, true);
    let req = fetcher.next_request(10, now).unwrap();
    fetcher.on_peer_gone(10);
    assert_eq!(fetcher.next_request(11, now), Some(req));
    let stale = fetcher.on_hashes(11, response(&tree, req), now).unwrap();

    let later = now + config.timeout;
    assert_eq!(fetcher.next_request(11, later), Some(req));
    let current = fetcher.on_hashes(11, response(&tree, req), later).unwrap();
    fetcher.on_peer_gone(11);
    assert!(fetcher.on_verified(stale.verify(), later).is_empty());
    assert_eq!(
        fetcher.on_verified(current.verify(), later),
        [FetchEvent::LayerComplete {
            file: 0,
            piece_layer: vec![[1; 32], [2; 32]],
        }]
    );
    assert!(fetcher.is_complete());
}

#[test]
fn fetcher_jobs_only_retain_the_charged_hash_bytes() {
    let tree = HashTree::from_layer(0, &[Id32([1; 32]), Id32([2; 32])]).unwrap();
    let now = Instant::now();
    let mut fetcher = PieceLayerFetcher::new(
        BLOCK_SIZE,
        [(0, tree.pieces_root(), 2 * u64::from(BLOCK_SIZE))],
        FetchConfig::default(),
    )
    .unwrap();
    fetcher.register_peer(1, true);
    let request = fetcher.next_request(1, now).unwrap();
    let slab = Bytes::from(vec![0; 256 * 1024]);
    let response = Hashes {
        request,
        hashes: slab.slice(..request.hashes_len()),
    };
    assert!(!slab.is_unique());
    let job = fetcher.on_hashes(1, response, now).unwrap();
    assert_eq!(job.payload_len(), 64);
    assert!(slab.is_unique());
}

#[test]
fn fetcher_checks_aggregate_budget_and_shared_root_geometry() {
    let root = Id32([9; 32]);
    let piece = u64::from(BLOCK_SIZE);
    let config = FetchConfig {
        max_layer_hashes: 3,
        ..FetchConfig::default()
    };
    assert_eq!(
        PieceLayerFetcher::<u8>::new(
            BLOCK_SIZE,
            [(0, root, 2 * piece), (1, root, 2 * piece)],
            config
        )
        .unwrap_err(),
        FetchError::Plan(PlannerError::TooManyPieces(4))
    );
    assert_eq!(
        PieceLayerFetcher::<u8>::new(
            BLOCK_SIZE,
            [(0, root, 2 * piece), (1, root, 3 * piece)],
            FetchConfig::default(),
        )
        .unwrap_err(),
        FetchError::ConflictingRoot(root)
    );
}

proptest! {
    #[test]
    fn server_validates_wire_geometry_and_bounds_response(
        length in prop_oneof![any::<u32>(), (0u32..=10).prop_map(|n| 1 << n)],
        index_factor in 0u32..=40,
        jitter in 0u32..=1,
        base_layer in 0u32..=9,
        proof_layers in 0u32..=52,
        known_root in any::<bool>(),
    ) {
        let tree = HashTree::from_layer(2, &[Id32([7; 32]); 35]).unwrap();
        let mut server = HashServer::default();
        let request = HashRequest {
            pieces_root: if known_root { tree.pieces_root() } else { Id32::default() },
            base_layer,
            index: index_factor.saturating_mul(length).saturating_add(jitter),
            length,
            proof_layers,
        };
        server.insert_tree(tree);
        let mut payload = BytesMut::new();
        write_header(&request, HASH_REQUEST, 0, &mut payload);
        let reply = server.on_request(
            &mut HashServePeer::default(), payload.freeze().slice(5..), Instant::now(),
        );

        let structurally_valid = base_layer < MAX_TREE_DEPTH
            && (2..=512).contains(&length) && length.is_power_of_two()
            && request.index.is_multiple_of(length)
            && u64::from(request.index) + u64::from(length) <= 1 << (MAX_TREE_DEPTH - base_layer)
            && proof_layers < MAX_TREE_DEPTH - base_layer;
        if !structurally_valid {
            prop_assert!(reply.is_err());
        } else {
            let reply = reply.unwrap();
            prop_assert!(reply.len() <= MAX_FRAME_LEN);
            let plausible = known_root && (2..8).contains(&base_layer)
                && u64::from(request.index) + u64::from(length) <= 1 << (8 - base_layer)
                && proof_layers < 8 - base_layer;
            let msg = decode(reply[4], reply.slice(5..)).unwrap();
            if plausible {
                let HashMessage::Hashes(response) = msg else {
                    return Err(TestCaseError::fail("expected hashes for a valid request"));
                };
                prop_assert_eq!(response.request, request);
                prop_assert_eq!(response.hashes.len(), request.hashes_len());
            } else {
                prop_assert_eq!(msg, HashMessage::Reject(request));
            }
        }
    }
}
