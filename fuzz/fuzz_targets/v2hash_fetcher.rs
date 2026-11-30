#![no_main]
#![forbid(unsafe_code)]

use std::sync::LazyLock;

use libfuzzer_sys::fuzz_target;
use nt_wire::bytes::Bytes;
use nt_wire::v2hash::{FetchConfig, FetchEvent, HashMessage, HashTree, PieceLayerFetcher, decode};

mod v2hash_fixture;

use v2hash_fixture::{PIECE_LAYERS, PIECE_LENGTH, START, fixture_trees};

static TREES: LazyLock<[HashTree; PIECE_LAYERS.len()]> = LazyLock::new(fixture_trees);

fuzz_target!(init: {
    let _ = LazyLock::force(&START);
    let _ = LazyLock::force(&TREES);
}, |data: &[u8]| {
    let Some(([connection, id], payload)) = data.split_first_chunk::<2>() else {
        return;
    };
    let Ok(reply) = decode(*id, Bytes::copy_from_slice(payload)) else {
        return;
    };

    let peer = usize::from(*connection) % PIECE_LAYERS.len();
    let now = *START;
    let files = TREES.iter().zip(PIECE_LAYERS).enumerate().map(|(file, (tree, layer))| {
        let length = layer.len() as u64 * u64::from(PIECE_LENGTH);
        (file, tree.pieces_root(), length)
    });
    let config = FetchConfig {
        max_outstanding: PIECE_LAYERS.len(),
        max_per_peer: 1,
        ..FetchConfig::default()
    };
    let mut fetcher = PieceLayerFetcher::new(PIECE_LENGTH, files, config).expect("valid fixture");
    let requests: [_; PIECE_LAYERS.len()] = std::array::from_fn(|peer| {
        fetcher.register_peer(peer, true);
        fetcher.next_request(peer, now).expect("one pending request per file")
    });
    let request = requests[peer];

    match reply {
        HashMessage::Request(_) => {}
        HashMessage::Reject(reject) => {
            let matched = fetcher.on_reject(peer, reject, now);
            assert_eq!(matched, reject == request);
            if matched {
                assert!(fetcher.next_request(peer, now).is_none());
                let retry_peer = PIECE_LAYERS.len();
                fetcher.register_peer(retry_peer, true);
                assert_eq!(fetcher.next_request(retry_peer, now), Some(request));
            }
        }
        HashMessage::Hashes(hashes) => {
            let matched = hashes.request == request;
            let authentic =
                matched && TREES[peer].respond(request) == HashMessage::Hashes(hashes.clone());
            let job = fetcher.on_hashes(peer, hashes, now);
            assert_eq!(job.is_some(), matched);
            if let Some(job) = job {
                // Run the worker's pure verification step synchronously and return its ticket.
                let events = fetcher.on_verified(job.verify(), now);
                let expected = if authentic {
                    FetchEvent::LayerComplete {
                        file: peer,
                        piece_layer: PIECE_LAYERS[peer].iter().map(|hash| hash.0).collect(),
                    }
                } else {
                    FetchEvent::PeerMisbehaved { peer }
                };
                assert_eq!(events, [expected]);
            }
        }
    }
    assert!(!fetcher.is_complete());
});
