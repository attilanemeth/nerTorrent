#![no_main]
#![forbid(unsafe_code)]

use std::sync::LazyLock;

use libfuzzer_sys::fuzz_target;
use nt_core::Id32;
use nt_wire::bytes::{Buf, Bytes, BytesMut};
use nt_wire::v2hash::{
    HASH_REQUEST, HashMessage, HashServePeer, HashServer, MAX_FRAME_LEN, decode, verify,
};

mod v2hash_fixture;

use v2hash_fixture::{BASE_LAYER, PIECE_LAYERS, START, fixture_trees};

static SERVER: LazyLock<(HashServer, [Id32; PIECE_LAYERS.len()])> = LazyLock::new(|| {
    let mut server = HashServer::default();
    let mut roots = [Id32::default(); PIECE_LAYERS.len()];
    for (root, tree) in roots.iter_mut().zip(fixture_trees()) {
        *root = tree.pieces_root();
        server.insert_tree(tree);
    }
    (server, roots)
});

fn serve(payload: Bytes) {
    let (server, roots) = &*SERVER;
    let reply = server.on_request(&mut HashServePeer::default(), payload.clone(), *START);
    let request = match decode(HASH_REQUEST, payload) {
        Ok(HashMessage::Request(request)) => request,
        Err(error) => {
            assert_eq!(reply, Err(error));
            return;
        }
        Ok(_) => panic!("expected a decoded hash request"),
    };

    let mut frame = reply.expect("a decoded request must get a response");
    assert!((5..=MAX_FRAME_LEN).contains(&frame.len()));
    let length = frame.get_u32() as usize;
    assert_eq!(length, frame.remaining());
    let id = frame.get_u8();
    let response = decode(id, frame).expect("server response must decode");

    let available_layer = roots.iter().zip(PIECE_LAYERS).find_map(|(root, layer)| {
        let depth = BASE_LAYER + layer.len().next_power_of_two().ilog2();
        (*root == request.pieces_root
            && request.base_layer >= BASE_LAYER
            && request.validate_for_tree(depth).is_ok())
        .then_some((depth, layer.len()))
    });
    if let Some((depth, pieces)) = available_layer {
        let HashMessage::Hashes(hashes) = response else {
            panic!("expected hashes from the cached layer");
        };
        assert_eq!(hashes.request, request);
        if request.base_layer + request.length.ilog2() + request.uncle_count() == depth {
            let width = pieces.div_ceil(1 << (request.base_layer - BASE_LAYER));
            assert!(verify(&hashes, request.pieces_root, width as u64).is_ok());
        }
    } else {
        assert_eq!(response, HashMessage::Reject(request));
    }
}

fuzz_target!(init: {
    let _ = LazyLock::force(&START);
    let _ = LazyLock::force(&SERVER);
}, |data: &[u8]| {
    serve(Bytes::copy_from_slice(data));

    // Also exercise the same unmodified geometry and trailing bytes with known roots.
    if let Some(fields) = data.get(Id32::LEN..) {
        for root in &SERVER.1 {
            let mut payload = BytesMut::from(root.as_bytes().as_slice());
            payload.extend_from_slice(fields);
            serve(payload.freeze());
        }
    }
});
