#![no_main]
#![forbid(unsafe_code)]

use std::sync::LazyLock;
use std::time::Instant;

use libfuzzer_sys::fuzz_target;
use nt_core::Id32;
use nt_wire::bytes::{Bytes, BytesMut};
use nt_wire::v2hash::{
    HASH_REJECT, HASH_REQUEST, HASHES, HashServePeer, HashServer, HashTree, decode,
};

static SERVER: LazyLock<(Id32, HashServer)> = LazyLock::new(|| {
    let tree = HashTree::from_layer(0, &[Id32([7; 32]); 35]).unwrap();
    let root = tree.pieces_root();
    let mut server = HashServer::default();
    server.insert_tree(tree);
    (root, server)
});

fuzz_target!(|data: &[u8]| {
    let payload = Bytes::copy_from_slice(data);
    for id in [HASH_REQUEST, HASHES, HASH_REJECT] {
        let _ = decode(id, payload.clone());
    }
    let (root, server) = &*SERVER;
    let now = Instant::now();
    let mut peer = HashServePeer::default();
    let _ = server.on_request(&mut peer, payload, now);
    // Match the cached root so mutations of the remaining fields reach the tree checks.
    if let Some(fields) = data.get(32..) {
        let mut payload = BytesMut::from(root.as_bytes().as_slice());
        payload.extend_from_slice(fields);
        let _ = server.on_request(&mut peer, payload.freeze(), now);
    }
});
