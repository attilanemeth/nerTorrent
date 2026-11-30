#![no_main]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "../../crates/nt-session/src/v2.rs"]
mod v2;

use std::{collections::BTreeMap, sync::LazyLock};

use libfuzzer_sys::fuzz_target;
use nt_bencode::OwnedValue as V;
use nt_core::{BLOCK_SIZE, Id32};
use nt_metainfo::merkle::file_root_from_layer;

static INFO: LazyLock<(Vec<u8>, Id32)> = LazyLock::new(|| {
    let root = file_root_from_layer(&[Id32([1; 32]), Id32([2; 32])], BLOCK_SIZE)
        .expect("valid two-piece layer");
    let info = V::dict()
        .with("name", "payload")
        .with("meta version", 2)
        .with("piece length", i64::from(BLOCK_SIZE))
        .with(
            "file tree",
            V::dict().with(
                "payload",
                V::dict().with(
                    "",
                    V::dict()
                        .with("length", i64::from(BLOCK_SIZE) + 1)
                        .with("pieces root", root.as_bytes().as_slice()),
                ),
            ),
        )
        .to_bytes();
    (info, root)
});

fuzz_target!(|data: &[u8]| {
    let (info, root) = &*INFO;
    if let Ok(meta) = v2::rebuild_with_layers(info, data)
        && let Some(layer) = meta.piece_layer(0)
    {
        let layers = BTreeMap::from([(*root, layer.iter().map(|hash| hash.0).collect())]);
        let encoded = v2::encode_layers(&layers);
        let round_trip = v2::rebuild_with_layers(info, &encoded).expect("own layer must decode");
        assert_eq!(round_trip.info_hash, meta.info_hash);
        assert_eq!(round_trip.piece_layer(0), Some(layer));
    }
});
