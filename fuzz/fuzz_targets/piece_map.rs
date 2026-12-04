#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use nt_api::snapshot::PieceMap;

fuzz_target!(|input: &[u8]| {
    if let Ok(map) = serde_json::from_slice::<PieceMap>(input) {
        assert!(map.packed.len() <= 512 * 1024);
        assert_eq!(map.packed.len(), map.piece_count.div_ceil(4) as usize);
        let last_pieces = map.piece_count % 4;
        if last_pieces != 0 {
            assert_eq!(map.packed.last().unwrap() >> (2 * last_pieces), 0);
        }
    }
});
