#![no_main]
#![forbid(unsafe_code)]

use std::collections::HashSet;

use libfuzzer_sys::fuzz_target;

#[allow(dead_code)]
#[path = "../../crates/nt-session/src/parts_index.rs"]
mod parts_index;

fuzz_target!(|input: &[u8]| {
    let Some((count, data)) = input.split_first_chunk::<4>() else {
        return;
    };
    let piece_count = u32::from_le_bytes(*count);
    let (records, tail) = data.as_chunks::<4>();
    let mut seen = HashSet::new();
    let valid = records.iter().all(|record| {
        let piece = u32::from_le_bytes(*record);
        piece < piece_count && seen.insert(piece)
    });
    let decoded = parts_index::decode(data, piece_count);
    assert_eq!(decoded.is_some(), valid);
    if let Some(index) = decoded {
        let valid_len = data.len() - tail.len();
        assert_eq!(index.valid_len, valid_len);
        assert_eq!(index.slots.len(), records.len());
        let mut encoded = vec![0; valid_len];
        let (encoded_records, _) = encoded.as_chunks_mut::<4>();
        for (piece, slot) in index.slots {
            encoded_records[slot as usize] = piece.to_le_bytes();
        }
        assert_eq!(encoded, data[..valid_len]);
    }
});
