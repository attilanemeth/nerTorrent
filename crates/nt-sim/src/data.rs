//! Synthetic torrent content: every byte is a pure function of `(seed, piece, position)`,
//! so no file data has to be stored and the "hash" of a piece is a cheap checksum.

fn mix(seed: u64, piece: u32, word: u64) -> u64 {
    let mut z = seed ^ (u64::from(piece) << 40) ^ word.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Fills `out` with the content of `piece` starting at byte `offset` (a multiple of 8).
pub(crate) fn fill(seed: u64, piece: u32, offset: u32, out: &mut [u8]) {
    debug_assert!(offset.is_multiple_of(8));
    let mut word = u64::from(offset) / 8;
    let (chunks, rem) = out.as_chunks_mut::<8>();
    for c in chunks {
        *c = mix(seed, piece, word).to_le_bytes();
        word += 1;
    }
    if !rem.is_empty() {
        let w = mix(seed, piece, word).to_le_bytes();
        rem.copy_from_slice(&w[..rem.len()]);
    }
}

/// Cheap 64-bit checksum standing in for SHA-1/SHA-256 piece hashes.
pub(crate) fn checksum(data: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let (chunks, rem) = data.as_chunks::<8>();
    for c in chunks {
        h = (h ^ u64::from_le_bytes(*c))
            .wrapping_mul(0x0000_0100_0000_01b3)
            .rotate_left(23);
    }
    for &b in rem {
        h = (h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3);
    }
    h ^ data.len() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_and_position_independent() {
        let mut whole = vec![0u8; 64];
        fill(1, 3, 0, &mut whole);
        let mut tail = vec![0u8; 24];
        fill(1, 3, 40, &mut tail);
        assert_eq!(&whole[40..], &tail[..]);
        let mut other = vec![0u8; 64];
        fill(1, 4, 0, &mut other);
        assert_ne!(whole, other);
        assert_ne!(checksum(&whole), checksum(&other));
    }
}
