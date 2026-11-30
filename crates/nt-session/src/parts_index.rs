//! Decoder for the boundary-piece index stored alongside the parts data.

use std::collections::HashMap;

/// Complete entries from a parts index.
#[derive(Debug)]
pub(crate) struct DecodedIndex {
    /// Maps each piece number to its zero-based slot in the parts data.
    pub(crate) slots: HashMap<u32, u32>,
    /// Length of the complete prefix in bytes. A torn final entry is excluded.
    pub(crate) valid_len: usize,
}

/// Decode little-endian piece numbers in slot order. Reject oversized, duplicate or
/// out-of-range records before the store can assign new slots at `slots.len()`.
pub(crate) fn decode(raw: &[u8], piece_count: u32) -> Option<DecodedIndex> {
    let (records, tail) = raw.as_chunks::<4>();
    if records.len() > piece_count as usize {
        return None;
    }
    let mut slots = HashMap::new();
    for (slot, record) in records.iter().enumerate() {
        let piece = u32::from_le_bytes(*record);
        if piece >= piece_count || slots.insert(piece, slot as u32).is_some() {
            return None;
        }
    }
    Some(DecodedIndex {
        slots,
        valid_len: raw.len() - tail.len(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_piece_numbers_in_slot_order() {
        let raw = [0xfe, 0xff, 0xff, 0xff, 0x04, 0x03, 0x02, 0x01];
        let decoded = decode(&raw, u32::MAX).unwrap();
        assert_eq!(
            decoded.slots,
            HashMap::from([(u32::MAX - 1, 0), (0x0102_0304, 1)])
        );
        assert_eq!(decoded.valid_len, raw.len());
    }

    #[test]
    fn drops_each_short_final_entry() {
        let raw = [7, 0, 0, 0, 9, 0, 0];
        for len in 5..=raw.len() {
            let decoded = decode(&raw[..len], 8).unwrap();
            assert_eq!(decoded.slots, HashMap::from([(7, 0)]));
            assert_eq!(decoded.valid_len, 4);
        }
    }

    #[test]
    fn decodes_indexes_over_256_bytes() {
        let raw: Vec<_> = (0..65u32).rev().flat_map(u32::to_le_bytes).collect();
        let decoded = decode(&raw, 65).unwrap();
        assert_eq!(decoded.valid_len, 260);
        assert_eq!(decoded.slots.len(), 65);
        assert_eq!(decoded.slots[&0], 64);
    }

    #[test]
    fn duplicate_discards_the_prefix_even_with_a_torn_tail() {
        assert!(decode(&[7, 0, 0, 0, 7, 0, 0, 0, 9], 10).is_none());
    }
}
