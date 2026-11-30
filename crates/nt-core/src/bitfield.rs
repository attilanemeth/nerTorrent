use std::fmt;

/// A fixed-length bitfield in wire order (BEP 3): bit 0 is the high bit of byte 0.
///
/// Spare bits in the last byte are always zero. The number of set bits is cached so
/// `count_ones` and `is_full` are O(1).
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Bitfield {
    bytes: Box<[u8]>,
    len: u32,
    ones: u32,
}

impl Bitfield {
    /// All-zero bitfield of `len` bits.
    #[must_use]
    pub fn new(len: u32) -> Self {
        Self {
            bytes: vec![0u8; Self::byte_len(len)].into_boxed_slice(),
            len,
            ones: 0,
        }
    }

    /// All-one bitfield of `len` bits.
    #[must_use]
    pub fn full(len: u32) -> Self {
        let mut b = Self {
            bytes: vec![0xffu8; Self::byte_len(len)].into_boxed_slice(),
            len,
            ones: len,
        };
        b.clear_spare();
        b
    }

    /// Bytes needed for `len` bits.
    #[must_use]
    pub const fn byte_len(len: u32) -> usize {
        len.div_ceil(8) as usize
    }

    /// Parses a wire bitfield. Returns `None` if the byte length is wrong or any spare
    /// bit is set (BEP 3 says such peers should be dropped).
    #[must_use]
    pub fn from_bytes(bytes: &[u8], len: u32) -> Option<Self> {
        if bytes.len() != Self::byte_len(len) {
            return None;
        }
        let spare = (bytes.len() as u64 * 8 - u64::from(len)) as u32;
        if spare > 0 {
            let last = *bytes.last()?;
            if last & ((1u8 << spare) - 1) != 0 {
                return None;
            }
        }
        let ones = bytes.iter().map(|b| b.count_ones()).sum();
        Some(Self {
            bytes: bytes.into(),
            len,
            ones,
        })
    }

    /// Number of bits.
    #[must_use]
    pub const fn len(&self) -> u32 {
        self.len
    }

    /// True if the bitfield has zero bits.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Number of set bits.
    #[must_use]
    pub const fn count_ones(&self) -> u32 {
        self.ones
    }

    /// True if every bit is set.
    #[must_use]
    pub const fn is_full(&self) -> bool {
        self.ones == self.len
    }

    /// True if no bit is set.
    #[must_use]
    pub const fn none(&self) -> bool {
        self.ones == 0
    }

    /// Reads bit `i`; out-of-range bits read as `false`.
    #[must_use]
    pub fn get(&self, i: u32) -> bool {
        if i >= self.len {
            return false;
        }
        self.bytes[(i / 8) as usize] & (0x80 >> (i % 8)) != 0
    }

    /// Sets bit `i`. Returns `true` if it changed. Out-of-range is ignored and returns `false`.
    pub fn set(&mut self, i: u32) -> bool {
        if i >= self.len {
            return false;
        }
        let byte = &mut self.bytes[(i / 8) as usize];
        let mask = 0x80 >> (i % 8);
        if *byte & mask != 0 {
            return false;
        }
        *byte |= mask;
        self.ones += 1;
        true
    }

    /// Clears bit `i`. Returns `true` if it changed.
    pub fn clear(&mut self, i: u32) -> bool {
        if i >= self.len {
            return false;
        }
        let byte = &mut self.bytes[(i / 8) as usize];
        let mask = 0x80 >> (i % 8);
        if *byte & mask == 0 {
            return false;
        }
        *byte &= !mask;
        self.ones -= 1;
        true
    }

    /// Wire bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Iterator over the indices of set bits, ascending.
    pub fn iter_ones(&self) -> impl Iterator<Item = u32> + '_ {
        self.bytes
            .iter()
            .enumerate()
            .filter(|(_, b)| **b != 0)
            .flat_map(|(bi, &b)| {
                (0..8u32)
                    .filter_map(move |bit| (b & (0x80 >> bit) != 0).then_some(bi as u32 * 8 + bit))
            })
    }

    /// True if `other` has any bit set that `self` lacks (i.e. we'd be interested in that peer).
    /// Bitfields of different length are compared over the common prefix.
    #[must_use]
    pub fn lacks_any_of(&self, other: &Self) -> bool {
        self.bytes
            .iter()
            .zip(other.bytes.iter())
            .any(|(a, b)| b & !a != 0)
    }

    fn clear_spare(&mut self) {
        let spare = (self.bytes.len() as u64 * 8 - u64::from(self.len)) as u32;
        if spare > 0
            && let Some(last) = self.bytes.last_mut()
        {
            *last &= !((1u8 << spare) - 1);
        }
    }
}

impl fmt::Debug for Bitfield {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Bitfield({}/{})", self.ones, self.len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn wire_order() {
        let mut b = Bitfield::new(10);
        b.set(0);
        b.set(9);
        assert_eq!(b.as_bytes(), &[0x80, 0x40]);
        assert_eq!(b.iter_ones().collect::<Vec<_>>(), vec![0, 9]);
    }

    #[test]
    fn spare_bits_rejected() {
        assert!(Bitfield::from_bytes(&[0xff, 0xc0], 10).is_some());
        assert!(Bitfield::from_bytes(&[0xff, 0xe0], 10).is_none());
        assert!(Bitfield::from_bytes(&[0xff], 10).is_none());
        assert_eq!(Bitfield::full(10).as_bytes(), &[0xff, 0xc0]);
    }

    #[test]
    fn interest() {
        let mut ours = Bitfield::new(16);
        let theirs = Bitfield::full(16);
        assert!(ours.lacks_any_of(&theirs));
        for i in 0..16 {
            ours.set(i);
        }
        assert!(!ours.lacks_any_of(&theirs));
        assert!(ours.is_full());
    }

    proptest! {
        #[test]
        fn count_matches_bits(len in 0u32..2000, ops in proptest::collection::vec((any::<bool>(), 0u32..2100), 0..200)) {
            let mut b = Bitfield::new(len);
            let mut model = vec![false; len as usize];
            for (set, i) in ops {
                if set { b.set(i); } else { b.clear(i); }
                if i < len { model[i as usize] = set; }
            }
            let expected = model.iter().filter(|x| **x).count() as u32;
            prop_assert_eq!(b.count_ones(), expected);
            prop_assert_eq!(b.iter_ones().count() as u32, expected);
            for (i, m) in model.iter().enumerate() {
                prop_assert_eq!(b.get(i as u32), *m);
            }
            let reparsed = Bitfield::from_bytes(b.as_bytes(), len);
            prop_assert_eq!(reparsed.as_ref(), Some(&b));
        }

        #[test]
        fn from_bytes_never_panics(bytes in proptest::collection::vec(any::<u8>(), 0..64), len in 0u32..600) {
            let _ = Bitfield::from_bytes(&bytes, len);
        }
    }
}
