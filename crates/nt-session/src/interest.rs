//! Bookkeeping that keeps per-event work in the torrent actor O(1): the per-peer count of
//! pieces we still need, the choker timer and the interest-flap guard.
//!
//! Pure state, no clock reads: callers pass the time in.

use std::time::{Duration, Instant};

use nt_core::Bitfield;

/// The number of pieces a peer has that we lack.
///
/// A peer is interesting exactly when this is non-zero. It is scanned once per peer
/// (`scan` / `all`, at its bitfield) and then updated by one bit per event, so a verified
/// piece costs O(1) per peer instead of a `lacks_any_of` scan of the whole bitfield.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Need(u32);

impl Need {
    /// Counts the pieces in `peer` that `we_have` lacks.
    #[must_use]
    pub fn scan(we_have: &Bitfield, peer: &Bitfield) -> Self {
        Self(peer.iter_ones().filter(|&i| !we_have.get(i)).count() as u32)
    }

    /// A peer that has every piece: it has what we lack.
    #[must_use]
    pub fn all(we_have: &Bitfield) -> Self {
        Self(we_have.len().saturating_sub(we_have.count_ones()))
    }

    /// The peer announced piece `piece` (a newly set bit of its bitfield).
    pub fn peer_got(&mut self, we_have: &Bitfield, piece: u32) {
        if !we_have.get(piece) {
            self.0 += 1;
        }
    }

    /// We verified `piece`; `peer` is the peer's bitfield.
    pub fn we_got(&mut self, peer: &Bitfield, piece: u32) {
        if peer.get(piece) {
            self.0 = self.0.saturating_sub(1);
        }
    }

    /// Like [`Need::scan`], but pieces in `skipped` (file selection) are not needed.
    #[must_use]
    pub fn scan_wanted(we_have: &Bitfield, skipped: &Bitfield, peer: &Bitfield) -> Self {
        Self(
            peer.iter_ones()
                .filter(|&i| !we_have.get(i) && !skipped.get(i))
                .count() as u32,
        )
    }

    /// Like [`Need::all`], but pieces in `skipped` are not needed.
    #[must_use]
    pub fn all_wanted(we_have: &Bitfield, skipped: &Bitfield) -> Self {
        let settled: u32 = we_have
            .as_bytes()
            .iter()
            .zip(skipped.as_bytes())
            .map(|(h, s)| (h | s).count_ones())
            .sum();
        Self(we_have.len().saturating_sub(settled))
    }

    /// Like [`Need::peer_got`] with a skipped set.
    pub fn peer_got_wanted(&mut self, we_have: &Bitfield, skipped: &Bitfield, piece: u32) {
        if !we_have.get(piece) && !skipped.get(piece) {
            self.0 += 1;
        }
    }

    /// Like [`Need::we_got`] with a skipped set: a skipped piece was never counted.
    pub fn we_got_wanted(&mut self, skipped: &Bitfield, peer: &Bitfield, piece: u32) {
        if !skipped.get(piece) && peer.get(piece) {
            self.0 = self.0.saturating_sub(1);
        }
    }

    /// The peer withdrew `piece` (BEP 54): it no longer counts if we wanted it.
    pub fn peer_lost_wanted(&mut self, we_have: &Bitfield, skipped: &Bitfield, piece: u32) {
        if !we_have.get(piece) && !skipped.get(piece) {
            self.0 = self.0.saturating_sub(1);
        }
    }

    /// The peer has something we need.
    #[must_use]
    pub const fn any(self) -> bool {
        self.0 > 0
    }

    /// The count.
    #[must_use]
    pub const fn count(self) -> u32 {
        self.0
    }
}

/// A peer may flip its interest at most this many times within `FLAP_WINDOW`.
pub const MAX_INTEREST_FLIPS: u32 = 20;
/// Window for `MAX_INTEREST_FLIPS`.
pub const FLAP_WINDOW: Duration = Duration::from_secs(10);

/// Counts a peer's interest changes; too many in a window means it is abusing the choker.
#[derive(Debug, Default)]
pub struct FlapGuard {
    window_start: Option<Instant>,
    flips: u32,
}

impl FlapGuard {
    /// Records one change of the peer's interest. Returns true if the peer flaps too much.
    pub fn flip(&mut self, now: Instant) -> bool {
        match self.window_start {
            Some(t) if now.saturating_duration_since(t) < FLAP_WINDOW => self.flips += 1,
            _ => {
                self.window_start = Some(now);
                self.flips = 1;
            }
        }
        self.flips > MAX_INTEREST_FLIPS
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn brute(we_have: &Bitfield, peer: &Bitfield) -> u32 {
        (0..we_have.len())
            .filter(|&i| peer.get(i) && !we_have.get(i))
            .count() as u32
    }

    #[test]
    fn scan_all_and_updates() {
        let mut have = Bitfield::new(10);
        have.set(0);
        have.set(1);
        let mut peer = Bitfield::new(10);
        peer.set(1);
        peer.set(5);
        let mut need = Need::scan(&have, &peer);
        assert_eq!(need.count(), 1);
        peer.set(0);
        need.peer_got(&have, 0); // we already have it
        assert_eq!(need.count(), 1);
        peer.set(7);
        need.peer_got(&have, 7);
        assert_eq!(need.count(), 2);
        have.set(5);
        need.we_got(&peer, 5);
        have.set(9); // the peer lacks it
        need.we_got(&peer, 9);
        assert_eq!(need.count(), 1);
        assert_eq!(Need::all(&have).count(), 6);
        assert!(!Need::default().any());
    }

    proptest! {
        /// The incremental count always equals a brute-force recount.
        #[test]
        fn incremental_matches_brute_force(
            n in 1u32..200,
            ops in proptest::collection::vec((any::<bool>(), 0u32..200), 0..400),
        ) {
            let mut have = Bitfield::new(n);
            let mut peer = Bitfield::new(n);
            let mut need = Need::scan(&have, &peer);
            for (ours, piece) in ops {
                let piece = piece % n;
                if ours {
                    if have.set(piece) {
                        need.we_got(&peer, piece);
                    }
                } else if peer.set(piece) {
                    need.peer_got(&have, piece);
                }
                prop_assert_eq!(need.count(), brute(&have, &peer));
                prop_assert_eq!(need.any(), have.lacks_any_of(&peer));
            }
            let mut seed_have = have.clone();
            seed_have.set(0);
            prop_assert_eq!(Need::all(&seed_have).count(), brute(&seed_have, &Bitfield::full(n)));
        }
    }

    proptest! {
        /// With a skipped set the incremental count equals a brute-force recount that
        /// ignores skipped pieces.
        #[test]
        fn skipped_pieces_are_never_needed(
            n in 1u32..120,
            skipped in proptest::collection::vec(0u32..120, 0..60),
            ops in proptest::collection::vec((any::<bool>(), 0u32..120), 0..300),
        ) {
            let mut skip = Bitfield::new(n);
            for s in skipped {
                skip.set(s % n);
            }
            let mut have = Bitfield::new(n);
            let mut peer = Bitfield::new(n);
            let brute = |have: &Bitfield, peer: &Bitfield| {
                (0..n).filter(|&i| peer.get(i) && !have.get(i) && !skip.get(i)).count() as u32
            };
            let mut need = Need::scan_wanted(&have, &skip, &peer);
            for (ours, piece) in ops {
                let piece = piece % n;
                if ours {
                    if have.set(piece) {
                        need.we_got_wanted(&skip, &peer, piece);
                    }
                } else if peer.set(piece) {
                    need.peer_got_wanted(&have, &skip, piece);
                }
                prop_assert_eq!(need.count(), brute(&have, &peer));
            }
            let full = Bitfield::full(n);
            prop_assert_eq!(Need::all_wanted(&have, &skip).count(), brute(&have, &full));
        }
    }

    #[test]
    fn flap_guard_trips_only_on_sustained_flapping() {
        let t0 = Instant::now();
        let mut g = FlapGuard::default();
        // One flip per second is fine indefinitely.
        for i in 0..100u64 {
            assert!(!g.flip(t0 + Duration::from_secs(i)));
        }
        let mut g = FlapGuard::default();
        let tripped = (0..100u64).any(|i| g.flip(t0 + Duration::from_millis(i * 10)));
        assert!(tripped);
    }
}
