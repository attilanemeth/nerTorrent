use std::sync::Arc;
use std::time::{Duration, Instant};

use nt_core::{BLOCK_SIZE, BlockRef};
use proptest::prelude::*;

use super::*;
use crate::deadline::{DeadlineScheduler, PeerEstimate};
use crate::{BlockOutcome, HashOutcome, PeerKey};

const PIECE: PieceIndex = PieceIndex(0);
const FIRST: PeerKey = PeerKey(1);
const SECOND: PeerKey = PeerKey(2);

fn bitmap(count: u32, received: impl IntoIterator<Item = u32>) -> Bitfield {
    let mut blocks = Bitfield::new(count);
    for index in received {
        blocks.set(index);
    }
    blocks
}

fn block(index: u32, len: u32) -> BlockRef {
    let offset = index * BLOCK_SIZE;
    BlockRef {
        piece: PIECE,
        offset,
        len: BLOCK_SIZE.min(len - offset),
    }
}

fn estimate() -> PeerEstimate {
    PeerEstimate {
        bytes_per_sec: 1000 * u64::from(BLOCK_SIZE),
        rtt: Duration::from_millis(1),
        other_queued_bytes: 0,
        request_limit: 32,
    }
}

#[test]
fn validates_piece_and_its_actual_geometry_without_changing_state() {
    let nominal = 4 * BLOCK_SIZE;
    let mut picker = Picker::new(3, nominal, u64::from(2 * nominal + BLOCK_SIZE + 1))
        .with_short_pieces(Arc::from([(0, BLOCK_SIZE + 37)]));
    let last = PieceIndex(2);
    for piece in [PIECE, last] {
        assert_eq!(
            picker.restore_partial(piece, &bitmap(4, [0])),
            Err(RestoreError::WrongBlockCount {
                expected: 2,
                actual: 4
            })
        );
        assert_eq!(
            picker.restore_partial(piece, &Bitfield::full(2)),
            Err(RestoreError::WouldComplete)
        );
        assert_eq!(picker.restore_partial(piece, &Bitfield::new(2)), Ok(()));
        assert_eq!(picker.partial_blocks(piece), None);
    }
    assert_eq!(picker.partial_count(), 0);
    assert_eq!(
        picker.restore_partial(PieceIndex(u32::MAX), &bitmap(2, [0])),
        Err(RestoreError::UnknownPiece)
    );
    assert_eq!(picker.partial_blocks(PieceIndex(u32::MAX)), None);
    assert_eq!(picker.restore_partial(last, &bitmap(2, [0])), Ok(()));
    assert_eq!(
        picker
            .on_block_received_from(
                FIRST,
                BlockRef {
                    piece: last,
                    ..block(1, BLOCK_SIZE + 1)
                }
            )
            .outcome,
        BlockOutcome::PieceComplete(last)
    );
    assert_eq!(
        picker.on_hash_result_with_attribution(last, true),
        HashOutcome::Verified
    );
    assert!(picker.have(last));
    assert_eq!(
        picker.restore_partial(last, &bitmap(2, [0])),
        Err(RestoreError::AlreadyHave)
    );
    assert_eq!(picker.partial_blocks(last), None);
    assert_eq!(picker.check_invariants(), Ok(()));
}

#[test]
fn live_merge_is_atomic_and_preserves_requests_and_peer_attribution() {
    let len = 4 * BLOCK_SIZE;
    let mut picker = Picker::new(1, len, u64::from(len));
    let available = Bitfield::full(1);
    picker.add_peer_bitfield(&available);
    let mut requests = Vec::new();
    picker.pick(FIRST, &available, 1, &mut requests);
    assert_eq!(requests, [block(0, len)]);
    assert_eq!(picker.partial_blocks(PIECE), None);

    assert_eq!(
        picker.restore_partial(PIECE, &bitmap(4, [0, 1])),
        Err(RestoreError::OutstandingRequest)
    );
    assert_eq!(picker.partial_blocks(PIECE), None);
    assert_eq!(picker.block_requesters(requests[0]), [Some(FIRST), None]);
    assert_eq!(picker.restore_partial(PIECE, &bitmap(4, [1])), Ok(()));
    assert_eq!(picker.restore_partial(PIECE, &bitmap(4, [1, 2])), Ok(()));
    assert_eq!(picker.restore_partial(PIECE, &bitmap(4, [3])), Ok(()));
    assert_eq!(picker.partial_blocks(PIECE), Some(bitmap(4, [1, 2, 3])));
    assert!(picker.is_endgame());
    assert_eq!(picker.check_invariants(), Ok(()));

    assert_eq!(
        picker.on_block_received_from(FIRST, requests[0]).outcome,
        BlockOutcome::PieceComplete(PIECE)
    );
    assert_eq!(
        picker.restore_partial(PIECE, &bitmap(4, [0])),
        Err(RestoreError::Hashing)
    );
    assert_eq!(
        picker.on_hash_result_with_attribution(PIECE, false),
        HashOutcome::Retry
    );
    assert_eq!(picker.check_invariants(), Ok(()));
}

#[test]
fn merge_cannot_complete_a_piece_silently_or_interfere_with_parole() {
    let len = 2 * BLOCK_SIZE;
    let mut picker = Picker::new(1, len, u64::from(len));
    assert_eq!(
        picker.on_block_received_from(FIRST, block(0, len)).outcome,
        BlockOutcome::Accepted
    );
    assert_eq!(
        picker.restore_partial(PIECE, &bitmap(2, [1])),
        Err(RestoreError::WouldComplete)
    );
    assert_eq!(picker.restore_partial(PIECE, &bitmap(2, [0])), Ok(()));
    assert_eq!(picker.partial_blocks(PIECE), Some(bitmap(2, [0])));
    assert_eq!(
        picker.on_block_received_from(SECOND, block(1, len)).outcome,
        BlockOutcome::PieceComplete(PIECE)
    );
    assert_eq!(
        picker.on_hash_result_with_attribution(PIECE, false),
        HashOutcome::ParoleStarted
    );
    assert_eq!(
        picker.restore_partial(PIECE, &bitmap(2, [0])),
        Err(RestoreError::InParole)
    );
    assert_eq!(
        picker.parole_suspects(PIECE),
        Some([FIRST, SECOND].as_slice())
    );
    assert_eq!(picker.partial_blocks(PIECE), None);
    assert_eq!(picker.check_invariants(), Ok(()));
}

#[test]
fn deadline_restore_preserves_live_reservations_and_requires_an_active_deadline() {
    let now = Instant::now();
    let len = 3 * BLOCK_SIZE;
    let mut scheduler = DeadlineScheduler::new(1, len, u64::from(len));
    let picker = Picker::new(1, len, u64::from(len));
    let received = bitmap(3, [0]);
    assert_eq!(
        scheduler.restore_partial(PIECE, &received),
        Err(RestoreError::NoDeadline)
    );
    scheduler.set_deadline(PIECE, now + Duration::from_secs(1));
    assert_eq!(
        scheduler.restore_partial(PIECE, &bitmap(2, [0])),
        Err(RestoreError::WrongBlockCount {
            expected: 3,
            actual: 2
        })
    );
    assert!(scheduler.add_peer(FIRST, Bitfield::full(1), estimate()));
    assert!(scheduler.adopt_request(FIRST, block(1, len), now));
    assert_eq!(
        scheduler.restore_partial(PIECE, &bitmap(3, [0, 1])),
        Err(RestoreError::OutstandingRequest)
    );
    assert_eq!(
        scheduler.pick_time_critical(&picker, FIRST, now, 1),
        [block(0, len)]
    );
    assert_eq!(
        scheduler.clear_deadline(PIECE).collect::<Vec<_>>(),
        [(FIRST, block(0, len)), (FIRST, block(1, len))]
    );
    scheduler.set_deadline(PIECE, now + Duration::from_secs(1));
    assert_eq!(scheduler.restore_partial(PIECE, &received), Ok(()));
    assert!(!scheduler.adopt_request(FIRST, block(0, len), now));
    assert_eq!(
        scheduler.pick_time_critical(&picker, FIRST, now, 3),
        [block(1, len), block(2, len)]
    );
}

#[derive(Debug)]
struct Case {
    received: Bitfield,
    len: u32,
    short: Arc<[(u32, u32)]>,
    nominal: u32,
}

impl Case {
    fn picker(&self) -> Picker {
        Picker::new(2, self.nominal, 2 * u64::from(self.nominal))
            .with_short_pieces(Arc::clone(&self.short))
    }

    fn scheduler(&self) -> DeadlineScheduler {
        DeadlineScheduler::new(2, self.nominal, 2 * u64::from(self.nominal))
            .with_short_pieces(Arc::clone(&self.short))
    }

    fn missing(&self) -> Vec<BlockRef> {
        (0..self.received.len())
            .filter(|&i| !self.received.get(i))
            .map(|i| block(i, self.len))
            .collect()
    }
}

fn partial_cases() -> impl Strategy<Value = Case> {
    let flags = prop::collection::vec(any::<bool>(), 2..=24).prop_filter(
        "a partial bitmap has both received and missing blocks",
        |flags| flags.contains(&true) && flags.contains(&false),
    );
    (flags, prop::option::of(1..BLOCK_SIZE)).prop_map(|(flags, tail)| {
        let count = flags.len() as u32;
        let len = (count - 1) * BLOCK_SIZE + tail.unwrap_or(BLOCK_SIZE);
        let (nominal, short) = if tail.is_some() {
            ((count + 1) * BLOCK_SIZE, Arc::from([(PIECE.0, len)]))
        } else {
            (len, Arc::from([]))
        };
        let received = bitmap(
            count,
            flags
                .into_iter()
                .enumerate()
                .filter_map(|(i, received)| received.then_some(i as u32)),
        );
        Case {
            received,
            len,
            short,
            nominal,
        }
    })
}

proptest! {
    #[test]
    fn checkpoint_round_trip_completes_once_and_hash_failure_requests_every_block(case in partial_cases()) {
        let available = bitmap(2, [PIECE.0]);
        let mut original = case.picker();
        original.add_peer_bitfield(&available);
        let mut requests = Vec::new();
        original.pick(FIRST, &available, usize::MAX, &mut requests);
        prop_assert_eq!(requests.len(), case.received.len() as usize);
        for &request in &requests {
            if case.received.get(request.block_index()) {
                prop_assert_eq!(original.on_block_received(request), BlockOutcome::Accepted);
            }
        }
        let snapshot = original.partial_blocks(PIECE).expect("received blocks");
        prop_assert_eq!(&snapshot, &case.received);
        prop_assert_eq!(original.check_invariants(), Ok(()));

        let mut restored = case.picker();
        restored.add_peer_bitfield(&available);
        for _ in 0..2 {
            prop_assert_eq!(restored.restore_partial(PIECE, &snapshot), Ok(()));
        }
        prop_assert_eq!(restored.partial_blocks(PIECE), Some(snapshot));
        prop_assert_eq!(restored.check_invariants(), Ok(()));
        let expected = case.missing();
        let mut missing = Vec::new();
        restored.pick(FIRST, &available, usize::MAX, &mut missing);
        prop_assert_eq!(&missing, &expected);
        for i in case.received.iter_ones() {
            prop_assert_eq!(restored.on_block_received(block(i, case.len)), BlockOutcome::Ignored);
        }
        for (i, &request) in missing.iter().enumerate() {
            let outcome = if i + 1 == missing.len() {
                BlockOutcome::PieceComplete(PIECE)
            } else {
                BlockOutcome::Accepted
            };
            prop_assert_eq!(restored.on_block_received(request), outcome);
            prop_assert_eq!(restored.on_block_received(request), BlockOutcome::Ignored);
            prop_assert_eq!(restored.check_invariants(), Ok(()));
        }
        prop_assert_eq!(restored.hashing_count(), 1);
        prop_assert!(!restored.have(PIECE));
        prop_assert_eq!(restored.partial_blocks(PIECE), None);
        restored.on_hash_result(PIECE, false);
        prop_assert_eq!(restored.hashing_count(), 0);
        prop_assert_eq!(restored.hash_failures(PIECE), 1);
        prop_assert_eq!(restored.partial_blocks(PIECE), None);
        missing.clear();
        restored.pick(FIRST, &available, usize::MAX, &mut missing);
        prop_assert_eq!(missing, requests);
        prop_assert_eq!(restored.check_invariants(), Ok(()));
    }

    #[test]
    fn endgame_duplicates_only_live_requests(case in partial_cases()) {
        let mut picker = case.picker();
        let available = bitmap(2, [PIECE.0]);
        for _ in 0..2 {
            picker.add_peer_bitfield(&available);
        }
        prop_assert_eq!(picker.restore_partial(PIECE, &case.received), Ok(()));
        prop_assert!(!picker.is_endgame());
        let mut originals = Vec::new();
        picker.pick(FIRST, &available, usize::MAX, &mut originals);
        prop_assert_eq!(&originals, &case.missing());
        prop_assert!(picker.is_endgame());
        let mut duplicates = Vec::new();
        picker.pick(SECOND, &available, usize::MAX, &mut duplicates);
        let limit = originals.len().min(crate::EndgameLimits::default().max_duplicates_per_peer);
        prop_assert_eq!(duplicates.as_slice(), &originals[..limit]);
        prop_assert_eq!(picker.endgame_duplicates(SECOND), limit);
        prop_assert_eq!(picker.check_invariants(), Ok(()));
        for request in duplicates {
            let arrival = picker.on_block_received_from(FIRST, request);
            prop_assert_eq!(arrival.cancellations().collect::<Vec<_>>(), [SECOND]);
        }
        prop_assert_eq!(picker.endgame_duplicates(SECOND), 0);
        prop_assert_eq!(picker.check_invariants(), Ok(()));
    }

    #[test]
    fn deadline_and_regular_picker_complete_together_and_reset_on_hash_failure(case in partial_cases()) {
        let available = bitmap(2, [PIECE.0]);
        let now = Instant::now();
        let mut picker = case.picker();
        let mut scheduler = case.scheduler();
        picker.add_peer_bitfield(&available);
        prop_assert_eq!(picker.restore_partial(PIECE, &case.received), Ok(()));
        prop_assert!(scheduler.add_peer(FIRST, available, estimate()));
        scheduler.set_deadline(PIECE, now + Duration::from_secs(1));
        let snapshot = picker.partial_blocks(PIECE).expect("restored blocks");
        prop_assert_eq!(scheduler.restore_partial(PIECE, &snapshot), Ok(()));
        scheduler.set_deadline(PIECE, now + Duration::from_secs(2));
        prop_assert_eq!(scheduler.restore_partial(PIECE, &snapshot), Ok(()));
        let missing = scheduler.pick_time_critical(&picker, FIRST, now, usize::MAX);
        prop_assert_eq!(&missing, &case.missing());
        for (i, &request) in missing.iter().enumerate() {
            let outcome = if i + 1 == missing.len() {
                BlockOutcome::PieceComplete(PIECE)
            } else {
                BlockOutcome::Accepted
            };
            prop_assert_eq!(picker.on_block_received_from(FIRST, request).outcome, outcome);
            prop_assert_eq!(scheduler.on_block_received(FIRST, request).outcome, outcome);
            prop_assert_eq!(scheduler.on_block_received(FIRST, request).outcome, BlockOutcome::Ignored);
        }
        prop_assert!(scheduler.pick_time_critical(&picker, FIRST, now, usize::MAX).is_empty());
        prop_assert_eq!(picker.on_hash_result_with_attribution(PIECE, false), HashOutcome::Retry);
        scheduler.on_piece_hashed(PIECE, false);
        let all = (0..case.received.len()).map(|i| block(i, case.len)).collect::<Vec<_>>();
        prop_assert_eq!(scheduler.pick_time_critical(&picker, FIRST, now, usize::MAX), all);
        prop_assert_eq!(picker.check_invariants(), Ok(()));
    }
}
