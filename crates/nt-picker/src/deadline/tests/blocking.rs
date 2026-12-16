use super::*;

const PEER: PeerKey = PeerKey(1);

#[test]
fn no_blocking_piece_preserves_current_then_overdue_request_order() {
    let start = Instant::now();
    let now = start + ms(30);
    let mut scheduler = setup(6, 1);
    let picker = default_picker(&scheduler);
    register(&mut scheduler, PEER.0, estimate(100, 5, 6));
    for (piece, offset) in [10, 40, 20, 30, 20, 30].into_iter().enumerate() {
        scheduler.set_deadline(PieceIndex(piece as u32), start + ms(offset));
    }
    assert_eq!(
        scheduler.poll_missed_deadline(now).map(|miss| miss.piece),
        Some(PieceIndex(0))
    );

    assert_eq!(
        scheduler.pick_time_critical(&picker, PEER, now, 6),
        [
            block(3, 0),
            block(5, 0),
            block(1, 0),
            block(0, 0),
            block(2, 0),
            block(4, 0),
        ]
    );
}

#[test]
fn removing_and_readding_the_deadline_clears_the_override() {
    let now = Instant::now();
    let mut scheduler = setup(2, 1);
    let picker = default_picker(&scheduler);
    register(&mut scheduler, PEER.0, estimate(100, 5, 1));
    let blocking = PieceIndex(1);
    scheduler.set_deadline(PieceIndex(0), now);
    scheduler.set_deadline(blocking, now + ms(10));
    scheduler.set_blocking_piece(Some(blocking));

    assert_eq!(scheduler.clear_deadline(blocking).count(), 0);
    scheduler.set_deadline(blocking, now + ms(10));
    assert_eq!(
        scheduler.pick_time_critical(&picker, PEER, now, 1),
        [block(0, 0)]
    );
    assert_eq!(scheduler.blocking_piece, None);
}

#[test]
fn blocking_piece_waits_for_a_free_slot_and_cannot_duplicate_after_deadline() {
    let now = Instant::now();
    let mut scheduler = setup(2, 1);
    let picker = default_picker(&scheduler);
    let other = PeerKey(2);
    register(&mut scheduler, PEER.0, estimate(100, 5, 1));
    register(&mut scheduler, other.0, estimate(50, 5, 1));
    let target = block(0, 0);
    let queued = block(1, 0);
    scheduler.set_deadline(target.piece, now);
    scheduler.set_deadline(queued.piece, now + ms(100));
    scheduler.set_blocking_piece(Some(target.piece));
    assert!(scheduler.adopt_request(PEER, queued, now));
    assert_eq!(
        scheduler.pick_time_critical_with_actions(&picker, PEER, now + ms(1), 2),
        PickActions::default()
    );
    scheduler.on_request_timeout(PEER, queued);
    assert_eq!(
        scheduler.pick_time_critical_with_actions(&picker, PEER, now + ms(1), 2),
        PickActions {
            requests: vec![target],
            cancel: None,
        }
    );
    assert_eq!(
        scheduler.pick_time_critical(&picker, other, now + ms(1), 2),
        [queued]
    );
}

#[test]
fn blocking_piece_does_not_bypass_a_parole_retry() {
    let now = Instant::now();
    let mut scheduler = setup(2, 2);
    let length = 2 * BLOCK_SIZE;
    let mut picker = Picker::new(2, length, 2 * u64::from(length));
    let blocking = PieceIndex(0);
    register(&mut scheduler, PEER.0, estimate(100, 5, 1));
    scheduler.set_deadline(blocking, now);
    scheduler.set_deadline(PieceIndex(1), now + ms(10));
    scheduler.set_blocking_piece(Some(blocking));
    let _ = picker.on_block_received_from(PEER, block(0, 0));
    let _ = picker.on_block_received_from(PeerKey(2), block(0, 1));
    assert_eq!(
        picker.on_hash_result_with_attribution(blocking, false),
        crate::HashOutcome::ParoleStarted
    );
    assert_eq!(
        scheduler.pick_time_critical(&picker, PEER, now, 1),
        [block(1, 0)]
    );
}

#[test]
fn blocking_piece_already_held_by_the_picker_is_skipped() {
    let now = Instant::now();
    let mut scheduler = setup(2, 1);
    let mut picker = default_picker(&scheduler);
    let blocking = PieceIndex(0);
    register(&mut scheduler, PEER.0, estimate(100, 5, 2));
    scheduler.set_deadline(blocking, now);
    scheduler.set_deadline(PieceIndex(1), now + ms(10));
    scheduler.set_blocking_piece(Some(blocking));
    picker.set_have(blocking);

    assert_eq!(
        scheduler.pick_time_critical(&picker, PEER, now, 2),
        [block(1, 0)]
    );
}

proptest! {
    #[test]
    fn offers_the_blocking_piece_first_only_when_eligible(
        pieces in 2_u32..16,
        choice in 0_u32..64,
        available in any::<bool>(),
        skipped in any::<bool>(),
        elapsed in 0_u32..16,
        reported in any::<bool>(),
        with_actions in any::<bool>(),
        slots in 1_usize..8,
    ) {
        let origin = Instant::now();
        let now = origin + ms(u64::from(elapsed));
        let mut scheduler = setup(pieces, 2);
        let mut picker = default_picker(&scheduler);
        let blocking = 1 + choice % (pieces - 1);
        let mut availability = Bitfield::full(pieces);
        if !available {
            availability.clear(blocking);
        }
        if skipped {
            picker.set_priority(PieceIndex(blocking), crate::Priority::Skip);
        }
        assert!(scheduler.add_peer(PEER, availability, estimate(100, 5, slots)));
        for piece in 0..pieces {
            scheduler.set_deadline(PieceIndex(piece), origin + ms(u64::from(piece)));
        }
        if reported {
            while scheduler.poll_missed_deadline(now).is_some() {}
        }
        scheduler.set_blocking_piece(Some(PieceIndex(blocking)));

        let eligible = available && !skipped;
        let first_current = elapsed.min(pieces);
        let expected = eligible
            .then_some(blocking)
            .into_iter()
            .chain((first_current..pieces).chain(0..first_current).filter(|&piece| piece != blocking))
            .flat_map(|piece| [block(piece, 0), block(piece, 1)])
            .take(slots)
            .collect::<Vec<_>>();
        let requests = if with_actions {
            let actions = scheduler.pick_time_critical_with_actions(&picker, PEER, now, slots + 1);
            prop_assert_eq!(actions.cancel, None);
            actions.requests
        } else {
            scheduler.pick_time_critical(&picker, PEER, now, slots + 1)
        };
        prop_assert_eq!(requests, expected);
    }

    #[test]
    fn verification_clears_the_override(pieces in 2_u32..16, choice in 0_u32..64) {
        let now = Instant::now();
        let mut scheduler = setup(pieces, 1);
        let mut picker = default_picker(&scheduler);
        register(&mut scheduler, PEER.0, estimate(100, 5, 1));
        let target = block(1 + choice % (pieces - 1), 0);
        scheduler.set_piece_deadlines(0..pieces, now, u64::from(BLOCK_SIZE));
        scheduler.set_blocking_piece(Some(target.piece));

        prop_assert_eq!(scheduler.pick_time_critical(&picker, PEER, now, 1), [target]);
        prop_assert_eq!(scheduler.on_block_received(PEER, target).outcome, BlockOutcome::PieceComplete(target.piece));
        scheduler.on_piece_hashed(target.piece, false);
        prop_assert_eq!(scheduler.pick_time_critical(&picker, PEER, now, 1), [target]);
        let _ = scheduler.on_block_received(PEER, target);
        picker.set_have(target.piece);
        scheduler.on_piece_hashed(target.piece, true);

        prop_assert_eq!(scheduler.blocking_piece, None);
        scheduler.set_blocking_piece(Some(target.piece));
        prop_assert_eq!(scheduler.blocking_piece, None);
        prop_assert_eq!(scheduler.pick_time_critical(&picker, PEER, now, 1), [block(0, 0)]);
    }

    #[test]
    fn unsetting_the_override_restores_ordinary_order(
        offsets in prop::collection::vec(1_u64..100, 2..16),
        elapsed in 0_u64..110,
        misses in 0_usize..16,
        choice in 0_usize..64,
        max in 1_usize..18,
    ) {
        let start = Instant::now();
        let now = start + ms(elapsed);
        let pieces = offsets.len() as u32;
        let mut scheduler = setup(pieces, 1);
        let picker = default_picker(&scheduler);
        register(&mut scheduler, PEER.0, estimate(100, 5, max));
        for (piece, &offset) in offsets.iter().enumerate() {
            scheduler.set_deadline(PieceIndex(piece as u32), start + ms(offset));
        }
        for _ in 0..misses {
            if scheduler.poll_missed_deadline(now).is_none() {
                break;
            }
        }
        let mut expected = (0..pieces).collect::<Vec<_>>();
        expected.sort_by_key(|&piece| {
            let offset = offsets[piece as usize];
            (offset < elapsed, offset, piece)
        });
        let expected = expected.into_iter().take(max).map(|piece| block(piece, 0)).collect::<Vec<_>>();

        let baseline = scheduler.pick_time_critical(&picker, PEER, now, max);
        prop_assert_eq!(&baseline, &expected);
        for &request in &baseline {
            scheduler.on_request_timeout(PEER, request);
        }
        scheduler.set_blocking_piece(Some(PieceIndex((choice % offsets.len()) as u32)));
        scheduler.set_blocking_piece(None);
        prop_assert_eq!(scheduler.pick_time_critical(&picker, PEER, now, max), baseline);
    }
}
