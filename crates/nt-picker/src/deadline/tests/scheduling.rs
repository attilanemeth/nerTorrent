use super::*;

#[test]
fn peer_queue_tracks_current_deadlines_and_releases() {
    let now = Instant::now();
    let peer = PeerKey(0);
    let mut scheduler = setup(2, 1);
    let picker = default_picker(&scheduler);
    assert_eq!(scheduler.peer_queue_len(peer), 0);
    assert_eq!(scheduler.peer_queue(peer).next(), None);
    register(&mut scheduler, peer.0, estimate(100, 10, 2));
    scheduler.set_deadline(PieceIndex(0), now + ms(50));
    scheduler.set_deadline(PieceIndex(1), now + ms(100));
    assert_eq!(
        scheduler.pick_time_critical(&picker, peer, now, 2),
        [block(0, 0), block(1, 0)]
    );
    scheduler.set_deadline(PieceIndex(0), now + ms(90));
    assert_eq!(scheduler.peer_queue_len(peer), 2);
    assert_eq!(
        scheduler.peer_queue(peer).collect::<BTreeSet<_>>(),
        [(block(0, 0), now + ms(90)), (block(1, 0), now + ms(100))].into()
    );
    scheduler.on_request_timeout(peer, block(1, 0));
    assert_eq!(
        scheduler.peer_queue(peer).next(),
        Some((block(0, 0), now + ms(90)))
    );
    scheduler.on_peer_gone(peer);
    assert_eq!(scheduler.peer_queue_len(peer), 0);
    register(&mut scheduler, peer.0, estimate(100, 10, 2));
    assert_eq!(
        scheduler.pick_time_critical(&picker, peer, now, 2),
        [block(0, 0), block(1, 0)]
    );
}

#[test]
fn bitfield_replacement_releases_lost_requests_and_advertises_new_pieces() {
    let now = Instant::now();
    let peer = PeerKey(0);
    let mut scheduler = setup(3, 1);
    let picker = default_picker(&scheduler);
    let mut initial = Bitfield::full(3);
    initial.clear(2);
    assert!(scheduler.add_peer(peer, initial.clone(), estimate(100, 10, 3)));
    scheduler.set_piece_deadlines(0..3, now + ms(100), u64::from(BLOCK_SIZE) * 10);
    assert_eq!(
        scheduler.pick_time_critical(&picker, peer, now, 3),
        [block(0, 0), block(1, 0)]
    );
    assert!(
        scheduler
            .set_peer_bitfield(peer, &Bitfield::full(2))
            .is_empty()
    );
    assert!(scheduler.set_peer_bitfield(PeerKey(1), &initial).is_empty());
    assert!(scheduler.set_peer_bitfield(peer, &initial).is_empty());
    let mut replacement = Bitfield::full(3);
    replacement.clear(0);
    assert_eq!(
        scheduler.set_peer_bitfield(peer, &replacement),
        [(peer, block(0, 0))]
    );
    assert_eq!(
        scheduler.peer_queue(peer).next(),
        Some((block(1, 0), now + ms(200)))
    );
    assert!(!scheduler.adopt_request(peer, block(0, 0), now));
    assert_eq!(
        scheduler.pick_time_critical(&picker, peer, now, 3),
        [block(2, 0)]
    );
    assert_eq!(
        scheduler.on_block_received(peer, block(1, 0)).request_sent,
        Some(now)
    );
    register(&mut scheduler, 1, estimate(30, 10, 3));
    assert_eq!(
        scheduler.pick_time_critical(&picker, PeerKey(1), now, 3),
        [block(0, 0)]
    );
}

#[test]
fn rtt_update_changes_the_winner_and_equal_eta_uses_peer_key() {
    let now = Instant::now();
    let mut scheduler = setup(1, 1);
    let picker = default_picker(&scheduler);
    register(&mut scheduler, 1, estimate(100, 10, 1));
    register(&mut scheduler, 0, estimate(100, 10, 1));
    scheduler.set_deadline(PieceIndex(0), now + ms(100));
    assert!(
        scheduler
            .pick_time_critical_with_actions(&picker, PeerKey(1), now, 1)
            .requests
            .is_empty()
    );
    assert_eq!(
        scheduler
            .pick_time_critical_with_actions(&picker, PeerKey(0), now, 1)
            .requests,
        [block(0, 0)]
    );
    scheduler.on_request_timeout(PeerKey(0), block(0, 0));
    scheduler.set_peer_rtt(PeerKey(0), ms(25));
    assert!(
        scheduler
            .pick_time_critical_with_actions(&picker, PeerKey(0), now, 1)
            .requests
            .is_empty()
    );
    assert_eq!(
        scheduler
            .pick_time_critical_with_actions(&picker, PeerKey(1), now, 1)
            .requests,
        [block(0, 0)]
    );
}

#[test]
fn full_peer_replaces_the_latest_request_and_can_do_so_once_per_second() {
    let now = Instant::now();
    let fast = PeerKey(0);
    let slow = PeerKey(1);
    let mut scheduler = setup(4, 1);
    let picker = default_picker(&scheduler);
    register(&mut scheduler, fast.0, estimate(1000, 5, 2));
    register(&mut scheduler, slow.0, estimate(10, 10, 3));
    scheduler.set_deadline(PieceIndex(2), now + ms(3000));
    scheduler.set_deadline(PieceIndex(3), now + ms(4000));
    assert_eq!(
        scheduler
            .pick_time_critical_with_actions(&picker, fast, now, 3)
            .requests,
        [block(2, 0), block(3, 0)]
    );
    scheduler.set_deadline(PieceIndex(0), now + ms(20));
    assert_eq!(
        scheduler.pick_time_critical_with_actions(&picker, slow, now, 1),
        PickActions::default()
    );
    assert_eq!(
        scheduler.pick_time_critical_with_actions(&picker, fast, now, 3),
        PickActions {
            requests: vec![block(0, 0)],
            cancel: Some((fast, block(3, 0)))
        }
    );
    assert_eq!(scheduler.peer_queue_len(fast), 2);
    assert_eq!(
        scheduler
            .pick_time_critical_with_actions(&picker, slow, now, 1)
            .requests,
        [block(3, 0)]
    );
    scheduler.set_deadline(PieceIndex(1), now + ms(1100));
    assert_eq!(
        scheduler.pick_time_critical_with_actions(&picker, fast, now + ms(999), 1),
        PickActions::default()
    );
    assert_eq!(
        scheduler.pick_time_critical_with_actions(&picker, fast, now + ms(1000), 1),
        PickActions {
            requests: vec![block(1, 0)],
            cancel: Some((fast, block(2, 0)))
        }
    );
}

#[test]
fn no_preemption_if_a_free_peer_can_meet_the_deadline() {
    let now = Instant::now();
    let fast = PeerKey(0);
    let slow = PeerKey(1);
    let mut scheduler = setup(2, 1);
    let picker = default_picker(&scheduler);
    register(&mut scheduler, fast.0, estimate(1000, 5, 1));
    register(&mut scheduler, slow.0, estimate(8, 0, 1));
    scheduler.set_deadline(PieceIndex(1), now + ms(3000));
    assert!(scheduler.adopt_request(fast, block(1, 0), now));
    scheduler.set_deadline(PieceIndex(0), now + ms(125));
    assert_eq!(
        scheduler.pick_time_critical_with_actions(&picker, fast, now, 1),
        PickActions::default()
    );
    assert_eq!(
        scheduler.pick_time_critical_with_actions(&picker, slow, now, 1),
        PickActions {
            requests: vec![block(0, 0)],
            cancel: None
        }
    );
}

#[test]
fn full_peer_can_rescue_an_in_flight_request_that_would_miss() {
    let now = Instant::now();
    let fast = PeerKey(0);
    let slow = PeerKey(1);
    let mut scheduler = setup(2, 1);
    let picker = default_picker(&scheduler);
    register(&mut scheduler, fast.0, estimate(1000, 5, 1));
    register(&mut scheduler, slow.0, estimate(5, 5, 2));
    scheduler.set_deadline(PieceIndex(0), now + ms(20));
    scheduler.set_deadline(PieceIndex(1), now + ms(1000));
    assert!(scheduler.adopt_request(slow, block(0, 0), now));
    assert!(scheduler.adopt_request(fast, block(1, 0), now));
    assert_eq!(
        scheduler.pick_time_critical_with_actions(&picker, fast, now, 1),
        PickActions {
            requests: vec![block(0, 0)],
            cancel: Some((fast, block(1, 0))),
        }
    );
    assert_eq!(
        scheduler.on_block_received(fast, block(0, 0)).cancel,
        [Some(slow), None]
    );
    assert_eq!(scheduler.peer_queue_len(fast), 0);
    assert_eq!(scheduler.peer_queue_len(slow), 0);
}

#[test]
fn no_preemption_if_replacement_misses_or_victim_is_at_least_as_urgent() {
    let now = Instant::now();
    let fast = PeerKey(0);
    let mut scheduler = setup(2, 1);
    let picker = default_picker(&scheduler);
    register(&mut scheduler, fast.0, estimate(1000, 10, 1));
    scheduler.set_deadline(PieceIndex(1), now + ms(50));
    assert!(scheduler.adopt_request(fast, block(1, 0), now));
    for (urgent, victim) in [(5, 50), (20, 19), (20, 20)] {
        scheduler.set_deadline(PieceIndex(0), now + ms(urgent));
        scheduler.set_deadline(PieceIndex(1), now + ms(victim));
        assert_eq!(
            scheduler.pick_time_critical_with_actions(&picker, fast, now, 1),
            PickActions::default()
        );
        assert_eq!(
            scheduler.peer_queue(fast).next(),
            Some((block(1, 0), now + ms(victim)))
        );
    }
}

#[test]
fn full_peer_ranking_is_stable_and_preemption_respects_skip_and_capacity() {
    let now = Instant::now();
    let first = PeerKey(0);
    let second = PeerKey(1);
    let mut scheduler = setup(3, 1);
    let mut picker = default_picker(&scheduler);
    for peer in [second, first] {
        register(&mut scheduler, peer.0, estimate(1000, 5, 1));
        scheduler.set_deadline(PieceIndex(peer.0 + 1), now + ms(100));
        assert!(scheduler.adopt_request(peer, block(peer.0 + 1, 0), now));
    }
    scheduler.set_deadline(PieceIndex(0), now + ms(20));
    assert!(!scheduler.adopt_request(first, block(0, 0), now));
    picker.set_priority(PieceIndex(0), crate::Priority::Skip);
    assert_eq!(
        scheduler.pick_time_critical_with_actions(&picker, first, now, 1),
        PickActions::default()
    );
    picker.set_priority(PieceIndex(0), crate::Priority::Normal);
    assert_eq!(
        scheduler.pick_time_critical_with_actions(&picker, second, now, 1),
        PickActions::default()
    );
    scheduler.update_peer(first, estimate(1000, 5, 0));
    assert_eq!(
        scheduler.pick_time_critical_with_actions(&picker, first, now, 1),
        PickActions::default()
    );
    assert_eq!(
        scheduler.pick_time_critical_with_actions(&picker, second, now, 1),
        PickActions {
            requests: vec![block(0, 0)],
            cancel: Some((second, block(2, 0)))
        }
    );
}

#[test]
fn duplicates_are_limited_to_four_per_rolling_second_and_use_the_next_eligible_peer() {
    let now = Instant::now();
    let slow = PeerKey(0);
    let fast = PeerKey(1);
    let backup = PeerKey(2);
    let mut scheduler = setup(5, 1);
    let picker = default_picker(&scheduler);
    register(&mut scheduler, slow.0, estimate(1, 5000, 5));
    register(&mut scheduler, fast.0, estimate(1000, 1, 5));
    register(&mut scheduler, backup.0, estimate(20, 5, 5));
    for piece in 0..5 {
        scheduler.set_deadline(PieceIndex(piece), now + ms(3000));
        assert!(scheduler.adopt_request(slow, block(piece, 0), now));
    }
    let duplicates = scheduler.pick_time_critical_with_actions(&picker, fast, now, 5);
    assert_eq!(
        duplicates.requests,
        [block(0, 0), block(1, 0), block(2, 0), block(3, 0)]
    );
    assert_eq!(
        scheduler
            .pick_time_critical_with_actions(&picker, backup, now, 5)
            .requests,
        [block(4, 0)]
    );
    for block in duplicates.requests {
        scheduler.on_request_timeout(fast, block);
    }
    assert!(
        scheduler
            .pick_time_critical_with_actions(&picker, fast, now + ms(999), 5)
            .requests
            .is_empty()
    );
    let retry = scheduler.pick_time_critical_with_actions(&picker, fast, now + ms(1000), 5);
    assert_eq!(retry.requests.len(), 4);
    let arrival = scheduler.on_block_received(fast, retry.requests[0]);
    assert_eq!(arrival.request_sent, Some(now + ms(1000)));
    assert_eq!(arrival.cancel, [Some(slow), None]);

    let arrival = scheduler.on_block_received(slow, block(4, 0));
    assert_eq!(arrival.request_sent, None);
    assert_eq!(arrival.cancel, [None, Some(backup)]);
}

#[test]
fn an_arrival_reports_the_serialization_delay_of_the_queue_it_waited_behind() {
    let now = Instant::now();
    let peer = PeerKey(0);
    let mut scheduler = setup(3, 1);
    let picker = default_picker(&scheduler);
    // 10 blocks per second: each block takes 100 ms on the wire.
    let mut est = estimate(10, 20, 3);
    est.other_queued_bytes = u64::from(BLOCK_SIZE);
    register(&mut scheduler, peer.0, est);
    for piece in 0..3 {
        scheduler.set_deadline(PieceIndex(piece), now + ms(5000));
    }
    assert_eq!(scheduler.pick_time_critical(&picker, peer, now, 3).len(), 3);
    // The third request sat behind one foreign block and two of ours, and counts its own.
    let arrival = scheduler.on_block_received(peer, block(2, 0));
    assert_eq!(arrival.request_sent, Some(now));
    assert_eq!(arrival.request_queue_delay, ms(400));
    // The first one only waited behind the foreign block.
    let arrival = scheduler.on_block_received(peer, block(0, 0));
    assert_eq!(arrival.request_queue_delay, ms(200));
    // No sample, no delay.
    assert_eq!(
        scheduler
            .on_block_received(peer, block(2, 0))
            .request_queue_delay,
        Duration::ZERO
    );
}
