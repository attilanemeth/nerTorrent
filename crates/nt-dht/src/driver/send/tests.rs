use super::*;

fn packet(now: Instant, id: u8, len: usize, kind: Kind) -> Packet {
    Packet {
        kind,
        datagram: Outgoing {
            to: ([10, 0, 0, id], 6881).into(),
            bytes: vec![id; len],
        },
        dequeued_at: now,
    }
}

fn sent_ids(out: &[Out]) -> Vec<u8> {
    out.iter()
        .filter_map(|event| match event {
            Out::Send { bytes, .. } => bytes.first().copied(),
            _ => None,
        })
        .collect()
}

#[test]
fn a_blocked_reply_survives_a_full_lookup_queue_and_goes_first() {
    let now = Instant::now();
    let mut outbox = Outbox::new(10);
    let mut budget = Budget::new(10);
    let mut out = Vec::new();
    let query = Kind::Lookup(QueryTag::Other);

    for (id, len, kind) in [
        (1, 10, query),
        (2, 10, query),
        (3, 10, query),
        (4, 3, Kind::Reply),
    ] {
        outbox.offer(
            packet(now, id, len, kind),
            now,
            |_| true,
            &mut budget,
            &mut out,
        );
    }
    assert_eq!(outbox.queued_bytes, 10);
    assert_eq!(outbox.queue.len(), 1);
    assert!(!outbox.ready_for_node(now, &mut budget, &mut out));
    assert_eq!(
        outbox.next_deadline(now, WINDOW * 3, &budget),
        Some(now + WINDOW)
    );

    let next = now + WINDOW;
    budget.refill(next);
    assert!(!outbox.ready_for_node(next, &mut budget, &mut out));
    outbox.flush(next, WINDOW * 3, |_| true, &mut budget, &mut out);
    assert_eq!(sent_ids(&out), [1, 4]);

    let next = next + WINDOW;
    budget.refill(next);
    outbox.flush(next, WINDOW * 3, |_| true, &mut budget, &mut out);
    assert_eq!(outbox.queued_bytes, 0);
    assert_eq!(sent_ids(&out), [1, 4, 2]);
}

#[test]
fn an_unsent_lookup_expires_at_its_deadline() {
    let now = Instant::now();
    let mut outbox = Outbox::new(10);
    let mut budget = Budget::new(10);
    let mut out = Vec::new();
    let query = Kind::Lookup(QueryTag::Other);
    for (id, len) in [(1, 10), (2, 5)] {
        outbox.offer(
            packet(now, id, len, query),
            now,
            |_| true,
            &mut budget,
            &mut out,
        );
    }
    let next = now + WINDOW;
    budget.refill(next);
    outbox.flush(next, WINDOW, |_| true, &mut budget, &mut out);

    assert_eq!(outbox.queued_bytes, 0);
    assert_eq!(sent_ids(&out), [1]);
}

#[test]
fn oversized_control_packet_is_paced_at_the_configured_rate() {
    let now = Instant::now();
    let mut outbox = Outbox::new(0);
    let mut budget = Budget::new(10);
    let mut out = Vec::new();
    assert!(outbox.ready_for_node(now, &mut budget, &mut out));
    outbox.offer(
        packet(now, 1, 21, Kind::Reply),
        now,
        |_| true,
        &mut budget,
        &mut out,
    );
    assert_eq!(sent_ids(&out), [1]);
    assert!(!outbox.ready_for_node(now, &mut budget, &mut out));
    assert_eq!(
        outbox.next_deadline(now, WINDOW, &budget),
        Some(now + WINDOW * 3)
    );

    budget.refill(now + WINDOW * 2);
    assert!(!outbox.ready_for_node(now + WINDOW * 2, &mut budget, &mut out));
    budget.refill(now + WINDOW * 3);
    assert!(outbox.ready_for_node(now + WINDOW * 3, &mut budget, &mut out));
}
