use super::*;

#[test]
fn slow_piece_and_truncated_frame_share_deadline_policy() {
    let mut torrent = Torrent::new(0, 4, Some(BanReason::FrameTimeout), 0);
    let start = SimInstant::ZERO;
    torrent.poll(start, 0);
    assert!(torrent.request(start)); // Slow peer.
    assert!(torrent.request(start)); // Fast seed.
    assert!(torrent.request(start)); // Fast leecher.
    torrent.receive(start + TICK);
    assert_eq!(torrent.disk_bytes(), DISK_LIMIT);

    torrent.receive(start + TICK * 6);
    assert!(torrent.report.bans.is_empty());
    torrent.receive(start + FRAME_DEADLINE);
    assert_eq!(
        torrent.report.bans,
        [Ban {
            peer: HOSTILE,
            reason: BanReason::FrameTimeout,
            at: FRAME_DEADLINE,
        }]
    );
    assert!(torrent.peers[1].connected);
    assert_eq!(torrent.report.slow_blocks, 0);

    // The slow frame arrives before its own deadline and waits for disk capacity.
    let after_deadline = start + Duration::from_secs(5);
    torrent.receive(after_deadline);
    assert_eq!(torrent.report.disk_backpressure_ticks, 1);
    assert!(torrent.write(after_deadline));
    torrent.receive(after_deadline);
    assert_eq!(torrent.report.slow_blocks, 1);
    assert!(torrent.write(after_deadline));
    assert!(torrent.write(after_deadline));
    assert_eq!(torrent.picker.we_have().count_ones(), 3);
    assert_eq!(torrent.report.bans.len(), 1);
    assert_eq!(torrent.report().invariants, Ok(()));
}

#[test]
fn late_complete_piece_bans_an_ordinary_peer() {
    let mut torrent = Torrent::new(0, 1, None, 0);
    torrent.network.set_link(
        node(0),
        CLIENT,
        LinkConfig {
            bytes_per_sec: 2 * 1024,
            ..LinkConfig::default()
        },
    );
    let start = SimInstant::ZERO;
    assert!(torrent.request(start));
    torrent.receive(start + FRAME_DEADLINE);
    assert!(torrent.peers[0].connected);
    // Even if the next poll sees a complete frame, its delivery missed the deadline.
    let elapsed = Duration::from_secs(9);
    torrent.receive(start + elapsed);
    assert!(!torrent.peers[0].connected);
    assert_eq!(
        torrent.report.bans,
        [Ban {
            peer: 0,
            reason: BanReason::FrameTimeout,
            at: elapsed,
        }]
    );
    assert!(torrent.disk.is_empty());
    assert_eq!(torrent.receive_bytes(), 0);
    assert_eq!(torrent.report().invariants, Ok(()));
}

#[test]
fn invalid_bitfield_disconnects_at_either_validation_stage() {
    let decoder = Decoder::for_pieces(PIECES).with_max_block_len(BLOCK_BYTES);
    for decoder in [decoder, decoder.with_max_message_len(0)] {
        let mut torrent = Torrent::new(0, 2, Some(BanReason::InvalidMessage), 0);
        torrent.decoder = decoder;
        torrent.poll(SimInstant::ZERO, 0);
        assert!(!torrent.peers[HOSTILE].connected);
        assert_eq!(
            torrent.report.bans,
            [Ban {
                peer: HOSTILE,
                reason: BanReason::InvalidMessage,
                at: Duration::ZERO,
            }]
        );
        assert_eq!(torrent.receive_bytes(), 0);
        assert_eq!(torrent.report().invariants, Ok(()));
    }
}

#[test]
fn transient_disk_overflow_is_reported_after_drain() {
    let mut torrent = Torrent::new(0, 2, None, 0);
    // Simulate a job whose charge was missed while the disk was stalled.
    torrent.disk.push_back(DiskJob {
        piece: PieceIndex(0),
        peer: 0,
        payload: Bytes::from(vec![0; BLOCK_BYTES]),
    });
    let start = SimInstant::ZERO;
    assert!(torrent.request(start));
    assert!(torrent.request(start));
    let now = start + Duration::from_millis(3300);
    torrent.receive(now);
    assert_eq!(torrent.disk_bytes(), DISK_LIMIT + FRAME_BYTES);

    assert!(torrent.disk.pop_front().is_some());
    assert!(torrent.write(now));
    assert!(torrent.write(now));
    assert_eq!(torrent.disk_bytes(), 0);
    assert_eq!(torrent.report.disk_queue.current_bytes, 0);
    let report = torrent.report();
    assert_eq!(report.disk_queue.peak_bytes, DISK_LIMIT + FRAME_BYTES);
    assert_eq!(
        report.invariants,
        Err(format!(
            "disk queue held {} live bytes with {FRAME_BYTES} charged and a {DISK_LIMIT} byte limit",
            2 * FRAME_BYTES
        ))
    );
}
