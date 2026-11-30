use std::collections::VecDeque;

use super::*;

struct Transfer {
    block: BlockRef,
    ready_ms: u64,
    left: u32,
    cancel_ms: Option<u64>,
}

struct SimPeer {
    rtt_ms: u64,
    rate: u64,
    queue: VecDeque<Transfer>,
}

impl SimPeer {
    fn step(&mut self, tick: u64, arrivals: &mut Vec<BlockRef>, wasted: &mut u64) {
        self.queue.retain(|transfer| {
            if transfer.cancel_ms.is_some_and(|at| at <= tick) {
                *wasted += u64::from(transfer.block.len - transfer.left);
                false
            } else {
                true
            }
        });
        let mut budget = (self.rate / 1000) as u32;
        while let Some(transfer) = self.queue.front_mut() {
            if transfer.ready_ms > tick || budget == 0 {
                break;
            }
            let sent = budget.min(transfer.left);
            budget -= sent;
            transfer.left -= sent;
            if transfer.left == 0
                && let Some(transfer) = self.queue.pop_front()
            {
                arrivals.push(transfer.block);
            }
        }
    }

    fn request(&mut self, block: BlockRef, tick: u64) {
        self.queue.push_back(Transfer {
            block,
            ready_ms: tick + self.rtt_ms,
            left: block.len,
            cancel_ms: None,
        });
    }

    fn cancel(&mut self, block: BlockRef, tick: u64) {
        if let Some(transfer) = self
            .queue
            .iter_mut()
            .find(|transfer| transfer.block == block)
        {
            transfer.cancel_ms = Some(tick + self.rtt_ms.div_ceil(2));
        }
    }

    fn estimate(&self) -> PeerEstimate {
        PeerEstimate {
            bytes_per_sec: self.rate,
            rtt: ms(self.rtt_ms),
            other_queued_bytes: 0,
            request_limit: 6,
        }
    }
}

#[test]
fn sustained_playback_with_mixed_peers_and_a_rate_drop() {
    const PIECES: u32 = 256;
    const PIECE_LEN: u32 = 4 * BLOCK_SIZE;
    const BITRATE: u64 = 640 * 1024;
    const PLAYBACK_START_MS: u64 = 220;
    const PIECE_MS: u64 = (PIECE_LEN as u64) * 1000 / BITRATE;
    const LOOKAHEAD: u32 = 8;
    let origin = Instant::now();
    let playback_start = origin + ms(PLAYBACK_START_MS);
    let mut scheduler = setup(PIECES, 4);
    let picker = default_picker(&scheduler);
    let mut peers: Vec<_> = [(4, 1_150_000), (18, 480_000), (29, 390_000), (45, 270_000)]
        .into_iter()
        .map(|(rtt_ms, rate)| SimPeer {
            rtt_ms,
            rate,
            queue: VecDeque::new(),
        })
        .collect();
    for (i, peer) in peers.iter().enumerate() {
        let mut pieces = Bitfield::full(PIECES);
        for piece in 1..PIECES {
            if (piece + i as u32).is_multiple_of(5) {
                pieces.clear(piece);
            }
        }
        assert!(scheduler.add_peer(PeerKey(i as u32), pieces, peer.estimate()));
    }

    let mut arrivals = Vec::new();
    let mut scheduled = 0;
    let mut missed = 0;
    let mut wasted = 0;
    let mut completed = 0;
    let end = PLAYBACK_START_MS + u64::from(PIECES) * PIECE_MS + 250;
    for tick in 0..end {
        let now = origin + ms(tick);
        // A fast peer slows down after accepting requests and later recovers.
        if tick == 8 || tick == 250 {
            peers[0].rate = if tick == 8 { 35_000 } else { 870_000 };
            scheduler.update_peer(PeerKey(0), peers[0].estimate());
        }
        let playback_piece = (tick.saturating_sub(PLAYBACK_START_MS) / PIECE_MS) as u32;
        let window_end = (playback_piece + LOOKAHEAD).min(PIECES);
        if window_end > scheduled {
            let start = playback_start + ms(u64::from(scheduled) * PIECE_MS);
            scheduler.set_piece_deadlines(scheduled..window_end, start, BITRATE);
            scheduled = window_end;
        }
        while scheduler.poll_missed_deadline(now).is_some() {
            missed += 1;
        }
        for index in 0..peers.len() {
            let peer = PeerKey(index as u32);
            peers[index].step(tick, &mut arrivals, &mut wasted);
            for block in arrivals.drain(..) {
                let arrival = scheduler.on_block_received(peer, block);
                match arrival.outcome {
                    BlockOutcome::Ignored => wasted += u64::from(block.len),
                    BlockOutcome::Accepted => {}
                    BlockOutcome::PieceComplete(piece) => {
                        completed += 1;
                        scheduler.on_piece_hashed(piece, true);
                    }
                }
                for cancel in arrival.cancel.into_iter().flatten() {
                    peers[cancel.0 as usize].cancel(block, tick);
                }
            }
        }
        for (index, peer) in peers.iter_mut().enumerate() {
            // The simulated transport keeps cancelled pipelined requests in its queue
            // until the cancel packet arrives. Hold those slots until then.
            let mut estimate = peer.estimate();
            for transfer in peer
                .queue
                .iter()
                .filter(|transfer| transfer.cancel_ms.is_some())
            {
                estimate.other_queued_bytes += u64::from(transfer.left);
                estimate.request_limit -= 1;
            }
            scheduler.update_peer(PeerKey(index as u32), estimate);
        }
        for (index, peer) in peers.iter_mut().enumerate() {
            for block in scheduler.pick_time_critical(&picker, PeerKey(index as u32), now, 6) {
                peer.request(block, tick);
            }
        }
    }
    eprintln!(
        "streaming simulation: {missed}/{PIECES} missed deadlines, {wasted} duplicate bytes wasted"
    );
    assert_eq!(completed, PIECES);
    assert!(missed * 100 < PIECES);
    assert!(
        wasted > 0,
        "the rate drop should exercise duplicate cancellation"
    );
}
