use std::collections::HashMap;
use std::time::Instant;

use nt_core::BlockRef;

use super::agenda::Agenda;
use super::peers::{Peer, PeerPreference};
use super::{Block, DeadlineScheduler, PickActions, block_ref};
use crate::{PeerKey, Picker};

fn latest_request(state: &Peer, agenda: &Agenda) -> Option<(Instant, BlockRef)> {
    state
        .queue
        .iter()
        .map(|&block| (agenda.time(block.piece), block))
        .max()
}

fn replacement_delay(
    state: &Peer,
    agenda: &Agenda,
    block: BlockRef,
    deadline: Instant,
    now: Instant,
) -> Option<f64> {
    if !state.can_preempt(now) || !state.pieces.get(block.piece.0) {
        return None;
    }
    let (victim_deadline, victim) = latest_request(state, agenda)?;
    (victim_deadline > deadline).then(|| state.replacement_delay(block.len, victim.len))
}

pub(super) fn can_rescue(
    peers: &HashMap<PeerKey, Peer>,
    agenda: &Agenda,
    block: BlockRef,
    deadline: Instant,
    now: Instant,
    time_left: f64,
) -> bool {
    peers.values().any(|state| {
        replacement_delay(state, agenda, block, deadline, now)
            .is_some_and(|delay| delay <= time_left)
    })
}

impl DeadlineScheduler {
    pub(super) fn pick_preempting(
        &mut self,
        picker: &Picker,
        peer: PeerKey,
        now: Instant,
    ) -> PickActions {
        let Some((block, victim, duplicate)) = self.find_replacement(picker, peer, now) else {
            return PickActions::default();
        };
        self.on_request_timeout(peer, victim);
        assert!(self.reserve_request(peer, block, now, true));
        let state = self
            .peers
            .get_mut(&peer)
            .expect("registered requesting peer");
        state.last_preemption = Some(now);
        if duplicate {
            state.record_duplicate(now);
        }
        PickActions {
            requests: vec![block],
            cancel: Some((peer, victim)),
        }
    }

    fn find_replacement(
        &mut self,
        picker: &Picker,
        peer: PeerKey,
        now: Instant,
    ) -> Option<(BlockRef, BlockRef, bool)> {
        let requester = &self.peers[&peer];
        let (victim_deadline, victim) = latest_request(requester, &self.agenda)?;
        let mut preference = PeerPreference::new(peer);
        for deadline in self.agenda.ordered(&mut self.frontier) {
            if deadline.reported || deadline.at >= victim_deadline {
                break;
            }
            if deadline.at <= now
                || !requester.pieces.get(deadline.piece.0)
                || picker.skipped.get(deadline.piece.0)
            {
                continue;
            }
            let piece = &self.pieces[&deadline.piece];
            if piece.remaining == 0 {
                continue;
            }
            let time_left = (deadline.at - now).as_secs_f64();
            // As on the free-slot path, consider unrequested blocks before duplicates.
            for duplicate in [false, true] {
                if duplicate && !requester.can_duplicate(now) {
                    break;
                }
                for (index, state) in piece.blocks.iter().enumerate() {
                    let block = block_ref(deadline.piece, piece.len, index);
                    let except = match *state {
                        Block::Missing([None, None]) if !duplicate => None,
                        Block::Missing([Some(first), None]) if duplicate && first.peer != peer => {
                            if first.remaining_delay(&self.peers[&first.peer], block.len, now)
                                <= time_left
                            {
                                continue;
                            }
                            Some(first.peer)
                        }
                        _ => continue,
                    };
                    let arrival = (requester.replacement_delay(block.len, victim.len), peer);
                    if arrival.0 > time_left {
                        continue;
                    }
                    if preference.no_timely_slot(&self.peers, block, time_left, except, now)
                        && !self.peers.iter().any(|(&key, other)| {
                            key != peer
                                && Some(key) != except
                                && (!duplicate || other.can_duplicate(now))
                                && replacement_delay(other, &self.agenda, block, deadline.at, now)
                                    .is_some_and(|delay| (delay, key) < arrival)
                        })
                    {
                        return Some((block, victim, duplicate));
                    }
                }
            }
        }
        None
    }
}
