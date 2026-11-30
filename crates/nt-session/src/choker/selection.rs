use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::time::Instant;

use super::allocation::Plan;
use super::{
    OPTIMISTIC_INTERVAL, Peer, PeerId, SEED_PIECE_QUOTA, SEED_TIME_CAP, SNUB_TIMEOUT, Slot,
    TorrentState,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Round {
    Regular,
    Combined,
    Optimistic,
}

#[derive(Debug)]
pub(super) struct Candidate {
    peer: PeerId,
    rank: (Reverse<u64>, u8, u64),
    prior: Option<Slot>,
    recent_grant: bool,
    weight: u64,
    seed_turn_expired: bool,
    selected: Option<Slot>,
}

impl Candidate {
    pub(super) fn new(
        id: PeerId,
        peer: &Peer,
        prior: Option<Slot>,
        state: TorrentState,
        now: Instant,
    ) -> Self {
        let seed_turn_expired = state == TorrentState::Seeding
            && prior.is_some()
            && (peer.stats.pieces_sent_since_unchoke >= SEED_PIECE_QUOTA
                || peer
                    .last_unchoked_at
                    .is_some_and(|start| now.saturating_duration_since(start) >= SEED_TIME_CAP));
        let rank = match state {
            TorrentState::Leeching => {
                let last_received = peer
                    .stats
                    .last_piece_received_at
                    .unwrap_or(peer.connected_at);
                let snubbed = peer.stats.snubbed
                    || now.saturating_duration_since(last_received) >= SNUB_TIMEOUT;
                let bytes = if snubbed { 0 } else { peer.interval_bytes };
                (
                    Reverse(bytes),
                    u8::from(snubbed) * 2 + u8::from(prior != Some(Slot::Regular)),
                    0,
                )
            }
            TorrentState::Seeding => {
                let priority = match prior {
                    Some(_) if seed_turn_expired => 3,
                    None => 2,
                    Some(Slot::Optimistic) => 1,
                    Some(Slot::Regular) => 0,
                };
                (Reverse(0), priority, peer.seed_wait_order)
            }
        };
        let weight = if now.saturating_duration_since(peer.connected_at) < OPTIMISTIC_INTERVAL {
            3
        } else {
            1
        };
        Self {
            peer: id,
            rank,
            prior,
            recent_grant: prior.is_some()
                && peer.last_unchoked_at.is_some_and(|at| {
                    now.saturating_duration_since(at) < super::per_torrent::MIN_UNCHOKE
                }),
            weight,
            seed_turn_expired,
            selected: None,
        }
    }

    fn key(&self) -> ((Reverse<u64>, u8, u64), PeerId) {
        (self.rank, self.peer)
    }
}

/// Fills a torrent's regular grants, then draws at most one optimistic trial.
pub(super) fn select_torrent_peers(
    candidates: &mut [Candidate],
    slots: usize,
    trial: bool,
    regular: bool,
    rotate_trial: bool,
    rng: &mut SplitMix64,
) -> BTreeMap<PeerId, Slot> {
    let keep_trial = trial && (!rotate_trial || candidates.iter().all(|c| c.prior.is_some()));
    let former_trial = if keep_trial {
        candidates
            .iter()
            .position(|c| c.prior == Some(Slot::Optimistic))
    } else {
        None
    };
    // Keep the trial before its deadline, or when there is no choked peer to try.
    let (held_trial, rest) = if let Some(index) = former_trial {
        candidates.swap(0, index);
        candidates.split_at_mut(1)
    } else {
        candidates.split_at_mut(0)
    };
    let regular_rank = |c: &Candidate| {
        let retain = !regular && c.prior == Some(Slot::Regular);
        (!retain, !c.recent_grant, c.key())
    };
    let quota = slots.min(rest.len());
    if quota < rest.len() {
        rest.select_nth_unstable_by_key(quota, regular_rank);
    }
    let (winners, waiting) = rest.split_at_mut(quota);
    // At a rotation off the regular schedule the departing trial peer was left out of the
    // ranking above. Rank it by the same interval bytes against the weakest regular holder
    // that is past its minimum hold: a better uploader keeps an unchoke as a regular holder.
    if trial
        && rotate_trial
        && !regular
        && held_trial.is_empty()
        && let Some(former) = waiting
            .iter_mut()
            .find(|c| c.prior == Some(Slot::Optimistic))
        && let Some(weakest) = winners
            .iter_mut()
            .filter(|c| c.prior == Some(Slot::Regular) && !c.recent_grant)
            .max_by_key(|c| c.key())
        && former.key() < weakest.key()
    {
        std::mem::swap(former, weakest);
    }
    // If regular reranking took all the choked peers, use its lowest-ranked new
    // holder for the probe and fill that regular slot from the remaining peers.
    if trial
        && rotate_trial
        && held_trial.is_empty()
        && waiting.iter().all(|c| c.prior.is_some())
        && let Some(probe) = winners
            .iter_mut()
            .filter(|c| c.prior.is_none())
            .max_by_key(|c| regular_rank(c))
        && let Some(replacement) = waiting.iter_mut().min_by_key(|c| regular_rank(c))
    {
        std::mem::swap(probe, replacement);
    }
    let mut selected: BTreeMap<_, _> = winners.iter().map(|c| (c.peer, Slot::Regular)).collect();
    if trial {
        let trial = held_trial.first_mut().or_else(|| draw_trial(waiting, rng));
        if let Some(trial) = trial {
            selected.insert(trial.peer, Slot::Optimistic);
        }
    }
    selected
}

pub(super) fn fill_regular(
    candidates: &mut [Candidate],
    quota: usize,
    selected: &mut BTreeMap<PeerId, Slot>,
) {
    if quota < candidates.len() {
        candidates.select_nth_unstable_by_key(quota, Candidate::key);
    }
    for candidate in &candidates[..quota] {
        selected.insert(candidate.peer, Slot::Regular);
    }
}

pub(super) fn select_peers(
    candidates: &mut [Candidate],
    plan: &Plan,
    round: Round,
    rng: &mut SplitMix64,
    selected: &mut BTreeMap<PeerId, Slot>,
) {
    if round == Round::Optimistic {
        // Preserve regular holders ahead of old trials on an optimistic-only tick.
        candidates.sort_unstable_by_key(|candidate| {
            let priority = match candidate.prior {
                Some(Slot::Regular) => 0,
                Some(Slot::Optimistic) => 1,
                None => 2,
            };
            (priority, candidate.key())
        });
    } else {
        candidates.sort_unstable_by_key(Candidate::key);
    }
    let mut trials = plan.trials;
    if round == Round::Regular {
        for candidate in candidates
            .iter_mut()
            .filter(|candidate| {
                candidate.prior == Some(Slot::Optimistic) && !candidate.seed_turn_expired
            })
            .take(plan.trial_capacity())
        {
            candidate.selected = Some(Slot::Optimistic);
            trials += 1;
        }
    }
    for candidate in candidates
        .iter_mut()
        .filter(|candidate| candidate.selected.is_none())
        .take(plan.quota - trials)
    {
        candidate.selected = Some(Slot::Regular);
    }
    if round != Round::Regular {
        for _ in 0..trials {
            if let Some(candidate) = draw_trial(candidates, rng) {
                candidate.selected = Some(Slot::Optimistic);
            }
        }
    }
    for candidate in candidates {
        if let Some(slot) = candidate.selected {
            selected.insert(candidate.peer, slot);
        }
    }
}

fn draw_trial<'a>(
    candidates: &'a mut [Candidate],
    rng: &mut SplitMix64,
) -> Option<&'a mut Candidate> {
    let tier = |candidate: &Candidate| match candidate.prior {
        None => 0,
        Some(Slot::Regular) => 1,
        Some(Slot::Optimistic) => 2,
    };
    let mut weights = [0; 3];
    for candidate in candidates
        .iter()
        .filter(|candidate| candidate.selected.is_none())
    {
        weights[tier(candidate)] += candidate.weight;
    }
    let (preferred, &total) = weights
        .iter()
        .enumerate()
        .find(|&(_, &weight)| weight > 0)?;
    let mut ticket = rng.below(total);
    for candidate in candidates
        .iter_mut()
        .filter(|candidate| candidate.selected.is_none() && tier(candidate) == preferred)
    {
        if ticket < candidate.weight {
            return Some(candidate);
        }
        ticket -= candidate.weight;
    }
    None
}

#[derive(Debug)]
pub(super) struct SplitMix64(pub(super) u64);

impl SplitMix64 {
    fn below(&mut self, bound: u64) -> u64 {
        // SplitMix64 with rejection sampling for an unbiased bounded draw.
        let threshold = bound.wrapping_neg() % bound;
        loop {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut value = self.0;
            value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            value ^= value >> 31;
            if value >= threshold {
                return value % bound;
            }
        }
    }
}
