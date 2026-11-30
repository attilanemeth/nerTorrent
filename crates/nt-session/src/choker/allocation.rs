use std::cmp::Reverse;

use super::{DOWNLOAD_MINIMUM, TorrentId, TorrentState};

#[derive(Debug, Default, Clone, Copy)]
pub(super) struct Allocator {
    download_cursor: Option<TorrentId>,
    seed_cursor: Option<TorrentId>,
    remainder_cursor: Option<TorrentId>,
    trial_cursor: Option<TorrentId>,
    seed_trial_cursor: Option<TorrentId>,
}

impl Allocator {
    pub(super) fn allocate(&mut self, plans: &mut [Plan], slots: usize) {
        let slots = give_minimum(
            plans,
            slots,
            TorrentState::Leeching,
            DOWNLOAD_MINIMUM,
            &mut self.download_cursor,
        );
        let slots = give_minimum(
            plans,
            slots,
            TorrentState::Seeding,
            1,
            &mut self.seed_cursor,
        );
        if slots > 0 {
            divide_surplus(plans, slots, &mut self.remainder_cursor);
        }
    }

    pub(super) fn reserve_trials(&mut self, plans: &mut [Plan], slots: usize) {
        let remaining = self.reserve_trial_slots(plans, slots, false);
        if remaining > 0 {
            // Single-slot seeds can supply the remaining trials while the session
            // retains regular service.
            let regular: usize = plans.iter().map(|plan| plan.quota - plan.trials).sum();
            self.reserve_trial_slots(plans, remaining.min(regular.saturating_sub(1)), true);
        }
    }

    fn reserve_trial_slots(
        &mut self,
        plans: &mut [Plan],
        mut slots: usize,
        allow_single_seed: bool,
    ) -> usize {
        let cursor = if allow_single_seed {
            &mut self.seed_trial_cursor
        } else {
            &mut self.trial_cursor
        };
        let start = plans.partition_point(|plan| Some(plan.id) <= *cursor);
        let (before, after) = plans.split_at_mut(start);
        while slots > 0 {
            let previous = slots;
            for plan in after.iter_mut().chain(before.iter_mut()) {
                if (allow_single_seed || plan.state == TorrentState::Leeching || plan.quota > 1)
                    && plan.trials < plan.trial_capacity()
                {
                    plan.trials += 1;
                    *cursor = Some(plan.id);
                    slots -= 1;
                    if slots == 0 {
                        break;
                    }
                }
            }
            if slots == previous {
                break;
            }
        }
        slots
    }
}

/// A torrent's allocation for the current pass.
#[derive(Debug)]
pub(super) struct Plan {
    pub(super) id: TorrentId,
    state: TorrentState,
    held: usize,
    demand: usize,
    pub(super) quota: usize,
    pub(super) trials: usize,
    remainder: u128,
}

impl Plan {
    pub(super) fn new(id: TorrentId, state: TorrentState, held: usize, demand: usize) -> Self {
        Self {
            id,
            state,
            held,
            demand,
            quota: 0,
            trials: 0,
            remainder: 0,
        }
    }

    pub(super) fn trial_capacity(&self) -> usize {
        if self.demand <= self.quota {
            return 0;
        }
        match self.quota {
            1 => 1,
            quota => quota.saturating_sub(1),
        }
    }
}

fn give_minimum(
    plans: &mut [Plan],
    mut slots: usize,
    state: TorrentState,
    minimum: usize,
    cursor: &mut Option<TorrentId>,
) -> usize {
    if slots == 0 {
        return 0;
    }
    let start = plans.partition_point(|plan| Some(plan.id) <= *cursor);
    let (before, after) = plans.split_at_mut(start);
    for tier in 1..=minimum {
        for plan in after.iter_mut().chain(before.iter_mut()) {
            if plan.state == state && plan.held + plan.quota < tier && plan.quota < plan.demand {
                plan.quota += 1;
                slots -= 1;
                if slots == 0 {
                    *cursor = Some(plan.id);
                    return 0;
                }
            }
        }
    }
    slots
}

fn divide_surplus(plans: &mut [Plan], slots: usize, remainder_cursor: &mut Option<TorrentId>) {
    let unmet: usize = plans.iter().map(|plan| plan.demand - plan.quota).sum();
    if slots >= unmet {
        for plan in plans {
            plan.quota = plan.demand;
        }
        return;
    }

    let mut remaining = slots;
    for plan in plans.iter_mut() {
        // Use the common denominator for exact integer shares, even at extreme limits.
        let share = slots as u128 * (plan.demand - plan.quota) as u128;
        let whole = (share / unmet as u128) as usize;
        plan.quota += whole;
        remaining -= whole;
        plan.remainder = share % unmet as u128;
    }
    if remaining > 0 {
        // Only non-integral shares can receive a remainder slot. Their sum equals
        // remaining, and each is less than one.
        plans.sort_unstable_by_key(|plan| {
            (
                Reverse(plan.remainder),
                Some(plan.id) <= *remainder_cursor,
                plan.id,
            )
        });
        for plan in &mut plans[..remaining] {
            plan.quota += 1;
            *remainder_cursor = Some(plan.id);
        }
        plans.sort_unstable_by_key(|plan| plan.id);
    }
}
