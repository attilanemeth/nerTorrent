//! Weighted allowances for one contended root download refill.

use std::collections::{HashMap, hash_map::Entry};

use super::state::{Arena, DownloadShare, Receipt};
use super::{DOWNLOAD, ROOT};

const ONE_BYTE: i64 = 1 << 32;

#[derive(Debug)]
struct Contender {
    child: usize,
    weight: u64,
    cap: u64,
    bytes: u64,
    rounding_credit: i64,
}

#[derive(Debug)]
struct ShareBoundary {
    bytes: u128,
    weight: u64,
    starts: bool,
}

/// A torrent's unpaid download share overage, including fractional repayment.
#[derive(Debug)]
pub struct DownloadShareDebt {
    bytes: u64,
    fraction_paid: u32,
}

#[derive(Debug, Default)]
pub(super) struct DownloadShares {
    generation: u64,
    // Sum of remaining allowances. Any additional root tokens are unreserved.
    reserved: Option<u64>,
    contenders: Vec<Contender>,
    boundaries: Vec<ShareBoundary>,
    debts: HashMap<usize, DownloadShareDebt>,
}

impl DownloadShares {
    pub(super) fn invalidate(&mut self) {
        self.generation += 1;
        self.reserved = None;
    }

    pub(super) fn disable(&mut self) {
        self.invalidate();
        self.debts.clear();
    }

    pub(super) fn has_debt(&self, child: usize) -> bool {
        self.debts.contains_key(&child)
    }

    pub(super) fn take_debt(&mut self, child: usize) -> Option<DownloadShareDebt> {
        self.debts.remove(&child)
    }

    pub(super) fn restore_debt(&mut self, child: usize, debt: DownloadShareDebt) {
        self.debts.insert(child, debt);
    }

    pub(super) fn resize(&mut self, nodes: &mut Arena, balance: u64) {
        let Some(reserved) = self.reserved.filter(|&reserved| reserved > balance) else {
            return;
        };
        // Scale cumulative endpoints so the resized allowances sum to the
        // new balance, including any whole-byte rounding remainder.
        let mut original = 0;
        let mut scaled = 0;
        for contender in &self.contenders {
            let share = &mut nodes[contender.child].download_share;
            if share.generation == self.generation {
                original += share.remaining;
                let end =
                    (u128::from(original) * u128::from(balance) / u128::from(reserved)) as u64;
                share.remaining = end - scaled;
                scaled = end;
            }
        }
        self.reserved = Some(scaled);
    }

    pub(super) fn discard(&mut self, nodes: &mut Arena, child: usize) -> bool {
        let share = std::mem::take(&mut nodes[child].download_share);
        if share.generation == self.generation
            && let Some(reserved) = &mut self.reserved
        {
            *reserved -= share.remaining;
            return share.remaining != 0;
        }
        false
    }

    pub(super) fn trim(&mut self, nodes: &mut Arena, child: usize, now: u128) -> bool {
        let remaining = self.own_share(nodes, child);
        if remaining != 0
            && let Some(reserved) = &mut self.reserved
        {
            let usable = downstream_credit(nodes, child, remaining, now, false);
            nodes[child].download_share.remaining = usable;
            *reserved -= remaining - usable;
            return usable < remaining;
        }
        false
    }

    pub(super) fn active(&self) -> bool {
        self.reserved.is_some()
    }

    // The root bucket was refreshed when these allowances were established.
    pub(super) fn bound(&self, nodes: &Arena, child: usize, available: u32) -> u32 {
        let Some(reserved) = self.reserved else {
            return available;
        };
        let own = self.own_share(nodes, child);
        if own >= u64::from(available) {
            available
        } else {
            u64::from(available).min(own + free_credit(nodes, reserved)) as u32
        }
    }

    fn own_share(&self, nodes: &Arena, child: usize) -> u64 {
        let share = &nodes[child].download_share;
        if share.generation == self.generation {
            share.remaining
        } else {
            0
        }
    }

    /// Returns the part of the grant taken from the child's reservation and its generation.
    pub(super) fn spend(&mut self, nodes: &mut Arena, child: usize, bytes: u64) -> (u64, u64) {
        let share = &mut nodes[child].download_share;
        if let Some(reserved) = &mut self.reserved
            && share.generation == self.generation
        {
            let spent = bytes.min(share.remaining);
            share.remaining -= spent;
            *reserved -= spent;
            return (spent, self.generation);
        }
        (0, 0)
    }

    // Limit what the root can pay immediately so an oversize chunk cannot
    // consume another child's reservation.
    pub(super) fn charge_overage(
        &mut self,
        nodes: &mut Arena,
        child: usize,
        bytes: u64,
        grant: Option<Receipt>,
        now: u128,
    ) -> u64 {
        let (available, overage) = if let Some(reserved) = self.reserved {
            let available = self.own_share(nodes, child) + free_credit(nodes, reserved);
            self.spend(nodes, child, bytes);
            (available, bytes.saturating_sub(available))
        } else if let Some(grant) =
            grant.filter(|grant| grant.share_generation != 0 || grant.issued_at != now)
        {
            // A late chunk can arrive before the current waiters get their grants.
            let free = credit_after_waiters(nodes, child, now);
            let overage = if grant.share_generation != 0 {
                // The original share has expired. Charge its excess against future shares.
                bytes
            } else {
                free.map_or(0, |credit| bytes.saturating_sub(credit))
            };
            (free.unwrap_or(u64::MAX), overage)
        } else {
            return u64::MAX;
        };
        if overage != 0 {
            self.debts
                .entry(child)
                .and_modify(|debt| debt.bytes = debt.bytes.saturating_add(overage))
                .or_insert(DownloadShareDebt {
                    bytes: overage,
                    fraction_paid: 0,
                });
        }
        available
    }

    pub(super) fn refundable(
        &self,
        nodes: &mut Arena,
        child: usize,
        generation: u64,
        bytes: u64,
        recheck_at: Option<u128>,
    ) -> u64 {
        if self.reserved.is_none()
            || generation != self.generation
            || nodes[child].download_share.generation != generation
        {
            return 0;
        }
        if let Some(now) = recheck_at {
            let remaining = nodes[child].download_share.remaining;
            downstream_credit(nodes, child, remaining + bytes, now, false).saturating_sub(remaining)
        } else {
            bytes
        }
    }

    pub(super) fn restore(&mut self, nodes: &mut Arena, child: usize, bytes: u64) {
        if let Some(reserved) = &mut self.reserved {
            nodes[child].download_share.remaining += bytes;
            *reserved += bytes;
        }
    }

    pub(super) fn refill(&mut self, nodes: &mut Arena, now: u128) {
        let previous = self.generation;
        self.invalidate();
        let active = nodes[ROOT].queue(DOWNLOAD).active.len();
        if active < 2 {
            return;
        }
        let Some(bucket) = &mut nodes[ROOT].lanes[DOWNLOAD].bucket else {
            return;
        };
        if bucket.rate() == 0 {
            return;
        }
        let balance = bucket.balance(now);
        self.contenders.clear();
        let mut queued_children = 0;
        for i in 0..active {
            let child = nodes[ROOT].queue(DOWNLOAD).active[i];
            if nodes[child].queued(DOWNLOAD) == 0 {
                continue;
            }
            queued_children += 1;
            // Keep the rounding credit through ticks with no whole root byte.
            let cap = downstream_credit(nodes, child, balance.max(1), now, true);
            if cap != 0 {
                let share = &nodes[child].download_share;
                self.contenders.push(Contender {
                    child,
                    weight: u64::from(nodes[child].weight),
                    cap,
                    bytes: 0,
                    rounding_credit: if share.generation == previous {
                        share.rounding_credit
                    } else {
                        0
                    },
                });
            }
        }
        if queued_children < 2 {
            return;
        }

        // Even a sole eligible child can spend immediately while a capped sibling waits.
        // Include queued DHT/tracker classes so a busy swarm cannot starve them.
        let reserved = if balance > 0
            && !self.debts.is_empty()
            && self
                .contenders
                .iter()
                .any(|contender| self.debts.contains_key(&contender.child))
        {
            apportion_with_debt(
                &mut self.contenders,
                &mut self.debts,
                &mut self.boundaries,
                balance,
            )
        } else {
            apportion(&mut self.contenders, balance)
        };
        self.reserved = Some(reserved);
        for contender in &self.contenders {
            nodes[contender.child].download_share = DownloadShare {
                generation: self.generation,
                remaining: contender.bytes,
                rounding_credit: contender.rounding_credit,
            };
        }
    }
}

fn free_credit(nodes: &Arena, reserved: u64) -> u64 {
    nodes[ROOT].lanes[DOWNLOAD]
        .bucket
        .as_ref()
        .map_or(0, |bucket| bucket.tokens().saturating_sub(reserved))
}

fn apportion_with_debt(
    contenders: &mut [Contender],
    debts: &mut HashMap<usize, DownloadShareDebt>,
    boundaries: &mut Vec<ShareBoundary>,
    balance: u64,
) -> u64 {
    boundaries.clear();
    let mut total_cap = 0u64;
    for child in &*contenders {
        let debt = debts
            .get(&child.child)
            .map_or(0, |debt| u128::from(debt.bytes));
        boundaries.extend([
            ShareBoundary {
                bytes: debt,
                weight: child.weight,
                starts: true,
            },
            ShareBoundary {
                bytes: debt + u128::from(child.cap),
                weight: child.weight,
                starts: false,
            },
        ]);
        total_cap = total_cap.saturating_add(child.cap);
    }
    // Find the common weighted entitlement whose spendable part fills the
    // root balance. Each child first repays debt, then spends up to its cap.
    // Count overage and new grants on the same basis as the other children's
    // grants, even if the global bucket has already made up the overage.
    boundaries.sort_unstable_by(|a, b| {
        (a.bytes * u128::from(b.weight)).cmp(&(b.bytes * u128::from(a.weight)))
    });
    let target = balance.min(total_cap);
    let mut credit = u128::from(target);
    let mut weight = 0u128;
    for boundary in boundaries {
        let slope = u128::from(boundary.weight);
        if weight != 0 && credit * slope <= boundary.bytes * weight {
            break;
        }
        if boundary.starts {
            credit += boundary.bytes;
            weight += slope;
        } else {
            credit -= boundary.bytes;
            weight -= slope;
        }
    }

    let mut leftover = target;
    let mut fractional = 0;
    for i in 0..contenders.len() {
        let child = &mut contenders[i];
        let entitlement = credit * u128::from(child.weight);
        let usable = if let Entry::Occupied(mut entry) = debts.entry(child.child) {
            let debt = entry.get_mut();
            let usable = entitlement.saturating_sub(u128::from(debt.bytes) * weight);
            debt.bytes -= (entitlement / weight).min(u128::from(debt.bytes)) as u64;
            if debt.bytes != 0 {
                // A low-weight child's entitlement can repay less than one byte.
                let fraction = ((entitlement % weight) * ONE_BYTE as u128 / weight) as u32;
                let (fraction, whole) = debt.fraction_paid.overflowing_add(fraction);
                debt.bytes -= u64::from(whole);
                debt.fraction_paid = fraction;
            }
            if debt.bytes == 0 {
                entry.remove();
            }
            usable
        } else {
            entitlement
        };
        let cap = u128::from(child.cap) * weight;
        child.bytes = (usable.min(cap) / weight) as u64;
        leftover -= child.bytes;
        if usable >= cap {
            child.rounding_credit = 0;
        } else if usable % weight != 0 {
            let fraction = (usable % weight) * ONE_BYTE as u128 / weight;
            child.rounding_credit = child.rounding_credit.saturating_add(fraction as i64);
            contenders.swap(i, fractional);
            fractional += 1;
        }
    }
    round_up(&mut contenders[..fractional], leftover);
    target
}

// Returns the unreserved balance when another root child can use some credit.
fn credit_after_waiters(nodes: &mut Arena, reader: usize, now: u128) -> Option<u64> {
    let balance = nodes[ROOT].lanes[DOWNLOAD]
        .bucket
        .as_mut()
        .map_or(0, |bucket| bucket.balance(now));
    let mut available = balance;
    for i in 0..nodes[ROOT].queue(DOWNLOAD).active.len() {
        let child = nodes[ROOT].queue(DOWNLOAD).active[i];
        if child != reader && nodes[child].queued(DOWNLOAD) != 0 {
            available -= downstream_credit(nodes, child, available, now, true);
            if available == 0 {
                break;
            }
        }
    }
    (available < balance).then_some(available)
}

fn downstream_credit(
    nodes: &mut Arena,
    child: usize,
    root_balance: u64,
    now: u128,
    queued_only: bool,
) -> u64 {
    let cap = nodes[child].lanes[DOWNLOAD]
        .bucket
        .as_mut()
        .map_or(root_balance, |bucket| bucket.balance(now).min(root_balance));
    let Some(group) = &nodes[child].group else {
        return cap;
    };
    if cap == 0 {
        return cap;
    }
    let peers = if queued_only {
        group.queues[DOWNLOAD].active.len()
    } else {
        group.members.len()
    };
    let mut credit = 0;
    for i in 0..peers {
        let leaf = if queued_only {
            nodes[child].queue(DOWNLOAD).active[i]
        } else {
            // A peer can spend the retained share without having queued at refill.
            nodes[child]
                .group
                .as_ref()
                .expect("only groups have members")
                .members[i]
        };
        let lane = &mut nodes[leaf].lanes[DOWNLOAD];
        if queued_only && lane.wanted == 0 {
            continue;
        }
        let Some(bucket) = &mut lane.bucket else {
            return cap;
        };
        credit += bucket.balance(now).min(cap - credit);
        if credit == cap {
            break;
        }
    }
    credit
}

fn apportion(contenders: &mut [Contender], balance: u64) -> u64 {
    // In ascending cap/weight order, pin capped children to their usable balance
    // and divide the rest among the remaining weights.
    contenders.sort_unstable_by(|a, b| {
        (u128::from(a.cap) * u128::from(b.weight)).cmp(&(u128::from(b.cap) * u128::from(a.weight)))
    });
    let mut weight: u64 = contenders.iter().map(|c| c.weight).sum();
    let mut remaining = balance;
    let mut capped = 0;
    for child in &mut *contenders {
        if u128::from(child.cap) * u128::from(weight)
            > u128::from(remaining) * u128::from(child.weight)
        {
            break;
        }
        child.bytes = child.cap;
        child.rounding_credit = 0;
        capped += 1;
        remaining -= child.cap;
        weight -= child.weight;
    }
    let uncapped = &mut contenders[capped..];
    if uncapped.is_empty() {
        return balance - remaining;
    }
    let mut leftover = remaining;
    for child in &mut *uncapped {
        let numerator = u128::from(remaining) * u128::from(child.weight);
        child.bytes = (numerator / u128::from(weight)) as u64;
        let fraction = (numerator % u128::from(weight)) * ONE_BYTE as u128 / u128::from(weight);
        child.rounding_credit = child.rounding_credit.saturating_add(fraction as i64);
        leftover -= child.bytes;
    }
    round_up(uncapped, leftover);
    balance
}

fn round_up(contenders: &mut [Contender], leftover: u64) {
    if leftover != 0 {
        // Each rounded-up share still fits below its cap. Carry the signed
        // difference into the next refill so sub-byte shares eventually get served.
        let (winners, _, _) = contenders.select_nth_unstable_by_key(leftover as usize, |c| {
            (std::cmp::Reverse(c.rounding_credit), c.child)
        });
        for child in winners {
            child.bytes += 1;
            child.rounding_credit = child.rounding_credit.saturating_sub(ONE_BYTE);
        }
    }
}
