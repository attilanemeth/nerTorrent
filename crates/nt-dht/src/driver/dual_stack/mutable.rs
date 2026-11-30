use std::time::{Duration, Instant};

use crate::{
    NodeId, StartError,
    bep46::{MutableUpdate, ResolveResult},
    item::{mutable_target, validate_salt},
    node::MAX_EVENT_SLOTS,
};

use super::DualStackDhtDriver;

#[derive(Debug)]
pub(super) struct MergedResolution {
    remaining: usize,
    best: Option<MutableUpdate>,
}

impl DualStackDhtDriver {
    /// Starts a BEP 46 lookup on both families' current routes. If either
    /// node is busy, neither traversal starts. Drive the lookups with
    /// [`Self::poll`] and drain updates with [`Self::poll_mutable_event`].
    /// Pass an empty salt slice for an unsalted key.
    pub fn resolve_mutable(
        &mut self,
        public_key: &[u8; 32],
        salt: &[u8],
        now: Instant,
    ) -> Result<(), StartError> {
        validate_salt(salt)?;
        self.resolve_mutable_target(public_key, salt, mutable_target(public_key, salt), now)
    }

    /// Starts a merged resolve if the target has no in-flight lookup and
    /// `interval` has elapsed since its last start. Call from the owner's
    /// timer with the current time. Returns `true` if a lookup started.
    pub fn poll_resolve_mutable(
        &mut self,
        public_key: &[u8; 32],
        salt: &[u8],
        interval: Duration,
        now: Instant,
    ) -> Result<bool, StartError> {
        validate_salt(salt)?;
        let target = mutable_target(public_key, salt);
        if !self.mutable_history.is_due(target, interval, now) {
            return Ok(false);
        }
        self.resolve_mutable_target(public_key, salt, target, now)?;
        Ok(true)
    }

    /// Returns the highest newer verified version found across both families,
    /// once both traversals have completed.
    pub fn poll_mutable_event(&mut self) -> Option<MutableUpdate> {
        self.mutable_events.pop_front()
    }

    /// Releases the sequence history for an idle BEP 46 target. Queued updates
    /// remain available. A subsequent resolve starts without a sequence floor.
    pub fn forget_mutable(&mut self, target: NodeId) -> bool {
        self.mutable_history.forget(target)
    }

    fn resolve_mutable_target(
        &mut self,
        public_key: &[u8; 32],
        salt: &[u8],
        target: NodeId,
        now: Instant,
    ) -> Result<(), StartError> {
        let seq = self.mutable_history.sequence_for_start(target)?;
        if self.mutable_lookups.len() + self.mutable_events.len() >= MAX_EVENT_SLOTS
            || !self.ipv4.dht.can_start_mutable_lookup()
            || !self.ipv6.dht.can_start_mutable_lookup()
        {
            return Err(StartError::Busy);
        }

        self.mutable_history.started(target, seq, now);
        self.mutable_lookups.insert(
            target,
            MergedResolution {
                remaining: 2,
                best: None,
            },
        );
        for driver in [&mut self.ipv4, &mut self.ipv6] {
            driver
                .dht
                .begin_driver_mutable_lookup(target, *public_key, salt, seq, now);
        }
        self.wake_at.get_or_insert(now);
        Ok(())
    }

    pub(super) fn merge_mutable_result(&mut self, result: ResolveResult) {
        let target = result.target;
        let Some(lookup) = self.mutable_lookups.get_mut(&target) else {
            return;
        };
        if let Some(update) = result.update
            && lookup.best.is_none_or(|best| update.seq > best.seq)
        {
            lookup.best = Some(update);
        }
        lookup.remaining -= 1;
        if lookup.remaining == 0 {
            let result = ResolveResult {
                target,
                update: lookup.best,
            };
            self.mutable_lookups.remove(&target);
            self.mutable_events
                .extend(self.mutable_history.finished(&result));
        }
    }
}
