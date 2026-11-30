use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

use crate::{
    Dht, Item, NodeId, StartError,
    bep46::{MutableUpdate, ResolveResult},
    item::{mutable_target, validate_salt},
};

use super::operation::{Goal, MutableLookup, ResolveOwner};

#[derive(Debug)]
pub(super) enum QueuedResult {
    Update(MutableUpdate),
    Driver(ResolveResult),
}

impl Dht {
    /// Resolves the highest verified BEP 46 version found on the current DHT routes.
    /// Pass an empty slice for an unsalted key. Drain newer versions via
    /// [`Self::poll_mutable_event`]. A target can have one lookup in flight.
    /// [`StartError::Busy`] also covers the retained target and event limits.
    pub fn resolve_mutable(
        &mut self,
        public_key: &[u8; 32],
        salt: &[u8],
        now: Instant,
    ) -> Result<(), StartError> {
        validate_salt(salt)?;
        self.resolve_mutable_target(public_key, salt, mutable_target(public_key, salt), now)
    }

    /// Starts a resolve if the target has no in-flight lookup and `interval`
    /// has elapsed since its last start. Call from the owner's timer with the
    /// current time. Returns `true` if a lookup started.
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

    /// Returns a newer verified version from a finished BEP 46 lookup, if any.
    pub fn poll_mutable_event(&mut self) -> Option<MutableUpdate> {
        match self.mutable_results.pop_front()? {
            QueuedResult::Update(update) => Some(update),
            QueuedResult::Driver(_) => None,
        }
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
        if !self.can_start_mutable_lookup() {
            return Err(StartError::Busy);
        }
        self.mutable_history.started(target, seq, now);
        self.begin_mutable_lookup(target, *public_key, salt, seq, now, ResolveOwner::Node);
        Ok(())
    }

    pub(crate) fn can_start_mutable_lookup(&self) -> bool {
        self.has_operation_capacity(1)
    }

    pub(crate) fn begin_driver_mutable_lookup(
        &mut self,
        target: NodeId,
        public_key: [u8; 32],
        salt: &[u8],
        seq: Option<i64>,
        now: Instant,
    ) {
        self.begin_mutable_lookup(target, public_key, salt, seq, now, ResolveOwner::DualStack);
    }

    fn begin_mutable_lookup(
        &mut self,
        target: NodeId,
        public_key: [u8; 32],
        salt: &[u8],
        seq: Option<i64>,
        now: Instant,
        owner: ResolveOwner,
    ) {
        let mutable = MutableLookup { public_key, owner };
        let best = self.items.get(target, now).filter(|item| {
            matches!(item, Item::Mutable(item) if item.salt == salt && seq.is_none_or(|seq| item.seq > seq))
                && mutable.decode(item).is_some()
        });
        self.add_operation(
            Goal::GetItem {
                seq,
                salt: salt.to_vec(),
                best: best.cloned(),
                responses: 0,
                mutable: Some(mutable),
            },
            target,
            now,
            VecDeque::new(),
            false,
        );
        self.settle(now);
    }

    pub(crate) fn take_driver_mutable_result(&mut self) -> Option<ResolveResult> {
        while let Some(result) = self.mutable_results.pop_front() {
            if let QueuedResult::Driver(result) = result {
                return Some(result);
            }
        }
        None
    }

    pub(super) fn complete_mutable_lookup(&mut self, owner: ResolveOwner, result: ResolveResult) {
        match owner {
            ResolveOwner::Node => {
                if let Some(update) = self.mutable_history.finished(&result) {
                    self.mutable_results.push_back(QueuedResult::Update(update));
                }
            }
            ResolveOwner::DualStack => self.mutable_results.push_back(QueuedResult::Driver(result)),
        }
    }
}
