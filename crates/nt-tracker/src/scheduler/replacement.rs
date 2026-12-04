//! Replan the configured tiers while allowing removed tracker sessions to stop.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Instant;

use nt_core::Id20;
use rand::{SeedableRng, rngs::SmallRng};
use url::Url;

use super::queue::Queued;
use super::torrent::{Activity, Swarm, Tracker};
use super::{AnnounceJob, AnnounceScheduler, Event, Schedule, SwarmKey, TrackerKey};

#[derive(Default)]
pub(super) struct Retiring {
    trackers: HashMap<TrackerKey, Removed>,
    flights: HashMap<u64, TrackerKey>,
    deadlines: BTreeSet<(Instant, TrackerKey)>,
    next_index: usize,
}

struct Removed {
    tracker: Tracker,
    deadline: Instant,
    hash: Id20,
    kind: Option<nt_core::SwarmKind>,
}

impl Retiring {
    pub fn deadline(&self) -> Option<Instant> {
        self.deadlines.first().map(|(when, _)| *when)
    }

    pub fn has_pending(&self, id: Id20) -> bool {
        self.deadlines
            .iter()
            .any(|(_, key)| key.swarm.torrent == id)
    }
}

impl AnnounceScheduler {
    /// Replace the tiers of an existing registration. Unchanged announce URLs retain their
    /// source indices, announce sessions, retries and scrapes. Removed sessions receive
    /// a bounded best-effort stop. Returns false if the torrent is absent or being removed.
    pub fn replace_trackers(
        &mut self,
        id: Id20,
        tiers: &[Vec<Url>],
        seed: u64,
        now: Instant,
    ) -> bool {
        let Some(torrent) = self.torrents.get(&id) else {
            return false;
        };
        let primary = &torrent.swarms[0];
        if primary.activity == Activity::Removed {
            return false;
        }
        let mut plan = Swarm::new(
            primary.id,
            tiers.to_vec(),
            seed,
            now,
            &self.config,
            self.metadata_limits,
        );
        let prev: Vec<_> = plan
            .trackers
            .iter()
            .map(|new| primary.trackers.iter().position(|old| old.url == new.url))
            .collect();
        let mut free = (0..self.config.max_trackers_per_torrent).filter(|slot| {
            !prev
                .iter()
                .flatten()
                .any(|&i| primary.trackers[i].source_index == *slot)
        });
        for (tracker, old) in plan.trackers.iter_mut().zip(&prev) {
            tracker.source_index = old.map_or_else(
                || free.next().unwrap_or(tracker.source_index),
                |i| primary.trackers[i].source_index,
            );
        }
        let active = torrent
            .active_tracker
            .and_then(|i| prev.iter().position(|old| *old == Some(i)));

        for key in self.swarm_keys(id) {
            let mut plan = plan.clone();
            let swarm =
                &mut self.torrents.get_mut(&id).expect("existing torrent").swarms[key.index];
            plan.id = swarm.id;
            let mut rng = SmallRng::seed_from_u64(seed.wrapping_add(key.index as u64));
            if let Some(kind) = swarm.kind {
                plan.set_identity(kind, swarm.id, &mut rng);
            }
            plan.activity = swarm.activity;
            plan.completed = swarm.completed;
            plan.stopping = swarm.stopping.take();
            plan.rng = swarm.rng.clone();
            let old = std::mem::replace(swarm, plan);
            self.relocate_trackers(key, old, &prev, now);
        }
        self.torrents
            .get_mut(&id)
            .expect("existing torrent")
            .active_tracker = active;
        for key in self.swarm_keys(id) {
            self.refresh(key);
        }
        true
    }

    fn relocate_trackers(
        &mut self,
        key: SwarmKey,
        old: Swarm,
        prev: &[Option<usize>],
        now: Instant,
    ) {
        let hash = old.id;
        let kind = old.kind;
        let promotion: Vec<_> = old.ordered_trackers().collect();
        for (index, mut tracker) in old.trackers.into_iter().enumerate() {
            let old_key = TrackerKey { swarm: key, index };
            self.announces.schedule(old_key, &mut tracker, None);
            if let Some(index) = prev.iter().position(|i| *i == Some(index)) {
                self.swarm_mut(key)
                    .expect("existing swarm")
                    .restore_tracker(index, tracker);
            } else {
                if let Some(url) = &tracker.scrape_url {
                    self.scrapes.remove(url, hash, old_key);
                }
                self.retire_tracker(key, tracker, hash, kind, now);
            }
        }

        let swarm = &self.torrents[&key.torrent].swarms[key.index];
        let scrape_moves = prev.iter().enumerate().filter_map(|(index, &previous)| {
            let previous = previous.filter(|&previous| previous != index)?;
            let url = swarm.trackers[index].scrape_url.as_deref()?;
            Some((
                url,
                TrackerKey {
                    swarm: key,
                    index: previous,
                },
                TrackerKey { swarm: key, index },
            ))
        });
        self.scrapes.remap_subscriptions(hash, scrape_moves);

        for (index, previous) in prev.iter().enumerate() {
            if previous.is_some() {
                continue;
            }
            let swarm = self.swarm_mut(key).expect("existing swarm");
            let url = Arc::clone(&swarm.trackers[index].url);
            let source_index = swarm.trackers[index].source_index;
            // A re-add can reuse a departing session or wait for its in-flight stop.
            if let Some(mut tracker) = self.reclaim_tracker(key, &url) {
                tracker.source_index = source_index;
                if !tracker.registered {
                    tracker.start(now);
                }
                self.swarm_mut(key)
                    .expect("existing swarm")
                    .restore_tracker(index, tracker);
            }
        }
        let swarm = self.swarm_mut(key).expect("existing swarm");
        for old_index in promotion.into_iter().rev() {
            if let Some(index) = prev.iter().position(|i| *i == Some(old_index)) {
                swarm.promote(index);
            }
        }
        if let Some(stop) = &mut swarm.stopping {
            stop.remaining = swarm
                .trackers
                .iter()
                .filter(|tracker| {
                    tracker.registered
                        || tracker
                            .flight
                            .is_some_and(|flight| flight.register_on_success)
                })
                .count();
            if stop.remaining == 0 {
                self.finish_stop(key, now);
            }
        }
    }

    fn reclaim_tracker(&mut self, swarm: SwarmKey, url: &Url) -> Option<Tracker> {
        let key = self.retiring.trackers.iter().find_map(|(&key, removed)| {
            (key.swarm == swarm && removed.tracker.url.as_ref() == url).then_some(key)
        })?;
        let mut removed = self.retiring.trackers.remove(&key)?;
        self.retiring.deadlines.remove(&(removed.deadline, key));
        if let Some(flight) = removed.tracker.flight {
            self.retiring.flights.remove(&flight.token);
        }
        self.announces.schedule(key, &mut removed.tracker, None);
        Some(removed.tracker)
    }

    fn retire_tracker(
        &mut self,
        swarm: SwarmKey,
        mut tracker: Tracker,
        hash: Id20,
        kind: Option<nt_core::SwarmKind>,
        now: Instant,
    ) {
        tracker.scraping = false;
        let stop = tracker.registered
            || tracker
                .flight
                .is_some_and(|flight| flight.register_on_success);
        if !stop && tracker.flight.is_none() {
            return;
        }
        // Keep no more than one configured list of pending stops per swarm, plus
        // the independently bounded in-flight announce jobs.
        let mut pending = self
            .retiring
            .deadlines
            .iter()
            .filter(|(_, key)| key.swarm == swarm);
        if stop
            && pending
                .nth(self.config.max_trackers_per_torrent.saturating_sub(1))
                .is_some()
            && let Some(&(when, old)) = self
                .retiring
                .deadlines
                .iter()
                .find(|(_, key)| key.swarm == swarm)
        {
            self.expire_replaced_tracker(when, old);
        }
        let key = TrackerKey {
            swarm,
            index: usize::MAX - self.retiring.next_index,
        };
        self.retiring.next_index = self.retiring.next_index.wrapping_add(1);
        let deadline = now.checked_add(self.config.stop_timeout).unwrap_or(now);
        if let Some(flight) = tracker.flight {
            self.retiring.flights.insert(flight.token, key);
        } else {
            self.announces.schedule(
                key,
                &mut tracker,
                Some(Schedule {
                    regular: false,
                    when: now,
                }),
            );
        }
        if stop {
            self.retiring.deadlines.insert((deadline, key));
        }
        self.retiring.trackers.insert(
            key,
            Removed {
                tracker,
                deadline,
                hash,
                kind,
            },
        );
    }

    pub(super) fn expire_replaced_trackers(&mut self, now: Instant) {
        while let Some(&(deadline, key)) = self.retiring.deadlines.first() {
            if deadline > now {
                break;
            }
            self.expire_replaced_tracker(deadline, key);
        }
    }

    fn expire_replaced_tracker(&mut self, deadline: Instant, key: TrackerKey) {
        self.retiring.deadlines.remove(&(deadline, key));
        if let Some(removed) = self.retiring.trackers.get_mut(&key) {
            removed.tracker.registered = false;
            if let Some(flight) = &mut removed.tracker.flight {
                flight.register_on_success = false;
            } else {
                self.announces.schedule(key, &mut removed.tracker, None);
                self.retiring.trackers.remove(&key);
            }
        }
    }

    pub(super) fn dispatch_replaced_stop(
        &mut self,
        queued: Queued,
        now: Instant,
    ) -> Option<AnnounceJob> {
        let removed = self.retiring.trackers.get_mut(&queued.key)?;
        let tracker = &mut removed.tracker;
        self.token = self.token.wrapping_add(1);
        let flight = tracker.dispatch(self.token, now, false, true);
        self.announces
            .dispatch(&tracker.host, tracker.transport, queued);
        tracker.queued = None;
        self.retiring
            .deadlines
            .remove(&(removed.deadline, queued.key));
        self.retiring.flights.insert(flight.token, queued.key);
        Some(AnnounceJob {
            torrent: queued.key.swarm.torrent,
            url: Arc::clone(&tracker.url),
            event: Some(Event::Stopped),
            num_want: Some(0),
            deadline: Some(removed.deadline),
            swarm_id: removed.hash,
            swarm_kind: removed.kind,
            identity: tracker.identity.clone(),
            key: queued.key,
            endpoint_index: tracker.source_index,
            token: flight.token,
        })
    }

    pub(super) fn finish_replaced_flight(
        &mut self,
        job: &AnnounceJob,
        response: Option<&crate::AnnounceResponse>,
        now: Instant,
    ) -> bool {
        let Some(key) = self.retiring.flights.remove(&job.token) else {
            return false;
        };
        let removed = self
            .retiring
            .trackers
            .get_mut(&key)
            .expect("retiring flight has a tracker");
        let tracker = &mut removed.tracker;
        let flight = tracker
            .flight
            .take()
            .expect("retiring tracker has a flight");
        self.announces.release(&tracker.host, tracker.transport);
        tracker.registered |= flight.register_on_success && response.is_some();
        if let Some(identity) = &mut tracker.identity
            && let Some(id) = response.and_then(|r| r.tracker_id.as_deref())
        {
            identity.tracker_id = Some(Arc::from(id));
        }
        if now < removed.deadline && tracker.registered {
            self.announces.schedule(
                key,
                tracker,
                Some(Schedule {
                    regular: false,
                    when: now,
                }),
            );
        } else {
            self.retiring.deadlines.remove(&(removed.deadline, key));
            self.retiring.trackers.remove(&key);
        }
        true
    }

    /// The job still belongs to a configured endpoint. A tier edit may move its queue index.
    pub(super) fn current_announce_index(&self, job: &AnnounceJob) -> Option<usize> {
        let trackers = &self
            .torrents
            .get(&job.torrent)?
            .swarms
            .get(job.key.swarm.index)?
            .trackers;
        let matches = |tracker: &Tracker| tracker.flight.is_some_and(|f| f.token == job.token);
        if trackers.get(job.key.index).is_some_and(matches) {
            Some(job.key.index)
        } else {
            trackers.iter().position(matches)
        }
    }

    /// Current source index for an in-flight announce. Removed and stale jobs return `None`.
    #[must_use]
    pub fn current_announce_source(&self, job: &AnnounceJob) -> Option<usize> {
        let index = self.current_announce_index(job)?;
        Some(
            self.torrents.get(&job.torrent)?.swarms[job.key.swarm.index].trackers[index]
                .source_index,
        )
    }
}
