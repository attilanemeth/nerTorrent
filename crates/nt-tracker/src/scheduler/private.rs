//! Tier fallback selects one endpoint for both swarms of a hybrid torrent.

use std::time::Instant;

use nt_core::Id20;

use super::queue::AnnounceQueue;
use super::torrent::{Activity, Torrent};
use super::{AnnounceScheduler, Schedule, SchedulerConfig, SwarmKey, TrackerKey, suspend_scrape};

impl AnnounceScheduler {
    pub(super) fn retire_inactive_trackers(&mut self, id: Id20, active: Option<usize>) {
        let Some(torrent) = self.torrents.get_mut(&id) else {
            return;
        };
        for (swarm_index, swarm) in torrent.swarms.iter_mut().enumerate() {
            for (index, tracker) in swarm.trackers.iter_mut().enumerate() {
                if active == Some(index) {
                    continue;
                }
                let key = TrackerKey {
                    swarm: SwarmKey {
                        torrent: id,
                        index: swarm_index,
                    },
                    index,
                };
                suspend_scrape(&mut self.scrapes, swarm.id, key, tracker);
                // A stop window opened before metadata arrived owns its existing cleanup.
                if swarm.stopping.is_none() {
                    tracker.registered = false;
                    if let Some(flight) = &mut tracker.flight {
                        flight.register_on_success = false;
                    }
                }
            }
        }
    }
}

pub(super) fn schedule_fallback(
    announces: &mut AnnounceQueue,
    id: Id20,
    torrent: &mut Torrent,
    config: &SchedulerConfig,
) {
    let selected = next_announce(torrent, config);
    for (swarm_index, swarm) in torrent.swarms.iter_mut().enumerate() {
        if swarm.stopping.is_some() {
            continue;
        }
        for (index, tracker) in swarm.trackers.iter_mut().enumerate() {
            let key = TrackerKey {
                swarm: SwarmKey {
                    torrent: id,
                    index: swarm_index,
                },
                index,
            };
            let schedule = selected
                .filter(|&(s, t, _)| (s, t) == (swarm_index, index))
                .map(|(_, _, when)| Schedule {
                    regular: true,
                    when,
                });
            announces.schedule(key, tracker, schedule);
        }
    }
}

fn next_announce(torrent: &Torrent, config: &SchedulerConfig) -> Option<(usize, usize, Instant)> {
    let swarms = &torrent.swarms;
    let active = torrent.active_tracker;
    let primary = swarms.first()?;
    if swarms.iter().any(|swarm| {
        swarm.activity != Activity::Active
            || swarm.stopping.is_some()
            || swarm
                .trackers
                .iter()
                .any(|tracker| tracker.flight.is_some())
    }) {
        return None;
    }

    let next_at = |index: usize| {
        let failed = swarms
            .iter()
            .any(|swarm| swarm.trackers[index].failures > 0);
        let deadlines = swarms.iter().enumerate().filter_map(|(i, swarm)| {
            let tracker = &swarm.trackers[index];
            let when = tracker.deadline(swarm.completed, config)?;
            Some((i, when, tracker.failures > 0))
        });
        let (swarm, when, _) = deadlines
            .clone()
            .min_by_key(|&(_, when, failed)| (when, failed))?;
        // Prefer failover during an endpoint's cooldown. If it stays selected, each
        // swarm uses its own deadline so a rejection cannot delay its healthy sibling.
        let eligible = deadlines
            .filter_map(|(_, when, failed)| failed.then_some(when))
            .max()
            .map_or(when, |retry| when.max(retry));
        Some(((eligible, failed), (swarm, index, when)))
    };

    // BEP 27 keeps a working endpoint selected even if an earlier tier has recovered.
    let private = torrent.private == Some(true);
    if private
        && let Some(index) = active
        && let Some(((_, false), next)) = next_at(index)
    {
        return Some(next);
    }

    let mut best = None;
    for (priority, next) in primary.ordered_trackers().filter_map(next_at) {
        if best.is_none_or(|(previous, _)| priority < previous) {
            best = Some((priority, next));
        }
        // An unknown magnet considers earlier cooling-down trackers and the first
        // working endpoint in tier order, as in the regular BEP 12 plan.
        if !private && !priority.1 {
            break;
        }
    }
    best.map(|((eligible, _), (swarm, tracker, when))| {
        let when = if active == Some(tracker) {
            when
        } else {
            eligible
        };
        (swarm, tracker, when)
    })
}
