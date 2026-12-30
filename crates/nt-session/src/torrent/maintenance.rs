//! Deadline-driven maintenance of a single torrent actor.

use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio::time::sleep_until;

use super::{
    Actor, FilePreparation, IoEvent, PieceState, ShutdownRequest, TorrentMsg, TorrentState,
};

const ACTIVE: Duration = Duration::from_secs(1);
const QUIET: Duration = Duration::from_secs(10);

/// Production and paused-time tests share the same monotonic clock.
pub(super) fn now() -> Instant {
    tokio::time::Instant::now().into_std()
}

#[derive(Default)]
pub(super) struct PassCounts {
    pub(super) total: u64,
    pub(super) quiet: u64,
}

impl Actor {
    /// A settled actor has no work that relies on polling other torrents' capacity,
    /// progress on this torrent's jobs, or the passage of time at peer cadence.
    pub(super) fn quiet_eligible(&self) -> bool {
        self.is_finished()
            && self.durable
            && self.meta.is_some()
            && !self.paused
            && self.peers.is_empty()
            && self.pending_incoming.is_empty()
            && self.seed_hold.is_none()
            && self.candidates.is_empty()
            && self.mv.is_none()
            && !self.recheck_drain
            && !self.recheck_invalidating
            && !self.resume_pending
            && self.check_in_flight == 0
            && self.file_preparation != FilePreparation::Pending
            && !self.lengths_pending
            && !self.selecting()
            && !self.links.busy()
            && !self.flush_retry
            && self.range_reads == 0
            && self.reads.idle()
            && self.pending_disk.is_empty()
            && self.pending_checks.is_empty()
            && self.pending_hash.is_empty()
            && self.pending_v2.is_empty()
            && self.background_hash_replies == 0
            && self.web.active() == 0
            // A final sample (for example after a web seed ends) must decay at active cadence.
            && self.rates.down.bytes_per_second() == 0
            && self.rates.up.bytes_per_second() == 0
            && self.stream.is_none()
            && self.deferred_window.is_none()
            && self.readers.is_empty()
            && self.chunks.idle()
            && self.fetch.is_none()
            && !self.saved_metadata_pending
            && self.layer_fetch.is_none()
            && self.server_build.is_none()
            && !self.hp.busy()
            && self.pieces.values().all(|piece| match piece {
                PieceState::Mem(_) => true,
                PieceState::Spill(spill) => spill.pending == 0 && !spill.hashing,
                PieceState::Hashing { .. }
                | PieceState::Writing
                | PieceState::VerifyWriting { .. } => false,
            })
            && self.state_writes.iter().all(|write| write.is_finished())
    }

    fn earlier_obligation(&mut self, now: Instant, deadline: Instant) -> Instant {
        let mut next = deadline;
        if let Some(until) = self.seed_negotiating_until.filter(|&until| until > now) {
            next = next.min(until);
        }
        if let Some(at) = self.checkpoint_deadline(now) {
            next = next.min(at);
        }
        if !self.paused
            && self.state != TorrentState::Checking
            && let Some(at) = self.known.retry_deadline()
        {
            next = next.min(at);
        }
        next
    }

    fn publish_quiet_changes(&self, now: Instant) {
        let mut next = self.stats_snapshot(now);
        let queue = self.queue_snapshot(&next);
        self.stats_tx.send_if_modified(|current| {
            // Lifetime counters advance on the heartbeat and accompany other changes.
            let clocks = (next.active_secs, next.seeding_secs);
            (next.active_secs, next.seeding_secs) = (current.active_secs, current.seeding_secs);
            if next == *current {
                return false;
            }
            (next.active_secs, next.seeding_secs) = clocks;
            *current = next;
            true
        });
        self.queue_stats.publish(queue);
    }

    pub(super) async fn run_maintenance_loop(
        &mut self,
        rx: &mut mpsc::Receiver<TorrentMsg>,
        io_rx: &mut mpsc::UnboundedReceiver<IoEvent>,
    ) -> Option<ShutdownRequest> {
        let mut network = self.shared.network.subscribe();
        self.replace_network(network.borrow_and_update().clone());
        let mut deadline = now();
        let mut quiet = false;
        let tick = sleep_until(deadline.into());
        tokio::pin!(tick);

        let shutdown = loop {
            if self.removal_ready()
                && let Some(shutdown) = self.hold_payload_for_removal().await
            {
                break Some(shutdown);
            }
            // A ready mailbox and a due timer can be selected in either order. Check the
            // deadline before going back to select so traffic cannot starve maintenance.
            let at = now();
            if at >= deadline {
                self.maintenance.total += 1;
                self.maintenance.quiet += u64::from(quiet);
                if !self.awaiting_move_commit() {
                    self.on_tick(at);
                }
                let after = now();
                let was_quiet = quiet;
                quiet = self.quiet_eligible();
                deadline = if quiet {
                    self.earlier_obligation(after, after + QUIET)
                } else if was_quiet {
                    after + ACTIVE
                } else {
                    // Keep the one-second phase and skip every elapsed deadline.
                    let late = after.duration_since(deadline);
                    let fraction = Duration::from_nanos(u64::from(late.subsec_nanos()));
                    after + (ACTIVE - fraction)
                };
                tick.as_mut().reset(deadline.into());
            }

            let stream_poll = self.stream_poll_at();
            let incoming_deadline = self.pending_incoming.front().map(|p| p.deadline);
            let awaiting_commit = self.awaiting_move_commit();
            let changed = tokio::select! {
                Ok(()) = network.changed() => {
                    let current = network.borrow_and_update().clone();
                    self.replace_network(current);
                    true
                }
                saved = Self::move_decision(&mut self.mv), if awaiting_commit => {
                    self.settle_move(saved);
                    true
                }
                msg = rx.recv() => match msg {
                    Some(TorrentMsg::Shutdown(reply)) => break Some(reply),
                    Some(m) => {
                        let read_only = matches!(
                            &m,
                            TorrentMsg::Detail(..) | TorrentMsg::FileTable(..) | TorrentMsg::FileStatus(..)
                        );
                        self.on_msg(m).await;
                        self.advance_move();
                        !read_only
                    }
                    None => break None,
                },
                // In particular, a magnet must bind newly received metadata at
                // the path selected by the library save.
                Some(ev) = io_rx.recv(), if !awaiting_commit => {
                    self.on_io(ev);
                    self.advance_move();
                    true
                }
                change = async {
                    match self.tracker_selection.as_mut() {
                        Some(selection) => selection.changed().await,
                        None => std::future::pending().await,
                    }
                }, if self.private => {
                    if change.is_ok() {
                        self.sync_private_tracker();
                    } else {
                        self.tracker_selection = None;
                    }
                    true
                }
                _ = &mut tick => false,
                () = async {
                    if let Some(at) = incoming_deadline {
                        sleep_until(at).await;
                    }
                }, if incoming_deadline.is_some() => {
                    self.expire_pending_incoming();
                    true
                }
                () = async {
                    if let Some(at) = stream_poll {
                        sleep_until(at.into()).await;
                    }
                }, if stream_poll.is_some() => {
                    self.poll_stream_peers(now());
                    true
                }
            };
            if quiet && changed {
                let at = now();
                self.publish_quiet_changes(at);
                quiet = self.quiet_eligible();
                // Only a maintenance pass may move the deadline later. Capacity shared
                // with other torrents is polled at the active cadence while work waits.
                let cap = if quiet { QUIET } else { ACTIVE };
                let next = self.earlier_obligation(at, deadline.min(at + cap));
                if next < deadline {
                    deadline = next;
                    tick.as_mut().reset(deadline.into());
                }
            }
        };
        tracing::trace!(
            info_hash = %self.ctx.info_hash,
            maintenance_passes = self.maintenance.total,
            quiet_passes = self.maintenance.quiet,
            "torrent maintenance totals"
        );
        shutdown
    }
}
