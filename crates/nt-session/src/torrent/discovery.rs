//! Peer candidates and the torrent's tracker, DHT and LAN registrations.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use nt_core::{Id20, InfoHash};
use tokio::sync::watch;

use super::addrbook::{Insert, TOTAL_BUDGET};
use super::{Actor, BanKey, Source};
use crate::addr::is_public;
use crate::session::TorrentStopped;
use crate::trackers::{ActiveTracker, Registration, TrackerId};
use crate::util::shuffle;

/// With fewer connected and queued peers, ask the DHT for more.
const DHT_ENOUGH_PEERS: usize = 5;
/// Minimum time between automatic requests for an early lookup.
const DHT_REFRESH_EVERY: Duration = Duration::from_secs(30);

impl Actor {
    pub(super) fn replace_network(
        &mut self,
        network: Option<std::sync::Arc<crate::session::network::Network>>,
    ) {
        match (&self.network, &network) {
            (None, None) => return,
            (Some(old), Some(new)) if std::sync::Arc::ptr_eq(old, new) => return,
            _ => {}
        }
        self.network = network;
        self.swarm_source.send_replace(None);
        self.dht_tracked = false;
        self.lsd_tracked = false;
        self.trackers_started = false;
        self.tracker_add_pending = None;
        self.tracker_config = None;
        self.tracker_selection = None;
        if self.private {
            self.reset_private_tracker_peers();
        } else {
            self.last_tracker = None;
            self.known.clear_tracker_sightings();
        }
        self.ctl_tx
            .send_if_modified(|ctl| ctl.preferred_tracker.take().is_some());
        if let Some(issues) = &self.tracker_issues {
            issues.send_replace(crate::trackers::Issues::default());
        }
        self.pending_incoming
            .retain(|pending| !pending.peer.cancel.is_cancelled());
        self.queue_stats
            .publish_incoming(!self.pending_incoming.is_empty());
        self.web_network_changed();
        if self.paused
            || matches!(
                self.state,
                crate::TorrentState::Checking | crate::TorrentState::Error
            )
        {
            return;
        }
        if self.network.is_some() {
            self.start_trackers();
            self.start_discovery();
            // The interface may have returned with another address or address family.
            self.candidates.clear();
            let mut idle = self.known.take_idle();
            shuffle(&mut idle);
            self.candidates.extend(idle);
            self.connect_peers(super::maintenance::now());
        }
    }

    /// Learns peer addresses. Those from a public source (`local` unset: a tracker on the
    /// internet, the DHT, a PEX peer on the internet) are dropped unless they are public
    /// addresses themselves; a local-only session takes everything.
    pub(super) fn add_candidates_from(
        &mut self,
        addrs: Vec<SocketAddr>,
        source: Source,
        local: bool,
        swarm_id: Id20,
    ) {
        if self.private && !matches!(source, Source::Tracker(id) if self.last_tracker == Some(id)) {
            return;
        }
        let local = local || self.local_only();
        let manual_fallback = match self.swarm_hash {
            InfoHash::Hybrid { .. } if source.is_manual() => self
                .swarm_hash
                .swarm_ids()
                .find_map(|(_, id)| (id != swarm_id).then_some(id)),
            _ => None,
        };
        let filter = self.shared.ip_filter.snapshot();
        let mut blocked = 0;
        let mut fresh = Vec::new();
        for a in addrs {
            let a = crate::addr::canonical(a);
            if a.port() == 0
                || a.ip().is_unspecified()
                || (!local && !is_public(a.ip()))
                || self.banned.contains(&BanKey::of(a))
            {
                continue;
            }
            // Every source is filtered, manual peers included (as libtorrent does).
            if filter.is_blocked(a.ip()) {
                blocked += 1;
                continue;
            }
            if self.known.insert(a, source, swarm_id) == Insert::New {
                fresh.push(a);
            }
            if let Some(v2) = manual_fallback
                && let Some(info) = self.known.get_mut(&a)
            {
                info.note_swarm(v2);
            }
        }
        self.shared.ip_filter.note_blocked(blocked);
        shuffle(&mut fresh);
        self.candidates.extend(fresh);
        // Evicted addresses leave stale items behind: keep the queue as small as the table
        // by forgetting the oldest waiting addresses.
        while self.candidates.len() > TOTAL_BUDGET {
            let Some(old) = self.candidates.pop_front() else {
                break;
            };
            if self.known.get(&old).is_some_and(|i| !i.active) {
                self.known.remove(&old);
            }
        }
        self.publish_seed_demand();
    }

    /// Peer discovery that needs no tracker: the DHT and LSD (neither is used for private
    /// torrents, BEP 27).
    pub(super) fn start_discovery(&mut self) {
        if self.saved_metadata_pending
            || self.privacy_unknown
            || self.paused
            || self.state == crate::TorrentState::Error
        {
            return;
        }
        self.start_dht();
        self.start_lsd();
    }

    pub(super) fn stop_discovery(&mut self) {
        self.stop_dht();
        self.stop_lsd();
    }

    /// Announces the torrent on the LAN (never for private torrents).
    fn start_lsd(&mut self) {
        if self.private || self.lsd_tracked {
            return;
        }
        if let Some(lsd) = self.network.as_ref().and_then(|n| n.lsd.as_ref()) {
            for (_, id) in self.swarm_hash.swarm_ids() {
                lsd.track(id, self.ctx.events.clone());
            }
            self.lsd_tracked = true;
        }
    }

    fn stop_lsd(&mut self) {
        if self.lsd_tracked
            && let Some(lsd) = self.network.as_ref().and_then(|n| n.lsd.as_ref())
        {
            for (_, id) in self.swarm_hash.swarm_ids() {
                lsd.untrack(id);
            }
            self.lsd_tracked = false;
        }
    }

    /// Registers the torrent with the DHT task (never for private torrents).
    fn start_dht(&mut self) {
        if self.private || self.dht_tracked {
            return;
        }
        for dht in self.network.iter().flat_map(|n| n.dhts()) {
            dht.track(self.swarm_hash, self.ctx.events.clone());
            self.dht_tracked = true;
        }
    }

    fn stop_dht(&mut self) {
        if self.dht_tracked {
            for dht in self.network.iter().flat_map(|n| n.dhts()) {
                dht.untrack(self.swarm_hash);
            }
            self.dht_tracked = false;
        }
    }

    /// Asks for an early lookup while we have nobody to talk to (the driver rate-limits it).
    pub(super) fn dht_refresh(&mut self, now: Instant) {
        if !self.dht_tracked
            || self.is_finished()
            || now.duration_since(self.last_dht_refresh) < DHT_REFRESH_EVERY
            || self.peers.len() + self.candidates.len() >= DHT_ENOUGH_PEERS
        {
            return;
        }
        self.refresh_dht(now);
    }

    pub(super) fn refresh_dht(&mut self, now: Instant) {
        if self.private {
            return;
        }
        self.last_dht_refresh = now;
        for dht in self.network.iter().flat_map(|n| n.dhts()) {
            dht.refresh(self.swarm_hash);
        }
    }

    // ---- trackers -----------------------------------------------------------------------

    pub(super) fn enable_private_discovery(&mut self) {
        self.private = true;
        self.awaiting_first_private_tracker = self.last_tracker.is_none();
        self.ctx
            .private
            .store(true, std::sync::atomic::Ordering::Relaxed);
        self.stop_discovery();
        self.ctl_tx.send_modify(|ctl| {
            ctl.preferred_tracker = self.last_tracker;
            ctl.private = Some(true);
        });
        self.restrict_peer_sources(self.last_tracker, true);
    }

    fn restrict_peer_sources(&mut self, tracker: Option<TrackerId>, keep_incoming: bool) {
        self.known.restrict_to_tracker(tracker);
        self.candidates
            .retain(|addr| self.known.get(addr).is_some());
        let mut retired = Vec::new();
        for (&key, peer) in &mut self.peers {
            if peer.retired || (keep_incoming && !peer.outgoing) {
                continue;
            }
            if !peer.holepunched
                && let Some(id) = tracker
                && self
                    .known
                    .get(&peer.addr)
                    .is_some_and(|info| info.supplied_by(id, peer.swarm_id))
            {
                peer.source = Source::Tracker(id);
                continue;
            }
            peer.retired = true;
            if let Some(info) = self.known.get_mut(&peer.addr) {
                info.active = false;
                if !info.is_dead() && info.retry_at().is_none() {
                    self.candidates.push_back(peer.addr);
                }
            }
            retired.push(key);
        }
        for key in retired {
            self.mark_closing(key);
        }
    }

    /// Retire the entire old tracker turn before accepting a new turn or clearing the
    /// tracker list. The driver must use a fresh generation even when it reuses an index.
    pub(super) fn reset_private_tracker_peers(&mut self) {
        self.active_tracker = None;
        self.last_tracker = None;
        self.restrict_peer_sources(None, false);
        if !self.pending_incoming.is_empty() {
            self.pending_incoming.clear();
            self.queue_stats.publish_incoming(false);
        }
    }

    pub(super) fn sync_private_tracker(&mut self) {
        if !self.private {
            return;
        }
        let selection = self
            .tracker_selection
            .as_mut()
            .and_then(|rx| *rx.borrow_and_update());
        let Some(active) = selection else {
            if self.active_tracker.is_some() {
                self.reset_private_tracker_peers();
            }
            return;
        };
        if self.active_tracker == Some(active) {
            return;
        }
        // A magnet with no prior tracker peers starts from an untracked peer set.
        // Otherwise the first selection can validate the magnet's preferred endpoint.
        if self.awaiting_first_private_tracker
            || self.active_tracker.is_some()
            || active.generation != 1
            || self
                .last_tracker
                .is_some_and(|tracker| tracker != active.tracker)
        {
            self.reset_private_tracker_peers();
        }
        self.awaiting_first_private_tracker = false;
        self.active_tracker = Some(active);
        self.last_tracker = Some(active.tracker);
    }

    pub(super) fn on_tracker_peers(
        &mut self,
        tracker: TrackerId,
        generation: Option<u64>,
        swarm_id: Id20,
        peers: Vec<SocketAddr>,
        local: bool,
    ) {
        if self.private {
            self.sync_private_tracker();
            let Some(generation) = generation else {
                return;
            };
            if self.active_tracker
                != Some(ActiveTracker {
                    tracker,
                    generation,
                })
            {
                return;
            }
        } else {
            self.last_tracker = Some(tracker);
        }
        self.add_candidates_from(peers, Source::Tracker(tracker), local, swarm_id);
    }

    pub(super) fn join_hybrid_swarm(&mut self, info_hash: InfoHash) {
        // Manual peers of a single-topic magnet got no alternate at insertion: give them the
        // new swarm id, as insertion does for a hybrid.
        let old = self.swarm_hash.wire_id();
        if !self.private
            && let Some((_, new)) = info_hash.swarm_ids().find(|&(_, id)| id != old)
        {
            self.known.add_manual_alternate(new);
        }
        self.swarm_hash = info_hash;
        self.ctl_tx.send_modify(|ctl| ctl.swarm_hash = info_hash);
        if self.trackers_started
            && let Some(trackers) = self.network.as_ref().and_then(|n| n.trackers.as_ref())
        {
            trackers.sync_registration(self.ctx.info_hash);
        }
        // Re-registering either discovery hash preserves its current announce schedule.
        if self.dht_tracked {
            self.dht_tracked = false;
            self.start_dht();
        }
        if self.lsd_tracked {
            self.lsd_tracked = false;
            self.start_lsd();
        }
    }

    pub(super) async fn replace_trackers(
        &mut self,
        tiers: Vec<Vec<String>>,
    ) -> Result<(), TorrentStopped> {
        let changed = self.trackers != tiers;
        if changed {
            self.trackers = tiers;
            self.tracker_epoch = self.tracker_epoch.wrapping_add(1);
        } else if !self.tracker_edit_pending {
            return Ok(());
        }
        let driver = self
            .network
            .as_ref()
            .and_then(|network| network.trackers.as_ref());
        let (Some(config), Some(driver)) = (&self.tracker_config, driver) else {
            self.tracker_edit_pending = false;
            return Ok(());
        };
        if changed {
            config.send_replace((self.tracker_epoch, self.trackers.clone()));
        }
        let applied = driver.replace(self.ctx.info_hash).await;
        self.tracker_edit_pending = applied.is_err();
        let retained = applied.as_ref().copied().unwrap_or_default();
        // A retained index keeps its original epoch so replies already in the
        // mailbox still apply. A reused index must reject anything queued earlier.
        for (index, epoch) in self.tracker_source_epochs.iter_mut().enumerate() {
            if retained & (1 << index) == 0 {
                *epoch = self.tracker_epoch;
            }
        }
        self.known.retain_tracker_sightings(retained);
        if self
            .last_tracker
            .is_some_and(|id| id.mask() & retained == 0)
        {
            if self.private {
                self.reset_private_tracker_peers();
            } else {
                self.last_tracker = None;
            }
        }
        self.sync_private_tracker();
        applied.map(|_| ())
    }

    /// Registers once with the tracker driver. A magnet without saved info registers
    /// while fetching metadata.
    pub(super) fn start_trackers(&mut self) {
        let Some(network) = &self.network else {
            return;
        };
        let (Some(client), Some(issues)) = (&network.trackers, &self.tracker_issues) else {
            return;
        };
        if self.trackers_started || self.saved_metadata_pending {
            return;
        }
        self.trackers_started = true;
        let (active_tracker, selection) = watch::channel(None);
        self.tracker_selection = Some(selection);
        let (config, tiers) = watch::channel((self.tracker_epoch, self.trackers.clone()));
        self.tracker_config = Some(config);
        let (swarm, receiver) = watch::channel(Default::default());
        self.swarm_source
            .send_replace(Some(crate::trackers::swarm::Source::new(
                receiver,
                network.cancel.clone(),
            )));
        let complete = self.meta.is_some() && self.picker.is_complete();
        self.tracker_completed = complete;
        // Keep the original handle if a single-topic magnet resolved before its first
        // registration. The driver joins the other swarm from the control state.
        self.tracker_add_pending = client.add(Registration {
            info_hash: self.tracker_hash,
            tiers,
            peer_id: self.shared.cfg.peer_id,
            ctl: self.ctl_tx.subscribe(),
            events: self.ctx.events.clone(),
            active_tracker,
            issues: issues.clone(),
            swarm,
            complete,
        });
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use nt_bencode::OwnedValue;
    use nt_metainfo::Magnet;
    use tokio::{sync::mpsc::error::TryRecvError, time::timeout};

    use crate::{Session, SessionConfig, UtpPolicy, dht, lsd, resume};

    #[tokio::test]
    async fn magnet_checks_cached_privacy_before_using_dht_or_lsd() {
        let root = tempfile::tempdir().expect("state directory");
        let info = OwnedValue::dict()
            .with("name", "private.bin")
            .with("length", 1)
            .with("piece length", 16384)
            .with("pieces", nt_hash::sha1(b"x").0.to_vec())
            .with("private", 1)
            .to_bytes();
        let ih = nt_hash::sha1(&info);
        resume::save_info(&resume::dir(root.path()), ih, &info).expect("saved private info");
        let session = Session::new(SessionConfig {
            state_dir: Some(root.path().to_path_buf()),
            listen_addr: None,
            utp: UtpPolicy::Disabled,
            enable_dht: false,
            enable_lsd: false,
            enable_portmap: false,
            enable_trackers: false,
            ..SessionConfig::default()
        })
        .await
        .expect("offline session");
        let (dht, mut dht_commands) = dht::DhtHandle::test_channel();
        let (lsd, mut lsd_commands) = lsd::LsdHandle::test_channel();
        session.shared.network.send_modify(|current| {
            let network =
                Arc::get_mut(current.as_mut().expect("offline network")).expect("no socket tasks");
            network.dhts[0] = Some(dht);
            network.lsd = Some(lsd);
        });

        let magnet = Magnet::parse(&format!("magnet:?xt=urn:btih:{ih}")).expect("private magnet");
        let mut torrent = session
            .add_magnet(magnet, root.path())
            .expect("add private magnet");
        let meta = timeout(Duration::from_secs(5), torrent.wait_metadata())
            .await
            .expect("cache read finished")
            .expect("private metadata adopted");
        assert!(meta.private);
        torrent.shutdown().await;
        assert!(matches!(dht_commands.try_recv(), Err(TryRecvError::Empty)));
        assert!(matches!(lsd_commands.try_recv(), Err(TryRecvError::Empty)));

        let uncached = nt_hash::sha1(b"uncached");
        let magnet =
            Magnet::parse(&format!("magnet:?xt=urn:btih:{uncached}")).expect("uncached magnet");
        let torrent = session
            .add_magnet(magnet, root.path())
            .expect("add uncached magnet");
        assert!(
            matches!(timeout(Duration::from_secs(5), dht_commands.recv()).await,
            Ok(Some(dht::Cmd::Track(hash, _))) if hash == uncached)
        );
        assert!(
            matches!(timeout(Duration::from_secs(5), lsd_commands.recv()).await,
            Ok(Some(lsd::Cmd::Track(hash, _))) if hash == uncached)
        );
        torrent.shutdown().await;
    }
}

#[cfg(test)]
mod privacy_tests;
