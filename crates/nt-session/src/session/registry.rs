//! One logical registration per torrent and a route for each of its wire hashes.

use std::collections::HashMap;

use nt_core::{Id20, InfoHash};
use nt_wire::mse::skey_digest;
use tokio::sync::mpsc;

use super::AddTorrentError;
use crate::torrent::TorrentMsg;

pub(super) struct Registered {
    pub(super) tx: mpsc::Sender<TorrentMsg>,
    /// Counts toward the fair share of connections while downloading, checking or fetching metadata.
    pub(super) downloading: bool,
    info_hash: InfoHash,
}

struct Route {
    torrent: Id20,
    skey: Id20,
}

type Routes = [Option<(Id20, Id20)>; 2];

#[derive(Default)]
pub(super) struct Registry {
    pub(super) torrents: HashMap<Id20, Registered>,
    routes: HashMap<Id20, Route>,
    /// MSE skey digest to the route id, for the handshake lookup.
    skeys: HashMap<Id20, Id20>,
}

impl Registry {
    pub(super) fn register(
        &mut self,
        info_hash: InfoHash,
        tx: mpsc::Sender<TorrentMsg>,
        routes: Routes,
    ) -> Result<(), AddTorrentError> {
        let routes = routes.into_iter().flatten();
        if routes.clone().any(|(id, _)| self.routes.contains_key(&id)) {
            return Err(AddTorrentError::Duplicate);
        }
        let torrent = info_hash.wire_id();
        self.torrents.insert(
            torrent,
            Registered {
                tx,
                downloading: true,
                info_hash,
            },
        );
        for (id, skey) in routes {
            self.routes.insert(id, Route { torrent, skey });
            self.skeys.insert(skey, id);
        }
        Ok(())
    }

    /// Extends a magnet registration without changing its actor's original key.
    pub(super) fn extend(
        &mut self,
        torrent: Id20,
        info_hash: InfoHash,
        routes: Routes,
    ) -> Result<(), AddTorrentError> {
        let entry = self
            .torrents
            .get_mut(&torrent)
            .ok_or(AddTorrentError::Unsupported("magnet registration missing"))?;
        if !entry
            .info_hash
            .swarm_ids()
            .all(|old| info_hash.swarm_ids().any(|new| new == old))
        {
            return Err(AddTorrentError::Unsupported(
                "existing swarm would be removed",
            ));
        }
        let routes = routes.into_iter().flatten();
        if routes.clone().any(|(id, _)| {
            self.routes
                .get(&id)
                .is_some_and(|route| route.torrent != torrent)
        }) {
            return Err(AddTorrentError::Duplicate);
        }
        for (id, skey) in routes {
            if let std::collections::hash_map::Entry::Vacant(v) = self.routes.entry(id) {
                v.insert(Route { torrent, skey });
                self.skeys.insert(skey, id);
            }
        }
        entry.info_hash = info_hash;
        Ok(())
    }

    pub(super) fn remove(&mut self, torrent: &Id20) {
        if let Some(entry) = self.torrents.remove(torrent) {
            for (_, id) in entry.info_hash.swarm_ids() {
                if let Some(route) = self.routes.remove(&id) {
                    self.skeys.remove(&route.skey);
                }
            }
        }
    }

    pub(super) fn sender(&self, id: &Id20) -> Option<mpsc::Sender<TorrentMsg>> {
        let route = self.routes.get(id)?;
        self.torrents
            .get(&route.torrent)
            .map(|entry| entry.tx.clone())
    }

    pub(super) fn lookup_skey(&self, digest: Id20) -> Option<Id20> {
        self.skeys.get(&digest).copied()
    }
}

/// Precompute MSE digests before taking the registry lock.
pub(super) fn routes(info_hash: InfoHash) -> Routes {
    [info_hash.v1_swarm_id(), info_hash.v2_swarm_id()].map(|id| id.map(|id| (id, skey_digest(id))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use nt_core::Id32;

    #[test]
    fn adding_hybrid_route_is_atomic_and_keeps_original_torrent_key() {
        let v1 = Id20([1; 20]);
        let v2 = Id32([2; 32]);
        let hybrid = InfoHash::Hybrid { v1, v2 };
        let v2_only = InfoHash::V2(v2);
        let original = v2_only.wire_id();
        let (tx, _rx) = mpsc::channel(1);
        let (other, _other_rx) = mpsc::channel(1);
        let mut registry = Registry::default();
        registry
            .register(v2_only, tx.clone(), routes(v2_only))
            .unwrap();
        registry
            .register(InfoHash::V1(v1), other.clone(), routes(InfoHash::V1(v1)))
            .unwrap();
        assert!(matches!(
            registry.extend(original, hybrid, routes(hybrid)),
            Err(AddTorrentError::Duplicate)
        ));
        assert!(registry.sender(&v1).unwrap().same_channel(&other));
        registry.remove(&v1);
        assert!(registry.lookup_skey(skey_digest(v1)).is_none());
        registry.extend(original, hybrid, routes(hybrid)).unwrap();
        assert!(registry.torrents.contains_key(&original));
        for id in [original, v1] {
            assert!(registry.sender(&id).unwrap().same_channel(&tx));
            assert_eq!(registry.lookup_skey(skey_digest(id)), Some(id));
        }
        registry.remove(&original);
        assert!(registry.lookup_skey(skey_digest(v1)).is_none());
        assert!(registry.lookup_skey(skey_digest(original)).is_none());
        assert!(registry.sender(&v1).is_none());
        assert!(registry.sender(&original).is_none());
    }

    #[test]
    fn hybrid_routes_are_registered_and_removed_together() {
        let v1 = Id20([1; 20]);
        let v2 = Id32([2; 32]);
        let hybrid = InfoHash::Hybrid { v1, v2 };
        let truncated = hybrid.v2_swarm_id().unwrap();
        let secondary = InfoHash::V2(v2);
        let (tx, _rx) = mpsc::channel(1);
        let mut registry = Registry::default();

        registry
            .register(secondary, tx.clone(), routes(secondary))
            .unwrap();
        assert!(matches!(
            registry.register(hybrid, tx.clone(), routes(hybrid)),
            Err(AddTorrentError::Duplicate)
        ));
        assert!(registry.sender(&v1).is_none());
        registry.remove(&truncated);

        registry
            .register(hybrid, tx.clone(), routes(hybrid))
            .unwrap();
        assert_eq!(registry.torrents.len(), 1);
        for id in [v1, truncated] {
            assert!(registry.sender(&id).unwrap().same_channel(&tx));
            assert_eq!(registry.lookup_skey(skey_digest(id)), Some(id));
        }
        registry.remove(&v1);
        assert!(registry.sender(&v1).is_none());
        assert!(registry.sender(&truncated).is_none());
        assert!(registry.lookup_skey(skey_digest(truncated)).is_none());
        registry.register(secondary, tx, routes(secondary)).unwrap();
    }
}
