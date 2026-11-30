//! BEP 52 hash transfers for a torrent actor.
//!
//! **Fetching.** A v2 magnet's `ut_metadata` carries the info dictionary but not the
//! `piece layers`, so a multi-piece file cannot be verified yet. Choice (the simpler of the
//! two correct options): the torrent stays in `FetchingMetadata` with its peers connected
//! until every file's piece layer has been downloaded with hash requests and checked against
//! the file's pieces root, then continues into the normal check and download path with the
//! complete metainfo. Verifying pieces per leaf on demand would need a second verification
//! mode in the picker path for little gain: layers are 32 bytes per piece.
//!
//! The `PieceLayerFetcher` (nt-wire) plans ranges, correlates replies and hands the Merkle
//! proof check to the hasher pool (`VerificationJob::piece_layer`); a peer whose proof fails
//! is banned. Replies that match no request never get past the peer task. Once all layers
//! are in they are written to `<state_dir>/resume/<hash>.layers` and the metainfo is rebuilt
//! with `piece layers` on a blocking thread (the parser authenticates them again), so a
//! restart loads them from disk instead of asking peers. A saved file is untrusted: if it
//! does not parse against the info dictionary it is ignored and the layers are fetched.
//!
//! **Serving.** Torrents that have piece layers (a `.torrent`, or fetched ones) build one
//! `HashTree` per file on the hasher pool; the peer tasks answer hash requests inline from
//! the finished `HashServer` (`TorrentCtx::hash_server`). Until it is ready, or on v1-only
//! torrents, requests are rejected. Hybrid magnets verify with v1 hashes and do not fetch
//! layers (so they cannot serve them until restarted from a `.torrent`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Instant;

use nt_core::Id32;
use nt_hash::v2::VerificationJob;
use nt_metainfo::Metainfo;
use nt_wire::v2hash::{
    FetchConfig, FetchEvent, HashError, HashRequest, HashServer, HashTree, Hashes,
    PieceLayerFetcher, VerificationResult,
};
use tracing::{debug, info, warn};

use super::{Actor, IoEvent};
use crate::memory::Gauge;
use crate::peer::PeerCmd;

enum Stage {
    /// Looking for layers saved by an earlier run.
    Loading,
    Fetching {
        fetcher: PieceLayerFetcher<u32>,
        layers: BTreeMap<Id32, Vec<[u8; 32]>>,
    },
    /// All layers are in; saving them and parsing the complete metainfo.
    Rebuilding,
}

/// A v2 magnet's verified metadata, waiting for its piece layers.
pub(super) struct LayerFetch {
    meta: Arc<Metainfo>,
    /// The metadata came from peers (not from the state dir): keep a copy.
    save: bool,
    stage: Stage,
}

/// Hash caches being built for the server; it goes live when the last one is in.
pub(super) struct ServerBuild {
    server: HashServer,
    left: usize,
}

impl Actor {
    /// The metadata has no piece layers for some file: look for saved ones, else fetch them.
    pub(super) fn start_layers(&mut self, meta: Arc<Metainfo>, save: bool) {
        info!(name = %meta.name, "metadata received; fetching the v2 piece layers");
        let dir = self.ckpt.dir.clone();
        let raw = meta.raw_info_bytes();
        self.layer_fetch = Some(LayerFetch {
            meta,
            save,
            stage: Stage::Loading,
        });
        let Some(dir) = dir else {
            self.begin_layer_fetch();
            return;
        };
        let wire_id = self.ctx.info_hash;
        let io = self.ctx.io.clone();
        tokio::task::spawn_blocking(move || {
            let meta =
                crate::resume::load_layers(&dir, wire_id, 2 * nt_metainfo::MAX_PIECE_LAYERS_BYTES)
                    .and_then(|l| match crate::v2::rebuild_with_layers(&raw, &l) {
                        Ok(m) if !crate::v2::missing_layers(&m) => Some(Arc::new(m)),
                        Ok(_) => None,
                        Err(e) => {
                            warn!(error = %e, "ignoring the saved piece layers");
                            None
                        }
                    });
            let _ = io.send(IoEvent::LayersLoaded(meta));
        });
    }

    pub(super) fn on_layers_loaded(&mut self, meta: Option<Arc<Metainfo>>) {
        let Some(lf) = &self.layer_fetch else {
            return;
        };
        if !matches!(lf.stage, Stage::Loading) {
            return;
        }
        match meta {
            Some(m) => {
                info!("using the piece layers saved by an earlier run");
                let save = lf.save;
                self.layer_fetch = None;
                self.adopt_metadata(m, save);
            }
            None => self.begin_layer_fetch(),
        }
    }

    fn begin_layer_fetch(&mut self) {
        let Some(lf) = &mut self.layer_fetch else {
            return;
        };
        match PieceLayerFetcher::from_metainfo(&lf.meta, FetchConfig::default()) {
            Ok(fetcher) => {
                lf.stage = Stage::Fetching {
                    fetcher,
                    layers: BTreeMap::new(),
                };
                self.pump_layers(super::maintenance::now());
            }
            Err(e) => {
                self.layer_fetch = None;
                self.fail(format!("cannot plan the v2 piece layers: {e}"));
            }
        }
    }

    /// Hands every connected peer the requests the fetcher wants made.
    fn pump_layers(&mut self, now: Instant) {
        let Some(LayerFetch {
            stage: Stage::Fetching { fetcher, .. },
            ..
        }) = &mut self.layer_fetch
        else {
            return;
        };
        for (key, p) in &self.peers {
            if !p.connected || p.closing {
                continue;
            }
            fetcher.register_peer(*key, true);
            while let Some(request) = fetcher.next_request(*key, now) {
                // A refused command (full mailbox) is not sent; the assignment times out and
                // is retried.
                if !p.tx.send(PeerCmd::HashRequest(request)) {
                    break;
                }
            }
        }
    }

    pub(super) fn layers_tick(&mut self, now: Instant) {
        if let Some(LayerFetch {
            stage: Stage::Fetching { fetcher, .. },
            ..
        }) = &mut self.layer_fetch
        {
            fetcher.expire(now);
            self.pump_layers(now);
        }
    }

    pub(super) fn layers_peer_gone(&mut self, key: u32) {
        if let Some(LayerFetch {
            stage: Stage::Fetching { fetcher, .. },
            ..
        }) = &mut self.layer_fetch
        {
            fetcher.on_peer_gone(key);
        }
    }

    pub(super) fn on_layer_hashes(&mut self, key: u32, hashes: Hashes) {
        let Some(LayerFetch {
            stage: Stage::Fetching { fetcher, .. },
            ..
        }) = &mut self.layer_fetch
        else {
            return;
        };
        let now = super::maintenance::now();
        if let Some(job) = fetcher.on_hashes(key, hashes, now) {
            let io = self.ctx.io.clone();
            let charge = self.shared.memory.charge(Gauge::Hash, job.payload_len());
            let job = VerificationJob::piece_layer(job, move |result| {
                drop(charge);
                let _ = io.send(IoEvent::LayerVerified(result));
            });
            self.submit_v2(job);
        }
        self.pump_layers(now);
    }

    pub(super) fn on_layer_reject(&mut self, key: u32, request: HashRequest) {
        let Some(LayerFetch {
            stage: Stage::Fetching { fetcher, .. },
            ..
        }) = &mut self.layer_fetch
        else {
            return;
        };
        let now = super::maintenance::now();
        fetcher.on_reject(key, request, now);
        self.pump_layers(now);
    }

    pub(super) fn on_layer_verified(&mut self, result: VerificationResult) {
        let now = super::maintenance::now();
        let Some(lf) = &mut self.layer_fetch else {
            return;
        };
        let Stage::Fetching { fetcher, layers } = &mut lf.stage else {
            return;
        };
        let mut culprits = Vec::new();
        for event in fetcher.on_verified(result, now) {
            match event {
                FetchEvent::LayerComplete { file, piece_layer } => {
                    if let Some(root) = lf.meta.files.get(file).and_then(|f| f.pieces_root) {
                        layers.insert(root, piece_layer);
                    }
                }
                FetchEvent::PeerMisbehaved { peer } => culprits.push(peer),
            }
        }
        let complete = fetcher.is_complete();
        for key in culprits {
            if let Some(addr) = self.peers.get(&key).map(|p| p.addr) {
                warn!(%addr, "peer sent piece layer hashes that fail the Merkle proof");
                self.ban(addr);
            }
        }
        if complete {
            self.rebuild_layers();
        } else {
            self.pump_layers(now);
        }
    }

    /// Every layer is verified: save them and parse the complete metainfo off the actor.
    fn rebuild_layers(&mut self) {
        let Some(lf) = &mut self.layer_fetch else {
            return;
        };
        let Stage::Fetching { layers, .. } = std::mem::replace(&mut lf.stage, Stage::Rebuilding)
        else {
            return;
        };
        let dict = crate::v2::encode_layers(&layers);
        let raw = lf.meta.raw_info_bytes();
        let dir = self.ckpt.dir.clone();
        let wire_id = self.ctx.info_hash;
        let io = self.ctx.io.clone();
        self.state_writes.retain(|w| !w.is_finished());
        self.state_writes.push(tokio::task::spawn_blocking(move || {
            if let Some(dir) = dir
                && let Err(e) = crate::resume::save_layers(&dir, wire_id, &dict)
            {
                warn!(error = %e, "cannot save the piece layers for the next run");
            }
            let meta = crate::v2::rebuild_with_layers(&raw, &dict)
                .map_err(|e| e.to_string())
                .and_then(|m| {
                    if crate::v2::missing_layers(&m) {
                        Err("piece layers incomplete".to_owned())
                    } else {
                        Ok(Arc::new(m))
                    }
                });
            let _ = io.send(IoEvent::LayersReady(meta));
        }));
    }

    pub(super) fn on_layers_ready(&mut self, meta: Result<Arc<Metainfo>, String>) {
        let Some(lf) = self.layer_fetch.take() else {
            return;
        };
        match meta {
            Ok(m) => {
                debug!("v2 piece layers complete");
                self.adopt_metadata(m, lf.save);
            }
            Err(e) => self.fail(format!("invalid piece layers: {e}")),
        }
    }

    // ---- serving --------------------------------------------------------------------------

    /// Builds the serving caches for every piece layer we hold (on the hasher pool).
    pub(super) fn start_hash_server(&mut self) {
        if self.server_build.is_some() || self.ctx.hash_server.get().is_some() {
            return;
        }
        let Some(meta) = &self.meta else {
            return;
        };
        let Some(base_layer) = meta
            .info_hash
            .v2()
            .and_then(|_| nt_metainfo::merkle::blocks_per_piece(meta.piece_length))
            .map(|b| b.trailing_zeros())
        else {
            return;
        };
        let mut seen = BTreeSet::new();
        let mut layers = Vec::new();
        for (i, f) in meta.files.iter().enumerate() {
            if let (Some(root), Some(layer)) = (f.pieces_root, meta.piece_layer(i))
                && seen.insert(root)
            {
                layers.push(layer.to_vec());
            }
        }
        if layers.is_empty() {
            return;
        }
        self.server_build = Some(ServerBuild {
            server: HashServer::default(),
            left: layers.len(),
        });
        for layer in layers {
            let io = self.ctx.io.clone();
            let charge = self
                .shared
                .memory
                .charge(Gauge::Hash, layer.capacity() * size_of::<nt_core::Id32>());
            let job = VerificationJob::build_hash_tree(base_layer, layer, move |tree| {
                drop(charge);
                let _ = io.send(IoEvent::HashTree(tree));
            });
            self.submit_v2(job);
        }
    }

    pub(super) fn on_hash_tree(&mut self, tree: Result<HashTree, HashError>) {
        let Some(build) = &mut self.server_build else {
            return;
        };
        match tree {
            Ok(tree) => build.server.insert_tree(tree),
            Err(e) => warn!(error = %e, "cannot build a hash cache; its file is not served"),
        }
        build.left -= 1;
        if build.left == 0
            && let Some(build) = self.server_build.take()
        {
            let _ = self.ctx.hash_server.set(build.server);
        }
    }
}
