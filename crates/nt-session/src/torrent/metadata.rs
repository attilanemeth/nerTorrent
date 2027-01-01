//! Magnet links: fetching the `info` dictionary from peers (BEP 9).
//!
//! The wire format and the piece bookkeeping live in `nt_wire::ut_metadata`
//! ([`MetadataDownload`], keyed here by peer key). This module is the policy around it:
//!
//! * Peers that offer `ut_metadata` advertise candidate sizes. Peers claiming the active
//!   size share one download. If it stalls, the actor tries another advertised size.
//! * A `metadata_size` above [`SessionConfig::max_metadata_size`] gets the peer dropped.
//!   Peers that repeatedly reject requests or stop delivering pieces back off for a minute.
//! * Assembling and hashing the dictionary happens on the hasher pool. On a mismatch, a
//!   single contributor is banned; if several peers contributed we cannot tell who is at
//!   fault, so the next attempts are "careful": one peer at a time supplies the whole
//!   dictionary, which makes a failing hash the fault of that peer alone.
//! * Once the hash matches, the dictionary is parsed, storage is built and the torrent
//!   continues exactly like one added from a `.torrent` (check, then download); connections
//!   stay open and are upgraded with the real context once the check has finished.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use nt_core::{Bitfield, Id20, Id32, InfoHash};
use nt_hash::{HashAlgo, HashJob, HashOutput};
use nt_metainfo::Metainfo;
use nt_wire::ut_metadata::{
    DownloadConfig, DownloadEvent, MetadataDownload, MetadataError, MetadataHash,
};
use tracing::{debug, info, warn};

use super::{Actor, Adoption, IoEvent, make_ctx};
use crate::config::{AddTorrentOptions, SessionConfig};
use crate::memory::Gauge;
use crate::peer::PeerCmd;
use crate::session::{AddTorrentError, BoundAdd, bind_add};
use crate::stats::TorrentState;

const SLOW_PEER_PAUSE: Duration = Duration::from_secs(60);
const MAX_REJECTS_WITHOUT_PROGRESS: u8 = 3;

/// Per-peer metadata bookkeeping kept in the peer table.
#[derive(Debug, Default)]
pub(super) struct PeerMeta {
    /// `metadata_size` from the peer's extended handshake (it offers `ut_metadata`).
    pub(super) size: Option<u32>,
    /// Start of the wait for a piece from this peer, including time spent rejecting requests.
    since: Option<Instant>,
    /// Last time this peer was given a request, across changes to its announced size.
    last_request: Option<Instant>,
    rejects: u8,
    /// Not used for metadata until then.
    blocked_until: Option<Instant>,
}

impl PeerMeta {
    fn back_off(&mut self, now: Instant) {
        self.since = None;
        self.rejects = 0;
        self.blocked_until = Some(now + SLOW_PEER_PAUSE);
    }

    fn on_reject(
        &mut self,
        dl: &mut MetadataDownload<u32>,
        key: u32,
        piece: u32,
        now: Instant,
    ) -> bool {
        if !dl.on_reject(key, piece) {
            return false;
        }
        self.rejects += 1;
        if self.rejects >= MAX_REJECTS_WITHOUT_PROGRESS {
            dl.on_peer_gone(key);
            self.back_off(now);
        }
        true
    }

    fn candidate(&self, key: u32, now: Instant) -> Option<Candidate> {
        if self.blocked_until.is_some_and(|until| until > now) {
            return None;
        }
        Some(Candidate {
            key,
            size: self.size?,
            last_request: self.last_request,
        })
    }
}

#[derive(Clone, Copy)]
struct Candidate {
    key: u32,
    size: u32,
    last_request: Option<Instant>,
}

impl Candidate {
    fn matches(self, size: u32, solo: Option<u32>) -> bool {
        self.size == size && solo.is_none_or(|key| key == self.key)
    }
}

/// State of a magnet torrent's metadata download; `None` in the actor once it is complete.
pub(super) struct MetaFetch {
    hash: MetadataHash,
    /// Digests of the current verification attempt (both algorithms run on the hasher pool,
    /// so a hybrid dict can be parsed without hashing again on the actor).
    /// The first field is a fetch-unique sequence number, not the download's attempt: a
    /// download replaced mid-verification restarts its attempt counter, so a late result of
    /// the old one could otherwise match the new one.
    digests: (u64, Option<Id20>, Option<Id32>),
    /// The download's own attempt for the digests being collected.
    dl_attempt: u64,
    /// Source of the sequence numbers in `digests`.
    seq: u64,
    /// Digests of the attempt that matched, used to parse the dict without re-hashing.
    verified: Option<(Id20, Id32)>,
    cfg: DownloadConfig,
    dl: Option<MetadataDownload<u32>>,
    /// Size the current download was created with.
    size: u32,
    /// When the attempt started or last accepted a requested piece.
    last_progress: Instant,
    /// A previous attempt failed with several contributors: only `solo` supplies data.
    careful: bool,
    solo: Option<u32>,
    /// Address of every peer that sent data to the current download (to ban the culprit).
    contrib: HashMap<u32, SocketAddr>,
}

impl MetaFetch {
    pub(super) fn new(info_hash: InfoHash, cfg: &SessionConfig) -> Self {
        Self {
            // A hybrid magnet carries both digests: the dict must match both.
            hash: MetadataHash::All(info_hash),
            digests: (u64::MAX, None, None),
            dl_attempt: 0,
            seq: 0,
            verified: None,
            cfg: DownloadConfig {
                max_metadata_size: cfg.max_metadata_size,
                request_timeout: cfg.metadata_request_timeout,
                ..DownloadConfig::default()
            },
            dl: None,
            size: 0,
            last_progress: super::maintenance::now(),
            careful: false,
            solo: None,
            contrib: HashMap::new(),
        }
    }

    fn next_candidate(&self, eligible: &[Candidate], now: Instant) -> Option<Candidate> {
        if self.dl.is_none() {
            let mut votes: HashMap<u32, usize> = HashMap::new();
            for c in eligible {
                *votes.entry(c.size).or_default() += 1;
            }
            let (size, _) = votes
                .into_iter()
                .max_by_key(|&(size, count)| (count, std::cmp::Reverse(size)))?;
            return eligible
                .iter()
                .copied()
                .filter(|c| c.size == size)
                .min_by_key(|c| c.key);
        }

        let active_source = eligible.iter().any(|c| c.matches(self.size, self.solo));
        let stalled = now.saturating_duration_since(self.last_progress) >= self.cfg.request_timeout;
        // On fallback prefer the peer that has waited longest for a request. Changing
        // an advertisement does not move a peer ahead of peers that have been waiting.
        eligible
            .iter()
            .copied()
            .filter(|c| !active_source || (stalled && c.size != self.size))
            .min_by_key(|c| (c.last_request, c.key))
    }

    fn start_candidate(&mut self, candidate: Candidate, now: Instant) -> Result<(), MetadataError> {
        self.dl = Some(MetadataDownload::with_config(
            self.hash,
            candidate.size,
            self.cfg,
        )?);
        self.size = candidate.size;
        self.last_progress = now;
        self.contrib.clear();
        self.solo = self.careful.then_some(candidate.key);
        Ok(())
    }
}

impl Actor {
    /// A peer's extended handshake: remember what it offers and, for magnet torrents, start
    /// using it for the metadata.
    pub(super) fn on_ext(
        &mut self,
        key: u32,
        metadata_size: Option<u32>,
        pex: bool,
        listen_port: Option<u16>,
    ) {
        let Some(p) = self.peers.get_mut(&key) else {
            return;
        };
        p.pex_capable = pex;
        if p.listen.is_none()
            && let Some(port) = listen_port
        {
            let listen = SocketAddr::new(p.addr.ip(), port);
            p.listen = Some(listen);
            // For a public torrent the listen address can become a candidate after
            // this connection closes.
            if !self.private && port != 0 && !self.banned.contains(&super::BanKey::of(listen)) {
                self.known
                    .insert(listen, super::Source::Incoming, p.swarm_id);
            }
        }
        if self.fetch.is_none() {
            return;
        }
        if let Some(size) = metadata_size
            && size > self.shared.cfg.max_metadata_size
        {
            warn!(addr = %p.addr, size, "peer announced an absurd metadata size; dropping it");
            self.mark_closing(key);
            return;
        }
        // A later handshake may withdraw `ut_metadata`: forget the old size then.
        let size = metadata_size.filter(|&size| size != 0);
        if p.meta.size != size {
            if let Some(dl) = self.fetch.as_mut().and_then(|f| f.dl.as_mut()) {
                dl.on_peer_gone(key);
            }
            p.meta.size = size;
            p.meta.since = None;
        }
        self.fetch_step();
    }

    pub(super) fn on_meta_data(&mut self, key: u32, piece: u32, total_size: u32, bytes: Bytes) {
        let now = super::maintenance::now();
        let Some(p) = self.peers.get_mut(&key).filter(|p| !p.closing) else {
            return;
        };
        let addr = p.addr;
        let Some(f) = &mut self.fetch else {
            return;
        };
        let Some(dl) = &mut f.dl else {
            return;
        };
        let remaining = dl.remaining_pieces();
        match dl.on_data(key, piece, total_size, bytes, now) {
            Ok(event) if dl.remaining_pieces() < remaining => {
                p.meta.since = dl.has_pending_requests(key).then_some(now);
                p.meta.rejects = 0;
                f.last_progress = now;
                f.contrib.insert(key, addr);
                if let Some(DownloadEvent::Assembled { info, attempt }) = event {
                    self.hash_metadata(info, attempt);
                }
            }
            Ok(_) => {}
            Err(e) => {
                debug!(%addr, error = %e, "bad metadata piece; dropping peer");
                dl.on_peer_gone(key);
                self.close_peer(key);
            }
        }
        self.fetch_step();
    }

    pub(super) fn on_meta_reject(&mut self, key: u32, piece: u32) {
        let Some(p) = self.peers.get_mut(&key).filter(|p| !p.closing) else {
            return;
        };
        let Some(dl) = self.fetch.as_mut().and_then(|f| f.dl.as_mut()) else {
            return;
        };
        let now = super::maintenance::now();
        if p.meta.on_reject(dl, key, piece, now) {
            self.fetch_step_at(now);
        }
    }

    /// A peer disconnected: release its requests.
    pub(super) fn meta_peer_gone(&mut self, key: u32) {
        let Some(f) = &mut self.fetch else {
            return;
        };
        if let Some(dl) = &mut f.dl {
            dl.on_peer_gone(key);
        }
        self.fetch_step();
    }

    /// Once a second: time out requests and keep the download going.
    pub(super) fn meta_tick(&mut self, now: Instant) {
        let Some(f) = &mut self.fetch else {
            return;
        };
        if let Some(dl) = &mut f.dl {
            dl.tick(now);
            let timeout = self.shared.cfg.metadata_request_timeout;
            for (key, p) in &mut self.peers {
                if p.meta
                    .since
                    .is_some_and(|t| now.saturating_duration_since(t) >= timeout)
                {
                    debug!(addr = %p.addr, "metadata request timed out");
                    dl.on_peer_gone(*key);
                    p.meta.back_off(now);
                }
            }
        }
        self.fetch_step_at(now);
    }

    fn close_peer(&mut self, key: u32) {
        self.mark_closing(key);
    }

    fn fetch_step(&mut self) {
        self.fetch_step_at(super::maintenance::now());
    }

    fn fetch_step_at(&mut self, now: Instant) {
        self.ensure_fetch(now);
        self.pump_metadata(now);
    }

    /// Makes sure a download exists and knows the peers that can feed it.
    fn ensure_fetch(&mut self, now: Instant) {
        let Some(f) = &mut self.fetch else {
            return;
        };
        if f.digests.0 != u64::MAX {
            return; // Keep the assembled dictionary until its hashes are checked.
        }
        let eligible: Vec<Candidate> = self
            .peers
            .iter()
            .filter(|(_, p)| p.connected && !p.closing)
            .filter_map(|(&key, p)| p.meta.candidate(key, now))
            .collect();
        if let Some(candidate) = f.next_candidate(&eligible, now) {
            if let Err(e) = f.start_candidate(candidate, now) {
                warn!(error = %e, size = candidate.size, "cannot start metadata download");
                return;
            }
            for p in self.peers.values_mut() {
                p.meta.since = None;
            }
        }
        if let Some(dl) = &mut f.dl {
            for c in eligible {
                if c.matches(f.size, f.solo) {
                    let _ = dl.on_peer(c.key, c.size);
                }
            }
        }
    }

    /// Sends the requests the download wants made.
    fn pump_metadata(&mut self, now: Instant) {
        let Some(dl) = self.fetch.as_mut().and_then(|f| f.dl.as_mut()) else {
            return;
        };
        for (key, p) in &mut self.peers {
            if !p.connected || p.closing || p.meta.size.is_none() {
                continue;
            }
            while let Some(piece) = dl.next_request(*key, now) {
                let _ = p.tx.send(PeerCmd::MetaRequest(piece));
                p.meta.since.get_or_insert(now);
                p.meta.last_request = Some(now);
            }
        }
    }

    fn hash_metadata(&mut self, info: Bytes, attempt: u64) {
        let Some(f) = &mut self.fetch else {
            return;
        };
        f.seq = f.seq.wrapping_add(1);
        let seq = f.seq;
        f.digests = (seq, None, None);
        f.dl_attempt = attempt;
        // Both digests on the hasher pool: the matching one verifies the dict, and together
        // they let `Metainfo::from_verified_info_buffer` parse a hybrid without re-hashing.
        for algo in [HashAlgo::Sha1, HashAlgo::Sha256] {
            let io = self.ctx.io.clone();
            let charge = self.shared.memory.charge(Gauge::Hash, info.len());
            let job = HashJob {
                data: vec![info.clone()],
                algo,
                on_done: Box::new(move |out| {
                    drop(charge);
                    let _ = io.send(IoEvent::MetadataHashed { attempt: seq, out });
                }),
            };
            self.submit_hash(job);
        }
    }

    pub(super) fn on_metadata_hashed(&mut self, seq: u64, out: HashOutput) {
        let Some(f) = &mut self.fetch else {
            return;
        };
        if f.digests.0 != seq {
            return; // a result for an older attempt
        }
        match out {
            HashOutput::Sha1(h) => f.digests.1 = Some(h),
            HashOutput::Sha256(h) => f.digests.2 = Some(h),
        }
        let (_, Some(sha1), Some(sha256)) = f.digests else {
            return; // wait for the other digest
        };
        let ok = f.hash.matches_digests(sha1, sha256);
        f.verified = ok.then_some((sha1, sha256));
        f.digests.0 = u64::MAX; // consumed: a duplicate result can't verify again
        let attempt = f.dl_attempt;
        let Some(dl) = &mut f.dl else {
            return;
        };
        match dl.on_verified(attempt, ok) {
            DownloadEvent::Complete(info) => self.on_metadata(info, true),
            DownloadEvent::HashMismatch { suspects } => {
                let culprits: Vec<SocketAddr> = suspects
                    .iter()
                    .filter_map(|k| f.contrib.get(k).copied())
                    .collect();
                warn!(
                    suspects = suspects.len(),
                    "metadata does not match the info hash"
                );
                // Start over; the next download takes the size most peers announce.
                f.dl = None;
                f.solo = None;
                f.contrib.clear();
                if let [culprit] = culprits[..] {
                    self.ban(culprit);
                } else {
                    f.careful = true;
                }
                self.fetch_step();
            }
            DownloadEvent::Assembled { .. } | DownloadEvent::Ignored => {}
        }
    }

    /// The `info` dictionary saved by an earlier run, read and hashed off the actor: if it is
    /// the one we are waiting for, continue as if the peers had sent it.
    pub(super) fn adopt_saved_metadata(&mut self, info: Bytes, sha1: Id20, sha256: Id32) {
        let Some(f) = &mut self.fetch else {
            return; // the peers were faster
        };
        let ok = f.hash.matches_digests(sha1, sha256);
        if !ok {
            warn!("ignoring the saved metadata: it does not match the info hash");
            // A corrupt cache says nothing about privacy.
            self.privacy_unknown = !self.private;
            return;
        }
        f.verified = Some((sha1, sha256));
        info!("using the metadata saved by an earlier run");
        self.on_metadata(info, false);
    }

    /// The `info` dictionary matches the info hash: become a normal torrent. `save`: keep a
    /// copy in the state dir so the next run needs no peers for it.
    fn on_metadata(&mut self, info: Bytes, save: bool) {
        // Verified on the hasher pool; parse without hashing again on the actor.
        // Peers detach their metadata payloads before sending them to the actor, so retaining
        // even a single-piece dictionary here does not pin a socket buffer.
        let verified = self.fetch.as_ref().and_then(|f| f.verified);
        let parsed = match verified {
            Some((sha1, sha256)) => match info_hash_variant(&info, sha1, sha256) {
                Some(ih) => Metainfo::from_verified_info_buffer(&info, ih),
                None => Err(nt_metainfo::MetainfoError::NoMetadata),
            },
            None => Err(nt_metainfo::MetainfoError::NoMetadata),
        };
        let meta = match parsed {
            Ok(m) => m,
            Err(e) => {
                self.fetch = None;
                self.fail(format!("invalid metadata: {e}"));
                return;
            }
        };
        if self
            .swarm_hash
            .v1()
            .is_some_and(|v1| meta.info_hash.v1() != Some(v1))
            || self
                .swarm_hash
                .v2()
                .is_some_and(|v2| meta.info_hash.v2() != Some(v2))
        {
            self.fetch = None;
            self.fail("metadata describes a different torrent".to_owned());
            return;
        }
        // The authenticated info dictionary determines privacy even when the rest of the
        // validation below rejects it: stop DHT and LSD before anything can fail.
        if meta.private {
            self.enable_private_discovery();
            self.save_private_marker();
        }
        if let Some(why) = crate::v2::geometry_error(&meta) {
            self.fetch = None;
            self.fail(format!("unsupported torrent: {why}"));
            return;
        }
        if let Err(e) = super::validate_initial(meta.files.len(), &self.magnet_file_priorities) {
            self.fetch = None;
            self.fail_add_metadata(e);
            return;
        }
        if !meta.private {
            self.ctl_tx.send_modify(|ctl| ctl.private = Some(false));
            if std::mem::take(&mut self.privacy_unknown) {
                self.start_discovery();
            }
        }
        self.privacy_unknown = false;
        if self.trackers_started
            && let Some(trackers) = self.network.as_ref().and_then(|n| n.trackers.as_ref())
        {
            trackers.sync_registration(self.ctx.info_hash);
        }
        self.fetch = None;
        let meta = Arc::new(meta);
        if crate::v2::missing_layers(&meta) {
            // The piece layers are not part of the info dictionary: fetch them (BEP 52).
            self.start_layers(meta, save);
            return;
        }
        self.adopt_metadata(meta, save);
    }

    /// Publishes verified metadata for a held magnet. Other magnets bind storage and reserve
    /// the output paths at this point.
    pub(super) fn adopt_metadata(&mut self, meta: Arc<Metainfo>, save: bool) {
        if self.awaiting_file_selection {
            if save {
                self.save_verified_metadata(&meta);
            }
            self.held_metadata = Some(Arc::clone(&meta));
            self.meta_tx.send_replace(Some(meta));
            self.apply_pause();
            return;
        }
        // Check the library's claims on the disk pool before binding storage.
        // Payload I/O starts after on_output_keys reserves the session's paths.
        self.fetch = None;
        let root = self.save_dir.clone();
        let io = self.ctx.io.clone();
        let shared = Arc::clone(&self.shared);
        let options = AddTorrentOptions {
            added_at: self.ckpt.base.added_at,
            preallocation: Some(self.preallocation),
            symlinks: Some(self.symlinks),
            allowed_save_root: self.allowed_save_root.clone(),
            save_location: self.magnet_save_location.clone(),
            file_priorities: std::mem::take(&mut self.magnet_file_priorities),
            output_mutations: self.output_mutations.clone(),
            ..AddTorrentOptions::default()
        };
        let select_only = std::mem::take(&mut self.magnet_select_only);
        let output_check = self.magnet_output_check.take();
        let wire_id = self.ctx.info_hash;
        self.metadata_binding = true;
        let pending = Adoption { meta, save };
        let confirmed = self.confirmed_file_selection;
        tokio::spawn(async move {
            let checked = if let Some(check) = output_check {
                let meta = Arc::clone(&pending.meta);
                let root = root.clone();
                shared
                    .run_disk_maintenance(root.capacity(), move || check(&meta, &root))
                    .await
            } else {
                Ok(())
            };
            let prepared = match checked {
                Err(error) => Err(AddTorrentError::Output(error)),
                Ok(()) => {
                    let meta = Arc::clone(&pending.meta);
                    tokio::task::spawn_blocking(move || {
                        bind_add(
                            &shared,
                            &meta,
                            &root,
                            options,
                            &select_only,
                            wire_id,
                            !confirmed,
                        )
                    })
                    .await
                    .unwrap_or_else(|error| {
                        Err(AddTorrentError::Output(std::io::Error::other(error)))
                    })
                }
            };
            let _ = io.send(IoEvent::OutputKeys { pending, prepared });
        });
    }

    pub(super) fn confirm_file_selection(
        &mut self,
        priorities: Vec<(usize, crate::FilePriority)>,
        paused: bool,
    ) -> Result<(), crate::FilePriorityError> {
        use crate::FilePriorityError;
        if !self.awaiting_file_selection {
            return Err(FilePriorityError::NotAwaitingSelection);
        }
        if !priorities.is_empty() {
            let meta = self
                .held_metadata
                .as_ref()
                .ok_or(FilePriorityError::NoMetadata)?;
            super::validate_initial(meta.files.len(), &priorities)
                .map_err(|_| FilePriorityError::BadIndex)?;
        }
        self.awaiting_file_selection = false;
        self.confirmed_file_selection = true;
        self.magnet_select_only.clear();
        self.magnet_file_priorities = priorities;
        if let Some(meta) = self.held_metadata.take() {
            self.adopt_metadata(meta, false);
        }
        if paused {
            self.pause();
        } else {
            // An explicit choice also overrides the paused bit of a saved resume record.
            self.resume();
            self.apply_pause();
        }
        Ok(())
    }

    fn fail_add_metadata(&mut self, error: AddTorrentError) {
        if let AddTorrentError::InvalidFileIndex { index, .. } = error {
            self.invalid_file_index = Some(index);
        }
        self.fail(error.to_string());
    }

    /// The save root is resolved: reserve the output paths, then start checking.
    pub(super) fn on_output_keys(
        &mut self,
        pending: Adoption,
        prepared: Result<BoundAdd, AddTorrentError>,
    ) {
        self.metadata_binding = false;
        let Adoption { meta, save } = pending;
        let BoundAdd {
            keys,
            storage,
            initial_priorities,
            binding,
            added_at,
            ..
        } = match prepared {
            Ok(p) => p,
            Err(e) => {
                self.fail_add_metadata(e);
                return;
            }
        };
        if let Err(e) = self.shared.reserve_outputs(self.ctx.info_hash, &keys) {
            self.fail(format!("output paths unavailable: {e}"));
            return;
        }
        // Register the second route only after both swarms have their output reservation.
        let mut join_second = false;
        if meta.info_hash != self.swarm_hash {
            match self
                .shared
                .extend_swarm_routes(self.ctx.info_hash, meta.info_hash)
            {
                Ok(()) => join_second = true,
                Err(crate::session::AddTorrentError::Duplicate) => {
                    // Another torrent (typically the other half of the same hybrid, added as
                    // its own magnet) owns the second route. Stay a single-swarm torrent.
                    warn!(
                        "the second swarm of this hybrid is routed to another torrent; staying in one swarm"
                    );
                }
                Err(e) => {
                    self.shared.release_outputs(&self.ctx.info_hash);
                    self.fail(format!("cannot join the second swarm: {e}"));
                    return;
                }
            }
        }
        self.ckpt.base.added_at = self.ckpt.base.added_at.or(added_at);
        let stat = crate::session::stat_fn(&storage);
        let storage_check = binding.volume().map(|volume| {
            Arc::new(super::StorageCheck::new(
                storage.save_directory(),
                &self.save_dir,
                self.allowed_save_root.as_deref(),
                volume,
            ))
        });
        let (selection, selective) = self
            .shared
            .selective(self.ctx.info_hash, Arc::clone(&storage));
        self.select.selection = Some(selection);
        let (guard, released) = self.shared.output_guard(self.ctx.info_hash);
        self.bound = Some(super::Bound {
            storage,
            guard: Arc::clone(&guard),
        });
        let storage: Arc<dyn nt_storage::Storage> =
            Arc::new(crate::guard::GuardedStorage::new(selective, guard));
        self.released = Some(released);
        info!(name = %meta.name, pieces = meta.num_pieces(), "metadata received; checking existing data");
        let mut ctx = make_ctx(
            &self.shared,
            self.ctx.info_hash,
            Some(&meta),
            storage,
            stat,
            self.ctx.events.clone(),
            self.ctx.io.clone(),
        );
        Arc::get_mut(&mut ctx).expect("new context").storage_check = storage_check;
        self.install_storage_context(ctx);
        self.picker = super::make_picker(&self.ctx);
        self.publication = super::publication::Publication::new(self.ctx.storage.layout());
        self.reset_picker_modes();
        self.init_file_prio();
        for p in self.peers.values_mut() {
            p.bitfield = Bitfield::new(self.ctx.num_pieces);
            p.seed = false;
            p.registered = p.connected && !p.closing;
            if p.registered {
                self.picker.add_peer_bitfield(&p.bitfield);
            }
            p.meta = PeerMeta::default();
        }
        if join_second {
            self.join_hybrid_swarm(meta.info_hash);
        }
        if save {
            self.save_verified_metadata(&meta);
        }
        self.v2 = crate::v2::is_v2_only(&meta);
        self.meta = Some(Arc::clone(&meta));
        self.meta_tx.send_replace(Some(meta));
        self.upgrade_peers = true;
        self.set_state(TorrentState::Checking);
        self.check_deferred =
            self.defer_check_for_move || (self.confirmed_file_selection && self.user_paused);
        self.stage_initial_priorities(initial_priorities);
        self.start_save_binding(binding, super::rebind::BindingStart::Magnet);
    }

    /// Remembers that this torrent is private, apart from the metadata cache.
    fn save_private_marker(&mut self) {
        if let Some(dir) = self.ckpt.dir.clone() {
            let wire_id = self.ctx.info_hash;
            self.state_writes.retain(|w| !w.is_finished());
            self.state_writes.push(tokio::task::spawn_blocking(move || {
                if let Err(e) = crate::resume::save_private_marker(&dir, wire_id) {
                    warn!(error = %e, "cannot save the private flag for the next run");
                }
            }));
        }
    }

    fn save_verified_metadata(&mut self, meta: &Metainfo) {
        if let Some(dir) = self.ckpt.dir.clone() {
            let wire_id = self.ctx.info_hash;
            let raw = meta.raw_info_bytes();
            self.state_writes.retain(|w| !w.is_finished());
            self.state_writes.push(tokio::task::spawn_blocking(move || {
                if let Err(e) = crate::resume::save_info(&dir, wire_id, &raw) {
                    warn!(error = %e, "cannot save the metadata for the next run");
                }
            }));
        }
    }
}

/// The [`InfoHash`] variant an info dict describes (v1 `pieces`, v2 `meta version` 2, or both),
/// built from digests that were computed on the hasher pool. `None` if it's neither.
pub(crate) fn info_hash_variant(info: &[u8], sha1: Id20, sha256: Id32) -> Option<InfoHash> {
    let v = nt_bencode::decode(info).ok()?;
    let d = v.as_dict()?;
    let v1 = d.get(b"pieces").is_some();
    let v2 = d.get_int(b"meta version") == Some(2);
    match (v1, v2) {
        (true, true) => Some(InfoHash::Hybrid {
            v1: sha1,
            v2: sha256,
        }),
        (true, false) => Some(InfoHash::V1(sha1)),
        (false, true) => Some(InfoHash::V2(sha256)),
        (false, false) => None,
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use nt_bencode::OwnedValue as V;

    use super::*;

    #[test]
    fn rejected_requests_and_stalls_allow_a_waiting_metadata_candidate() {
        let now = Instant::now();
        let cfg = SessionConfig::default();
        let mut fetch = MetaFetch::new(InfoHash::V1(Id20([1; 20])), &cfg);
        let mut rejecting = PeerMeta {
            size: Some(2 * nt_wire::ut_metadata::PIECE_SIZE + 1),
            last_request: Some(now),
            ..PeerMeta::default()
        };
        let first = rejecting.candidate(0, now).unwrap();
        let honest = PeerMeta {
            size: Some(700),
            ..PeerMeta::default()
        }
        .candidate(1, now)
        .unwrap();
        let initial = fetch.next_candidate(&[first], now).unwrap();
        fetch.start_candidate(initial, now).unwrap();
        assert!(fetch.next_candidate(&[first, honest], now).is_none());
        // The honest source gets a turn even if the rejecting source is still eligible.
        let deadline = now + cfg.metadata_request_timeout;
        assert_eq!(
            fetch
                .next_candidate(&[first, honest], deadline)
                .unwrap()
                .key,
            honest.key
        );
        let changed_size = Candidate { size: 1, ..first };
        assert_eq!(
            fetch
                .next_candidate(&[changed_size, honest], now)
                .unwrap()
                .key,
            honest.key
        );

        let dl = fetch.dl.as_mut().unwrap();
        dl.on_peer(first.key, first.size).unwrap();
        for piece in 0..3 {
            assert_eq!(dl.next_request(first.key, now), Some(piece));
        }
        assert!(rejecting.on_reject(dl, first.key, 0, now));
        assert!(!rejecting.on_reject(dl, first.key, 0, now));
        assert!(rejecting.on_reject(dl, first.key, 1, now));
        assert!(rejecting.candidate(first.key, now).is_some());
        assert!(rejecting.on_reject(dl, first.key, 2, now));
        assert!(rejecting.candidate(first.key, now).is_none());
        assert!(
            rejecting
                .candidate(first.key, now + SLOW_PEER_PAUSE)
                .is_some()
        );
        let next = fetch.next_candidate(&[honest], now).unwrap();
        assert_eq!(next.key, honest.key);
    }

    fn v1_info() -> V {
        V::dict()
            .with("name", "root")
            .with("piece length", 16384)
            .with("pieces", Vec::<u8>::new())
            .with(
                "files",
                V::List(vec![
                    V::dict()
                        .with("length", 0)
                        .with("path", V::List(vec![V::from("a")])),
                ]),
            )
    }

    fn tree() -> V {
        V::dict().with(
            "a",
            V::dict().with(
                "",
                V::dict()
                    .with("length", 0)
                    .with("pieces root", Id32::default().0.to_vec()),
            ),
        )
    }

    /// A hybrid dict fetched through a v1 (`btih`) magnet parses through the verified path
    /// with the hybrid identity, and its wire id is still the magnet's v1 hash.
    #[test]
    fn hybrid_dict_parses_verified_for_a_v1_magnet() {
        let info = Bytes::from(
            v1_info()
                .with("meta version", 2)
                .with("file tree", tree())
                .to_bytes(),
        );
        let (sha1, sha256) = (nt_hash::sha1(&info), nt_hash::sha256(&info));
        let ih = info_hash_variant(&info, sha1, sha256).unwrap();
        assert_eq!(
            ih,
            InfoHash::Hybrid {
                v1: sha1,
                v2: sha256
            }
        );
        let meta = Metainfo::from_verified_info_buffer(&info, ih).unwrap();
        assert_eq!(meta.info_hash, ih);
        assert_eq!(meta.info_hash.wire_id(), sha1);
        assert!(meta.piece_hashes_v1().is_some());
        assert_eq!(meta.raw_info().as_ptr(), info.as_ptr());
    }

    /// A hybrid magnet needs both digests to match; one alone is rejected.
    #[test]
    fn hybrid_magnet_requires_both_digests() {
        let (sha1, sha256) = (Id20([1; 20]), Id32([2; 32]));
        let cfg = SessionConfig::default();
        let f = MetaFetch::new(
            InfoHash::Hybrid {
                v1: sha1,
                v2: sha256,
            },
            &cfg,
        );
        assert!(f.hash.matches_digests(sha1, sha256));
        assert!(!f.hash.matches_digests(sha1, Id32([9; 32])));
        assert!(!f.hash.matches_digests(Id20([9; 20]), sha256));
        let f = MetaFetch::new(InfoHash::V1(sha1), &cfg);
        assert!(f.hash.matches_digests(sha1, Id32([9; 32])));
        assert!(!f.hash.matches_digests(Id20([9; 20]), sha256));
        let f = MetaFetch::new(InfoHash::V2(sha256), &cfg);
        assert!(f.hash.matches_digests(Id20([9; 20]), sha256));
        assert!(!f.hash.matches_digests(sha1, Id32([9; 32])));
    }

    #[test]
    fn variant_follows_the_dict() {
        let (sha1, sha256) = (Id20([1; 20]), Id32([2; 32]));
        let v1 = v1_info().to_bytes();
        assert_eq!(
            info_hash_variant(&v1, sha1, sha256),
            Some(InfoHash::V1(sha1))
        );
        let v2 = V::dict()
            .with("name", "root")
            .with("meta version", 2)
            .with("piece length", 16384)
            .with("file tree", tree())
            .to_bytes();
        assert_eq!(
            info_hash_variant(&v2, sha1, sha256),
            Some(InfoHash::V2(sha256))
        );
        let neither = V::dict().with("name", "x").to_bytes();
        assert_eq!(info_hash_variant(&neither, sha1, sha256), None);
        assert_eq!(info_hash_variant(b"not bencode", sha1, sha256), None);
    }
}
