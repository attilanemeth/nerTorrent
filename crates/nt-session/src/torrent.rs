//! The torrent actor: the single owner of a torrent's picker, peer table and progress.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use nt_core::{Bitfield, BlockRef, Id20, Id32, InfoHash, PeerId, PieceIndex};
use nt_hash::v2::{FileVerifier, PieceVerifier, V2QueueFull, VerificationJob, VerifyError};
use nt_hash::{HashAlgo, HashJob, HashOutput};
use nt_metainfo::{Magnet, Metainfo};
use nt_picker::{
    BlockArrival, BlockOutcome, EndgameLimits, HashOutcome, PeerKey, Picker, Priority,
};
use nt_storage::bound::{BoundFileStorage, OwnedDirectory};
use nt_storage::v2::V2Layout;
use nt_storage::{
    DiskJob, FileCheck, FileCheckJob, IoCallback, Permit, Preallocation, Storage, SymlinkPolicy,
};
use nt_wire::pex::PexState;
use nt_wire::v2hash::{HashError, HashRequest, HashServer, HashTree, Hashes, VerificationResult};
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{debug, info, warn};

use crate::admission::ConnPermit;
use crate::choker;
use crate::detail::{DetailInclude, TorrentDetailData};
use crate::fdlimit::{DiskErr, StorageCheck};
use crate::interest::{FlapGuard, Need};
use crate::memory::{ByteCharge, Gauge};
use crate::peer::{self, Conn, PeerCmd, PeerCounters, plan_transports};
use crate::peer_cmd::{self, PeerTx};
use crate::piece_buf::PieceBuf;
use crate::resume::{self, Snapshot};
use crate::select::Selection;
use crate::session::{AddTorrentError, BoundAdd, SaveBinding, Shared, network::Network};
use crate::smart_ban::{PieceSenders, SmartBan};
use crate::stats::{TorrentState, TorrentStats, TransferClock};
use crate::transport::TransportKind;
use crate::util::random_u64;
use crate::webseed::WebEvent;

mod addrbook;
mod bans;
pub(crate) mod check;
mod choking;
mod control;
mod detail;
mod discovery;
mod disk_stall;
mod holepunch;
pub(crate) use holepunch::holepunch_advertised;
mod incoming;
pub(crate) use incoming::Incoming;
use incoming::PendingIncoming;
mod layers;
pub(crate) mod links;
mod maintenance;
mod metadata;
pub(crate) use metadata::info_hash_variant;
mod pex;
mod publication;
mod rates;
mod readers;
mod rebind;
mod relocate;
mod removal;
pub use removal::{CommittedPayloadRemoval, PreparedPayloadRemoval};
mod seed_admission;
mod selection;
mod shutdown;
mod streaming;
#[cfg(test)]
mod tests;
mod verify_write;
mod web;

use crate::trackers::{ActiveTracker, MAX_TRACKERS, TrackerId};
use addrbook::{AddrBook, Source};
use check::{CheckProgress, CheckRead, RangePermit, ReadKey, Reads};

use layers::{LayerFetch, ServerBuild};
use metadata::{MetaFetch, PeerMeta};
use rates::TransferRates;
pub(crate) use readers::ReaderCmd;
use readers::{ChunkDone, ChunkReaders, Reader};
pub use readers::{MAX_READ_CHUNK, MAX_READ_RANGE, ReaderError, SessionReader};
use relocate::MoveJob;
pub(crate) use relocate::{Bound, DestinationBinding, MoveApproval, MoveOutcome};
pub use relocate::{MoveError, PendingStorageMove};
pub(crate) use selection::{Change, initial_priorities, select_only, validate_initial};
pub use selection::{FileSelectionAction, FileSelectionEdit, FileSelectionResult};
use selection::{Reply, SelectJob, SelectState};
pub use streaming::StreamError;
use streaming::{PeerPieces, Streaming, Window};
pub(crate) use streaming::{StreamCmd, StreamReply};
use web::Web;

/// Pieces read and hashed concurrently during the initial check.
const CHECK_IN_FLIGHT: usize = 16;
/// Consecutive disk write failures before the torrent stops with an error.
const MAX_DISK_ERRORS: u32 = 32;
/// After the process ran out of file descriptors (`EMFILE`/`ENFILE`) no new connections are
/// made or accepted for this long, and failed disk work is retried afterwards.
const FD_BACKOFF: Duration = Duration::from_secs(2);
/// How long a finished torrent keeps connections to other seeds before closing them.
const REDUNDANT_GRACE: Duration = Duration::from_secs(10);
/// Smallest fair share of the session's connection budget per torrent.
const MIN_FAIR_SHARE: usize = 8;
/// Dials per tick for a finished torrent (a download may start 30).
const FINISHED_DIALS_PER_TICK: usize = 5;
/// How long a finished torrent leaves an address it knows to be a seed alone before it looks at
/// it again (it may have stopped seeding or want data again).
const SEED_RECHECK: Duration = Duration::from_secs(900);
/// How recently a starved torrent must have asked for others to make room.
const STARVED_WINDOW: Duration = Duration::from_secs(3);
/// Cap on remembered peer-key addresses before departed peers are forgotten.
const MAX_KEY_ADDRS: usize = 4096;
/// Partial pieces one checkpoint records at most (the record format allows 16384).
const MAX_RECORDED_PARTIALS: usize = 4096;

/// Messages to the torrent actor (bounded channel: senders wait when it's full).
#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "Incoming is moved once per connection; boxing the stream would only move it"
)]
pub(crate) enum TorrentMsg {
    /// Peers given by the user: trusted, whatever their address. They are tagged with
    /// `ctx.info_hash`, which for a hybrid is the v1 id.
    AddPeers(Vec<SocketAddr>),
    /// Peers a tracker returned; `local` if the tracker is on the local network.
    TrackerPeers {
        network_cancel: tokio_util::sync::CancellationToken,
        tracker: TrackerId,
        generation: Option<u64>,
        tracker_epoch: u64,
        swarm_id: Id20,
        peers: Vec<SocketAddr>,
        local: bool,
    },
    /// Peers found by the DHT.
    DhtPeers(Id20, Vec<SocketAddr>),
    /// Peers found by Local Service Discovery (LAN addresses).
    LsdPeers(Id20, Vec<SocketAddr>),
    /// The session's IP filter was replaced: close connections to addresses it now blocks.
    IpFilterChanged,
    Incoming(Incoming),
    Peer(u32, PeerEvent),
    /// An event from a web seed task (BEP 19), keyed like a peer.
    Web(u32, WebEvent),
    /// A control command from the torrent's handle; the sender is answered once applied.
    Control(Ctl, oneshot::Sender<()>),
    ReplaceTrackers(
        Vec<Vec<String>>,
        tokio::sync::OwnedSemaphorePermit,
        oneshot::Sender<()>,
    ),
    /// Change file priorities (metainfo indices); answered once in effect.
    Select(Change, tokio::sync::OwnedSemaphorePermit, Reply),
    /// Install the initial selection and release a magnet's metadata-only hold.
    ConfirmSelection {
        priorities: Vec<(usize, Priority)>,
        paused: bool,
        budget: tokio::sync::OwnedSemaphorePermit,
        reply: Reply,
    },
    /// Sequential mode, a streaming window or a ranged read (see `streaming.rs`).
    Stream(StreamCmd, StreamReply),
    /// Open or pull a bounded file reader, or refresh its playback lease.
    Reader(ReaderCmd),
    /// Move the torrent's files to another save directory (see `relocate.rs`).
    MoveStorage {
        dir: PathBuf,
        allowed_save_root: Option<PathBuf>,
        destination: Option<io::Result<DestinationBinding>>,
        before_metadata: bool,
        approval: Option<MoveApproval>,
        reply: oneshot::Sender<Result<(), MoveError>>,
    },
    /// Remove the symlinks this torrent created (see `links.rs`).
    RemoveSymlinks(links::RemoveReply),
    PayloadRemovalStorage(oneshot::Sender<Option<Arc<BoundFileStorage>>>),
    PreparePayloadRemoval(removal::PrepareReply),
    /// Sample the requested detail tables (see [`crate::TorrentHandle::detail`]).
    Detail(
        DetailInclude,
        usize,
        oneshot::Sender<(TorrentDetailData, usize)>,
    ),
    FileTable(crate::FileTableRequest, oneshot::Sender<crate::FileTable>),
    FileStatus(
        Box<[usize]>,
        oneshot::Sender<Result<Vec<crate::FileStatus>, crate::FilePriorityError>>,
    ),
    #[cfg(test)]
    MetadataIdentity(Arc<Metainfo>, oneshot::Sender<(bool, bool)>),
    Shutdown(ShutdownRequest),
}

#[derive(Debug)]
pub(crate) enum ShutdownRequest {
    Plain(oneshot::Sender<io::Result<()>>),
    WithSnapshot(oneshot::Sender<(io::Result<()>, Vec<OwnedDirectory>)>),
}

impl ShutdownRequest {
    fn complete(self, result: io::Result<()>, directories: Vec<OwnedDirectory>) {
        match self {
            Self::Plain(reply) => {
                let _ = reply.send(result);
            }
            Self::WithSnapshot(reply) => {
                let _ = reply.send((result, directories));
            }
        }
    }
}

/// What [`TorrentHandle`](crate::TorrentHandle) can ask the actor to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ctl {
    Pause,
    PauseForSeedingGoal,
    Resume,
    Recheck,
    Reannounce,
    /// Apply a hold or grant from the queue manager if its sampled generation still matches.
    Queue {
        held: bool,
        generation: u64,
        /// A known capacity reduction must drain even productive uploads.
        /// This bypasses idle-eviction refusal, never the upload barrier or generation check.
        force: bool,
    },
}

/// Events from a peer task.
#[derive(Debug)]
pub(crate) enum PeerEvent {
    /// Handshake done.
    Connected {
        peer_id: PeerId,
        swarm_id: Id20,
        /// The stream is RC4-encrypted.
        encrypted: bool,
        /// Outgoing: the encrypted attempt failed and plaintext worked, so the peer does not
        /// speak MSE.
        fell_back: bool,
        /// What the stream runs over.
        transport: TransportKind,
        /// The first transport tried did not connect, this one did.
        transport_fell_back: bool,
    },
    /// The uTP connection was reset by a path MTU black hole and its address was granted the
    /// one immediate redial (sent right before `Disconnected`).
    PmtuReset,
    Bitfield(Bitfield),
    HaveAll,
    HaveNone,
    Have(u32),
    /// The peer's interest in our pieces.
    Interested(bool),
    /// Upload gate applied and the preceding socket write finished.
    UploadSuspended(u64),
    WantBlocks(BlockPull),
    /// Like `WantBlocks`, but the remote peer chokes us: only blocks of the pieces it
    /// advertised as Allowed Fast (BEP 6) may be requested.
    WantAllowed(usize),
    /// The peer advertised this piece as Allowed Fast (BEP 6). Already range-checked and
    /// bounded per connection by the peer task.
    AllowedFast(u32),
    /// Requests that will never be answered (choke, reject, cancel).
    Aborted(Vec<BlockRef>),
    /// The remote peer choked (`true`) or unchoked (`false`) us. Sent on change only.
    RemoteChoke(bool),
    /// The peer owes blocks and delivers none (`true`), or delivers again / was paroled.
    Snubbed(bool),
    /// Blocks received by one socket read, with the store-buffer space they occupy.
    Blocks {
        blocks: Vec<(BlockRef, Bytes)>,
        permit: Permit,
        /// Timestamp of the socket read, captured before waiting for store space. `None` when
        /// the download limiter held the socket back during or shortly before it: the delay
        /// is ours, so the blocks give no latency sample.
        received: Option<Instant>,
    },
    /// The peer's extended handshake (BEP 10): what it supports and where it listens.
    Ext {
        /// Size of the `info` dictionary if the peer has it and offers `ut_metadata`.
        metadata_size: Option<u32>,
        /// The peer offers `ut_pex`.
        pex: bool,
        /// Both sides negotiated `ut_holepunch`.
        holepunch: bool,
        listen_port: Option<u16>,
        /// The `v` string (client name and version), cleaned and bounded.
        client: Option<String>,
        /// The `upload_only` key of the handshake (BEP 21), if present.
        upload_only: Option<bool>,
    },
    /// The peer's `upload_only` extension message: it only uploads (`true`) or downloads again.
    UploadOnly(bool),
    /// The peer's `lt_donthave` (BEP 54): it lost a piece it announced.
    DontHave(u32),
    /// An upload read found the piece's data gone from disk (file deleted or truncated).
    StorageLost(u64, u32),
    /// An upload read failed and the disk worker checked the save location.
    PayloadReadError(u64, DiskErr),
    /// A piece of the `info` dictionary we requested (BEP 9).
    MetaData {
        piece: u32,
        total_size: u32,
        bytes: Bytes,
    },
    /// The peer refused to send a metadata piece we requested.
    MetaReject {
        piece: u32,
    },
    /// A BEP 52 hashes reply to a request we sent.
    Hashes(Hashes),
    /// The peer rejected a hash request we sent.
    HashReject(HashRequest),
    /// Peers learned through BEP 11.
    /// Addresses with their `utp` flag.
    Pex(Vec<(SocketAddr, nt_wire::pex::PeerFlags)>, ByteCharge),
    /// A BEP 55 message from the peer.
    Holepunch(nt_wire::holepunch::HolepunchMessage),
    /// The connection ended with an error or before it was established.
    Disconnected,
    /// The connection ended cleanly: we closed it, or the peer closed the stream without an
    /// error (a seed does that to a finished torrent it has nothing to trade with).
    Closed,
    /// Local network generation retired. Retry without recording a remote failure.
    NetworkLost,
}

/// The peer task's current request pipeline and whether this pull is streaming-only.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BlockPull {
    pub target: usize,
    pub outstanding: usize,
    pub stream_only: bool,
}

impl BlockPull {
    fn remaining(self) -> usize {
        self.target.saturating_sub(self.outstanding).min(500)
    }
}

/// Completions from the disk and hasher threads (unbounded: bounded in practice by the
/// store buffer and the number of pieces in flight).
#[derive(Debug)]
pub(crate) enum IoEvent {
    /// A write-through run of contiguous blocks was written (or failed).
    BlocksWritten {
        job_id: u64,
        blocks: Vec<BlockRef>,
        result: Result<(), DiskErr>,
    },
    /// A verified in-memory piece was written (or failed).
    PieceWritten {
        job_id: u64,
        piece: u32,
        result: Result<(), DiskErr>,
    },
    /// A buffered v1 attempt finished its combined verification and write job.
    VerifyWritten {
        piece: u32,
        attempt: u64,
        outcome: verify_write::Outcome,
    },
    Hashed {
        piece: u32,
        verdict: PieceVerdict,
    },
    CheckGranted {
        key: ReadKey,
        permit: RangePermit,
    },
    CheckRead {
        read: CheckRead,
        result: Result<Bytes, DiskErr>,
        permit: RangePermit,
    },
    CheckHashed {
        key: ReadKey,
        result: CheckProgress,
    },
    /// Per-block digests of a failed attempt or of the verified data of a piece that failed
    /// before (smart ban).
    BlockDigests {
        piece: u32,
        kind: DigestKind,
        digests: Vec<u64>,
    },
    /// The SHA-256 of one 16 KiB block of a v2 piece, hashed as it arrived.
    LeafHashed {
        piece: u32,
        /// Generation of the verifier the block was hashed for; results for an abandoned
        /// verifier (piece reset, re-downloaded) are ignored.
        generation: u64,
        block: u32,
        out: HashOutput,
    },
    /// A cache for serving one file's piece layer was built.
    HashTree(Result<HashTree, HashError>),
    /// A piece-layer response was authenticated (or not) on the hasher pool.
    LayerVerified(VerificationResult),
    /// The saved piece layers of a magnet were loaded and parsed (`None`: fetch them).
    LayersLoaded(Option<Arc<Metainfo>>),
    /// The fetched piece layers were saved and parsed together with the info dictionary.
    LayersReady(Result<Arc<Metainfo>, String>),
    /// The assembled `info` dictionary was hashed and compared with the info hash.
    MetadataHashed {
        attempt: u64,
        out: HashOutput,
    },
    /// The resume record was loaded and validated (`restored` `None`: full check).
    ResumeLoaded(Box<resume::Loaded>),
    /// The first volume pin was written, or failed before any payload work started.
    BindingRecorded(rebind::BindingStart, io::Result<()>),
    /// A torrent waiting for its checking slot has no payload and no recorded progress.
    /// Its check may run now, without the slot ([`Actor::probe_empty_storage`]).
    NothingOnDisk(u64),
    /// The storage side of a file priority change is done (see `selection.rs`).
    SelectionApplied {
        job: SelectJob,
        result: Result<(), DiskErr>,
    },
    /// A magnet's cached `info` dictionary with digests, and the resolved standalone add time.
    SavedMetadata {
        info: Option<(Bytes, Id20, Id32)>,
        added_at: Option<i64>,
    },
    /// What the saved-metadata check learned about privacy, sent before `SavedMetadata`:
    /// `private` (an earlier run confirmed it) or `unknown` (the cache or marker cannot be
    /// trusted or is lost, so privacy is unknown).
    SavedPrivacy {
        private: bool,
        unknown: bool,
    },
    /// Fresh file identities and reservations for an explicit recheck.
    RecheckStorage(Result<Box<rebind::Probed>, DiskErr>),
    /// A recheck's attempt to replace the resume record finished.
    RecordInvalidated,
    /// A deferred move's attempt to replace the resume record finished.
    MoveResumeInvalidated {
        result: io::Result<()>,
        sequential: Option<bool>,
    },
    /// A checkpoint finished syncing the payload and writing the record, or failed.
    Checkpointed(Result<(), resume::CheckpointError>),
    /// Capacity for the first restored checkpoint, without blocking command replies.
    CheckpointCapacity {
        generation: u64,
        result: io::Result<resume::checkpoint_executor::Reservation>,
    },
    /// The store budget granted a verified reader its disk reservation.
    ReadGranted {
        id: u64,
        permit: nt_storage::Permit,
    },
    /// The disk worker finished the one-piece extent of a verified pull.
    ChunkDone(ChunkDone),
    /// A range segment failed and the disk worker checked the save location.
    RangeReadFailed {
        generation: u64,
        error: DiskErr,
    },
    /// All disk reads for a range finished and the result is ready for delivery.
    RangeReadDone {
        generation: u64,
        file: usize,
        result: Result<Bytes, StreamError>,
        reply: oneshot::Sender<Result<Bytes, StreamError>>,
        permit: Permit,
    },
    /// The flush started at completion finished for this storage binding.
    CompleteSynced {
        storage_generation: u64,
        error: Option<DiskErr>,
    },
    /// The save root of an adopted magnet torrent was resolved (audit M5).
    OutputKeys {
        pending: Adoption,
        prepared: Result<BoundAdd, AddTorrentError>,
    },
    /// A symlink job (create, persist or remove) finished on the disk pool.
    LinksDone(Box<links::LinkDone>),
    /// The ownership record read for a removal without the `Create` policy.
    LinksRecord(nt_storage::OwnedLinks),
    /// Wanted payload file preparation finished for this binding and selection.
    FilesPrepared {
        storage_generation: u64,
        selection_generation: u64,
        result: Result<(), DiskErr>,
    },
    /// The exact payload length check finished for this binding and selection.
    LengthsVerified {
        storage_generation: u64,
        selection_generation: u64,
        result: Result<(), DiskErr>,
    },
    /// The target of a storage move was opened and its layout prepared.
    MovePrepared(Box<relocate::Prepared>),
    /// The blocking part of a storage move finished; the shadow reservation travels along.
    MoveDone(Box<MoveOutcome>, Arc<relocate::Shadow>),
    /// A probe of the lost save location ended (`rebind.rs`).
    StorageProbed(Box<io::Result<rebind::Probed>>),
    /// A root probe started by the disk stall detector ended.
    DiskStallProbed {
        probe: u64,
        storage_generation: u64,
        error: Option<DiskErr>,
    },
    /// The last checkpoint was marked for revalidation after the binding was lost.
    StorageLossRecorded {
        seq: u64,
        result: io::Result<()>,
    },
}

#[derive(Debug)]
pub(crate) enum PieceVerdict {
    Checked(bool),
    InconsistentHybrid,
    InvalidGeometry(VerifyError),
}

/// Metadata of a magnet torrent waiting for its output paths to be reserved.
pub(crate) struct Adoption {
    pub(crate) meta: Arc<Metainfo>,
    pub(crate) save: bool,
}

impl fmt::Debug for Adoption {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Adoption")
            .field("name", &self.meta.name)
            .finish_non_exhaustive()
    }
}

/// Which data a [`IoEvent::BlockDigests`] describes.
#[derive(Debug, Clone, Copy)]
pub(crate) enum DigestKind {
    /// A failed attempt (its id in the smart-ban table).
    Failed(u64),
    /// The verified data.
    Verified,
}

/// Read-only torrent context shared with peer tasks.
pub(crate) struct TorrentCtx {
    pub(crate) info_hash: Id20,
    pub(crate) num_pieces: u32,
    pub(crate) piece_length: u32,
    pub(crate) total_length: u64,
    /// Pieces shorter than `piece_length`, sorted by piece: the last piece of the torrent
    /// (v1, hybrid) or of every file (v2-only).
    short: Arc<[(u32, u32)]>,
    pub(crate) storage: Arc<dyn Storage>,
    /// File stats through the storage's own bound handles (resume checkpoint and load).
    pub(crate) stat: resume::StatFn,
    pub(crate) storage_check: Option<Arc<StorageCheck>>,
    pub(crate) storage_generation: u64,
    /// The bencoded `info` dictionary, served to peers (BEP 9). `None` until a magnet
    /// torrent has fetched it; peer tasks use that to tell "metadata unknown" apart.
    pub(crate) info: Option<Bytes>,
    /// Updated when a magnet authenticates its info dictionary.
    private: AtomicBool,
    pub(crate) shared: Arc<Shared>,
    pub(crate) events: mpsc::Sender<TorrentMsg>,
    pub(crate) io: mpsc::UnboundedSender<IoEvent>,
    pub(crate) downloaded: AtomicU64,
    /// Block bytes peers sent that matched no outstanding request (reported as waste).
    pub(crate) unrequested: AtomicU64,
    pub(crate) uploaded: AtomicU64,
    /// Answers BEP 52 hash requests; set once the caches of every piece layer are built.
    /// Until then (and for torrents without layers) requests are rejected.
    pub(crate) hash_server: Arc<OnceLock<HashServer>>,
    /// Payload bytes received from web seeds (also counted in `downloaded`).
    pub(crate) webseed_downloaded: AtomicU64,
}

/// Storage retained by disk callbacks. Capturing TorrentCtx would retain Shared
/// and could drop its disk pool on one of the pool's own workers.
pub(crate) struct DiskPayload {
    storage: Arc<dyn Storage>,
    check: Option<Arc<StorageCheck>>,
}

impl DiskPayload {
    pub(crate) fn error(
        &self,
        operation: &'static str,
        path: Option<&Path>,
        error: &io::Error,
        required: bool,
    ) -> DiskErr {
        DiskErr::payload(self.check.as_deref(), operation, path, error, required)
    }

    pub(crate) fn range_error(
        &self,
        operation: &'static str,
        piece: PieceIndex,
        offset: u32,
        len: u32,
        error: &io::Error,
        required: bool,
    ) -> DiskErr {
        let layout = self.storage.layout();
        let path = layout.slices(piece, offset, len).and_then(|slices| {
            let mut files = slices.filter(|s| !s.pad);
            let file = files.next()?.file;
            files
                .all(|s| s.file == file)
                .then(|| layout.files()[file].path.as_path())
        });
        self.error(operation, path, error, required)
    }
}

impl TorrentCtx {
    pub(crate) fn disk_payload(&self) -> DiskPayload {
        DiskPayload {
            storage: Arc::clone(&self.storage),
            check: self.storage_check.clone(),
        }
    }

    pub(crate) fn is_private(&self) -> bool {
        self.private.load(Ordering::Relaxed)
    }

    pub(crate) fn piece_len(&self, piece: u32) -> u32 {
        if piece >= self.num_pieces {
            return 0;
        }
        match self.short.binary_search_by_key(&piece, |&(p, _)| p) {
            Ok(i) => self.short[i].1,
            Err(_) => self.piece_length,
        }
    }

    /// Bytes of the verified pieces in `have`.
    pub(crate) fn verified_bytes(&self, have: &Bitfield) -> u64 {
        let full = u64::from(have.count_ones()) * u64::from(self.piece_length);
        let deficit: u64 = self
            .short
            .iter()
            .filter(|&&(p, _)| have.get(p))
            .map(|&(_, len)| u64::from(self.piece_length - len))
            .sum();
        full - deficit
    }
}

impl std::fmt::Debug for TorrentCtx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TorrentCtx")
            .field("info_hash", &self.info_hash)
            .field("num_pieces", &self.num_pieces)
            .finish_non_exhaustive()
    }
}

/// How a piece that is being downloaded is handled (see `piece_buf` for the policy).
enum PieceState {
    /// Blocks are collected in memory; the piece is hashed from them once complete.
    Mem(PieceBuf),
    /// Complete and being hashed from memory; the blocks are written if the hash matches.
    Hashing {
        blocks: Vec<Bytes>,
        permit: Permit,
        senders: PieceSenders,
        buffered: ByteCharge,
    },
    /// Verified in memory and being written to disk; HAVE follows `PieceWritten`. Late
    /// duplicates of its blocks must not create a new entry (and a second write).
    Writing,
    /// On the disk pool. An abandoned attempt keeps its slot until the worker returns
    /// so its write cannot race a new attempt. Its senders are cleared on abandonment.
    VerifyWriting {
        attempt: u64,
        senders: Option<PieceSenders>,
    },
    /// Over the in-memory budget: blocks are claimed in the picker and written on arrival;
    /// the piece is read back to be hashed once complete and every write has landed.
    Spill(SpillPiece),
}

/// What a write-through piece should do next.
#[derive(Debug, PartialEq, Eq)]
enum SpillStep {
    Wait,
    /// Every write landed: read the piece back and hash it.
    Read,
    /// A write failed: reset the piece in the picker so it is downloaded again.
    Reset,
    /// A discarded attempt finished draining: forget the entry.
    Forget,
}

/// Write bookkeeping of a write-through piece. A block is claimed in the picker before its
/// write is queued (first arrival wins, duplicates are dropped), so no two writes of the same
/// block of one attempt exist; the hash read starts only when no write is still in flight, so
/// it can never race one.
#[derive(Debug, Default)]
struct SpillPiece {
    /// Writes queued or running.
    pending: u32,
    /// The picker has all blocks.
    complete: bool,
    /// A write of this attempt failed.
    failed: bool,
    /// The read-back for hashing was started.
    hashing: bool,
    /// The attempt was abandoned (parole restart) while writes were in flight: wait for them
    /// before accepting data for the piece again, so a stale write cannot land over new data.
    draining: bool,
    /// Candidate for a direct Guilty ban. A restored, unknown or mixed source clears it.
    /// An untracked check retains it only if the cache confirms it at pass-one admission.
    sole_source: Option<(PeerKey, SocketAddr)>,
    /// Who sent each block (smart ban). Blocks restored from a resume record have no sender.
    senders: PieceSenders,
    /// Blocks of this attempt whose write completed (or that a resume record restored from
    /// disk). A checkpoint records only these: the sync it starts with covers them.
    landed: Option<Bitfield>,
}

impl SpillPiece {
    /// A write-through entry that starts with `landed` blocks already on disk.
    fn restored(landed: Bitfield) -> Self {
        Self {
            landed: Some(landed),
            ..Self::default()
        }
    }

    /// Records that the write of `block` completed; `blocks` is the piece's block count.
    fn mark_landed(&mut self, block: BlockRef, blocks: u32) {
        let i = block.block_index();
        if i < blocks {
            self.landed
                .get_or_insert_with(|| Bitfield::new(blocks))
                .set(i);
        }
    }

    fn step(&mut self) -> SpillStep {
        if self.pending > 0 || self.hashing {
            return SpillStep::Wait;
        }
        if self.draining {
            return SpillStep::Forget;
        }
        if !self.complete {
            return SpillStep::Wait;
        }
        if self.failed {
            return SpillStep::Reset;
        }
        self.hashing = true;
        SpillStep::Read
    }

    /// A block was claimed and its write is about to be queued.
    fn queued(&mut self, completes: bool) {
        self.pending += 1;
        self.complete |= completes;
    }

    /// `n` blocks finished writing.
    fn written(&mut self, n: usize, ok: bool) -> SpillStep {
        self.pending = self
            .pending
            .saturating_sub(u32::try_from(n).unwrap_or(u32::MAX));
        self.failed |= !ok;
        self.step()
    }

    /// Nothing was accepted into this entry yet.
    fn is_untouched(&self) -> bool {
        self.pending == 0 && !self.complete && !self.failed && !self.hashing && !self.draining
    }
}

/// Zeroes the parts of `blocks` (a piece in 16 KiB blocks, laid out back to back) that lie in
/// BEP 47 padding files, so the hash covers what storage keeps: it never writes pad bytes and
/// reads them back as zeros. Blocks without non-zero pad bytes are shared, not copied.
fn zero_pad_ranges(blocks: &[Bytes], pads: &[(u32, u32)]) -> Vec<Bytes> {
    let mut at: u32 = 0;
    blocks
        .iter()
        .map(|b| {
            let start = at;
            let end = start.saturating_add(u32::try_from(b.len()).unwrap_or(u32::MAX));
            at = end;
            let mut out: Option<bytes::BytesMut> = None;
            for &(p, n) in pads {
                let lo = p.max(start);
                let hi = p.saturating_add(n).min(end);
                if lo >= hi {
                    continue;
                }
                let range = (lo - start) as usize..(hi - start) as usize;
                if b[range.clone()].iter().all(|&x| x == 0) {
                    continue;
                }
                out.get_or_insert_with(|| bytes::BytesMut::from(&b[..]))[range].fill(0);
            }
            out.map_or_else(|| b.clone(), bytes::BytesMut::freeze)
        })
        .collect()
}

fn v1_hash_view<'a>(blocks: &'a [Bytes], pads: &[(u32, u32)]) -> Cow<'a, [Bytes]> {
    if pads.is_empty() {
        Cow::Borrowed(blocks)
    } else {
        Cow::Owned(zero_pad_ranges(blocks, pads))
    }
}

/// Sends CANCEL for `block` to the peers the picker says still hold a request for it.
fn send_cancels(peers: &HashMap<u32, PeerEntry>, arrival: &BlockArrival, block: BlockRef) {
    send_cancels_for(peers, arrival.cancellations(), block);
}

fn send_cancels_for(
    peers: &HashMap<u32, PeerEntry>,
    keys: impl Iterator<Item = PeerKey>,
    block: BlockRef,
) {
    for k in keys {
        if let Some(p) = peers.get(&k.0) {
            let _ = p.tx.send(PeerCmd::Cancel(block));
        }
    }
}

/// Remembers who `peer` (a peer or web seed key) is, so a hash verdict about its key can be
/// turned into a ban even if it has disconnected since. `live` tells which keys still exist.
fn note_contributor(
    key_addrs: &mut HashMap<u32, SocketAddr>,
    live: impl Fn(u32) -> bool,
    peer: u32,
    sender: Option<SocketAddr>,
) {
    if let Some(addr) = sender {
        if key_addrs.len() >= MAX_KEY_ADDRS {
            key_addrs.retain(|k, _| live(*k));
        }
        key_addrs.insert(peer, addr);
    }
}

/// What a ban applies to. Remote peers are banned by IP address, so they can't come back from
/// another port (incoming connections use ephemeral ports). Loopback peers are banned by
/// address and port, so several local instances (tests, the benchmark harness) don't ban
/// each other.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum BanKey {
    Ip(std::net::IpAddr),
    Addr(SocketAddr),
}

impl BanKey {
    /// The key of the per-IP connection rule: like [`BanKey::of`], but with `strict` set
    /// loopback peers share one key too (tests only, see `SessionConfig::strict_loopback_per_ip`).
    fn per_ip(addr: SocketAddr, strict: bool) -> Self {
        if strict {
            Self::Ip(crate::addr::host_key(addr.ip()))
        } else {
            Self::of(addr)
        }
    }

    fn of(addr: SocketAddr) -> Self {
        let ip = addr.ip().to_canonical();
        if ip.is_loopback() {
            Self::Addr(SocketAddr::new(ip, addr.port()))
        } else {
            Self::Ip(crate::addr::host_key(ip))
        }
    }
}

/// Contiguous write-through blocks of one piece, written with a single job.
struct SpillRun {
    piece: PieceIndex,
    offset: u32,
    next_offset: u32,
    refs: Vec<BlockRef>,
    data: Vec<Bytes>,
    permit: Permit,
}

struct PeerEntry {
    swarm_id: Id20,
    addr: SocketAddr,
    /// Where the peer accepts connections: its address if we dialled it, else its IP with
    /// the `p` port of its extended handshake.
    listen: Option<SocketAddr>,
    outgoing: bool,
    pex_capable: bool,
    /// Both sides negotiated `ut_holepunch` (BEP 55).
    holepunch: bool,
    /// The connection came from a BEP 55 simultaneous open that we started.
    holepunched: bool,
    /// The BEP 55 dial this entry is, until it connects or fails (frees the target's slot).
    punch: Option<holepunch::PunchDial>,
    pex: Option<PexState>,
    pex_next: Instant,
    meta: PeerMeta,
    tx: PeerTx,
    connected: bool,
    /// The peer's id from its handshake (known at once for incoming connections).
    peer_id: Option<PeerId>,
    /// We asked the peer task to close; the entry stays until it reports `Disconnected`, but
    /// it no longer counts toward the peer cap, the per-IP rule or duplicate detection.
    closing: bool,
    /// `closing` was set by `close_redundant`: a seed we have nothing to trade with.
    redundant_close: bool,
    /// This dial no longer owns its address after a private discovery reset.
    retired: bool,
    /// Redial at once when it drops: a PMTU reset, not a failure.
    pmtu_reset: bool,
    connected_at: Option<Instant>,
    /// The peer has unchoked us or been unchoked by us (while interested) at some point.
    was_useful: bool,
    /// Our share of the session's connection budget.
    _permit: Option<ConnPermit>,
    encrypted: bool,
    transport: TransportKind,
    /// Picker registration was established.
    registered: bool,
    /// Availability was already withdrawn when closing this peer individually.
    availability_withdrawn: bool,
    bitfield: Bitfield,
    seed: bool,
    /// The peer only uploads (BEP 21 `upload_only`): a partial seed that downloads nothing.
    upload_only: bool,
    /// The peer has sent its initial bitfield / have-all (a second one is ignored).
    base_seen: bool,
    /// Pieces the peer has that we lack, kept up to date incrementally.
    need: Need,
    /// Counts the peer's interest changes; a flapping peer is disconnected.
    flap: FlapGuard,
    am_interested: bool,
    peer_interested: bool,
    unchoked: bool,
    /// Cumulative payload sent at the start of the current unchoke.
    unchoke_upload_start: u64,
    /// The remote peer unchokes us (it will serve our requests).
    remote_unchoked: bool,
    /// Pieces the peer lets us request while it chokes us (BEP 6 Allowed Fast).
    allowed_in: Vec<u32>,
    /// Our last `WantBlocks` was answered with nothing, so the peer task backs off; a
    /// `Retry` ends the back-off when blocks return to the picker.
    idle_empty: bool,
    /// Our unanswered block requests to this peer, written by the peer task, read here for
    /// the stats.
    outstanding: Arc<AtomicUsize>,
    /// Payload bytes moved with the peer, written by the peer task (per-peer rates).
    counters: Arc<PeerCounters>,
    rate: detail::PeerRate,
    /// The BEP 10 `v` string, cleaned.
    client: Option<String>,
    /// Where we learned the address (or `Incoming`).
    source: Source,
    snubbed: bool,
}

impl PeerEntry {
    fn remove_availability(&self, picker: &mut Picker) {
        if self.seed {
            picker.peer_lost_all();
        } else {
            picker.remove_peer_bitfield(&self.bitfield);
        }
    }

    /// `seed` is the picker's compact HaveAll accounting. A full bitfield or a
    /// series of HAVEs can also prove the peer has every piece.
    fn has_every_piece(&self) -> bool {
        self.seed || (!self.bitfield.is_empty() && self.bitfield.is_full())
    }
}

enum AvailabilityWithdrawal {
    Immediate,
    OnDisconnect,
}

#[derive(PartialEq, Eq)]
enum FilePreparation {
    Ready,
    Needed,
    Pending,
}

struct Actor {
    network: Option<Arc<Network>>,
    /// The registered swarms, expanded after adopting hybrid metadata for a single-topic magnet.
    swarm_hash: InfoHash,
    /// Registration identity stays fixed when a single-topic magnet joins the other swarm.
    tracker_hash: InfoHash,
    shared: Arc<Shared>,
    ctx: Arc<TorrentCtx>,
    /// Fences file jobs and empty-storage probes across a storage swap.
    storage_generation: u64,
    /// `None` while a magnet torrent is fetching its metadata.
    meta: Option<Arc<Metainfo>>,
    /// The metadata is v2-only: use its per-file piece geometry and incremental hashing.
    v2: bool,
    /// Hybrid metadata has enough v2 hashes to dual-verify every piece in a checkpoint.
    hybrid_verified: bool,
    save_dir: PathBuf,
    allowed_save_root: Option<PathBuf>,
    output_mutations: Option<nt_storage::OutputMutationTracker>,
    magnet_save_location: crate::SaveLocation,
    magnet_output_check: Option<MagnetOutputCheck>,
    magnet_select_only: Vec<std::ops::RangeInclusive<u32>>,
    magnet_file_priorities: Vec<(usize, Priority)>,
    awaiting_file_selection: bool,
    confirmed_file_selection: bool,
    held_metadata: Option<Arc<Metainfo>>,
    invalid_file_index: Option<usize>,
    trackers: Vec<Vec<String>>,
    tracker_config: Option<watch::Sender<(u64, Vec<Vec<String>>)>>,
    tracker_epoch: u64,
    /// The current tiers were published but the edit has yet to be confirmed.
    tracker_edit_pending: bool,
    tracker_source_epochs: [u64; MAX_TRACKERS],
    private: bool,
    /// The latest tracker peer list before metadata, or the private dial authority.
    last_tracker: Option<TrackerId>,
    active_tracker: Option<ActiveTracker>,
    /// A magnet resolved as private before any tracker supplied its peers.
    awaiting_first_private_tracker: bool,
    tracker_selection: Option<watch::Receiver<Option<ActiveTracker>>>,
    /// Metadata download; `Some` exactly while `meta` is `None`.
    fetch: Option<MetaFetch>,
    /// v2-only magnet whose metadata has no piece layers: fetching them over BEP 52.
    layer_fetch: Option<LayerFetch>,
    /// Caches for the hash server being built on the hasher pool.
    server_build: Option<ServerBuild>,
    meta_tx: watch::Sender<Option<Arc<Metainfo>>>,
    /// Discovery waits for a magnet's saved info dictionary to be checked.
    saved_metadata_pending: bool,
    pending_magnet_added_at: Option<i64>,
    /// An adopted magnet is still binding its output on a blocking worker.
    metadata_binding: bool,
    /// The saved metadata cache is unreadable, corrupt or lost and no marker says the torrent
    /// is private: DHT and LSD stay closed until the metadata is verified from peers.
    privacy_unknown: bool,
    /// Peers connected before the metadata arrived must be sent the full context once the
    /// initial check is done.
    upgrade_peers: bool,
    picker: Picker,
    /// Hash proofs from this run, never populated from cached resume claims.
    publication: publication::Publication,
    /// Pieces touching a `.part` file must be read even when resume metadata matches.
    partial_check: Bitfield,
    choker: choker::Choker,
    peers: HashMap<u32, PeerEntry>,
    pieces: HashMap<u32, PieceState>,
    disk_stall: disk_stall::DiskStall,
    pieces_admitted_memory: u64,
    pieces_spilled: u64,
    spill_readback_bytes: u64,
    write_jobs: u64,
    write_bytes: u64,
    write_calls_before_move: u64,
    write_call_bytes_before_move: u64,
    next_key: u32,
    /// Web seeds (BEP 19): peer-like block sources fetched over HTTP.
    web: Web,
    /// Peer addresses we may dial, bounded per source.
    known: AddrBook,
    /// BEP 55 roles: relay quotas, target attempts, our own pending rendezvous.
    hp: holepunch::Punch,
    candidates: VecDeque<SocketAddr>,
    state: TorrentState,
    check_next: u32,
    check_in_flight: usize,
    pending_disk: VecDeque<DiskJob>,
    /// File checks the disk queue had no room for yet.
    pending_checks: VecDeque<FileCheckJob>,
    /// Preparation of wanted payload files for the current check.
    file_preparation: FilePreparation,
    preallocation: Preallocation,
    /// Whether BEP 47 links become real symlinks (see `links.rs`).
    symlinks: SymlinkPolicy,
    links: links::LinkState,
    removal: Option<removal::PrepareReply>,
    preallocation_fallback_logged: bool,
    /// A `VerifyLengths` job is running: the torrent is complete but not yet seeding.
    lengths_pending: bool,
    /// `VerifyLengths` passed: every wanted payload exists with its exact length.
    lengths_ok: bool,
    pending_hash: VecDeque<HashJob>,
    pending_v2: VecDeque<VerificationJob>,
    /// Outstanding leaf hashes and smart-ban digest batches, including queued work.
    background_hash_replies: usize,
    /// v2: leaf hashes of the pieces being collected in memory, with the verifier's
    /// generation (see [`IoEvent::LeafHashed`]).
    leaves: HashMap<u32, (u64, PieceVerifier)>,
    /// Next v2 verifier generation.
    leaf_generation: u64,
    disk_errors: u32,
    /// No new connections and no retries of descriptor-starved work before this.
    fd_backoff_until: Option<Instant>,
    /// Issued `read_range` calls awaiting completion. A storage move waits for them
    /// (see `relocate.rs`), and no new one starts while it runs.
    range_reads: usize,
    reads: Reads,
    /// Advances for each completion, even if an earlier flush is still running.
    completion_generation: u64,
    /// Completion covered by the queued or running flush. Keep one flush per binding.
    flush_pending: Option<u64>,
    /// The completion flush hit `EMFILE`; redo it after the backoff.
    flush_retry: bool,
    #[cfg(test)]
    piece_verified_calls: usize,
    hash_failures: u64,
    /// Payload bytes received that were not needed: duplicates and late blocks.
    wasted: u64,
    /// Set once the completion flush finished (or the torrent was complete on disk already).
    durable: bool,
    /// Outgoing connections that only worked over the second transport of the plan.
    transport_fallbacks: u64,
    /// Address of every peer key that delivered a block, so the picker's verdicts (which name
    /// keys) still resolve after the peer disconnected. Pruned to live peers when it grows.
    key_addrs: HashMap<u32, SocketAddr>,
    /// Smart ban: failed pieces awaiting their verified data (bounded, see `smart_ban`).
    smart: SmartBan,
    /// Peers banned for sending corrupt data.
    banned: bans::BanList,
    ckpt: Checkpoint,
    /// The user paused the torrent. `state` keeps the underlying state (it is what `resume`
    /// returns to); `publish` reports `Paused` while this is set. A paused torrent has no
    /// peers or web seeds, no tracker or DHT registration that announces, and takes no new
    /// blocks; the output reservation and the in-memory piece state stay.
    paused: bool,
    /// The user's own pause (`TorrentHandle::pause`), the only part of `paused` the resume
    /// record keeps. A queue hold also pauses unfinished torrents; finished ones stay available.
    user_paused: bool,
    /// Defer the automatic initial check until resume or an explicit recheck.
    start_paused: bool,
    seeding_goal_reached: bool,
    /// The queue manager holds the torrent back (no free slot); transient, not persisted. A
    /// torrent starts held back and runs once the queue grants its slot.
    queued: bool,
    /// Invalidates queue controls sent before the actor started waiting for a fresh grant.
    queue_generation: u64,
    /// Keep existing metadata connections until the queue decides their download slot.
    metadata_handoff: bool,
    /// Routed connections waiting briefly for a queue grant.
    pending_incoming: VecDeque<PendingIncoming>,
    seed_negotiating_until: Option<Instant>,
    seed_last_activity: Option<Instant>,
    seed_work_started: Option<Instant>,
    seed_uploaded_seen: u64,
    seed_hold_epoch: u64,
    seed_hold: Option<seed_admission::SeedHold>,
    /// The initial check waits for its slot (`queued` at the start).
    check_deferred: bool,
    defer_check_for_move: bool,
    /// The initial check has not ended yet: its end hands the slot back to the queue (a
    /// recheck of a running torrent keeps it).
    slot_pending: bool,
    /// `pause` or `resume` was called: the resume record's paused bit no longer applies
    /// (a resume sent right after the torrent was added must not lose to a record that is
    /// still loading).
    pause_decided: bool,
    /// A recheck was asked for: peers are being closed and in-flight work drained before the
    /// check restarts from scratch (see `restart_check`). `state` is `Checking` meanwhile.
    recheck_drain: bool,
    /// The last `upload_only` state sent to the peers (see `sync_upload_only`).
    upload_only_sent: bool,
    /// What the session registry holds for this torrent's "downloading" flag.
    counted_downloading: bool,
    /// The recheck drained and is reopening storage or invalidating the resume record.
    recheck_invalidating: bool,
    /// The new reservations are installed, even if selection replay still has to drain.
    recheck_storage_fresh: bool,
    /// When a waiting recheck last warned that in-flight work has not drained.
    recheck_warned: Instant,
    /// An explicit recheck reads every piece from disk, even outside the selection.
    full_recheck: bool,
    /// A resume record load is running (its result must not land on a restarted check).
    resume_pending: bool,
    /// An interrupted check is recovering from storage loss, even without an on-disk marker.
    revalidate_resume: bool,
    /// Partial-piece block maps from the resume record, applied when the check finishes.
    restored_partial: BTreeMap<PieceIndex, Bitfield>,
    /// Pieces the resume record did not verify; `None` leaves every piece eligible.
    check_mask: Option<Bitfield>,
    /// Saved pieces from a marked record, checked even if they are now skipped.
    check_candidates: Option<Bitfield>,
    pieces_resumed: u32,
    pieces_rechecked: u32,
    /// Registered with the DHT task.
    dht_tracked: bool,
    lsd_tracked: bool,
    dht_peers: u64,
    last_dht_refresh: Instant,
    stats_tx: watch::Sender<TorrentStats>,
    queue_stats: crate::queue_task::ActorStats,
    ctl_tx: watch::Sender<Control>,
    /// Registered with the tracker driver.
    trackers_started: bool,
    /// The current driver's Add may still be waiting for command queue capacity.
    tracker_add_pending: Option<tokio::task::JoinHandle<()>>,
    tracker_issues: Option<watch::Sender<crate::trackers::Issues>>,
    swarm_source: watch::Sender<Option<crate::trackers::swarm::Source>>,
    /// The driver knows the torrent is complete (it was at registration, or was told).
    tracker_completed: bool,
    rates: TransferRates,
    /// Most recently sampled payload activity, not persisted across restarts.
    last_activity: Option<i64>,
    last_downloaded: u64,
    last_uploaded: u64,
    maintenance: maintenance::PassCounts,
    /// Fires when the output reservation is released (after the last disk job); `None`
    /// before the storage is guarded (a magnet torrent without metadata).
    released: Option<oneshot::Receiver<()>>,
    /// Detached writes of the torrent's own state files (saved metadata, piece layers);
    /// `stop` waits for them, so a removal that follows the shutdown cannot be undone by one.
    state_writes: Vec<tokio::task::JoinHandle<()>>,
    error: Option<String>,
    /// The save location is gone and the torrent waits for it (`rebind.rs`); `error` says so.
    storage_lost: Option<rebind::StorageLost>,
    /// While a re-bound torrent revalidates its have-set (`rebind.rs`): what it had before the
    /// location was lost. Kept until that check ends, so a second loss does not shrink it.
    rebind_known: Option<Bitfield>,
    /// Expected volume at `save_dir`. A placeholder never supplies this identity.
    save_volume: Option<nt_resume::SaveVolume>,
    start_binding: Option<SaveBinding>,
    /// Payload work waits until the initial volume record succeeds.
    binding_pending: bool,
    /// The error is a missing or truncated local file (`on_storage_lost`): the user may
    /// recheck, which clears it. Every other error stays terminal.
    file_error: bool,
    /// File selection (see `selection.rs`).
    select: SelectState,
    /// Priority of every layout file; empty until the metadata is known.
    file_prio: Vec<Priority>,
    /// Lazily maps v2 metainfo indices to layout indices for indexed reads.
    file_status_layout: Option<Vec<usize>>,
    /// Pieces the file selection skips (the picker's `Skip` set), for the interest counts.
    skip_mask: Bitfield,
    /// Byte counters for the current picker selection, in piece space.
    wanted_bytes: u64,
    wanted_left: u64,
    /// The wanted (not skipped) files do not all share one priority: Allowed Fast picks
    /// while choked would ignore the order, so they are off (`PeerEvent::WantAllowed`).
    prio_mixed: bool,
    /// Pieces are requested in ascending order (part of the resume record).
    sequential: bool,
    sequential_decided: bool,
    /// The streaming window, if one is set (transient).
    stream: Option<Streaming>,
    /// A streaming window requested during a check or pause, including a queue hold.
    /// Its deadlines start when the torrent can transfer data.
    deferred_window: Option<Window>,
    /// `read_range` calls waiting for their pieces.
    readers: Vec<Reader>,
    chunks: ChunkReaders,
    /// The concrete storage and its guard (`None` until the metadata is known).
    bound: Option<Bound>,
    /// A storage move in progress (see `relocate.rs`).
    mv: Option<MoveJob>,
    /// The target reservation of a move that failed and could not be undone.
    stuck_shadow: Option<Arc<relocate::Shadow>>,
}

/// Resume-record bookkeeping of one torrent (see `resume.rs`).
struct Checkpoint {
    /// `<state_dir>/resume`; `None` when the session keeps no state.
    dir: Option<PathBuf>,
    interval: Duration,
    /// Progress that no record has captured yet.
    dirty: bool,
    /// The next tick writes a record without waiting for the interval (pause, resume).
    urgent: bool,
    in_flight: bool,
    last: Instant,
    /// Number of the latest checkpoint taken; a write is skipped if a later one is already
    /// on disk, so a slow old one can never replace a newer record.
    seq: u64,
    written: Arc<Mutex<u64>>,
    /// A refused checkpoint (unreadable save location) was already logged; reset by the next
    /// successful write.
    unreadable_warned: Arc<AtomicBool>,
    /// Totals of earlier runs, from the record.
    base: nt_resume::Stats,
    /// Counters and event times captured by the most recent checkpoint job.
    recorded_stats: nt_resume::Stats,
    /// One checkpoint after an unchanged restore may retain the record's file evidence.
    /// The worker still reloads and compares the record after flushing.
    restored_evidence: bool,
    continuation: Option<resume::checkpoint_executor::Reservation>,
    continuation_wait: Option<tokio::task::JoinHandle<()>>,
    continuation_generation: u64,
    startup_progress: Option<Arc<shutdown::Progress>>,
    /// Downloading clock for the current run. Seeding uses the queue's capped clock.
    downloading: TransferClock,
}

impl Checkpoint {
    fn cancel_continuation_wait(&mut self) {
        self.continuation_generation = self.continuation_generation.wrapping_add(1);
        if let Some(wait) = self.continuation_wait.take() {
            wait.abort();
        }
        self.continuation = None;
        if !self.in_flight {
            self.startup_progress = None;
        }
    }

    fn next_write(&mut self) -> CheckpointWrite {
        self.seq += 1;
        self.write_at(self.seq)
    }

    fn write_at(&self, seq: u64) -> CheckpointWrite {
        CheckpointWrite {
            seq,
            written: Arc::clone(&self.written),
        }
    }

    fn downloading_clock(&self) -> TransferClock {
        self.downloading
            .with_base(self.base.active_secs.saturating_sub(self.base.seeding_secs))
    }
}

impl Drop for Checkpoint {
    fn drop(&mut self) {
        self.cancel_continuation_wait();
    }
}

/// Startup work owns its bounded executor slot through flush and record publication.
/// Other checkpoints retain the ordinary disk path.
struct CheckpointJob {
    flush: DiskJob,
    startup: Option<resume::checkpoint_executor::Reservation>,
}

/// Serializes resume writes off the actor. A later successful write supersedes jobs
/// that are still queued or waiting on payload I/O.
struct CheckpointWrite {
    seq: u64,
    written: Arc<Mutex<u64>>,
}

impl CheckpointWrite {
    fn commit(self, write: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
        let mut last = self.written.lock().unwrap_or_else(PoisonError::into_inner);
        if self.seq > *last {
            write()?;
            *last = self.seq;
        }
        Ok(())
    }
}

/// Swarm identity, privacy and transfer counters shared with the tracker driver.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Control {
    pub(crate) preferred_tracker: Option<TrackerId>,
    pub(crate) swarm_hash: InfoHash,
    /// Unknown until a magnet's info dictionary has been verified.
    pub(crate) private: Option<bool>,
    pub(crate) left: u64,
    pub(crate) downloaded: u64,
    pub(crate) uploaded: u64,
}

/// What a torrent actor starts from. One value per added torrent, moved once into the actor.
#[allow(clippy::large_enum_variant)]
pub(crate) enum Origin {
    /// A parsed `.torrent`: check the data, then download.
    Torrent {
        meta: Arc<Metainfo>,
        storage: Arc<dyn Storage>,
        /// Fires once the storage's output guard is released (see `guard`).
        released: oneshot::Receiver<()>,
        stat: resume::StatFn,
        /// File selection state of the storage (skipped files, parts).
        selection: Arc<Selection>,
        bound: Bound,
        preallocation: Preallocation,
        symlinks: SymlinkPolicy,
        initial_priorities: Option<Vec<Priority>>,
        tracker_override: Option<Vec<Vec<String>>>,
        defer_check_for_move: bool,
        start_paused: bool,
        /// Confinement of the save path, kept for re-binding it (`rebind.rs`).
        allowed_save_root: Option<PathBuf>,
        binding: SaveBinding,
        output_mutations: Option<nt_storage::OutputMutationTracker>,
    },
    /// A magnet link: fetch the metadata first. `placeholder` is storage over an empty
    /// layout that stands in until the real one is known.
    Magnet {
        magnet: Magnet,
        placeholder: Arc<dyn Storage>,
        preallocation: Preallocation,
        symlinks: SymlinkPolicy,
        output_check: Option<MagnetOutputCheck>,
        allowed_save_root: Option<PathBuf>,
        save_location: crate::SaveLocation,
        file_priorities: Vec<(usize, Priority)>,
        select_files_before_download: bool,
        confirmed_magnet_start_paused: Option<bool>,
        defer_check_for_move: bool,
        tracker_override: Option<Vec<Vec<String>>>,
        pending_added_at: Option<i64>,
        output_mutations: Option<nt_storage::OutputMutationTracker>,
    },
}

pub(crate) type MagnetOutputCheck = Box<dyn FnOnce(&Arc<Metainfo>, &Path) -> io::Result<()> + Send>;

pub(super) fn make_ctx(
    shared: &Arc<Shared>,
    info_hash: Id20,
    meta: Option<&Metainfo>,
    storage: Arc<dyn Storage>,
    stat: resume::StatFn,
    events: mpsc::Sender<TorrentMsg>,
    io: mpsc::UnboundedSender<IoEvent>,
) -> Arc<TorrentCtx> {
    Arc::new(TorrentCtx {
        info_hash,
        num_pieces: meta.map_or(0, Metainfo::num_pieces),
        piece_length: meta.map_or(1, |m| m.piece_length),
        total_length: meta.map_or(0, |m| m.total_length),
        short: meta.map_or_else(|| Arc::from([]), crate::v2::short_pieces),
        storage,
        stat,
        storage_check: None,
        storage_generation: 0,
        info: meta.map(Metainfo::raw_info_bytes),
        private: AtomicBool::new(meta.is_some_and(|m| m.private)),
        shared: Arc::clone(shared),
        events,
        io,
        downloaded: AtomicU64::new(0),
        unrequested: AtomicU64::new(0),
        uploaded: AtomicU64::new(0),
        hash_server: Arc::new(OnceLock::new()),
        webseed_downloaded: AtomicU64::new(0),
    })
}

/// Endgame duplicate limits (DECISIONS 2026-11-25): a block has at most two requesters (the
/// original plus one duplicate, as libtorrent's busy-block requests) and a peer holds at most
/// 16 duplicates at once (one 256 KiB piece of 16 KiB blocks); the picker's `BlockArrival`
/// names the siblings, which get `Cancel` (`send_cancels`) when a block lands.
const ENDGAME_LIMITS: EndgameLimits = EndgameLimits {
    max_requesters_per_block: std::num::NonZeroUsize::new(2).expect("nonzero constant"),
    max_duplicates_per_peer: 16,
};

pub(crate) fn make_picker(ctx: &TorrentCtx) -> Picker {
    // The picker gets the nominal capacity and the explicit list of short pieces.
    let nominal = u64::from(ctx.num_pieces) * u64::from(ctx.piece_length);
    Picker::with_seed_and_endgame_limits(
        ctx.num_pieces,
        ctx.piece_length,
        nominal,
        random_u64(),
        ENDGAME_LIMITS,
    )
    .with_short_pieces(Arc::clone(&ctx.short))
}

/// `left` reported to trackers while the size is unknown: non-zero so that we are not
/// counted as a seed (libtorrent sends the same).
const UNKNOWN_LEFT: u64 = 16 * 1024;

pub(crate) fn spawn(
    shared: Arc<Shared>,
    origin: Origin,
    save_dir: PathBuf,
    (tx, rx): (mpsc::Sender<TorrentMsg>, mpsc::Receiver<TorrentMsg>),
    stats_tx: watch::Sender<TorrentStats>,
    meta_tx: watch::Sender<Option<Arc<Metainfo>>>,
    start: Option<oneshot::Receiver<oneshot::Sender<()>>>,
) -> (
    Option<watch::Receiver<crate::trackers::Issues>>,
    watch::Receiver<crate::queue_task::Snap>,
) {
    let (actor, io_rx, issues_rx) =
        make_actor(shared, origin, save_dir, tx.clone(), stats_tx, meta_tx);
    let queue_stats = actor.queue_stats.subscribe();
    let queue_registration = queue_stats.clone();
    let register = move |actor: &Actor| {
        actor.shared.queue.register(
            actor.ctx.info_hash,
            tx,
            queue_registration,
            actor.swarm_source.subscribe(),
        );
    };
    if let Some(mut start) = start {
        tokio::spawn(async move {
            let mut rx = rx;
            let shutdown = loop {
                tokio::select! {
                    ready = &mut start => {
                        if let Ok(ready) = ready {
                            register(&actor);
                            let _ = ready.send(());
                            actor.run(rx, io_rx).await;
                            return;
                        }
                        break None;
                    }
                    msg = rx.recv() => match msg {
                        Some(TorrentMsg::Shutdown(reply)) => break Some(reply),
                        // Pending reservations must never run commands that can start I/O.
                        Some(_) => {},
                        None => break None,
                    },
                }
            };
            drop(start);
            actor.stats_tx.send_modify(|stats| {
                stats.verification = crate::VerificationState::Idle;
            });
            // A file torrent unregisters when its bound storage drops. An
            // unresolved magnet has no output guard yet.
            if actor.released.is_none() {
                actor.shared.unregister(&actor.ctx.info_hash);
            }
            let released = actor.released;
            drop(actor.ctx);
            drop(actor.bound);
            if let Some(released) = released {
                let _ = released.await;
            }
            if let Some(reply) = shutdown {
                reply.complete(Ok(()), Vec::new());
            }
        });
    } else {
        register(&actor);
        tokio::spawn(actor.run(rx, io_rx));
    }
    (issues_rx, queue_stats)
}

fn make_actor(
    shared: Arc<Shared>,
    mut origin: Origin,
    save_dir: PathBuf,
    tx: mpsc::Sender<TorrentMsg>,
    stats_tx: watch::Sender<TorrentStats>,
    meta_tx: watch::Sender<Option<Arc<Metainfo>>>,
) -> (
    Actor,
    mpsc::UnboundedReceiver<IoEvent>,
    Option<watch::Receiver<crate::trackers::Issues>>,
) {
    // A torrent from a file starts held back and runs once the queue grants its slot; a
    // magnet runs at once to fetch its metadata (the queue may hold it back afterwards).
    let queued = matches!(origin, Origin::Torrent { .. });
    let awaiting_file_selection = matches!(
        origin,
        Origin::Magnet {
            select_files_before_download: true,
            ..
        }
    );
    let confirmed_start = match &origin {
        Origin::Magnet {
            confirmed_magnet_start_paused,
            ..
        } if !awaiting_file_selection => *confirmed_magnet_start_paused,
        _ => None,
    };
    let defer_check_for_move = match &origin {
        Origin::Torrent {
            defer_check_for_move,
            ..
        }
        | Origin::Magnet {
            defer_check_for_move,
            ..
        } => *defer_check_for_move,
    };
    let file_start_paused = match &origin {
        Origin::Torrent { start_paused, .. } => *start_paused,
        Origin::Magnet { .. } => false,
    };
    let start_paused =
        defer_check_for_move || confirmed_start.unwrap_or(false) || file_start_paused;
    let (preallocation, symlinks) = match &origin {
        Origin::Torrent {
            preallocation,
            symlinks,
            ..
        }
        | Origin::Magnet {
            preallocation,
            symlinks,
            ..
        } => (*preallocation, *symlinks),
    };
    let (io_tx, io_rx) = mpsc::unbounded_channel();
    let selection = match &origin {
        Origin::Torrent { selection, .. } => Some(Arc::clone(selection)),
        Origin::Magnet { .. } => None,
    };
    let (select_only, magnet_file_priorities, initial_priorities) = match &mut origin {
        Origin::Magnet {
            magnet,
            file_priorities,
            ..
        } => (
            std::mem::take(&mut magnet.select_only),
            std::mem::take(file_priorities),
            None,
        ),
        Origin::Torrent {
            initial_priorities, ..
        } => (Vec::new(), Vec::new(), initial_priorities.take()),
    };
    let allowed_save_root = match &mut origin {
        Origin::Magnet {
            allowed_save_root, ..
        } => allowed_save_root.take(),
        Origin::Torrent {
            allowed_save_root, ..
        } => allowed_save_root.take(),
    };
    let output_mutations = match &mut origin {
        Origin::Magnet {
            output_mutations, ..
        }
        | Origin::Torrent {
            output_mutations, ..
        } => output_mutations.take(),
    };
    let magnet_output_check = match &mut origin {
        Origin::Magnet { output_check, .. } => output_check.take(),
        Origin::Torrent { .. } => None,
    };
    let magnet_save_location = match &mut origin {
        Origin::Magnet { save_location, .. } => std::mem::take(save_location),
        Origin::Torrent { .. } => crate::SaveLocation::Unspecified,
    };
    let pending_magnet_added_at = match &origin {
        Origin::Magnet {
            pending_added_at, ..
        } => *pending_added_at,
        Origin::Torrent { .. } => None,
    };
    let start_binding;
    let (meta, swarm_hash, storage, stat, fetch, trackers, magnet_peers, web_urls, released, bound) =
        match origin {
            Origin::Torrent {
                meta,
                storage,
                released,
                stat,
                bound,
                tracker_override,
                binding,
                ..
            } => {
                start_binding = Some(binding);
                let swarm_hash = meta.info_hash;
                let trackers = tracker_override.unwrap_or_else(|| meta.trackers.clone());
                let web_urls = meta.url_list.clone();
                (
                    Some(meta),
                    swarm_hash,
                    storage,
                    stat,
                    None,
                    trackers,
                    Vec::new(),
                    web_urls,
                    Some(released),
                    Some(bound),
                )
            }
            Origin::Magnet {
                magnet,
                placeholder,
                tracker_override,
                ..
            } => {
                start_binding = None;
                let swarm_hash = magnet.info_hash;
                let fetch = MetaFetch::new(magnet.info_hash, &shared.cfg);
                let trackers = tracker_override
                    .unwrap_or_else(|| magnet.trackers.iter().map(|t| vec![t.clone()]).collect());
                // The `info` dictionary has no `url-list` yet: only the link's `ws` seeds are known.
                (
                    None,
                    swarm_hash,
                    placeholder,
                    // No payload is bound before the metadata is known.
                    Arc::new(|_| Ok(None)) as resume::StatFn,
                    Some(fetch),
                    trackers,
                    magnet.peers,
                    magnet.web_seeds,
                    None,
                    None,
                )
            }
        };
    let ih = swarm_hash.wire_id();
    let mut ctx = make_ctx(&shared, ih, meta.as_deref(), storage, stat, tx, io_tx);
    if let (Some(bound), Some(volume)) =
        (&bound, start_binding.as_ref().and_then(SaveBinding::volume))
    {
        Arc::get_mut(&mut ctx).expect("new context").storage_check =
            Some(Arc::new(StorageCheck::new(
                bound.storage.save_directory(),
                &save_dir,
                allowed_save_root.as_deref(),
                volume,
            )));
    }
    let picker = make_picker(&ctx);
    let private = ctx.is_private();
    let (ctl_tx, _) = watch::channel(Control {
        preferred_tracker: None,
        swarm_hash,
        private: meta.as_ref().map(|m| m.private),
        left: if meta.is_some() {
            ctx.total_length
        } else {
            UNKNOWN_LEFT
        },
        downloaded: 0,
        uploaded: 0,
    });
    let state = if meta.is_some() {
        TorrentState::Checking
    } else {
        TorrentState::FetchingMetadata
    };
    let now = maintenance::now();
    let ckpt_dir = shared.cfg.state_dir.as_deref().map(resume::dir);
    let ckpt_interval = shared.cfg.checkpoint_interval;
    let ckpt_interval = if ckpt_interval.is_zero() {
        Duration::from_secs(1)
    } else {
        ckpt_interval
    };
    let saved_metadata_pending = fetch.is_some() && ckpt_dir.is_some();
    let choker = choking::new(shared.cfg.upload_slots);
    let network = shared.network();
    let (tracker_issues, issues_rx) = (shared.cfg.enable_trackers
        || network
            .as_ref()
            .is_some_and(|network| network.trackers.is_some()))
    .then(|| watch::channel(crate::trackers::Issues::default()))
    .unzip();
    let (queue_stats, added_at) = {
        let stats = stats_tx.borrow();
        (shared.queue.actor_stats(&stats), stats.added_at)
    };
    let mut actor = Actor {
        publication: publication::Publication::new(ctx.storage.layout()),
        partial_check: Bitfield::new(ctx.num_pieces),
        network,
        swarm_hash,
        tracker_hash: swarm_hash,
        shared,
        ctx,
        storage_generation: 0,
        v2: meta.as_deref().is_some_and(crate::v2::is_v2_only),
        hybrid_verified: false,
        meta,
        save_dir,
        allowed_save_root,
        output_mutations,
        magnet_save_location,
        magnet_output_check,
        magnet_select_only: select_only,
        magnet_file_priorities,
        awaiting_file_selection,
        confirmed_file_selection: confirmed_start.is_some(),
        held_metadata: None,
        invalid_file_index: None,
        trackers,
        tracker_config: None,
        tracker_epoch: 0,
        tracker_edit_pending: false,
        tracker_source_epochs: [0; MAX_TRACKERS],
        private,
        last_tracker: None,
        active_tracker: None,
        awaiting_first_private_tracker: false,
        tracker_selection: None,
        fetch,
        layer_fetch: None,
        server_build: None,
        meta_tx,
        saved_metadata_pending,
        pending_magnet_added_at,
        metadata_binding: false,
        privacy_unknown: false,
        upgrade_peers: false,
        picker,
        choker,
        peers: HashMap::new(),
        pieces: HashMap::new(),
        disk_stall: disk_stall::DiskStall::default(),
        pieces_admitted_memory: 0,
        pieces_spilled: 0,
        spill_readback_bytes: 0,
        write_jobs: 0,
        write_bytes: 0,
        write_calls_before_move: 0,
        write_call_bytes_before_move: 0,
        next_key: 0,
        web: Web::new(web_urls),
        known: AddrBook::default(),
        hp: holepunch::Punch::new(),
        candidates: VecDeque::new(),
        state,
        check_next: 0,
        check_in_flight: 0,
        pending_disk: VecDeque::new(),
        pending_checks: VecDeque::new(),
        file_preparation: FilePreparation::Ready,
        preallocation,
        symlinks,
        links: links::LinkState::default(),
        removal: None,
        preallocation_fallback_logged: false,
        lengths_pending: false,
        lengths_ok: false,
        pending_hash: VecDeque::new(),
        pending_v2: VecDeque::new(),
        background_hash_replies: 0,
        leaves: HashMap::new(),
        leaf_generation: 0,
        disk_errors: 0,
        fd_backoff_until: None,
        range_reads: 0,
        reads: Reads::default(),
        completion_generation: 0,
        flush_pending: None,
        flush_retry: false,
        #[cfg(test)]
        piece_verified_calls: 0,
        hash_failures: 0,
        wasted: 0,
        durable: false,
        transport_fallbacks: 0,
        key_addrs: HashMap::new(),
        smart: SmartBan::default(),
        banned: bans::BanList::default(),
        restored_partial: BTreeMap::new(),
        paused: queued || start_paused,
        user_paused: start_paused,
        start_paused: file_start_paused,
        seeding_goal_reached: false,
        queued,
        queue_generation: 0,
        metadata_handoff: false,
        pending_incoming: VecDeque::new(),
        seed_negotiating_until: None,
        seed_last_activity: None,
        seed_work_started: None,
        seed_uploaded_seen: 0,
        seed_hold_epoch: 0,
        seed_hold: None,
        check_deferred: defer_check_for_move || file_start_paused,
        defer_check_for_move,
        slot_pending: queued,
        pause_decided: defer_check_for_move || confirmed_start.is_some() || file_start_paused,
        recheck_drain: false,
        upload_only_sent: false,
        counted_downloading: true,
        recheck_invalidating: false,
        recheck_storage_fresh: false,
        recheck_warned: now,
        full_recheck: false,
        resume_pending: false,
        revalidate_resume: false,
        ckpt: Checkpoint {
            dir: ckpt_dir,
            interval: ckpt_interval,
            dirty: false,
            urgent: false,
            in_flight: false,
            last: now,
            seq: 0,
            written: Arc::new(Mutex::new(0)),
            unreadable_warned: Arc::new(AtomicBool::new(false)),
            base: nt_resume::Stats {
                added_at,
                ..nt_resume::Stats::default()
            },
            recorded_stats: nt_resume::Stats::default(),
            restored_evidence: false,
            startup_progress: None,
            continuation: None,
            continuation_wait: None,
            continuation_generation: 0,
            downloading: TransferClock::default(),
        },
        check_mask: None,
        check_candidates: None,
        pieces_resumed: 0,
        pieces_rechecked: 0,
        dht_tracked: false,
        lsd_tracked: false,
        dht_peers: 0,
        last_dht_refresh: now,
        stats_tx,
        queue_stats,
        ctl_tx,
        trackers_started: false,
        tracker_add_pending: None,
        tracker_issues,
        swarm_source: watch::channel(None).0,
        tracker_completed: false,
        rates: TransferRates::new(now),
        last_activity: None,
        last_downloaded: 0,
        last_uploaded: 0,
        maintenance: maintenance::PassCounts::default(),
        error: None,
        storage_lost: None,
        rebind_known: None,
        save_volume: None,
        start_binding,
        binding_pending: false,
        file_error: false,
        released,
        state_writes: Vec::new(),
        select: SelectState {
            selection,
            ..SelectState::default()
        },
        file_prio: Vec::new(),
        file_status_layout: None,
        skip_mask: Bitfield::new(0),
        wanted_bytes: 0,
        wanted_left: 0,
        prio_mixed: false,
        sequential: false,
        sequential_decided: false,
        stream: None,
        deferred_window: None,
        readers: Vec::new(),
        chunks: ChunkReaders::default(),
        bound,
        mv: None,
        stuck_shadow: None,
    };
    if actor.meta.is_some() {
        actor.init_file_prio();
        actor.stage_initial_priorities(initial_priorities);
    }
    actor.add_candidates_from(magnet_peers, Source::Magnet, true, ih);
    (actor, io_rx, issues_rx)
}

impl Actor {
    async fn run(
        mut self,
        mut rx: mpsc::Receiver<TorrentMsg>,
        mut io_rx: mpsc::UnboundedReceiver<IoEvent>,
    ) {
        // A gated add can be cancelled before run. Volume recording and selection
        // changes start only after registration and the gate opens.
        self.sync_downloading();
        if let Some(binding) = self.start_binding.take() {
            self.start_save_binding(binding, rebind::BindingStart::File);
        } else {
            info!(info_hash = %self.ctx.info_hash, "magnet added; fetching metadata");
            self.start_saved_metadata();
            if !self.paused {
                self.start_trackers();
            }
            self.start_discovery();
            self.connect_peers(maintenance::now());
            self.publish();
        }
        let shutdown_reply = self.run_maintenance_loop(&mut rx, &mut io_rx).await;
        let result = self.stop(&mut io_rx).await;
        if let Err(error) = &result {
            warn!(info_hash = %self.ctx.info_hash, %error, "torrent shutdown durability failed");
        }
        let directories = if matches!(&shutdown_reply, Some(ShutdownRequest::WithSnapshot(_)))
            && let Some(bound) = self.bound.clone()
        {
            tokio::task::spawn_blocking(move || bound.storage.owned_directories())
                .await
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        // The reservation is held by the storage; wait (bounded) until the actor, the peers
        // and every disk job have let go of it, so that a caller who saw the shutdown
        // finish can add a torrent over the same files.
        let released = self.released.take();
        let info_hash = self.ctx.info_hash;
        drop(self);
        drop(rx);
        drop(io_rx);
        if let Some(released) = released
            && tokio::time::timeout(Duration::from_secs(30), released)
                .await
                .is_err()
        {
            warn!(%info_hash, "storage still referenced after shutdown; the output paths stay reserved");
        }
        if let Some(reply) = shutdown_reply {
            reply.complete(result, directories);
        }
    }

    fn name(&self) -> &str {
        self.meta.as_ref().map_or("", |m| m.name.as_str())
    }

    fn install_storage_context(&mut self, mut ctx: Arc<TorrentCtx>) {
        self.storage_generation += 1;
        Arc::get_mut(&mut ctx)
            .expect("new context")
            .storage_generation = self.storage_generation;
        self.ctx = ctx;
        self.file_status_layout = None;
        self.flush_pending = None;
        self.disk_stall.completion = None;
        self.flush_retry = false;
    }

    async fn stop(&mut self, io_rx: &mut mpsc::UnboundedReceiver<IoEvent>) -> io::Result<()> {
        // Settle at the start of shutdown, before waiting for disk or trackers.
        self.queue_stats.set_seeding(false);
        self.pending_incoming.clear();
        let stopped_at = maintenance::now();
        self.ckpt.downloading.set_running(false, stopped_at);
        let mut stats = self.stats_snapshot(stopped_at);
        stats.verification = crate::VerificationState::Idle;
        self.publish_snapshot(stats);
        for p in self.peers.values() {
            let _ = p.tx.send(PeerCmd::Close);
        }
        self.web_close_all();
        self.cancel_checks();
        let checkpoint = if self.await_relocation(io_rx).await {
            Ok(())
        } else {
            self.stop_checkpoint(stopped_at, io_rx).await
        };
        // The last flush or checkpoint can be the first report of storage loss.
        let storage_loss = self.finish_storage_loss_marker().await;
        // Detached writes of state files (metadata, layers, binding and invalidation records)
        // and any loss marker from the final checkpoint finish before shutdown is reported.
        let writes = std::mem::take(&mut self.state_writes);
        if tokio::time::timeout(Duration::from_secs(30), async {
            for write in writes {
                let _ = write.await;
            }
        })
        .await
        .is_err()
        {
            warn!("state file writes did not finish in time; stopping without waiting");
        }
        // Drain regular tracker announces and give known registrations a bounded goodbye.
        if self.trackers_started
            && let Some(trackers) = self.network.as_ref().and_then(|n| n.trackers.as_ref())
        {
            trackers
                .remove(self.ctx.info_hash, self.tracker_add_pending.take())
                .await;
        }
        self.stop_discovery();
        if self.released.is_none() {
            // No reservation (magnet without metadata): nothing to wait for.
            self.shared.unregister(&self.ctx.info_hash);
        }
        self.stats_tx.send_if_modified(|stats| {
            let changed = stats.verification != crate::VerificationState::Idle;
            stats.verification = crate::VerificationState::Idle;
            changed
        });
        storage_loss.and(checkpoint)
    }

    // ---- messages -----------------------------------------------------------------------

    async fn on_msg(&mut self, msg: TorrentMsg) {
        match msg {
            TorrentMsg::AddPeers(addrs) => {
                self.add_candidates_from(addrs, Source::Manual, true, self.ctx.info_hash);
            }
            TorrentMsg::TrackerPeers {
                network_cancel,
                tracker,
                generation,
                tracker_epoch,
                swarm_id,
                peers,
                local,
            } => {
                if !network_cancel.is_cancelled()
                    && (self.tracker_source_epochs[tracker.index()]..=self.tracker_epoch)
                        .contains(&tracker_epoch)
                {
                    self.on_tracker_peers(tracker, generation, swarm_id, peers, local);
                }
            }
            TorrentMsg::ReplaceTrackers(tiers, budget, reply) => {
                let applied = self.replace_trackers(tiers).await;
                drop(budget);
                if applied.is_ok() {
                    let _ = reply.send(());
                }
            }
            // A batch queued before the metadata turned out private is dropped.
            TorrentMsg::DhtPeers(..) if self.private => {}
            TorrentMsg::DhtPeers(swarm_id, addrs) => {
                self.dht_peers += addrs.len() as u64;
                // Dropped again if the torrent turns out private.
                self.add_candidates_from(addrs, Source::Dht, false, swarm_id);
            }
            TorrentMsg::IpFilterChanged => self.drop_blocked_peers(),
            TorrentMsg::LsdPeers(..) if self.private => {}
            // LAN peers by definition: exempt from the public-address rule (the LSD task
            // only delivers non-public sources).
            TorrentMsg::LsdPeers(swarm_id, addrs) => {
                self.add_candidates_from(addrs, Source::Lsd, true, swarm_id);
            }
            TorrentMsg::Incoming(peer) => self.on_incoming(peer),
            TorrentMsg::Peer(key, ev) => self.on_peer(key, ev),
            TorrentMsg::Detail(include, max_files, reply) => {
                self.on_detail(include, max_files, reply);
            }
            TorrentMsg::FileTable(request, reply) => {
                if !reply.is_closed() {
                    let _ = reply.send(self.file_table(request));
                }
            }
            TorrentMsg::FileStatus(indices, reply) => {
                if !reply.is_closed() {
                    let _ = reply.send(self.file_status(&indices));
                }
            }
            #[cfg(test)]
            TorrentMsg::MetadataIdentity(expected, reply) => {
                let same_meta = self
                    .meta
                    .as_ref()
                    .is_some_and(|m| Arc::ptr_eq(m, &expected));
                let same_info = self
                    .ctx
                    .info
                    .as_ref()
                    .is_some_and(|info| info.as_ptr() == expected.raw_info().as_ptr());
                let _ = reply.send((same_meta, same_info));
            }
            TorrentMsg::Web(key, ev) => self.on_web(key, ev),
            TorrentMsg::Control(cmd, reply) => {
                match cmd {
                    Ctl::Pause => self.pause(),
                    Ctl::PauseForSeedingGoal => self.pause_for_seeding_goal(),
                    Ctl::Resume => {
                        self.resume();
                        self.queue_stats.note_explicit_resume();
                    }
                    Ctl::Recheck => self.recheck(),
                    Ctl::Reannounce => self.reannounce(),
                    Ctl::Queue {
                        held,
                        generation,
                        force,
                    } => {
                        if generation == self.queue_generation {
                            let demoting_seed = held && !self.queued && self.is_finished();
                            if demoting_seed && !force {
                                let now = maintenance::now();
                                self.sample_seed_activity(now);
                                if self.seed_admission(now).uploading {
                                    // The scheduler selected an idle snapshot, but useful work
                                    // started before its control arrived. Publish the refusal
                                    // before replying: the task must keep this seat occupied.
                                    self.publish();
                                    let _ = reply.send(());
                                    return;
                                }
                            }
                            self.set_queued(held);
                            if demoting_seed {
                                self.acknowledge_seed_hold(reply);
                                return;
                            }
                        }
                    }
                }
                let _ = reply.send(());
            }
            TorrentMsg::Select(change, _budget, reply) => self.on_select(change, reply),
            TorrentMsg::ConfirmSelection {
                priorities,
                paused,
                budget: _budget,
                reply,
            } => {
                let _ = reply.send(self.confirm_file_selection(priorities, paused));
            }
            TorrentMsg::MoveStorage {
                dir,
                allowed_save_root,
                destination,
                before_metadata,
                approval,
                reply,
            } => {
                self.start_move(
                    dir,
                    allowed_save_root,
                    destination,
                    before_metadata,
                    approval,
                    reply,
                );
            }
            TorrentMsg::RemoveSymlinks(reply) => self.on_remove_links(reply),
            TorrentMsg::PreparePayloadRemoval(reply) => self.prepare_payload_removal(reply),
            TorrentMsg::PayloadRemovalStorage(reply) => {
                let _ = reply.send(self.bound.as_ref().map(|bound| Arc::clone(&bound.storage)));
            }
            TorrentMsg::Stream(cmd, reply) => self.on_stream(cmd, reply),
            TorrentMsg::Reader(cmd) => self.on_reader(cmd),
            TorrentMsg::Shutdown(_) => {}
        }
    }

    /// Peers that count toward the cap: everyone we have not already asked to leave.
    fn live_peers(&self) -> usize {
        self.peers.values().filter(|p| !p.closing).count()
    }

    /// Whether a live peer already uses this address's slot: one connection per IP address
    /// (loopback peers are told apart by port, like bans).
    fn ip_taken(peers: &HashMap<u32, PeerEntry>, addr: SocketAddr, strict: bool) -> bool {
        let key = BanKey::per_ip(addr, strict);
        peers
            .values()
            .any(|p| !p.closing && BanKey::per_ip(p.addr, strict) == key)
    }

    /// Disconnects peers whose command mailbox has stayed full: they are not reading, and
    /// the alternative is queueing for them without bound.
    fn drop_stalled_peers(&mut self) {
        let stalled: Vec<u32> = self
            .peers
            .iter()
            .filter(|(_, p)| !p.closing && p.tx.stalled(peer_cmd::STALL_AFTER))
            .map(|(k, _)| *k)
            .collect();
        for key in stalled {
            debug!(key, "peer command queue stayed full; disconnecting");
            self.mark_closing(key);
        }
    }

    fn mark_closing(&mut self, key: u32) {
        self.mark_closing_with(key, AvailabilityWithdrawal::Immediate);
    }

    fn mark_closing_with(&mut self, key: u32, withdrawal: AvailabilityWithdrawal) {
        if let Some(p) = self.peers.get_mut(&key)
            && !p.closing
        {
            // Bulk closes leave each bitfield for its disconnect event to withdraw.
            if p.registered
                && !self.paused
                && matches!(withdrawal, AvailabilityWithdrawal::Immediate)
            {
                p.remove_availability(&mut self.picker);
                p.availability_withdrawn = true;
            }
            p.closing = true;
            if let Some(st) = &mut self.stream {
                st.update_peer(key, p);
            }
            self.choker.remove_peer(choker::PeerId(key));
            let _ = p.tx.send(PeerCmd::Close);
        }
    }

    /// Closes the connections to addresses the (just replaced) IP filter blocks.
    fn drop_blocked_peers(&mut self) {
        let filter = self.shared.ip_filter.snapshot();
        let pending = self.pending_incoming.len();
        self.pending_incoming
            .retain(|p| !filter.is_blocked(p.peer.addr.ip()));
        let blocked_pending = pending - self.pending_incoming.len();
        let blocked: Vec<u32> = self
            .peers
            .iter()
            .filter(|(_, p)| !p.closing && filter.is_blocked(p.addr.ip()))
            .map(|(k, _)| *k)
            .collect();
        self.shared
            .ip_filter
            .note_blocked((blocked.len() + blocked_pending) as u64);
        for key in blocked {
            self.mark_closing(key);
        }
    }

    /// Whether an incoming peer gets a slot: not a second connection from its IP, not a
    /// duplicate peer id, and room below the cap minus the slots kept for outgoing
    /// connections. At the limit a peer that is not pulling its weight is rotated out first.
    fn admit_incoming(&mut self, addr: SocketAddr, peer_id: PeerId) -> bool {
        if Self::ip_taken(&self.peers, addr, self.shared.cfg.strict_loopback_per_ip)
            || self
                .peers
                .values()
                .any(|p| !p.closing && p.peer_id == Some(peer_id))
        {
            return false;
        }
        let cap = self.shared.cfg.max_peers_per_torrent;
        let reserve = self.shared.cfg.outbound_reserve.min(cap / 4);
        self.live_peers() < cap - reserve || self.rotate_one()
    }

    /// Disconnects the least useful peer that has been connected for the rotation grace
    /// period without unchoking us or using an upload slot of ours; `false` if there is none.
    /// A magnet torrent still fetching its metadata keeps everyone (they are its sources).
    fn rotate_one(&mut self) -> bool {
        if self.meta.is_none() {
            return false;
        }
        let grace = self.shared.cfg.peer_rotation_grace;
        let now = maintenance::now();
        let victim = self
            .peers
            .iter()
            .filter(|(_, p)| {
                !p.closing
                    && p.connected
                    && !p.remote_unchoked
                    && !(p.unchoked && p.peer_interested)
                    && p.connected_at
                        .is_some_and(|t| now.saturating_duration_since(t) >= grace)
            })
            .min_by_key(|(_, p)| (p.was_useful, p.connected_at))
            .map(|(k, _)| *k);
        let Some(key) = victim else {
            return false;
        };
        if let Some(p) = self.peers.get(&key) {
            debug!(addr = %p.addr, "rotating out a peer that gives us nothing");
        }
        self.mark_closing(key);
        true
    }

    /// Whether the session only talks to the local network: its listen address is a
    /// specific private or loopback one. Every address is then fair game.
    fn local_only(&self) -> bool {
        self.shared.cfg.local_only()
    }

    /// A fresh key for a peer or web seed (`u32::MAX` is reserved by the picker).
    fn alloc_key(&mut self) -> u32 {
        let key = self.next_key;
        self.next_key = self.next_key.wrapping_add(1) % (u32::MAX - 1);
        key
    }

    fn spawn_peer(
        &mut self,
        addr: SocketAddr,
        conn: Conn,
        permit: ConnPermit,
        peer_id: Option<PeerId>,
    ) -> u32 {
        let key = self.alloc_key();
        let (tx, rx) = peer_cmd::channel(&self.shared.memory);
        let (outgoing, swarm_id) = match &conn {
            Conn::Outgoing { swarm_id, .. } | Conn::Holepunch(swarm_id) => (true, *swarm_id),
            Conn::Incoming { remote, .. } => (false, remote.info_hash),
        };
        let outstanding = Arc::new(AtomicUsize::new(0));
        let counters = Arc::new(PeerCounters::default());
        counters
            .upload_suspended
            .store(!self.payload_upload_allowed(), Ordering::Release);
        let source = if outgoing {
            self.last_tracker.filter(|_| self.private).map_or_else(
                || self.known.get(&addr).map_or(Source::Manual, |i| i.source),
                Source::Tracker,
            )
        } else {
            Source::Incoming
        };
        self.peers.insert(
            key,
            PeerEntry {
                swarm_id,
                addr,
                listen: outgoing.then_some(addr),
                outgoing,
                pex_capable: false,
                holepunch: false,
                holepunched: false,
                punch: None,
                pex: None,
                pex_next: maintenance::now(),
                meta: PeerMeta::default(),
                tx,
                connected: false,
                peer_id,
                closing: false,
                redundant_close: false,
                retired: false,
                pmtu_reset: false,
                connected_at: None,
                was_useful: false,
                _permit: Some(permit),
                encrypted: false,
                transport: TransportKind::Tcp,
                registered: false,
                availability_withdrawn: false,
                bitfield: Bitfield::new(self.ctx.num_pieces),
                seed: false,
                upload_only: false,
                base_seen: false,
                need: Need::default(),
                flap: FlapGuard::default(),
                am_interested: false,
                peer_interested: false,
                unchoked: false,
                unchoke_upload_start: 0,
                remote_unchoked: false,
                allowed_in: Vec::new(),
                idle_empty: false,
                outstanding: Arc::clone(&outstanding),
                counters: Arc::clone(&counters),
                rate: detail::PeerRate::new(maintenance::now()),
                client: None,
                source,
                snubbed: false,
            },
        );
        self.begin_seed_negotiation();
        tokio::spawn(peer::run(
            self.network.clone(),
            Arc::clone(&self.ctx),
            self.swarm_hash,
            key,
            addr,
            conn,
            rx,
            self.picker.we_have().clone(),
            outstanding,
            counters,
            self.is_finished() && !self.paused,
        ));
        key
    }

    fn on_peer(&mut self, key: u32, ev: PeerEvent) {
        if let PeerEvent::UploadSuspended(epoch) = ev {
            self.seed_peer_suspended(key, Some(epoch));
            self.publish_seed_demand();
            return;
        }
        if matches!(
            ev,
            PeerEvent::Disconnected | PeerEvent::Closed | PeerEvent::NetworkLost
        ) {
            self.drop_peer(
                key,
                matches!(ev, PeerEvent::NetworkLost),
                matches!(ev, PeerEvent::Closed),
            );
            return;
        }
        if matches!(ev, PeerEvent::PmtuReset) {
            if let Some(p) = self.peers.get_mut(&key) {
                p.pmtu_reset = true;
            }
            return;
        }
        match ev {
            PeerEvent::Ext {
                metadata_size,
                pex,
                holepunch,
                listen_port,
                client,
                upload_only,
            } => {
                if let Some(p) = self.peers.get_mut(&key) {
                    p.holepunch = holepunch;
                    if client.is_some() {
                        p.client = client;
                    }
                }
                if let Some(on) = upload_only {
                    self.peer_upload_only(key, on);
                }
                self.on_ext(key, metadata_size, pex, listen_port);
            }
            PeerEvent::MetaData {
                piece,
                total_size,
                bytes,
            } => self.on_meta_data(key, piece, total_size, bytes),
            PeerEvent::MetaReject { piece } => self.on_meta_reject(key, piece),
            PeerEvent::StorageLost(generation, piece) => {
                if generation == self.storage_generation {
                    self.on_storage_lost(piece);
                }
            }
            PeerEvent::PayloadReadError(generation, error) => {
                self.on_payload_read_error(generation, &error)
            }
            PeerEvent::UploadOnly(on) => self.peer_upload_only(key, on),
            PeerEvent::Pex(addrs, queued) => {
                drop(queued);
                self.on_pex_peers(key, addrs);
            }
            PeerEvent::Holepunch(msg) => self.on_holepunch_msg(key, msg),
            PeerEvent::Hashes(h) => self.on_layer_hashes(key, h),
            PeerEvent::HashReject(r) => self.on_layer_reject(key, r),
            ev => self.on_peer_pieces(key, ev),
        }
    }

    /// Peer events that concern pieces (they need the metadata, so they only arrive once
    /// it is known).
    fn on_peer_pieces(&mut self, key: u32, ev: PeerEvent) {
        let complete = self.picker.is_complete();
        if let PeerEvent::Connected { peer_id, .. } = &ev {
            let dup = self
                .peers
                .iter()
                .any(|(k, p)| *k != key && !p.closing && p.peer_id == Some(*peer_id));
            if dup {
                self.mark_closing(key);
                return;
            }
        }
        let Some(p) = self.peers.get_mut(&key) else {
            return;
        };
        match ev {
            PeerEvent::Connected {
                peer_id,
                swarm_id,
                encrypted,
                fell_back,
                transport,
                transport_fell_back,
            } => {
                if p.closing {
                    return;
                }
                if peer_id == self.shared.cfg.peer_id {
                    let _ = p.tx.send(PeerCmd::Close);
                    return;
                }
                p.peer_id = Some(peer_id);
                p.swarm_id = swarm_id;
                p.connected = true;
                let now = maintenance::now();
                if let Some(dial) = p.punch.take() {
                    self.hp.target.finish(dial.endpoint, now);
                }
                p.connected_at = Some(now);
                self.choker
                    .add_peer(choking::TORRENT, choker::PeerId(key), now);
                p.encrypted = encrypted;
                p.transport = transport;
                if transport_fell_back {
                    self.transport_fallbacks += 1;
                }
                if let Some(a) = self.known.record_success(&p.addr) {
                    if fell_back {
                        a.plaintext_only = true;
                    }
                    // An incoming TCP connection comes from an ephemeral port: nothing to
                    // remember for that address.
                    if p.outgoing || transport == TransportKind::Utp {
                        a.transport = Some(transport);
                    }
                }
                // Before the metadata arrives there is no picker to tell about the peer.
                if self.meta.is_some() {
                    p.registered = true;
                    self.picker.add_peer_bitfield(&p.bitfield);
                }
                debug!(addr = %p.addr, "peer connected");
                self.stream_peer_pieces(key, PeerPieces::Connected);
            }
            PeerEvent::Bitfield(_)
            | PeerEvent::HaveNone
            | PeerEvent::HaveAll
            | PeerEvent::Have(_)
            | PeerEvent::DontHave(_)
                if !p.registered || p.closing => {}
            PeerEvent::Bitfield(_) | PeerEvent::HaveNone => {
                // BEP 3/6: the initial availability is sent once. A repeat is
                // ignored (not a disconnect: some clients are sloppy), which also keeps it
                // from costing a rescan.
                if p.base_seen {
                    return;
                }
                let bf = match ev {
                    PeerEvent::Bitfield(bf) if bf.len() == self.ctx.num_pieces => bf,
                    PeerEvent::HaveNone => {
                        if p.bitfield.none() {
                            p.base_seen = true;
                            return;
                        }
                        Bitfield::new(self.ctx.num_pieces)
                    }
                    _ => {
                        self.mark_closing(key);
                        return;
                    }
                };
                p.base_seen = true;
                p.remove_availability(&mut self.picker);
                p.seed = false;
                self.picker.add_peer_bitfield(&bf);
                p.need = Need::scan_wanted(self.picker.we_have(), &self.skip_mask, &bf);
                p.bitfield = bf;
                self.update_interest(key);
                self.stream_peer_pieces(key, PeerPieces::Base);
            }
            PeerEvent::HaveAll => {
                if p.base_seen {
                    // A repeat is ignored, see `Bitfield`.
                    return;
                }
                p.base_seen = true;
                self.picker.remove_peer_bitfield(&p.bitfield);
                self.picker.peer_has_all();
                p.seed = true;
                p.bitfield = Bitfield::full(self.ctx.num_pieces);
                p.need = Need::all_wanted(self.picker.we_have(), &self.skip_mask);
                self.update_interest(key);
                self.stream_peer_pieces(key, PeerPieces::Base);
            }
            PeerEvent::Have(i) => {
                if !p.seed && p.bitfield.set(i) {
                    self.picker.peer_has(PieceIndex(i));
                    p.need
                        .peer_got_wanted(self.picker.we_have(), &self.skip_mask, i);
                    if !p.am_interested {
                        self.update_interest(key);
                    }
                    self.stream_peer_pieces(key, PeerPieces::Have(i));
                }
            }
            PeerEvent::DontHave(i) => {
                if !p.bitfield.clear(i) {
                    return;
                }
                if p.seed {
                    // A have-all peer is counted as one seed, not per piece: turn it into a
                    // peer with an explicit bitfield that lacks the piece.
                    self.picker.peer_lost_all();
                    self.picker.add_peer_bitfield(&p.bitfield);
                    p.seed = false;
                    p.need
                        .peer_lost_wanted(self.picker.we_have(), &self.skip_mask, i);
                    self.update_interest(key);
                } else {
                    self.picker.peer_lost(PieceIndex(i));
                    p.need
                        .peer_lost_wanted(self.picker.we_have(), &self.skip_mask, i);
                    self.update_interest(key);
                }
                self.stream_peer_pieces(key, PeerPieces::Lost);
            }
            PeerEvent::Interested(on) => {
                if p.peer_interested == on {
                    return;
                }
                let now = maintenance::now();
                if p.flap.flip(now) {
                    debug!(addr = %p.addr, "peer flaps its interest, closing");
                    self.mark_closing(key);
                    return;
                }
                p.peer_interested = on;
                self.choker_interest_changed(key, now);
            }
            PeerEvent::WantBlocks(pull) => {
                let mut out = Vec::new();
                let mut cancel = None;
                if !complete && self.state == TorrentState::Downloading {
                    if let Some(st) = &mut self.stream {
                        let actions = st.pick(&mut self.picker, key, p, pull, maintenance::now());
                        out = actions.requests;
                        cancel = actions.cancel.map(|(peer, block)| {
                            debug_assert_eq!(peer, PeerKey(key));
                            block
                        });
                    } else if !pull.stream_only {
                        self.picker
                            .pick(PeerKey(key), &p.bitfield, pull.remaining(), &mut out);
                    }
                }
                if !pull.stream_only || !out.is_empty() {
                    p.idle_empty = out.is_empty();
                }
                let cmd = if pull.stream_only || cancel.is_some() {
                    PeerCmd::StreamBlocks {
                        requests: out,
                        cancel,
                    }
                } else {
                    PeerCmd::Blocks(out)
                };
                if let Err(
                    PeerCmd::Blocks(refused)
                    | PeerCmd::StreamBlocks {
                        requests: refused, ..
                    },
                ) = p.tx.try_send(cmd)
                {
                    // The peer is not reading: give the reservations back at once.
                    for b in refused {
                        self.release_block(key, b);
                    }
                    if cancel.is_some() {
                        // The scheduler already released the victim. Disconnect if the
                        // peer could not be told to cancel it.
                        self.mark_closing(key);
                    }
                }
                if let Some(block) = cancel {
                    self.wake_idle_peers(&[block.piece.0]);
                }
            }
            PeerEvent::AllowedFast(i) => {
                if !p.allowed_in.contains(&i) {
                    p.allowed_in.push(i);
                }
            }
            PeerEvent::WantAllowed(n) => {
                let mut out = Vec::new();
                // Allowed Fast pieces are the peer's choice, not ours: leave them alone when
                // the order matters (sequential, streaming, wanted files of different
                // priorities: the mask may hold only lower-priority pieces). Skips are
                // honored inside the mask.
                let ordered = self.sequential || self.stream.is_some() || self.prio_mixed;
                if !complete && self.state == TorrentState::Downloading && !ordered {
                    if p.remote_unchoked {
                        // Raced with an unchoke: an ordinary pick.
                        self.picker
                            .pick(PeerKey(key), &p.bitfield, n.min(500), &mut out);
                    } else {
                        // Only the Allowed Fast pieces the peer has and we still need. The
                        // mask is built only when there is one, so a choked peer with
                        // nothing to offer costs a short scan.
                        let mut mask = None;
                        for &i in &p.allowed_in {
                            if p.bitfield.get(i)
                                && !self.skip_mask.get(i)
                                && !self.picker.have(PieceIndex(i))
                            {
                                mask.get_or_insert_with(|| Bitfield::new(self.ctx.num_pieces))
                                    .set(i);
                            }
                        }
                        if let Some(mask) = mask {
                            self.picker.pick(PeerKey(key), &mask, n.min(500), &mut out);
                        }
                    }
                }
                p.idle_empty = out.is_empty();
                if let Err(PeerCmd::Blocks(refused)) = p.tx.try_send(PeerCmd::Blocks(out)) {
                    for b in refused {
                        self.picker.abort_request(PeerKey(key), b);
                    }
                }
            }
            PeerEvent::Aborted(blocks) => {
                let pieces: Vec<u32> = blocks.iter().map(|b| b.piece.0).collect();
                for b in blocks {
                    self.release_block(key, b);
                }
                self.wake_idle_peers(&pieces);
            }
            PeerEvent::RemoteChoke(choked) => {
                p.remote_unchoked = !choked;
                p.was_useful |= !choked;
                if let Some(st) = &mut self.stream {
                    st.update_peer(key, p);
                }
            }
            PeerEvent::Snubbed(on) => {
                p.snubbed = on;
                self.picker.set_peer_snubbed(PeerKey(key), on);
                if let Some(st) = &mut self.stream {
                    st.update_peer(key, p);
                }
            }
            PeerEvent::Blocks {
                blocks,
                permit,
                received,
            } => self.on_blocks(key, blocks, permit, received),
            PeerEvent::Ext { .. }
            | PeerEvent::UploadOnly(_)
            | PeerEvent::StorageLost(..)
            | PeerEvent::PayloadReadError(..)
            | PeerEvent::MetaData { .. }
            | PeerEvent::MetaReject { .. }
            | PeerEvent::Hashes(_)
            | PeerEvent::HashReject(_)
            | PeerEvent::Pex(..)
            | PeerEvent::Holepunch(_)
            | PeerEvent::PmtuReset
            | PeerEvent::Disconnected
            | PeerEvent::Closed
            | PeerEvent::NetworkLost => {}
            PeerEvent::UploadSuspended(_) => {}
        }
    }

    /// Blocks of `pieces` went back to the picker: end the empty-reply back-off of every
    /// peer that can serve them now (it unchoked us, we are interested, it has one of the
    /// pieces), so they are re-requested at once instead of at the peer's next retry.
    fn wake_idle_peers(&mut self, pieces: &[u32]) {
        self.wake_idle_where(|p| pieces.iter().any(|&i| p.bitfield.get(i)));
    }

    fn wake_idle_where(&mut self, mut serves: impl FnMut(&PeerEntry) -> bool) {
        for p in self.peers.values_mut() {
            if p.idle_empty && p.remote_unchoked && p.am_interested && serves(p) {
                p.idle_empty = false;
                let _ = p.tx.send(PeerCmd::Retry);
            }
        }
    }

    fn update_interest(&mut self, key: u32) {
        let complete = self.picker.is_complete();
        let Some(p) = self.peers.get_mut(&key) else {
            return;
        };
        let want = !complete && p.need.any();
        if want != p.am_interested {
            p.am_interested = want;
            let _ = p.tx.send(PeerCmd::Interested(want));
        }
    }

    /// Frees what the peer or web seed with `key` still owed and reopens its incomplete
    /// parole trials.
    fn abort_key(&mut self, key: u32) {
        if let Some(st) = &mut self.stream {
            st.peer_gone(key);
        }
        // An interrupted parole retry restarts from scratch: drop the blocks collected so
        // far, they must not mix with a later owner's.
        for piece in self.picker.abort_peer_with_parole(PeerKey(key)) {
            self.abandon_received_piece(piece.0);
        }
    }

    fn abandon_received_piece(&mut self, piece: u32) {
        if matches!(self.pieces.get(&piece), Some(PieceState::Spill(sp)) if sp.hashing) {
            self.cancel_spill_read(piece);
            self.pump_reads();
        }
        match self.pieces.get_mut(&piece) {
            // Writes of the abandoned attempt are still in flight: keep the entry until
            // they land so another attempt cannot write the same piece concurrently.
            Some(PieceState::Spill(sp)) if sp.pending > 0 => {
                sp.draining = true;
                sp.hashing = false;
            }
            Some(PieceState::VerifyWriting { senders, .. }) => *senders = None,
            _ => {
                self.pieces.remove(&piece);
            }
        }
        self.leaves.remove(&piece);
    }

    /// `clean`: the connection ended without a failure (`PeerEvent::Closed`).
    fn drop_peer(&mut self, key: u32, network_lost: bool, clean: bool) {
        let Some(p) = self.peers.remove(&key) else {
            return;
        };
        self.seed_peer_suspended(key, None);
        let now = maintenance::now();
        self.choker.remove_peer(choker::PeerId(key));
        if p.registered {
            self.abort_key(key);
            if !p.availability_withdrawn {
                p.remove_availability(&mut self.picker);
            }
            // Its reservations went back to the picker: let idle peers pick them up now.
            self.wake_idle_where(|q| q.need.any());
        }
        // What a finished torrent needs to know to leave the address alone.
        // Proven a seed: set. Proven a leecher (it sent its bitfield or HAVE ALL/NONE): cleared.
        // Dropped before that: unchanged.
        let proven = if !p.connected {
            None
        } else if self.is_seed_peer(&p) {
            Some(true)
        } else if p.base_seen {
            Some(false)
        } else {
            None
        };
        let dialable = if p.retired || (self.private && !p.outgoing) {
            None
        } else if p.outgoing {
            Some(p.addr)
        } else {
            p.listen
        };
        if let Some(seed) = proven
            && let Some(a) = dialable.and_then(|a| self.known.get_mut(&a))
        {
            a.known_seed = seed;
        }
        // The address to dial the peer at again: the one we dialled, or the listen address
        // an incoming peer told us (never its ephemeral source port). Peers we closed
        // ourselves (rotation) are not called back at once.
        let redial = dialable.filter(|_| p.outgoing || (p.connected && !p.closing));
        // A seed that left only because neither side needs the other (we closed it as
        // redundant, or it closed on us cleanly) is no failure: while we are finished it waits
        // like any known seed and comes back as soon as we want data again (#633).
        let seed_close = clean
            && p.connected
            && !network_lost
            && !p.pmtu_reset
            && (p.redundant_close || !p.closing)
            && self.is_seed_peer(&p);
        let finished = self.is_finished();
        if let Some(addr) = redial {
            let failed_dial = !network_lost && p.outgoing && !p.connected && !p.closing;
            if failed_dial {
                self.known.fail(&addr);
            }
            if let Some(a) = self.known.get_mut(&addr) {
                a.active = false;
                if a.is_dead() {
                    // Leave it alone.
                } else if seed_close && finished {
                    self.known.defer_seed(&addr, now + SEED_RECHECK);
                } else {
                    // Retry immediately after a local dial cancellation, a PMTU reset of a
                    // working connection (the uTP driver grants the latter once per address),
                    // or a seed we closed as redundant just before we wanted data again.
                    let base = self.shared.cfg.reconnect_backoff;
                    let backoff = if failed_dial {
                        a.retry_delay(base)
                    } else if network_lost
                        || (p.outgoing && (p.pmtu_reset || !p.connected))
                        || (seed_close && p.redundant_close)
                    {
                        Duration::ZERO
                    } else {
                        base
                    };
                    self.known.set_retry(&addr, now + backoff);
                }
            }
        }
        if let Some(dial) = p.punch {
            self.hp.target.finish(dial.endpoint, now);
        }
        // A direct dial failed: if a peer told us the address supports BEP 55, ask it to
        // introduce us (never for a connection that was itself a hole punch).
        if !network_lost && p.outgoing && !p.connected && !p.closing && !p.holepunched {
            self.try_rendezvous(p.addr);
        }
        if p.unchoked {
            // A freed upload slot is handed on at once.
            self.rechoke_now(maintenance::now());
        }
        self.meta_peer_gone(key);
        self.layers_peer_gone(key);
        if p.connected && !self.peers.values().any(|peer| peer.connected) {
            // The peer has finished writing payload. Keep its bytes in the totals and
            // discard the unsampled tail so a later tick cannot bring the rate back.
            self.rates
                .up
                .clear(self.ctx.uploaded.load(Ordering::Relaxed));
            if self.web.active() == 0 {
                self.rates
                    .down
                    .clear(self.ctx.downloaded.load(Ordering::Relaxed));
            }
            self.refresh_tracker_counters();
            self.publish();
        }
        self.publish_seed_demand();
    }

    // ---- received blocks ----------------------------------------------------------------

    /// Blocks from one socket read of a peer. Each piece is either collected in memory
    /// (admitted by the partial budget when its first block arrives) or written through.
    fn on_blocks(
        &mut self,
        peer: u32,
        blocks: Vec<(BlockRef, Bytes)>,
        mut permit: Permit,
        received: Option<Instant>,
    ) {
        let mut spill: Vec<SpillRun> = Vec::new();
        let sender = self
            .peers
            .get(&peer)
            .map(|p| p.addr)
            .or_else(|| self.web.addr_of(peer));
        let source = sender.map(|addr| (PeerKey(peer), addr));
        for (block, data) in blocks {
            let mine = permit.split(data.len());
            let dlen = data.len() as u64;
            if self.state != TorrentState::Downloading
                || self.paused
                || self.picker.have(block.piece)
            {
                self.wasted += dlen;
                continue; // late or duplicate data: dropping it releases its permit
            }
            let piece = block.piece.0;
            let plen = self.ctx.piece_len(piece);
            if plen == 0 {
                continue;
            }
            let mut fresh = false;
            let state = match self.pieces.entry(piece) {
                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    fresh = true;
                    e.insert(match self.shared.partial.try_admit(plen as usize) {
                        Some(adm) => {
                            self.pieces_admitted_memory += 1;
                            PieceState::Mem(PieceBuf::new(plen, adm))
                        }
                        None => {
                            self.pieces_spilled += 1;
                            PieceState::Spill(SpillPiece {
                                sole_source: source,
                                ..SpillPiece::default()
                            })
                        }
                    })
                }
            };
            match state {
                PieceState::Mem(buf) => {
                    let arrival = self.picker.on_block_received_from(PeerKey(peer), block);
                    send_cancels(&self.peers, &arrival, block);
                    if arrival.outcome == BlockOutcome::Ignored {
                        self.wasted += dlen;
                        if buf.is_empty() {
                            self.pieces.remove(&piece);
                            self.leaves.remove(&piece);
                        }
                        continue;
                    }
                    streaming::on_block(&mut self.stream, &self.peers, peer, block, received);
                    let inserted = buf.insert(block.offset, data.clone(), mine);
                    if !inserted {
                        self.wasted += dlen;
                    }
                    let complete = inserted && buf.is_complete();
                    if inserted {
                        if let Some(addr) = sender {
                            buf.senders
                                .set((block.offset / nt_core::BLOCK_SIZE) as usize, addr);
                        }
                        note_contributor(
                            &mut self.key_addrs,
                            |k| self.peers.contains_key(&k) || self.web.is_running(k),
                            peer,
                            sender,
                        );
                        if self.v2 {
                            self.hash_leaf(piece, block.offset, data);
                        }
                    }
                    if complete {
                        let Some(PieceState::Mem(buf)) = self.pieces.remove(&piece) else {
                            continue;
                        };
                        self.finish_buffered_piece(piece, plen, buf);
                    }
                }
                PieceState::Hashing { .. } | PieceState::Writing => {
                    self.wasted += dlen;
                }
                PieceState::VerifyWriting { senders, .. } => {
                    self.wasted += dlen;
                    if senders.is_none() {
                        self.drop_draining_request(peer, block);
                    }
                }
                PieceState::Spill(sp) => {
                    if sp.draining || sp.complete {
                        // An abandoned attempt is still draining its writes, or the piece
                        // already has every block: nothing may be written for it now.
                        self.wasted += dlen;
                        if sp.draining {
                            self.drop_draining_request(peer, block);
                        }
                        continue;
                    }
                    // Claim the block before its write is queued: the first arrival wins and
                    // a duplicate (endgame) is dropped here, so two writes of one block never
                    // race each other or the hash read-back. A non-owner's block during
                    // parole is refused by the picker too.
                    let arrival = self.picker.on_block_received_from(PeerKey(peer), block);
                    send_cancels(&self.peers, &arrival, block);
                    let completes = match arrival.outcome {
                        BlockOutcome::Ignored => {
                            self.wasted += dlen;
                            if fresh && sp.is_untouched() {
                                self.pieces.remove(&piece);
                            }
                            continue;
                        }
                        BlockOutcome::Accepted => false,
                        BlockOutcome::PieceComplete(_) => true,
                    };
                    streaming::on_block(&mut self.stream, &self.peers, peer, block, received);
                    sp.queued(completes);
                    if sp.sole_source != source {
                        sp.sole_source = None;
                    }
                    if let Some(addr) = sender {
                        sp.senders
                            .set((block.offset / nt_core::BLOCK_SIZE) as usize, addr);
                    }
                    note_contributor(
                        &mut self.key_addrs,
                        |k| self.peers.contains_key(&k) || self.web.is_running(k),
                        peer,
                        sender,
                    );
                    match spill.last_mut() {
                        Some(run)
                            if run.piece == block.piece && run.next_offset == block.offset =>
                        {
                            run.next_offset = block.offset + block.len;
                            run.refs.push(block);
                            run.data.push(data);
                            run.permit.merge(mine);
                        }
                        _ => spill.push(SpillRun {
                            piece: block.piece,
                            offset: block.offset,
                            next_offset: block.offset + block.len,
                            refs: vec![block],
                            data: vec![data],
                            permit: mine,
                        }),
                    }
                }
            }
        }
        for run in spill {
            let refs = run.refs;
            let piece = run.piece;
            let offset = run.offset;
            let len = run.next_offset - offset;
            let payload = self.ctx.disk_payload();
            let io = self.ctx.io.clone();
            let spill = self
                .shared
                .memory
                .charge(Gauge::Spill, (run.next_offset - run.offset) as usize);
            let job_id = self
                .disk_stall
                .submit_write("write spill", self.storage_generation);
            let job = DiskJob::Write {
                storage: Arc::clone(&self.ctx.storage),
                piece: run.piece,
                offset: run.offset,
                blocks: run.data,
                permit: Some(run.permit),
                on_done: Box::new(move |r| {
                    drop(spill);
                    let _ = io.send(IoEvent::BlocksWritten {
                        job_id,
                        blocks: refs,
                        result: r.map_err(|e| {
                            payload.range_error("write spill", piece, offset, len, &e, false)
                        }),
                    });
                }),
            };
            self.submit_disk(job);
        }
    }

    /// The picker reopened the piece, but the old write is still draining. Release the
    /// reservation now to avoid waiting for a timeout before the block can be requested again.
    fn drop_draining_request(&mut self, peer: u32, block: BlockRef) {
        self.picker.abort_request(PeerKey(peer), block);
        if let Some(st) = &mut self.stream {
            st.request_dropped(peer, block);
        }
    }

    // ---- disk / hash completions --------------------------------------------------------

    fn on_io(&mut self, ev: IoEvent) {
        self.on_io_event(ev);
        self.release_quiet_lost_storage();
        self.publish_verification_change();
    }

    fn on_io_event(&mut self, ev: IoEvent) {
        match ev {
            IoEvent::BlocksWritten {
                job_id,
                blocks,
                result,
            } => {
                self.disk_stall.writes.remove(&job_id);
                let ok = result.is_ok();
                match &result {
                    Ok(()) => self.disk_errors = 0,
                    Err(e) => {
                        warn!(error = %e, "disk write failed");
                    }
                }
                let Some(piece) = blocks.first().map(|b| b.piece.0) else {
                    return;
                };
                let nblocks = nt_core::blocks_in_piece(self.ctx.piece_len(piece));
                let step = match self.pieces.get_mut(&piece) {
                    Some(PieceState::Spill(sp)) => {
                        if ok && !sp.draining {
                            for b in &blocks {
                                sp.mark_landed(*b, nblocks);
                            }
                            // New durable progress for the next checkpoint's block map.
                            self.ckpt.dirty = true;
                        }
                        sp.written(blocks.len(), ok)
                    }
                    _ => return, // the attempt was dropped meanwhile
                };
                if let Err(error) = &result {
                    self.disk_error(error);
                }
                match step {
                    SpillStep::Wait => {}
                    SpillStep::Read => self.queue_spill_read(piece),
                    SpillStep::Reset => {
                        // The picker holds the failed blocks as received and cannot reopen
                        // single blocks: re-download the whole piece.
                        self.pieces.remove(&piece);
                        self.picker.on_hash_result(PieceIndex(piece), false);
                        self.stream_piece_result(piece, false);
                    }
                    SpillStep::Forget => {
                        self.pieces.remove(&piece);
                    }
                }
            }
            IoEvent::PieceWritten {
                job_id,
                piece,
                result,
            } => {
                self.disk_stall.writes.remove(&job_id);
                self.pieces.remove(&piece);
                self.on_piece_written(piece, result);
            }
            IoEvent::VerifyWritten {
                piece,
                attempt,
                outcome,
            } => {
                self.disk_stall.writes.remove(&attempt);
                self.on_verify_written(piece, attempt, outcome);
            }
            IoEvent::Hashed { piece, verdict } => {
                let ok = self.piece_verdict(piece, verdict);
                self.on_hashed(piece, ok);
            }
            IoEvent::CheckGranted { key, permit } => self.on_check_granted(key, permit),
            IoEvent::CheckRead {
                read,
                permit,
                result,
            } => self.on_check_read(read, permit, result),
            IoEvent::CheckHashed { key, result } => self.on_check_hashed(key, result),
            IoEvent::BlockDigests {
                piece,
                kind,
                digests,
            } => {
                self.background_hash_replies = self.background_hash_replies.saturating_sub(1);
                let guilty = match kind {
                    DigestKind::Failed(id) => self.smart.failed_digests(piece, id, digests),
                    DigestKind::Verified => self.smart.verified_digests(piece, digests),
                };
                self.ban_digest_mismatches(piece, guilty);
            }
            IoEvent::LeafHashed {
                piece,
                generation,
                block,
                out,
            } => {
                self.background_hash_replies = self.background_hash_replies.saturating_sub(1);
                if record_leaf(&mut self.leaves, piece, generation, block, out) {
                    self.fold_leaves(piece);
                }
            }
            IoEvent::MetadataHashed { attempt, out } => self.on_metadata_hashed(attempt, out),
            IoEvent::HashTree(tree) => self.on_hash_tree(tree),
            IoEvent::LayerVerified(result) => self.on_layer_verified(result),
            IoEvent::LayersLoaded(meta) => self.on_layers_loaded(meta),
            IoEvent::LayersReady(meta) => self.on_layers_ready(meta),
            IoEvent::ResumeLoaded(loaded) => self.on_resume_loaded(*loaded),
            IoEvent::BindingRecorded(start, result) => self.on_binding_recorded(start, result),
            IoEvent::NothingOnDisk(generation) => self.on_nothing_on_disk(generation),
            IoEvent::StorageProbed(result) => self.on_storage_probed(*result),
            IoEvent::StorageLossRecorded { seq, result } => {
                self.on_storage_loss_recorded(seq, result);
            }
            IoEvent::SelectionApplied { job, result } => self.on_selection_applied(job, result),
            IoEvent::SavedPrivacy { private, unknown } => {
                if self.fetch.is_some() {
                    if private {
                        self.enable_private_discovery();
                    } else if unknown {
                        self.privacy_unknown = true;
                    }
                }
            }
            IoEvent::SavedMetadata { info, added_at } => {
                self.ckpt.base.added_at = self.ckpt.base.added_at.or(added_at);
                if let Some((info, sha1, sha256)) = info {
                    self.adopt_saved_metadata(info, sha1, sha256);
                }
                self.saved_metadata_pending = false;
                if !self.paused && self.state != TorrentState::Error {
                    self.start_trackers();
                }
                self.start_discovery();
            }
            IoEvent::OutputKeys { pending, prepared } => self.on_output_keys(pending, prepared),
            IoEvent::LinksDone(done) => self.on_links_done(*done),
            IoEvent::LinksRecord(record) => self.on_links_record(record),
            IoEvent::FilesPrepared {
                storage_generation,
                selection_generation,
                result,
            } => {
                if storage_generation != self.storage_generation {
                    return;
                }
                self.file_preparation = FilePreparation::Ready;
                if self.storage_lost.is_some() {
                    return;
                }
                if let Err(e) = &result
                    && self.apply_storage_decision(e)
                {
                    return;
                }
                if self.recheck_drain || self.state != TorrentState::Checking {
                    return;
                }
                if selection_generation != self.select.generation {
                    self.file_preparation = FilePreparation::Needed;
                    self.pump_check();
                    return;
                }
                self.log_preallocation_fallback();
                match result {
                    Ok(()) => self.pump_check(),
                    Err(e) if e.transient => {
                        self.fd_backoff();
                        self.file_preparation = FilePreparation::Needed;
                    }
                    Err(e) if self.preallocation == Preallocation::Full => {
                        self.fail_payload_file(format!("cannot preallocate payload files: {e}"));
                    }
                    Err(e) if e.checked_root() => {
                        self.fail_payload_file(format!("cannot create the empty files: {e}"));
                    }
                    Err(e) => self.fail(format!("cannot create the empty files: {e}")),
                }
            }
            IoEvent::LengthsVerified {
                storage_generation,
                selection_generation,
                result,
            } => {
                if storage_generation == self.storage_generation {
                    self.on_lengths_verified(selection_generation, result);
                }
            }
            IoEvent::MovePrepared(prepared) => self.on_move_prepared(*prepared),
            IoEvent::MoveDone(outcome, shadow) => self.on_move_done(*outcome, shadow),
            IoEvent::CompleteSynced {
                storage_generation,
                error,
            } => {
                self.on_complete_synced(storage_generation, error, false);
            }
            IoEvent::RecheckStorage(result) => self.on_recheck_storage(result),
            IoEvent::RecordInvalidated => self.on_record_invalidated(),
            IoEvent::MoveResumeInvalidated { result, sequential } => {
                self.on_move_resume_invalidated(result, sequential);
            }
            IoEvent::ReadGranted { id, permit } => self.on_chunk_granted(id, permit),
            IoEvent::ChunkDone(done) => self.on_chunk_done(done),
            IoEvent::RangeReadFailed { generation, error } => {
                self.on_payload_read_error(generation, &error);
            }
            IoEvent::RangeReadDone {
                generation,
                file,
                mut result,
                reply,
                permit,
            } => {
                debug_assert!(self.range_reads > 0);
                self.range_reads = self.range_reads.saturating_sub(1);
                if generation != self.storage_generation || self.storage_lost.is_some() {
                    result = Err(StreamError::storage_unavailable());
                } else if self.file_prio.get(file) == Some(&Priority::Skip) {
                    result = Err(StreamError::Skipped);
                }
                drop(permit);
                let _ = reply.send(result);
                self.advance_move();
            }
            IoEvent::Checkpointed(result) => self.on_checkpointed(result),
            IoEvent::CheckpointCapacity { generation, result } => {
                self.on_checkpoint_capacity(generation, result);
            }
            IoEvent::DiskStallProbed {
                probe,
                storage_generation,
                error,
            } => self.on_disk_stall_probed(probe, storage_generation, error),
        }
    }

    /// Byte ranges `(offset in piece, length)` of the BEP 47 padding files inside a v1 piece.
    fn pad_ranges(&self, piece: u32) -> Vec<(u32, u32)> {
        let Some(meta) = self.meta.as_ref() else {
            return Vec::new();
        };
        meta.file_slices(PieceIndex(piece))
            .filter(|s| meta.files.get(s.file_index).is_some_and(|f| f.pad))
            .map(|s| (s.piece_offset, s.len))
            .collect()
    }

    /// Hash the complete v1 piece with pad ranges set to zeros as on storage read-back.
    fn v1_hash_input(&self, piece: u32, blocks: &[Bytes]) -> Vec<Bytes> {
        v1_hash_view(blocks, &self.pad_ranges(piece)).into_owned()
    }

    /// The v2 verification geometry of a piece: its file's expected hashes.
    fn v2_piece(&self, piece: u32) -> Result<nt_hash::v2::Piece, VerifyError> {
        let out_of_range = || VerifyError::PieceIndex(piece);
        let meta = self.meta.as_ref().ok_or_else(out_of_range)?;
        let at = V2Layout::new(meta)
            .and_then(|layout| layout.piece(PieceIndex(piece)))
            .ok_or_else(out_of_range)?;
        FileVerifier::from_metainfo(meta.v2_file(at.file).ok_or_else(out_of_range)?)?
            .piece(at.piece_in_file)
    }

    /// v2: starts hashing one block of a piece collected in memory.
    fn hash_leaf(&mut self, piece: u32, offset: u32, data: Bytes) {
        // Neither can fail while the picker's block geometry matches the v2 layout; if it
        // ever does, stop with an error rather than leave the piece hashing forever.
        let Ok(geometry) = self.v2_piece(piece) else {
            self.fail(format!("internal error: no v2 geometry for piece {piece}"));
            return;
        };
        let block = offset / nt_core::BLOCK_SIZE;
        let generation = match self.leaves.get(&piece) {
            Some((g, _)) => *g,
            None => {
                self.leaf_generation += 1;
                self.leaf_generation
            }
        };
        let io = self.ctx.io.clone();
        // No `hash_job_bytes` charge per block: the leaf jobs only borrow payload that the
        // piece buffer already counts in `piece_buffer_bytes`, and one atomic per block on
        // the receive path is not worth a duplicate gauge. The fold below charges the digests.
        let job = geometry.block_job(block, data, move |block, out| {
            let _ = io.send(IoEvent::LeafHashed {
                piece,
                generation,
                block,
                out,
            });
        });
        let job = match job {
            Ok(job) => job,
            Err(e) => {
                self.fail(format!(
                    "internal error: v2 block {block} of piece {piece} does not fit its geometry: {e}"
                ));
                return;
            }
        };
        self.leaves
            .entry(piece)
            .or_insert_with(|| (generation, PieceVerifier::new(geometry)));
        self.background_hash_replies += 1;
        self.submit_hash(job);
    }

    /// v2: once the piece is complete in memory and all its leaves are hashed, folds them
    /// into the piece root on the hasher pool.
    fn fold_leaves(&mut self, piece: u32) {
        let Some(PieceState::Hashing { blocks, .. }) = self.pieces.get(&piece) else {
            return;
        };
        if !self
            .leaves
            .get(&piece)
            .is_some_and(|(_, v)| v.is_complete())
        {
            return;
        }
        let Some((_, verifier)) = self.leaves.remove(&piece) else {
            return;
        };
        let io = self.ctx.io.clone();
        let blocks = blocks.len();
        let charge = self
            .shared
            .memory
            .charge(Gauge::Hash, blocks * Id32::LEN + blocks.div_ceil(8));
        let job = VerificationJob::incremental(verifier, None, move |_, result| {
            drop(charge);
            let _ = io.send(IoEvent::Hashed {
                piece,
                verdict: PieceVerdict::Checked(result.is_ok()),
            });
        });
        self.submit_v2(job);
    }

    fn submit_hash(&mut self, job: HashJob) {
        if let Err(nt_hash::PoolFull(job)) = self.shared.hasher.submit(job) {
            self.pending_hash.push_back(job);
        }
    }

    fn submit_v2(&mut self, job: VerificationJob) {
        if let Err(V2QueueFull(job)) = self.shared.hasher.try_submit_v2(job) {
            self.pending_v2.push_back(job);
        }
    }

    fn hash_piece(&mut self, piece: u32, bytes: usize, data: Vec<Bytes>) {
        let meta = self.meta.as_ref();
        let expected = meta
            .and_then(|m| m.piece_hash_v1(PieceIndex(piece)))
            .copied()
            .map(Id20);
        let io = self.ctx.io.clone();
        let charge = self.shared.memory.charge(Gauge::Hash, bytes);
        if let Some(expected_v1) = expected
            && meta.is_some_and(|m| matches!(m.info_hash, InfoHash::Hybrid { .. }))
        {
            match self.v2_piece(piece) {
                Ok(geometry) => {
                    let job = VerificationJob::hybrid_piece(
                        geometry,
                        data,
                        expected_v1,
                        move |v1, v2| {
                            drop(charge);
                            let verdict = if v1 == v2 {
                                PieceVerdict::Checked(v1)
                            } else {
                                PieceVerdict::InconsistentHybrid
                            };
                            let _ = io.send(IoEvent::Hashed { piece, verdict });
                        },
                    );
                    self.submit_v2(job);
                    return;
                }
                Err(VerifyError::MissingPieceLayer) => {} // The v1 hash is all we have for this file.
                Err(error) => {
                    let _ = io.send(IoEvent::Hashed {
                        piece,
                        verdict: PieceVerdict::InvalidGeometry(error),
                    });
                    return;
                }
            }
        }
        let job = HashJob {
            data,
            algo: HashAlgo::Sha1,
            on_done: Box::new(move |out| {
                drop(charge);
                let ok = matches!((out, expected), (HashOutput::Sha1(h), Some(e)) if h == e);
                let _ = io.send(IoEvent::Hashed {
                    piece,
                    verdict: PieceVerdict::Checked(ok),
                });
            }),
        };
        self.submit_hash(job);
    }

    fn submit_disk(&mut self, job: DiskJob) {
        if let Err(nt_storage::DiskQueueFull(job)) = self.try_submit_disk(job) {
            self.pending_disk.push_back(job);
        }
    }

    fn try_submit_disk(&mut self, job: DiskJob) -> Result<(), nt_storage::DiskQueueFull> {
        let verification_read = match &job {
            DiskJob::VerifyRead { piece, offset, .. } => Some((*piece, *offset)),
            _ => None,
        };
        let write_bytes = match &job {
            DiskJob::Write { blocks, .. } => {
                Some(blocks.iter().map(|b| b.len() as u64).sum::<u64>())
            }
            _ => None,
        };
        self.shared.disk.try_submit(job)?;
        if let Some((piece, offset)) = verification_read {
            self.reads.disk_admitted(piece, offset);
        }
        if let Some(bytes) = write_bytes {
            self.write_jobs += 1;
            self.write_bytes += bytes;
        }
        Ok(())
    }

    fn retry_pending(&mut self, now: Instant) {
        if !self.recheck_drain && !self.fd_starved(now) && std::mem::take(&mut self.flush_retry) {
            self.submit_complete_flush();
        }
        let descriptors_available = self.fd_backoff_until.is_some() && !self.fd_starved(now);
        self.retry_check_reads(now);
        if descriptors_available {
            self.pump_select();
            if self.state == TorrentState::Checking && self.check_scanning() {
                self.pump_check();
            } else if self.state == TorrentState::Downloading
                && self.picker.is_complete()
                && !self.lengths_ok
            {
                self.verify_lengths();
            }
        }
        self.retry_disk_jobs();
        while let Some(job) = self.pending_checks.pop_front() {
            if let Err(job) = self.shared.disk.try_submit_file_check(job) {
                self.pending_checks.push_front(job);
                break;
            }
        }
        while let Some(job) = self.pending_hash.pop_front() {
            if let Err(nt_hash::PoolFull(job)) = self.shared.hasher.submit(job) {
                self.pending_hash.push_front(job);
                break;
            }
        }
        while let Some(job) = self.pending_v2.pop_front() {
            if let Err(V2QueueFull(job)) = self.shared.hasher.try_submit_v2(job) {
                self.pending_v2.push_front(job);
                break;
            }
        }
    }

    fn retry_disk_jobs(&mut self) {
        while let Some(job) = self.pending_disk.pop_front() {
            if let Err(nt_storage::DiskQueueFull(job)) = self.try_submit_disk(job) {
                self.pending_disk.push_front(job);
                break;
            }
        }
        self.publish_verification_change();
    }

    /// Turns a hash verdict into pass/fail. A hybrid piece that passes exactly one of its
    /// two hashes, or whose v2 geometry is invalid, stops the torrent with an error.
    fn piece_verdict(&mut self, piece: u32, verdict: PieceVerdict) -> bool {
        match verdict {
            PieceVerdict::Checked(ok) => ok,
            PieceVerdict::InconsistentHybrid => {
                self.file_error = false;
                self.fail(format!(
                    "inconsistent hybrid torrent: v1 and v2 hashes disagree for piece {piece}"
                ));
                false
            }
            PieceVerdict::InvalidGeometry(error) => {
                self.fail(format!("cannot verify hybrid piece {piece}: {error}"));
                false
            }
        }
    }

    fn on_hashed(&mut self, piece: u32, ok: bool) {
        // Whatever the outcome, this attempt's leaves are done (a re-download starts a new
        // verifier generation).
        self.leaves.remove(&piece);
        if !matches!(self.pieces.get(&piece), Some(PieceState::Hashing { .. })) {
            return;
        }
        let state = self.pieces.remove(&piece);
        if self.state == TorrentState::Error {
            return;
        }
        let Some(PieceState::Hashing {
            blocks,
            permit,
            senders,
            buffered,
        }) = state
        else {
            return;
        };
        drop(buffered);
        if ok {
            if self.smart.tracks(piece) {
                self.digest_blocks(piece, DigestKind::Verified, blocks.clone(), None);
            }
            // HAVE follows the write. Keep late duplicates from opening a competing write.
            self.pieces.insert(piece, PieceState::Writing);
            self.write_piece(piece, blocks, permit);
        } else {
            self.remember_failed(piece, senders, blocks, None);
            self.on_hash_failed(piece, None);
        }
    }

    fn ban_digest_mismatches(&mut self, piece: u32, guilty: Vec<SocketAddr>) {
        for addr in guilty {
            warn!(piece, %addr, "peer sent a block that differs from the verified data");
            self.ban(addr);
        }
    }

    /// Smart ban: remembers what each sender sent for a piece that failed its hash.
    fn remember_failed(
        &mut self,
        piece: u32,
        senders: PieceSenders,
        blocks: Vec<Bytes>,
        reservation: Option<verify_write::Reservation>,
    ) {
        let id = self.smart.failed(piece, senders);
        self.digest_blocks(piece, DigestKind::Failed(id), blocks, reservation);
    }

    /// Smart ban: a 64-bit digest of every block, computed on the hasher pool from the
    /// buffers already held (no payload copy; pad ranges are zeroed so the failed and the
    /// verified side agree on what storage keeps).
    fn digest_blocks(
        &mut self,
        piece: u32,
        kind: DigestKind,
        blocks: Vec<Bytes>,
        reservation: Option<verify_write::Reservation>,
    ) {
        use std::sync::atomic::AtomicUsize;
        struct Collect {
            slots: Mutex<Vec<u64>>,
            left: AtomicUsize,
            _charge: ByteCharge,
            _reservation: Option<verify_write::Reservation>,
        }
        let pads = if self.v2 {
            Vec::new()
        } else {
            self.pad_ranges(piece)
        };
        let blocks = if pads.is_empty() {
            blocks
        } else {
            zero_pad_ranges(&blocks, &pads)
        };
        self.background_hash_replies += 1;
        if blocks.is_empty() {
            let _ = self.ctx.io.send(IoEvent::BlockDigests {
                piece,
                kind,
                digests: Vec::new(),
            });
            return;
        }
        // One charge for the whole batch, released when the last job has finished.
        let total: usize = blocks.iter().map(Bytes::len).sum();
        let collect = Arc::new(Collect {
            slots: Mutex::new(vec![0; blocks.len()]),
            left: AtomicUsize::new(blocks.len()),
            _charge: self.shared.memory.charge(Gauge::Hash, total),
            _reservation: reservation,
        });
        for (i, b) in blocks.into_iter().enumerate() {
            let collect = Arc::clone(&collect);
            let io = self.ctx.io.clone();
            self.submit_hash(HashJob {
                data: vec![b],
                algo: HashAlgo::Sha1,
                on_done: Box::new(move |out| {
                    let mut d = [0u8; 8];
                    d.copy_from_slice(&out.as_bytes()[..8]);
                    collect.slots.lock().unwrap_or_else(PoisonError::into_inner)[i] =
                        u64::from_be_bytes(d);
                    if collect.left.fetch_sub(1, Ordering::AcqRel) == 1 {
                        let digests = std::mem::take(
                            &mut *collect.slots.lock().unwrap_or_else(PoisonError::into_inner),
                        );
                        let _ = io.send(IoEvent::BlockDigests {
                            piece,
                            kind,
                            digests,
                        });
                    }
                }),
            });
        }
    }

    /// A completed piece failed its hash. The picker says who is to blame: a lone source is
    /// guilty and banned; with several sources it starts parole (the next attempt comes from
    /// one peer); a peer whose solo retry fails too comes back as `Guilty` and is banned.
    fn on_hash_failed(&mut self, piece: u32, admitted_source: Option<(PeerKey, SocketAddr)>) {
        self.hash_failures += 1;
        let outcome = self
            .picker
            .on_hash_result_with_attribution(PieceIndex(piece), false);
        self.stream_piece_result(piece, false);
        // The piece is wanted again: idle peers that have it can ask for it now.
        self.wake_idle_peers(&[piece]);
        let mut peers: Vec<SocketAddr> = Vec::new();
        let mut to_ban: Vec<SocketAddr> = Vec::new();
        match &outcome {
            HashOutcome::Guilty(k) => {
                // Only an untracked solo spill with a matching cache entry at
                // verification admission can supply an address after cache eviction.
                if let Some(addr) = admitted_source
                    .filter(|(peer, _)| peer == k)
                    .map(|(_, addr)| addr)
                    .or_else(|| self.key_addrs.get(&k.0).copied())
                {
                    peers.push(addr);
                    to_ban.push(addr);
                }
            }
            HashOutcome::ParoleStarted => {
                let suspects: Vec<PeerKey> = self
                    .picker
                    .parole_suspects(PieceIndex(piece))
                    .map(<[PeerKey]>::to_vec)
                    .unwrap_or_default();
                peers.extend(
                    suspects
                        .iter()
                        .filter_map(|k| self.key_addrs.get(&k.0).copied()),
                );
            }
            _ => {}
        }
        warn!(
            piece,
            peers = ?peers,
            banned = !to_ban.is_empty(),
            outcome = ?outcome,
            "piece failed hash check"
        );
        for addr in to_ban {
            self.ban(addr);
        }
    }

    fn ban(&mut self, addr: SocketAddr) {
        // A web seed has a synthetic sender address: banning it means not using the seed.
        if self.web_ban_addr(addr) {
            return;
        }
        warn!(%addr, "banning peer that sent corrupt data");
        let key = BanKey::of(addr);
        if self.banned.insert(
            key,
            nt_resume::BanMetadata {
                reason: Some(resume::BAN_CORRUPT),
                timestamp: Some(resume::unix_now()),
            },
        ) {
            self.ckpt.dirty = true;
        }
        self.known.kill_matching(|a| BanKey::of(*a) == key);
        let banned: Vec<u32> = self
            .peers
            .iter()
            .filter(|(_, p)| BanKey::of(p.addr) == key)
            .map(|(&k, _)| k)
            .collect();
        // Free any upload slot at once instead of waiting for the peer's exit event.
        for k in banned {
            self.mark_closing(k);
        }
    }

    fn write_piece(&mut self, piece: u32, blocks: Vec<Bytes>, permit: Permit) {
        let payload = self.ctx.disk_payload();
        let io = self.ctx.io.clone();
        let len = self.ctx.piece_len(piece);
        let job_id = self
            .disk_stall
            .submit_write("write piece", self.storage_generation);
        let job = DiskJob::Write {
            storage: Arc::clone(&self.ctx.storage),
            piece: PieceIndex(piece),
            offset: 0,
            blocks,
            permit: Some(permit),
            on_done: Box::new(move |r| {
                let _ = io.send(IoEvent::PieceWritten {
                    job_id,
                    piece,
                    result: r.map_err(|e| {
                        payload.range_error("write piece", PieceIndex(piece), 0, len, &e, false)
                    }),
                });
            }),
        };
        self.submit_disk(job);
    }

    fn on_piece_written(&mut self, piece: u32, result: Result<(), DiskErr>) {
        match result {
            Ok(()) => {
                self.disk_errors = 0;
                self.piece_verified(piece);
            }
            Err(e) => {
                warn!(error = %e, piece, "writing verified piece failed");
                self.picker.on_hash_result(PieceIndex(piece), false);
                self.stream_piece_result(piece, false);
                self.disk_error(&e);
            }
        }
    }

    /// A disk write failed. Running out of descriptors is not the disk's fault: back off and
    /// let the work be redone, without counting toward `MAX_DISK_ERRORS`.
    fn disk_error(&mut self, e: &DiskErr) {
        if self.apply_storage_decision(e) {
            return;
        }
        if e.parts_store
            && e.kind == std::io::ErrorKind::Interrupted
            && self
                .select
                .selection
                .as_ref()
                .is_some_and(|selection| selection.materialize_pending())
        {
            // The storage layer deliberately deferred this write. Drain and recheck before
            // merging it; the picker will retry the interrupted piece after the new check.
            self.stage_merge_replay();
            self.pump_select();
            return;
        }
        if e.transient {
            self.fd_backoff();
            return;
        }
        self.disk_errors += 1;
        if self.disk_errors >= MAX_DISK_ERRORS {
            let reason = format!("disk write failed: {e}");
            if e.checked_root() {
                self.fail_payload_file(reason);
            } else {
                self.fail(reason);
            }
        }
    }

    fn fd_backoff(&mut self) {
        warn!("out of file descriptors; backing off");
        self.fd_backoff_until = Some(maintenance::now() + FD_BACKOFF);
    }

    fn fd_starved(&self, now: Instant) -> bool {
        self.fd_backoff_until.is_some_and(|t| t > now)
    }

    /// The piece is verified and on disk.
    fn piece_verified(&mut self, piece: u32) {
        #[cfg(test)]
        {
            self.piece_verified_calls += 1;
        }
        if self.state == TorrentState::Error {
            return;
        }
        let file_completed = self
            .publication
            .verdict(self.ctx.storage.layout(), piece, true);
        self.ckpt.dirty = true;
        // A piece that failed with several sources and passed from one peer alone is only
        // circumstantial evidence against the others (an honest co-source looks the same), so
        // nobody is scored; a peer that corrupts its own solo retry is `Guilty` and banned.
        let remaining = self.picker.remaining_count();
        let _ = self
            .picker
            .on_hash_result_with_attribution(PieceIndex(piece), true);
        self.on_wanted_verified(piece, remaining);
        self.stream_piece_result(piece, true);
        self.pump_readers();
        // Every live registration gets it, handshaking ones included: their task took its
        // bitfield snapshot at spawn, so a piece verified before `Connected` is in neither
        // that snapshot nor a later HAVE otherwise. The mailbox is drained only after the
        // task's initial bitfield / HaveAll / HaveNone, and a bit already in the snapshot is
        // deduplicated there.
        for p in self.peers.values().filter(|p| !p.closing) {
            let _ = p.tx.send(PeerCmd::Have(PieceIndex(piece)));
        }
        // Drop interest in peers that no longer have anything we need: one bit per peer.
        let complete = self.picker.is_complete();
        for p in self.peers.values_mut() {
            p.need.we_got_wanted(&self.skip_mask, &p.bitfield, piece);
            if p.am_interested && (complete || !p.need.any()) {
                p.am_interested = false;
                let _ = p.tx.send(PeerCmd::Interested(false));
            }
        }
        // A recheck in progress decides the state again when its check finishes.
        if self.picker.is_complete() && !self.recheck_drain {
            self.on_complete();
        } else if file_completed {
            self.flush_verified_files();
        }
        if self.picker.we_have().count_ones() == 1 {
            self.rechoke_now(maintenance::now());
        }
    }

    /// Every wanted piece is verified: `Seeding` with every piece, else `Finished`.
    fn finished_state(&self) -> TorrentState {
        if self.have_all() {
            TorrentState::Seeding
        } else {
            TorrentState::Finished
        }
    }

    /// Tells the connected peers (BEP 21 `upload_only`) when we start or stop being a partial
    /// or full seed. Cheap: runs every tick and at completion.
    fn sync_upload_only(&mut self) {
        let want = self.is_finished() && !self.paused;
        if want != self.upload_only_sent {
            self.upload_only_sent = want;
            for p in self.peers.values().filter(|p| !p.closing) {
                let _ = p.tx.send(PeerCmd::UploadOnly(want));
            }
        }
    }

    fn set_state(&mut self, state: TorrentState) {
        if state == TorrentState::Downloading && self.seed_only() {
            self.fail("seed-only data is incomplete or failed verification; payload downloads are disabled".into());
            return;
        }
        self.state = state;
        self.sync_upload_gate();
        if !self.is_finished() {
            self.flush_retry = false;
        }
        self.sync_transfer_clocks();
        self.sync_downloading();
    }

    fn sync_transfer_clocks(&mut self) {
        let now = maintenance::now();
        let running = !self.paused && !self.user_paused;
        let downloading = running && !self.queued && self.state == TorrentState::Downloading;
        let seeding = running && self.is_finished();
        self.ckpt.downloading.set_running(downloading, now);
        self.queue_stats.set_seeding(seeding);
    }

    /// Keeps the session's fair-share divisor current across state and pause transitions.
    fn sync_downloading(&mut self) {
        let downloading = !self.paused
            && matches!(
                self.state,
                TorrentState::Downloading | TorrentState::FetchingMetadata | TorrentState::Checking
            );
        if downloading != self.counted_downloading {
            self.counted_downloading = downloading;
            self.shared
                .set_downloading(&self.ctx.info_hash, downloading);
        }
    }

    /// Seeding, or finished with the wanted files: nothing left to download.
    fn is_finished(&self) -> bool {
        matches!(self.state, TorrentState::Seeding | TorrentState::Finished)
    }

    fn on_complete(&mut self) {
        let now = maintenance::now();
        // The tracker can announce completion once the wanted pieces are verified.
        // File length verification and the durable flush can still be pending.
        self.update_control();
        if !self.lengths_ok {
            // Seeding only once every file really exists at its exact length.
            self.verify_lengths();
            return;
        }
        info!(name = %self.name(), "download complete");
        // Attribution state is only useful while pieces can still fail.
        self.key_addrs = HashMap::new();
        self.set_state(self.finished_state());
        if self
            .shared
            .queue
            .view_with_saved(&self.ctx.info_hash)
            .is_none_or(|view| view.auto_managed)
        {
            self.await_queue_grant();
            self.apply_pause();
        }
        self.sync_upload_only();
        self.ckpt
            .base
            .completed_at
            .get_or_insert_with(resume::unix_now);
        if self.ckpt.dir.is_some() {
            // The record is written right after the sync, not at the next interval (unless a
            // checkpoint is running: the dirty flag brings the next one).
            self.ckpt.dirty = true;
            self.dispatch_checkpoint(now);
        }
        // "Complete" is only honest once the data is on disk. Incremental syncs left just the
        // tail dirty (on filesystems without sparse files, everything since the last
        // checkpoint); this flush covers it (a no-op for what a checkpoint already synced).
        self.completion_generation += 1;
        self.durable = false;
        self.submit_complete_flush();
        self.create_links();
        self.publish();
    }

    fn submit_file_check(&mut self, check: FileCheck, on_done: IoCallback) {
        let storage = Arc::clone(&self.ctx.storage);
        self.submit_file_check_for(storage, check, on_done);
    }

    fn submit_file_check_for(
        &mut self,
        storage: Arc<dyn Storage>,
        check: FileCheck,
        on_done: IoCallback,
    ) {
        let job = FileCheckJob {
            storage,
            check,
            on_done,
        };
        if let Err(job) = self.shared.disk.try_submit_file_check(job) {
            self.pending_checks.push_back(job);
        }
    }

    /// Starts the `VerifyLengths` gate in front of Seeding (once at a time).
    fn verify_lengths(&mut self) {
        if self.lengths_pending || self.fd_starved(maintenance::now()) {
            return;
        }
        self.lengths_pending = true;
        let selection_generation = self.select.generation;
        let storage_generation = self.storage_generation;
        let io = self.ctx.io.clone();
        let payload = self.ctx.disk_payload();
        #[cfg(test)]
        let ih = self.ctx.info_hash;
        self.submit_file_check(
            FileCheck::VerifyLengths,
            Box::new(move |r| {
                #[cfg(test)]
                lengths_gate::pass(ih);
                let _ = io.send(IoEvent::LengthsVerified {
                    storage_generation,
                    selection_generation,
                    result: r.map_err(|e| payload.error("verify lengths", None, &e, true)),
                });
            }),
        );
    }

    fn on_lengths_verified(&mut self, selection_generation: u64, result: Result<(), DiskErr>) {
        self.lengths_pending = false;
        if self.storage_lost.is_some() {
            return;
        }
        // A missing binding still matters if the wanted set changed while the job ran.
        if let Err(e) = &result
            && self.apply_storage_decision(e)
        {
            return;
        }
        if self.recheck_drain {
            // A recheck arrived while this check ran: the result only retires its job. The
            // restarted check reaches its own length verdict (finishing the old check here
            // would leave `recheck_drain` set for good).
            return;
        }
        if matches!(self.state, TorrentState::Error) {
            return;
        }
        if selection_generation != self.select.generation {
            // The wanted set changed while the lengths were checked: the verdict (success or
            // not) is about another selection. Decide again from the current one.
            match self.state {
                TorrentState::Checking => self.pump_check(),
                TorrentState::Downloading if self.picker.is_complete() => self.on_complete(),
                _ => {}
            }
            return;
        }
        match result {
            Ok(()) => {
                self.lengths_ok = true;
                if self.state == TorrentState::Checking {
                    self.finish_check();
                } else {
                    self.on_complete();
                }
            }
            Err(e) if e.transient => self.fd_backoff(),
            Err(e) if e.checked_root() => {
                self.fail_payload_file(format!("the downloaded files are not intact: {e}"));
            }
            Err(e) => self.fail(format!("the downloaded files are not intact: {e}")),
        }
    }

    fn submit_complete_flush(&mut self) {
        if self.flush_pending.is_some() {
            return;
        }
        self.flush_pending = Some(self.completion_generation);
        self.disk_stall.completion = Some(maintenance::now());
        let storage_generation = self.storage_generation;
        let io = self.ctx.io.clone();
        let payload = self.ctx.disk_payload();
        let files = self.verified_partial_files();
        self.publication.retry_files.clone_from(&files);
        let publish_storage = Arc::clone(&self.ctx.storage);
        let job = DiskJob::Flush {
            storage: Arc::clone(&self.ctx.storage),
            on_done: Box::new(move |r| {
                let r = r.and_then(|()| publish_storage.publish_verified_files(&files));
                let _ = io.send(IoEvent::CompleteSynced {
                    storage_generation,
                    error: r
                        .err()
                        .map(|e| payload.error("sync and publish verified files", None, &e, true)),
                });
            }),
        };
        self.submit_disk(job);
    }

    fn on_complete_synced(
        &mut self,
        storage_generation: u64,
        error: Option<DiskErr>,
        stopping: bool,
    ) {
        if storage_generation != self.storage_generation {
            return;
        }
        let Some(completion) = self.flush_pending.take() else {
            return;
        };
        if error.is_none() {
            self.publication.retry_files.clear();
        }
        self.disk_stall.completion = None;
        if self.storage_lost.is_some()
            || error
                .as_ref()
                .is_some_and(|e| self.apply_storage_decision(e))
            || self.recheck_drain
        {
            return;
        }
        if completion != self.completion_generation {
            // A selection change invalidated this flush's durability verdict. Its late result
            // must not complete or fail the newer generation, but it frees the only flush slot.
            // Replace the flush if the current completion still needs one. The is_finished guard
            // keeps this behind VerifyLengths; on_complete submits after a successful verdict.
            if !stopping {
                if self.is_finished() && !self.durable {
                    self.submit_complete_flush();
                } else {
                    self.flush_verified_files();
                }
            }
            return;
        }
        match error {
            None if self.is_finished() => {
                self.durable = true;
                self.publish();
            }
            None => {}
            Some(e) if e.transient => {
                self.fd_backoff();
                self.flush_retry = self.is_finished() || !self.verified_partial_files().is_empty();
            }
            Some(e) if e.checked_root() || self.writeback_failed() => {
                self.fail_payload_file(format!("syncing the completed download failed: {e}"));
            }
            // Data that may not be on disk must not be reported as complete.
            Some(e) => self.fail(format!("syncing the completed download failed: {e}")),
        }
        if !stopping {
            self.flush_verified_files();
        }
    }

    fn parts_writeback_failed(&self) -> bool {
        self.select
            .selection
            .as_ref()
            .is_some_and(|selection| selection.has_parts_writeback_error())
    }

    fn writeback_failed(&self) -> bool {
        self.bound
            .as_ref()
            .is_some_and(|bound| bound.storage.has_writeback_error())
            || self.parts_writeback_failed()
    }

    fn fail(&mut self, msg: String) {
        self.fail_with_storage_loss(msg, None);
    }

    fn fail_with_storage_loss(&mut self, msg: String, loss: Option<rebind::StorageLost>) {
        warn!(error = %msg, "torrent stopped");
        self.select.merge_recheck_verified = None;
        self.storage_lost = loss;
        self.rebind_known = None;
        self.revalidate_resume = false;
        self.pending_incoming.clear();
        self.cancel_metadata_handoff();
        self.recheck_drain = false;
        self.set_state(TorrentState::Error);
        self.cancel_checks();
        self.error = Some(msg);
        self.rechoke_now(maintenance::now());
        for p in self.peers.values() {
            let _ = p.tx.send(PeerCmd::Close);
        }
        self.publish();
    }

    // ---- initial check ------------------------------------------------------------------

    /// Starts the initial check: with a state dir, first load and validate the resume record
    /// on a blocking thread (`on_resume_loaded` continues); otherwise check the wanted pieces.
    fn start_check(&mut self) {
        if self.start_paused && self.user_paused && !self.full_recheck {
            // Pause and queue notifications must not prepare files or start network activity.
            // Resume or an explicit recheck clears this one-time start gate below.
            self.check_deferred = true;
            self.publish_verification_change();
            return;
        }
        self.start_paused = false;
        self.prepare_check();
        if self.full_recheck || self.rebind_known.is_some() || self.check_mask.is_some() {
            // An explicit check or an existing mask determines what must be read.
            self.pump_check();
        } else {
            self.load_resume_for_check();
        }
        self.publish_verification_change();
    }

    fn load_resume_for_check(&mut self) {
        let Some(meta) = self.meta.as_ref() else {
            self.pump_check();
            return;
        };
        let dir = self.ckpt.dir.clone();
        let meta = Arc::clone(meta);
        let ctx = Arc::clone(&self.ctx);
        let root = self.save_dir.clone();
        let revalidate = self.revalidate_resume;
        self.resume_pending = true;
        tokio::task::spawn_blocking(move || {
            let mut loaded = dir.as_ref().map_or_else(resume::Loaded::default, |dir| {
                resume::load(
                    dir,
                    &meta,
                    ctx.storage.layout(),
                    &root,
                    &ctx.stat,
                    revalidate,
                )
            });
            loaded.payload_absent = resume::nothing_on_disk(
                dir.as_deref(),
                meta.info_hash,
                ctx.storage.layout(),
                &ctx.stat,
            );
            let _ = ctx.io.send(IoEvent::ResumeLoaded(Box::new(loaded)));
        });
    }

    /// What every check starts with: a new generation, the hash server, the file preparation
    /// the layout needs.
    fn prepare_check(&mut self) {
        if self.ckpt.continuation_wait.is_some() {
            self.disk_stall.checkpoint = None;
        }
        self.ckpt.cancel_continuation_wait();
        self.ckpt.restored_evidence = false;
        self.next_check_generation();
        self.partial_check = Bitfield::new(self.ctx.num_pieces);
        for file in self.ctx.storage.partial_file_indices() {
            for piece in self.publication.ranges[file].clone() {
                self.partial_check.set(piece);
            }
        }
        if let Some(first) = self.partial_check.iter_ones().next() {
            self.check_next = self.check_next.min(first);
        }
        self.start_hash_server();
        self.hybrid_verified = self.meta.as_ref().is_some_and(|meta| {
            matches!(meta.info_hash, InfoHash::Hybrid { .. })
                && !crate::v2::has_missing_piece_layers(meta)
        });
        self.check_deferred = false;
        self.file_preparation = if self.preallocation == Preallocation::Full
            || self
                .ctx
                .storage
                .layout()
                .files()
                .iter()
                .any(|f| !f.pad && f.length == 0)
        {
            FilePreparation::Needed
        } else {
            FilePreparation::Ready
        };
    }

    /// A new torrent waits for a checking slot, but one without any data on disk has nothing
    /// to read: find out on a blocking thread and, if so, let its (empty) check finish at once
    /// instead of queueing behind full rechecks of other torrents.
    fn probe_empty_storage(&mut self) {
        let Some(meta) = &self.meta else {
            return;
        };
        let info_hash = meta.info_hash;
        let dir = self.ckpt.dir.clone();
        let ctx = Arc::clone(&self.ctx);
        let generation = self.storage_generation;
        tokio::task::spawn_blocking(move || {
            if resume::nothing_on_disk(dir.as_deref(), info_hash, ctx.storage.layout(), &ctx.stat) {
                let _ = ctx.io.send(IoEvent::NothingOnDisk(generation));
            }
        });
    }

    fn on_nothing_on_disk(&mut self, generation: u64) {
        if generation != self.storage_generation
            || !self.check_deferred
            || self.state != TorrentState::Checking
            || self.full_recheck
            || self.mv.is_some()
        {
            return;
        }
        // No piece to read: every piece stays absent. The check still runs its usual end
        // (file preparation, the new transfer state) but needs no slot.
        // Normal startup confirms absence before submitting any piece reads,
        // including files reserved under a physical `.part` name.
        self.start_deferred_check();
    }

    fn on_resume_loaded(&mut self, loaded: resume::Loaded) {
        let resume::Loaded {
            payload_absent,
            restored,
            paused,
            file_priorities,
            sequential,
        } = loaded;
        self.resume_pending = false;
        if self.state != TorrentState::Checking || self.recheck_drain {
            return;
        }
        if !self.seed_only() {
            self.restore_priorities(&file_priorities);
        }
        self.restore_sequential(sequential);
        if paused && !self.user_paused && !self.pause_decided {
            info!("resume record says the torrent was paused; staying paused");
            self.user_paused = true;
            self.ckpt.dirty = true;
            self.apply_pause();
        }
        if let Some(r) = restored {
            self.ckpt.restored_evidence =
                r.revalidation_candidates.is_none() && r.files_changed == 0 && r.recheck.none();
            if r.revalidation_candidates.is_none() {
                // Matching file metadata validates both present and missing pieces
                // in the checkpoint. A physical .part name alone is not a reason
                // to reread the file; changed files still need their hash proofs.
                let mut partial_rechecks = Bitfield::new(self.ctx.num_pieces);
                for piece in self.partial_check.iter_ones() {
                    if r.recheck.get(piece) {
                        partial_rechecks.set(piece);
                    }
                }
                self.partial_check = partial_rechecks;
            }
            for piece in r.trusted.iter_ones() {
                self.publication
                    .verdict(self.ctx.storage.layout(), piece, true);
                self.mark_checked_piece(piece);
            }
            self.pieces_resumed = r.trusted.count_ones();
            self.banned.restore(r.bans);
            self.ckpt.recorded_stats = r.stats.clone();
            self.ckpt.base = nt_resume::Stats {
                added_at: self.ckpt.base.added_at.or(r.stats.added_at),
                ..r.stats
            };
            info!(
                resumed = self.pieces_resumed,
                total = self.ctx.num_pieces,
                changed_files = r.files_changed,
                to_check = r.recheck.count_ones(),
                saved_candidates = r.revalidation_candidates.as_ref().map(Bitfield::count_ones),
                bans = self.banned.len(),
                "resume record accepted"
            );
            self.check_candidates = r.revalidation_candidates;
            if self.check_candidates.is_some() {
                self.ckpt.urgent = true;
            } else {
                self.check_mask = Some(r.recheck);
            }
            if !self.seed_only() {
                self.restored_partial = r.partial;
            }
        }
        if payload_absent {
            // Partial-file reservations also cover files that do not exist yet.
            // Their mandatory recheck mask must not turn absence into one failed
            // filesystem read per piece.
            self.check_next = self.ctx.num_pieces;
        }
        self.pump_check();
    }

    fn restore_sequential(&mut self, sequential: bool) {
        if !self.sequential_decided && sequential != self.sequential {
            self.sequential = sequential;
            self.picker.set_sequential(sequential);
        }
    }

    /// True if this check has to read `piece`.
    fn check_wanted(&self, piece: u32) -> bool {
        if self.full_recheck || (!self.seed_only() && self.partial_check.get(piece)) {
            return true;
        }
        if let Some(known) = &self.rebind_known {
            return known.get(piece);
        }
        self.check_candidates.as_ref().is_some_and(|m| m.get(piece))
            || ((self.seed_only() || self.move_verifying() || !self.skip_mask.get(piece))
                && self.check_mask.as_ref().is_none_or(|m| m.get(piece)))
    }

    fn pump_check(&mut self) {
        // Resolve the current selection, including saved priorities, before creating files.
        if self.state != TorrentState::Checking
            || self.check_deferred
            || self.removal.is_some()
            || self.recheck_drain
            || self.resume_pending
            || self.binding_pending
            || self.selecting()
        {
            return;
        }
        if self.preallocation != Preallocation::Full && !self.prepare_files() {
            return;
        }
        while self.state == TorrentState::Checking && self.check_in_flight < CHECK_IN_FLIGHT {
            while self.check_next < self.ctx.num_pieces && !self.check_wanted(self.check_next) {
                self.check_next += 1;
            }
            if self.check_next >= self.ctx.num_pieces {
                break;
            }
            let p = self.check_next;
            self.check_next += 1;
            self.check_in_flight += 1;
            self.pieces_rechecked += 1;
            self.check_piece(p);
        }
        while self.check_next < self.ctx.num_pieces && !self.check_wanted(self.check_next) {
            self.check_next += 1;
        }
        if self.state == TorrentState::Checking
            && self.check_in_flight == 0
            && self.check_next >= self.ctx.num_pieces
            && self.prepare_files()
        {
            self.finish_check();
        }
    }

    /// Full preparation follows the scan so newly allocated regions are never read by
    /// this check. Allocation still finishes before any payload transfer or length check.
    fn prepare_files(&mut self) -> bool {
        match self.file_preparation {
            FilePreparation::Ready => true,
            FilePreparation::Pending => false,
            FilePreparation::Needed if self.fd_starved(maintenance::now()) => false,
            FilePreparation::Needed => {
                self.file_preparation = FilePreparation::Pending;
                let io = self.ctx.io.clone();
                let selection_generation = self.select.generation;
                let storage_generation = self.storage_generation;
                let payload = self.ctx.disk_payload();
                self.submit_file_check(
                    FileCheck::PrepareFiles,
                    Box::new(move |result| {
                        let _ = io.send(IoEvent::FilesPrepared {
                            storage_generation,
                            selection_generation,
                            result: result
                                .map_err(|e| payload.error("prepare files", None, &e, false)),
                        });
                    }),
                );
                false
            }
        }
    }

    fn log_preallocation_fallback(&mut self) {
        if self.preallocation != Preallocation::Full || self.preallocation_fallback_logged {
            return;
        }
        if let Some(bound) = &self.bound {
            let count = bound.storage.preallocation_fallbacks();
            if count > 0 {
                self.preallocation_fallback_logged = true;
                warn!(info_hash = %self.ctx.info_hash, count, "full preallocation unavailable; using sparse allocation");
            }
        }
    }

    fn on_checked(&mut self, piece: u32, ok: bool) {
        if ok && self.state == TorrentState::Checking {
            self.publication
                .verdict(self.ctx.storage.layout(), piece, true);
            self.mark_checked_piece(piece);
        } else {
            self.publication
                .verdict(self.ctx.storage.layout(), piece, false);
        }
        self.check_in_flight = self.check_in_flight.saturating_sub(1);
        self.pump_check();
    }

    fn finish_check(&mut self) {
        if self.seed_only() && !self.picker.is_complete() {
            self.fail("seed-only data is incomplete or failed verification; payload downloads are disabled".into());
            return;
        }
        let now = maintenance::now();
        if self.picker.is_complete() && !self.lengths_ok {
            // Everything verified: only seed if the files also have their exact lengths.
            self.verify_lengths();
            return;
        }
        if self.full_recheck {
            // The scan discarded all old have/partial verdicts. Let the next real sidecar sync
            // retire an earlier writeback error, but keep it sticky until that sync succeeds.
            if let Some(selection) = &self.select.selection {
                selection.mark_parts_revalidated();
            }
            self.select.merge_recheck_verified = None;
        }
        let have = self.picker.we_have().count_ones();
        info!(
            have,
            total = self.ctx.num_pieces,
            rechecked = self.pieces_rechecked,
            "check finished"
        );
        self.check_mask = None;
        self.check_candidates = None;
        self.full_recheck = false;
        self.rebind_known = None;
        self.revalidate_resume = false;
        self.restore_partials();
        self.stream_resync();
        self.ckpt.dirty = true;
        self.ckpt.last = now;
        // Legacy records may have no saved add time.
        self.ckpt.base.added_at.get_or_insert_with(resume::unix_now);
        let complete = self.picker.is_complete();
        // A checking grant must never authorize a managed download, even if the actor
        // already used its initial slot or still has the magnet's metadata connections.
        let transfer_handoff = self
            .shared
            .queue
            .view_with_saved(&self.ctx.info_hash)
            .is_none_or(|view| view.auto_managed);
        let download_handoff = !complete && transfer_handoff;
        let hand_back = (self.slot_pending && !self.upgrade_peers) || transfer_handoff;
        if hand_back {
            self.slot_pending = false;
            self.metadata_handoff = download_handoff
                && self.upgrade_peers
                && !self.paused
                && self.peers.values().any(|peer| !peer.closing);
            self.upgrade_peers &= self.metadata_handoff;
            self.await_queue_grant();
        }
        if complete {
            self.set_state(self.finished_state());
            // Found complete on disk: nothing of it was written in this run, except that a
            // sidecar writeback error still needs a successful post-recheck sync.
            self.durable =
                !self.parts_writeback_failed() && self.verified_partial_files().is_empty();
            self.ckpt
                .base
                .completed_at
                .get_or_insert_with(resume::unix_now);
            if !self.durable {
                self.completion_generation = self.completion_generation.wrapping_add(1);
                self.submit_complete_flush();
            }
            // Found complete (first check, restart or recheck): create the links that are
            // missing.
            self.create_links();
        } else {
            self.set_state(TorrentState::Downloading);
        }
        self.flush_verified_files();
        if hand_back {
            self.apply_pause();
        }
        self.activate_deferred_window();
        self.pump_readers();
        // The check changed what we have: recount what each peer can give us.
        let keys: Vec<u32> = self.peers.keys().copied().collect();
        for k in keys {
            if let Some(p) = self.peers.get_mut(&k) {
                p.need = if p.seed {
                    Need::all_wanted(self.picker.we_have(), &self.skip_mask)
                } else {
                    Need::scan_wanted(self.picker.we_have(), &self.skip_mask, &p.bitfield)
                };
            }
            self.update_interest(k);
        }
        self.update_control();
        if !self.paused {
            self.start_trackers();
        }
        self.publish();
        if !self.metadata_handoff {
            self.upgrade_metadata_peers();
        }
        self.start_discovery();
        self.connect_peers(maintenance::now());
    }

    fn upgrade_metadata_peers(&mut self) {
        if std::mem::take(&mut self.upgrade_peers) {
            // Peers that connected while we were fetching the metadata: give them the full
            // context now that we know which pieces we have.
            for p in self.peers.values().filter(|peer| !peer.closing) {
                let _ = p.tx.send(PeerCmd::MetadataReady {
                    ctx: Arc::clone(&self.ctx),
                    have: self.picker.we_have().clone(),
                });
            }
        }
    }

    /// A peer's upload read found a verified piece gone from disk (file deleted or truncated
    /// under a seeding torrent). Like libtorrent, the torrent stops with a file error instead
    /// of rechecking and silently downloading again; the user rechecks or removes it.
    /// Repeat reports (one per piece and connection) do nothing once in Error.
    fn on_storage_lost(&mut self, piece: u32) {
        if piece >= self.ctx.num_pieces
            || !self.picker.have(PieceIndex(piece))
            || matches!(self.state, TorrentState::Checking | TorrentState::Error)
        {
            return;
        }
        let file = self.meta.as_ref().and_then(|m| {
            m.file_slices(PieceIndex(piece))
                .find(|slice| !m.files[slice.file_index].pad)
                .map(|slice| m.storage_file_path(slice.file_index).join("/"))
        });
        let file = file.as_deref().unwrap_or("a payload file");
        self.fail(format!("file missing or truncated: {file}"));
        self.file_error = true;
    }

    fn seed_only(&self) -> bool {
        self.bound
            .as_ref()
            .is_some_and(|bound| bound.storage.is_read_only())
    }

    // ---- periodic work ------------------------------------------------------------------

    fn on_tick(&mut self, now: Instant) {
        self.sample_seed_activity(now);
        self.sync_private_tracker();
        self.probe_stalled_disk(now);
        self.storage_tick(now);
        if self.state != TorrentState::Checking && self.file_preparation != FilePreparation::Pending
        {
            self.log_preallocation_fallback();
        }
        if !self.move_io_busy() {
            self.retry_pending(now);
        }
        self.advance_move();
        self.drop_stalled_peers();
        self.sync_upload_only();
        self.pump_readers();
        if self.state == TorrentState::Checking {
            if self.recheck_drain && self.removal.is_none() {
                self.restart_check();
            }
            self.publish_tick(now);
            return;
        }
        if self.paused {
            // Nothing talks to the network; keep the resume record current.
            self.checkpoint_tick(now);
            self.refresh_tracker_counters();
            self.publish_tick(now);
            return;
        }
        self.update_peer_rates(now);
        self.choker_tick(now);
        self.checkpoint_tick(now);
        self.meta_tick(now);
        self.layers_tick(now);
        self.pex_tick(now);
        self.holepunch_tick(now);
        for addr in self.known.due(now) {
            self.candidates.push_back(addr);
        }
        self.dht_refresh(now);
        self.rotate_for_candidates();
        self.yield_to_starved(now);
        self.connect_peers(now);
        self.close_redundant(now);
        self.web_tick(now);
        self.stream_tick(now);
        self.refresh_tracker_counters();
        self.publish_tick(now);
    }

    /// This torrent's fair share of the session's connection budget: an equal split
    /// between the downloading torrents (finished, paused and idle ones do not need a
    /// share to get going), at least `MIN_FAIR_SHARE`.
    fn fair_share(&self) -> usize {
        let n = self.shared.downloading_count().max(1);
        (self.shared.cfg.max_connections / n).max(MIN_FAIR_SHARE)
    }

    /// When the connection budget is spent and another torrent below its fair share is
    /// waiting, a torrent above its share gives up one peer per tick (one that gives us
    /// nothing, else the oldest that we don't upload to), so every torrent gets going.
    fn yield_to_starved(&mut self, now: Instant) {
        // A finished torrent only uploads: downloads come first, so it keeps no more than the
        // minimum share while one is starved.
        let share = if self.is_finished() {
            MIN_FAIR_SHARE
        } else {
            self.fair_share()
        };
        if self.live_peers() <= share || !self.shared.admission.starving(now, STARVED_WINDOW) {
            return;
        }
        if self.rotate_one() {
            return;
        }
        let victim = self
            .peers
            .iter()
            .filter(|(_, p)| !p.closing && p.connected && !(p.unchoked && p.peer_interested))
            .min_by_key(|(_, p)| p.connected_at)
            .map(|(&k, _)| k);
        if let Some(key) = victim {
            self.mark_closing(key);
        }
    }

    /// While seeding, connections to other seeds (and to upload-only partial seeds, BEP 21)
    /// carry nothing, yet each holds a slot of
    /// the session's connection budget (#97) that other torrents need. They are closed a
    /// short grace after the download completed (and seeds that connect later, on the next
    /// tick). Like libtorrent's `close_redundant_connections`.
    fn close_redundant(&mut self, now: Instant) {
        if !self.is_finished()
            || self
                .queue_stats
                .seeding_since()
                .is_none_or(|t| now.duration_since(t) < REDUNDANT_GRACE)
        {
            return;
        }
        let seeds: Vec<u32> = self
            .peers
            .iter()
            .filter(|(_, p)| {
                p.connected && !p.closing && (p.seed || p.upload_only || p.bitfield.is_full())
            })
            .map(|(&k, _)| k)
            .collect();
        for key in seeds {
            if let Some(p) = self.peers.get_mut(&key) {
                p.redundant_close = true;
            }
            self.mark_closing_with(key, AvailabilityWithdrawal::OnDisconnect);
        }
    }

    /// The peer is a seed or an upload-only partial seed.
    fn is_seed_peer(&self, p: &PeerEntry) -> bool {
        p.seed || p.upload_only || (self.ctx.num_pieces > 0 && p.bitfield.is_full())
    }

    /// Dials queued addresses within the torrent's cap, the dial rate and the session's
    /// connection budget. Finished torrents dial too: in a swarm full of seeds, leechers
    /// rarely find a given seed, so it has to find them. They skip addresses known to be
    /// seeds and never ask for budget from the downloads.
    fn connect_peers(&mut self, now: Instant) {
        let Some(network) = self
            .network
            .as_ref()
            .filter(|n| !n.cancel.is_cancelled())
            .cloned()
        else {
            return;
        };
        if self.paused
            || self.queued
            || self.saved_metadata_pending
            || !matches!(
                self.state,
                TorrentState::Downloading
                    | TorrentState::FetchingMetadata
                    | TorrentState::Seeding
                    | TorrentState::Finished
            )
            || self.fd_starved(now)
        {
            return;
        }
        self.sync_private_tracker();
        let tracker = self.last_tracker;
        let cap = self.shared.cfg.max_peers_per_torrent;
        let strict = self.shared.cfg.strict_loopback_per_ip;
        let finished = self.is_finished();
        let mut live = self.live_peers();
        let mut budget = self.shared.cfg.connects_per_second;
        if finished {
            let non_seeds = self
                .peers
                .values()
                .filter(|p| !p.closing && !(p.base_seen && self.is_seed_peer(p)))
                .count();
            budget = finished_dial_budget(
                self.shared.admission.starving(now, STARVED_WINDOW),
                non_seeds,
                self.shared.cfg.upload_slots,
                budget,
            );
        }
        let filter = self.shared.ip_filter.snapshot();
        while budget > 0 && live < cap {
            let Some(addr) = self.candidates.pop_front() else {
                break;
            };
            if network
                .binding
                .as_ref()
                .is_some_and(|binding| binding.local_addr(addr.is_ipv6(), 0).is_none())
            {
                // Keep candidates of a temporarily unavailable family for the next binding.
                continue;
            }
            // The filter may have been reloaded since the address was queued.
            if filter.is_blocked(addr.ip()) {
                self.shared.ip_filter.note_blocked(1);
                if self.known.get(&addr).is_some_and(|i| !i.active) {
                    self.known.remove(&addr);
                }
                continue;
            }
            let Some(info) = self.known.get_mut(&addr) else {
                continue;
            };
            if info.active || info.is_dead() || info.retry_at().is_some() {
                continue;
            }
            if self.private && !tracker.is_some_and(|id| info.supplied_by(id, info.swarm_id)) {
                continue;
            }
            // Nothing to upload to a seed; look again later (the torrent may want data again).
            if finished && info.known_seed {
                self.known.defer_seed(&addr, now + SEED_RECHECK);
                continue;
            }
            // One connection per IP address: try this one again later, when the peer that
            // holds the address is gone.
            if Self::ip_taken(&self.peers, addr, strict) {
                let at = now + self.shared.cfg.reconnect_backoff;
                self.known.set_retry(&addr, at);
                continue;
            }
            let Some(permit) = self.shared.admission.try_conn() else {
                // The session's connection budget is spent: keep the address for later, and
                // if we are below our fair share, ask torrents above theirs to make room.
                self.candidates.push_front(addr);
                if !finished && live < self.fair_share() {
                    self.shared.admission.report_starved(now);
                }
                break;
            };
            info.active = true;
            budget -= 1;
            live += 1;
            let swarm_id = info.swarm_id;
            let plaintext_only = info.plaintext_only;
            let order = plan_transports(
                self.shared.cfg.utp,
                // Outgoing uTP would bypass a peer proxy.
                network.utp_for(addr).is_some() && self.shared.peer_proxy().is_none(),
                info.transport,
                info.utp_hint,
            );
            self.spawn_peer(
                addr,
                Conn::Outgoing {
                    swarm_id,
                    plaintext_only,
                    order,
                },
                permit,
                None,
            );
        }
    }

    /// The torrent is at its cap and addresses wait: make room by disconnecting one peer
    /// that gives us nothing (at most one per tick).
    fn rotate_for_candidates(&mut self) {
        if self.state != TorrentState::Downloading
            || self.live_peers() < self.shared.cfg.max_peers_per_torrent
        {
            return;
        }
        let waiting = self.candidates.iter().take(16).any(|a| {
            self.known.get(a).is_some_and(|i| !i.active && !i.is_dead())
                && !Self::ip_taken(&self.peers, *a, self.shared.cfg.strict_loopback_per_ip)
        });
        if waiting {
            self.rotate_one();
        }
    }

    fn refresh_tracker_counters(&self) {
        let have_bytes = self.verified_bytes();
        let left = if self.meta.is_some() {
            self.ctx.total_length.saturating_sub(have_bytes)
        } else {
            UNKNOWN_LEFT
        };
        let downloaded = self.ctx.downloaded.load(Ordering::Relaxed);
        let uploaded = self.ctx.uploaded.load(Ordering::Relaxed);
        self.ctl_tx.send_modify(|c| {
            c.left = left;
            c.downloaded = downloaded;
            c.uploaded = uploaded;
        });
    }

    /// Publish the counters before notifying the tracker driver of a newly completed download.
    fn update_control(&mut self) {
        self.refresh_tracker_counters();
        if self.picker.is_complete()
            && !self.paused
            && self.meta.is_some()
            && self.trackers_started
            && !self.tracker_completed
            && let Some(trackers) = self.network.as_ref().and_then(|n| n.trackers.as_ref())
        {
            self.tracker_completed = true;
            trackers.completed(self.ctx.info_hash);
        }
    }

    fn verified_bytes(&self) -> u64 {
        self.ctx.verified_bytes(self.picker.we_have())
    }

    fn publish_tick(&mut self, now: Instant) {
        let down = self.ctx.downloaded.load(Ordering::Relaxed);
        let up = self.ctx.uploaded.load(Ordering::Relaxed);
        self.rates.sample(now, down, up);
        self.note_activity(down, up, resume::unix_now());
        self.publish_snapshot(self.stats_snapshot(now));
    }

    fn note_activity(&mut self, down: u64, up: u64, now: i64) {
        // Independent baselines prevent resets or a saturated sum from hiding a transfer.
        // A reset alone is not activity.
        let active = down > self.last_downloaded || up > self.last_uploaded;
        if up > self.last_uploaded {
            self.seed_last_activity = Some(maintenance::now());
        }
        self.last_downloaded = down;
        self.last_uploaded = up;
        if active {
            self.last_activity = Some(now);
        }
    }

    fn publish(&self) {
        self.publish_snapshot(self.stats_snapshot(maintenance::now()));
    }

    fn publish_snapshot(&self, stats: TorrentStats) {
        let queue = self.queue_snapshot(&stats);
        self.stats_tx.send_replace(stats);
        self.queue_stats.publish(queue);
    }

    fn queue_snapshot(&self, stats: &TorrentStats) -> crate::queue_task::Snap {
        self.queue_stats
            .snapshot(stats, !self.pending_incoming.is_empty())
            .with_generation(self.queue_generation)
            .with_metadata_handoff(self.metadata_handoff)
            .with_seed_base(self.ckpt.base.seeding_secs)
            .with_queue_hold(self.queued)
            .with_seed_admission(self.seed_admission(maintenance::now()))
    }

    fn stats_snapshot(&self, now: Instant) -> TorrentStats {
        let down = self.ctx.downloaded.load(Ordering::Relaxed);
        let up = self.ctx.uploaded.load(Ordering::Relaxed);
        let seeding_clock = self.queue_stats.seeding_clock_at(now);
        let record = self.record_stats_at(now, seeding_clock);
        let mut partials_memory = 0;
        let mut partials_spill = 0;
        for piece in self.pieces.values() {
            match piece {
                PieceState::Mem(_) => partials_memory += 1,
                PieceState::Spill(sp) if !sp.complete && !sp.draining => partials_spill += 1,
                _ => {}
            }
        }
        let (write_calls, write_call_bytes) = self
            .bound
            .as_ref()
            .map_or((0, 0), |bound| bound.storage.write_counts());
        let (mut peers, mut seeds, mut sending, mut getting) = (0, 0, 0, 0);
        let mut withdrawn_on_disconnect = false;
        for p in self.peers.values().filter(|p| p.connected) {
            peers += 1;
            seeds += usize::from(!p.closing && p.has_every_piece());
            sending += usize::from(p.rate.down > 0);
            getting += usize::from(p.rate.up > 0);
            withdrawn_on_disconnect |= p.closing && p.registered && !p.availability_withdrawn;
        }
        TorrentStats {
            state: if self.user_paused && self.state != TorrentState::Error {
                TorrentState::Paused
            } else {
                self.state
            },
            verification: self.verification_state(),
            pieces_have: self.picker.we_have().count_ones(),
            pieces_total: self.ctx.num_pieces,
            pieces_remaining: self.picker.remaining_count(),
            verified_bytes: self.verified_bytes(),
            total_bytes: self.ctx.total_length,
            wanted_bytes: self.wanted_bytes,
            wanted_verified_bytes: self.wanted_bytes - self.wanted_left,
            // A state change can race the disconnects of peers closed in bulk.
            desired_available: if withdrawn_on_disconnect {
                0
            } else {
                self.desired_available()
            },
            seeding_goal_reached: self.seeding_goal_reached && self.user_paused,
            downloaded: down,
            uploaded: up,
            download_rate: self.rates.down.bytes_per_second(),
            upload_rate: self.rates.up.bytes_per_second(),
            peers,
            seeds,
            peers_sending_to_us: sending,
            peers_getting_from_us: getting,
            unchoked_by_remote: self
                .peers
                .values()
                .filter(|p| p.connected && p.remote_unchoked)
                .count(),
            requests_outstanding: self
                .peers
                .values()
                .filter(|p| p.connected)
                .map(|p| p.outstanding.load(Ordering::Relaxed))
                .sum(),
            peers_encrypted: self
                .peers
                .values()
                .filter(|p| p.connected && p.encrypted)
                .count(),
            peers_plaintext: self
                .peers
                .values()
                .filter(|p| p.connected && !p.encrypted)
                .count(),
            connecting: self.peers.values().filter(|p| !p.connected).count(),
            candidates: self.candidates.len(),
            known_peers: self.known.known_count(),
            hash_failures: self.hash_failures,
            pieces_admitted_memory: self.pieces_admitted_memory,
            pieces_spilled: self.pieces_spilled,
            spill_readback_bytes: self.spill_readback_bytes,
            partials_memory,
            partials_spill,
            write_jobs: self.write_jobs,
            write_bytes: self.write_bytes,
            write_calls: self.write_calls_before_move + write_calls,
            write_call_bytes: self.write_call_bytes_before_move + write_call_bytes,
            wasted_bytes: self.wasted + self.ctx.unrequested.load(Ordering::Relaxed),
            pieces_resumed: self.pieces_resumed,
            pieces_rechecked: self.pieces_rechecked,
            // The scan cursor includes submitted checks and trusted/skipped decisions.
            // Only checks still in flight have not reached a verdict.
            pieces_checked: if self.recheck_drain {
                // Cancellation clears in-flight accounting before the next scan starts.
                // Its abandoned cursor is not progress in the requested recheck.
                0
            } else {
                self.check_next.saturating_sub(self.check_in_flight as u32)
            },
            pieces_check_total: if self.state == TorrentState::Checking {
                self.ctx.num_pieces
            } else {
                0
            },
            symlinks_created: self.links.created,
            symlinks_skipped: self.links.skipped,
            symlink_errors: self.links.errors,
            read_bytes_peak: self.reads.peak() as u64,
            dht_peers: self.dht_peers,
            peers_utp: self
                .peers
                .values()
                .filter(|p| p.connected && p.transport == TransportKind::Utp)
                .count(),
            peers_tcp: self
                .peers
                .values()
                .filter(|p| p.connected && p.transport == TransportKind::Tcp)
                .count(),
            transport_fallbacks: self.transport_fallbacks,
            webseeds_active: self.web.active(),
            webseed_downloaded: self.ctx.webseed_downloaded.load(Ordering::Relaxed),
            error: self.error.clone(),
            waiting_for_storage: self.storage_lost.is_some(),
            invalid_file_index: self.invalid_file_index,
            durable: self.durable,
            moving: self.mv.is_some(),
            queued: self.queued && !self.user_paused && !self.is_finished(),
            total_uploaded: record.uploaded,
            total_downloaded: record.downloaded,
            active_secs: record.active_secs,
            seeding_secs: record.seeding_secs,
            downloading_clock: self.ckpt.downloading_clock(),
            seeding_clock: seeding_clock.with_base(self.ckpt.base.seeding_secs),
            added_at: record.added_at,
            completed_at: record.completed_at,
            last_activity: self.last_activity,
            sequential: self.sequential,
            streaming: self.stream.is_some() || self.deferred_window.is_some(),
        }
    }

    // ---- resume checkpoints -------------------------------------------------------------

    /// Every `checkpoint_interval`, a torrent with unrecorded progress writes its record.
    fn checkpoint_tick(&mut self, now: Instant) {
        if self.checkpoint_deadline(now).is_some_and(|at| at <= now) {
            self.dispatch_checkpoint(now);
        }
    }

    /// Starts one checkpoint unless one is running or the torrent is not in a state worth
    /// recording (still checking, failed, or without metadata).
    fn dispatch_checkpoint(&mut self, now: Instant) {
        if !self.can_checkpoint() {
            return;
        }
        if self.ckpt.restored_evidence && self.pieces_rechecked == 0 {
            self.ckpt
                .startup_progress
                .get_or_insert_with(shutdown::Progress::new);
        }
        if !self.reserve_checkpoint_continuation() {
            self.disk_stall.checkpoint.get_or_insert(now);
            return;
        }
        let io = self.ctx.io.clone();
        let Some(job) = self.checkpoint_job(now, move |result| {
            let _ = io.send(IoEvent::Checkpointed(result));
        }) else {
            return;
        };
        self.ckpt.in_flight = true;
        self.disk_stall.checkpoint.get_or_insert(now);
        self.ckpt.dirty = false;
        self.ckpt.urgent = false;
        self.ckpt.last = now;
        self.submit_checkpoint_job(job);
    }

    fn submit_checkpoint_job(&mut self, job: CheckpointJob) {
        if let Some(reservation) = job.startup {
            let DiskJob::Flush { storage, on_done } = job.flush else {
                unreachable!("checkpoint must begin with a payload flush");
            };
            let progress = self.ckpt.startup_progress.clone();
            if let Some(progress) = &progress {
                progress.enter(shutdown::Phase::Queued);
            }
            reservation.submit(move || {
                if let Some(progress) = &progress {
                    progress.enter(shutdown::Phase::Flush);
                }
                // Every captured have-bit/partial block already has a completed
                // write. Flush those writes before inspecting or publishing the
                // record, without queueing behind unrelated payload verification.
                // The guarded storage and reservation live through the callback.
                on_done(storage.flush());
            });
        } else {
            self.submit_disk(job.flush);
        }
    }

    /// Admission precedes snapshot capture and flush submission. Waiting holds only
    /// a lane and mailbox sender, so commands and queue activation keep progressing.
    fn reserve_checkpoint_continuation(&mut self) -> bool {
        use resume::checkpoint_executor::Class;
        if !self.ckpt.restored_evidence
            || self.pieces_rechecked != 0
            || self.ckpt.continuation.is_some()
        {
            return true;
        }
        let admission = self
            .shared
            .startup_checkpoints
            .admission(Class::for_layout(self.ctx.storage.layout()));
        match admission.try_reserve() {
            Ok(reservation) => {
                self.ckpt.continuation = Some(reservation);
                true
            }
            Err(tokio::sync::TryAcquireError::NoPermits) => {
                self.ckpt.continuation_generation =
                    self.ckpt.continuation_generation.wrapping_add(1);
                let generation = self.ckpt.continuation_generation;
                let io = self.ctx.io.clone();
                self.ckpt.continuation_wait = Some(tokio::spawn(async move {
                    tokio::select! {
                        result = admission.reserve() => {
                            let _ = io.send(IoEvent::CheckpointCapacity { generation, result });
                        }
                        () = io.closed() => {}
                    }
                }));
                false
            }
            Err(tokio::sync::TryAcquireError::Closed) => {
                // Session teardown can close continuation admission before an actor
                // has stopped. Its ordinary disk checkpoint remains a valid fallback.
                self.ckpt.restored_evidence = false;
                self.ckpt.startup_progress = None;
                true
            }
        }
    }

    fn on_checkpoint_capacity(
        &mut self,
        generation: u64,
        result: io::Result<resume::checkpoint_executor::Reservation>,
    ) {
        if generation != self.ckpt.continuation_generation {
            return;
        }
        self.ckpt.continuation_wait = None;
        match result {
            Ok(reservation) if self.can_checkpoint() => {
                self.ckpt.continuation = Some(reservation);
                self.dispatch_checkpoint(maintenance::now());
            }
            Ok(_) => {
                self.disk_stall.checkpoint = None;
                self.ckpt.startup_progress = None;
            }
            Err(error) => {
                warn!(%error, "startup checkpoint capacity wait failed");
                self.disk_stall.checkpoint = None;
                self.ckpt.startup_progress = None;
                self.ckpt.restored_evidence = false;
                self.ckpt.dirty = true;
            }
        }
    }

    fn on_checkpointed(&mut self, result: Result<(), resume::CheckpointError>) {
        self.ckpt.in_flight = false;
        self.disk_stall.checkpoint = None;
        if let Some(progress) = self.ckpt.startup_progress.take() {
            progress.report_startup(
                self.ctx.info_hash,
                if result.is_ok() { "finished" } else { "failed" },
            );
        }
        if let Err(error) = result {
            self.ckpt.dirty = true;
            self.move_record_failed();
            self.checkpoint_storage_loss(error);
        }
    }

    fn checkpoint_storage_loss(&mut self, error: resume::CheckpointError) {
        if let resume::CheckpointError::Payload(e) = error
            && !self.apply_storage_decision(&e)
        {
            if e.transient {
                self.fd_backoff();
            } else if (!e.parts_store || self.parts_writeback_failed()) && !self.recheck_drain {
                // A sticky sidecar failure must not disappear behind an endlessly retrying
                // checkpoint. Make it a recoverable local-file error so recheck can revalidate.
                self.fail_payload_file(format!("cannot checkpoint payload: {e}"));
            }
        }
    }

    fn reopening_for_recheck(&self) -> bool {
        self.recheck_invalidating && !self.recheck_storage_fresh
    }

    async fn stop_checkpoint(
        &mut self,
        stopped_at: Instant,
        io_rx: &mut mpsc::UnboundedReceiver<IoEvent>,
    ) -> io::Result<()> {
        // No snapshot or flush exists for a capacity-only waiter. The final job
        // uses the ordinary disk path and must not wait behind startup admission.
        if self.ckpt.continuation_wait.is_some() {
            self.disk_stall.checkpoint = None;
        }
        self.ckpt.cancel_continuation_wait();
        let had_checkpoint = self.ckpt.in_flight;
        if (had_checkpoint || self.flush_pending.is_some() || self.reopening_for_recheck())
            && self.storage_lost.is_none()
        {
            // A worker may have detected a lost binding even if a later flush would succeed.
            // Observe replies for this storage before deciding whether to write the record.
            let pending = async {
                let mut retry = tokio::time::interval(Duration::from_millis(20));
                while self.storage_lost.is_none()
                    && (self.ckpt.in_flight
                        || self.flush_pending.is_some()
                        || self.reopening_for_recheck())
                {
                    tokio::select! {
                        event = io_rx.recv() => match event {
                            Some(IoEvent::Checkpointed(result)) => self.on_checkpointed(result),
                            Some(IoEvent::MoveResumeInvalidated { result, sequential }) => {
                                self.on_move_resume_invalidated(result, sequential);
                            }
                            Some(IoEvent::CompleteSynced { storage_generation, error }) => {
                                self.on_complete_synced(storage_generation, error, true);
                            }
                            Some(IoEvent::DiskStallProbed { probe, storage_generation, error }) => {
                                self.on_disk_stall_probed(probe, storage_generation, error);
                            }
                            Some(IoEvent::RecheckStorage(result)) => {
                                self.recheck_invalidating = false;
                                if let Err(error) = result {
                                    self.apply_storage_decision(&error);
                                }
                            }
                            None => break,
                            _ => {}
                        },
                        _ = retry.tick(), if !self.pending_disk.is_empty() => self.retry_disk_jobs(),
                    }
                }
            };
            if tokio::time::timeout(Duration::from_secs(30), pending)
                .await
                .is_err()
            {
                warn!(info_hash = %self.ctx.info_hash, queued_jobs = self.shared.disk.queued(),
                    "pending durability work did not finish in time at shutdown");
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "pending durability work timed out",
                ));
            }
        }
        if self.storage_lost.is_some() {
            return Ok(());
        }

        // The last checkpoint captures the have-set, syncs data, and writes the record.
        // If there is no record to write, still flush the storage.
        let progress = shutdown::Progress::new();
        // Historical traffic alone does not make an already saved record dirty.
        // Compare after draining pending work, so newly observed counters are included.
        let stats_changed = self
            .record_stats_at(stopped_at, self.queue_stats.seeding_clock_at(stopped_at))
            != self.ckpt.recorded_stats;
        let final_record =
            self.can_write_checkpoint() && (self.ckpt.dirty || had_checkpoint || stats_changed);
        let record_job = if final_record {
            let (tx, record_rx) = oneshot::channel();
            let job = self.checkpoint_job_observed(
                stopped_at,
                Some(Arc::clone(&progress)),
                !self.ckpt.dirty && !had_checkpoint,
                move |result| {
                    let _ = tx.send(result);
                },
            );
            job.map(|job| (job, record_rx))
        } else {
            None
        };
        let (mut job, result) = record_job.unwrap_or_else(|| {
            let (tx, rx) = oneshot::channel();
            let payload = self.ctx.disk_payload();
            let progress = Arc::clone(&progress);
            (
                DiskJob::Flush {
                    storage: Arc::clone(&self.ctx.storage),
                    on_done: Box::new(move |result| {
                        let result = result.map_err(|e| {
                            resume::CheckpointError::Payload(payload.error(
                                "sync at shutdown",
                                None,
                                &e,
                                true,
                            ))
                        });
                        progress.enter(shutdown::Phase::Done);
                        let _ = tx.send(result);
                    }),
                },
                rx,
            )
        });
        // A busy or hung disk must not hang shutdown.
        for _ in 0..250 {
            progress.enter(shutdown::Phase::Queued);
            let worker_progress = Arc::clone(&progress);
            match self.shared.disk.try_submit_observed(job, move || {
                worker_progress.enter(shutdown::Phase::Flush);
            }) {
                Ok(()) => {
                    let (result, outcome) =
                        match tokio::time::timeout(Duration::from_secs(30), result).await {
                            Ok(Ok(Ok(()))) => (Ok(()), "finished"),
                            Ok(Ok(Err(resume::CheckpointError::Record(error)))) => {
                                (Err(error), "record_failed")
                            }
                            Ok(Ok(Err(error))) => {
                                self.checkpoint_storage_loss(error);
                                (Ok(()), "payload_failed")
                            }
                            Ok(Err(_)) => (
                                Err(io::Error::other(
                                    "final checkpoint worker dropped its reply",
                                )),
                                "worker_dropped",
                            ),
                            Err(_) => (
                                Err(io::Error::new(
                                    io::ErrorKind::TimedOut,
                                    "final checkpoint timed out",
                                )),
                                "timed_out",
                            ),
                        };
                    progress.report(self.ctx.info_hash, self.shared.disk.queued(), outcome);
                    return result;
                }
                Err(nt_storage::DiskQueueFull(j)) => {
                    progress.enter(shutdown::Phase::Capacity);
                    job = j;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
        progress.report(self.ctx.info_hash, self.shared.disk.queued(), "queue_full");
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "final checkpoint could not enter the disk queue",
        ))
    }

    fn can_checkpoint(&self) -> bool {
        !self.ckpt.in_flight
            && self.ckpt.continuation_wait.is_none()
            && !self.move_io_busy()
            && self.removal.is_none()
            && !self.fd_starved(maintenance::now())
            && self.can_write_checkpoint()
    }

    fn can_write_checkpoint(&self) -> bool {
        self.ckpt.dir.is_some()
            && self.meta.is_some()
            && !self.lengths_pending
            && (!self.picker.is_complete() || self.lengths_ok)
            && matches!(
                self.state,
                TorrentState::Downloading | TorrentState::Seeding | TorrentState::Finished
            )
    }

    fn checkpoint_deadline(&self, now: Instant) -> Option<Instant> {
        if !self.ckpt.dirty || !self.can_checkpoint() {
            return None;
        }
        if self.ckpt.urgent {
            Some(now)
        } else {
            self.ckpt.last.checked_add(self.ckpt.interval)
        }
    }

    /// The counters a resume record written now carries.
    fn record_stats(&self) -> nt_resume::Stats {
        let now = maintenance::now();
        self.record_stats_at(now, self.queue_stats.seeding_clock_at(now))
    }

    fn record_stats_at(&self, now: Instant, seeding_clock: TransferClock) -> nt_resume::Stats {
        let downloading = self.ckpt.downloading.elapsed_at(now).as_secs();
        let seeding = seeding_clock.elapsed_at(now).as_secs();
        self.ckpt.base.saturating_add_counters(
            self.ctx.uploaded.load(Ordering::Relaxed),
            self.ctx.downloaded.load(Ordering::Relaxed),
            downloading.saturating_add(seeding),
            seeding,
        )
    }

    /// The disk job of one checkpoint. The have-set is captured here, on the actor, before
    /// the job exists: every piece in it was verified after its data was written, so the sync
    /// the job starts with covers all of them. Pieces verified while the job runs are not in
    /// the record. Only after the sync succeeds does the same job inspect the files (or
    /// retain matching checkpoint evidence after restore or at shutdown) and write the
    /// record atomically. The bounded startup executor runs both the flush and record work.
    fn checkpoint_job(
        &mut self,
        now: Instant,
        done: impl FnOnce(Result<(), resume::CheckpointError>) + Send + 'static,
    ) -> Option<CheckpointJob> {
        let startup = if self.ckpt.restored_evidence && self.pieces_rechecked == 0 {
            Some(self.ckpt.continuation.take().or_else(|| {
                self.shared
                    .startup_checkpoints
                    .admission(resume::checkpoint_executor::Class::for_layout(
                        self.ctx.storage.layout(),
                    ))
                    .try_reserve()
                    .ok()
            })?)
        } else {
            None
        };
        let flush =
            self.checkpoint_job_observed(now, self.ckpt.startup_progress.clone(), false, done)?;
        Some(CheckpointJob { flush, startup })
    }

    fn checkpoint_job_observed(
        &mut self,
        now: Instant,
        progress: Option<Arc<shutdown::Progress>>,
        stats_only: bool,
        done: impl FnOnce(Result<(), resume::CheckpointError>) + Send + 'static,
    ) -> Option<DiskJob> {
        let dir = self.ckpt.dir.clone()?;
        let meta = self.meta.as_ref()?;
        let startup = self.ckpt.restored_evidence && self.pieces_rechecked == 0;
        self.ckpt.restored_evidence = false;
        let stats_only = stats_only || startup;
        let completion = resume::checkpoint_executor::Completion::new(done);
        let write = self.ckpt.next_write();
        let stats = self.record_stats_at(now, self.queue_stats.seeding_clock_at(now));
        self.ckpt.recorded_stats = stats.clone();
        let snapshot = Snapshot {
            info_hash: meta.info_hash,
            save_path: resume::absolute(&self.save_dir),
            save_volume: self.save_volume.clone(),
            have: self.picker.we_have().clone(),
            hybrid_verified: self.hybrid_verified,
            bans: self.banned.snapshot(),
            stats,
            partial: self.partial_snapshot(),
            paused: self.user_paused,
            file_priorities: self.priority_bytes(),
            sequential: self.sequential,
        };
        #[cfg(test)]
        let checkpoint_hash = snapshot.info_hash.wire_id();
        let storage = Arc::clone(&self.ctx.storage);
        let payload = self.ctx.disk_payload();
        let warned = Arc::clone(&self.ckpt.unreadable_warned);
        let stat = Arc::clone(&self.ctx.stat);
        let selection = self.select.selection.clone();
        Some(DiskJob::Flush {
            storage,
            on_done: Box::new(move |synced| {
                let finish = move || {
                    let result = match synced {
                        Ok(()) => {
                            if let Some(progress) = &progress {
                                progress.enter(shutdown::Phase::Inspect);
                            }
                            // Have-bits for diverted slices describe the parts store. A
                            // present real file must be checked if restart reads it instead.
                            let stat: resume::StatFn =
                                match selection.and_then(|s| s.diverted_files()) {
                                    Some(diverted) => Arc::new(move |file| {
                                        if diverted.get(file) == Some(&true) {
                                            Ok(None)
                                        } else {
                                            stat(file)
                                        }
                                    }),
                                    None => stat,
                                };
                            let prepare = || {
                                if stats_only
                                    && let Some(record) = resume::prepare_stats_checkpoint(
                                        &dir,
                                        payload.storage.layout(),
                                        &snapshot,
                                        payload.check.as_deref(),
                                    )?
                                {
                                    return Ok(record);
                                }
                                resume::prepare_checkpoint(
                                    &stat,
                                    payload.storage.layout(),
                                    snapshot,
                                    &warned,
                                    payload.check.as_deref(),
                                )
                            };
                            prepare().and_then(|record| {
                                #[cfg(test)]
                                write_gate::pass(
                                    write_gate::Point::CheckpointPrepared,
                                    checkpoint_hash,
                                );
                                if let Some(progress) = &progress {
                                    progress.enter(shutdown::Phase::Record);
                                }
                                write
                                    .commit(|| record.write(&dir, &warned))
                                    .map_err(resume::CheckpointError::Record)
                            })
                        }
                        Err(e) => {
                            warn!(error = %e, "syncing data failed; no resume record written");
                            Err(resume::CheckpointError::Payload(payload.error(
                                "checkpoint flush",
                                None,
                                &e,
                                true,
                            )))
                        }
                    };
                    if let Err(resume::CheckpointError::Record(e)) = &result
                        && !warned.load(Ordering::Relaxed)
                    {
                        warn!(error = %e, "writing the resume record failed");
                    }
                    if let Some(progress) = &progress {
                        progress.enter(shutdown::Phase::Done);
                    }
                    completion.finish(result);
                };
                finish();
            }),
        })
    }

    /// Block maps of the write-through pieces for a checkpoint: only blocks whose write had
    /// completed when this runs (the sync the checkpoint starts with covers them, the same
    /// rule as for verified pieces), and that the picker still holds. Never in-memory pieces,
    /// pieces being hashed or failed, abandoned attempts or parole retries.
    fn partial_snapshot(&self) -> BTreeMap<PieceIndex, Bitfield> {
        let mut out = BTreeMap::new();
        for (&piece, state) in &self.pieces {
            if out.len() >= MAX_RECORDED_PARTIALS {
                break;
            }
            let PieceState::Spill(sp) = state else {
                continue;
            };
            if sp.draining || sp.failed || sp.hashing || sp.complete {
                continue;
            }
            let index = PieceIndex(piece);
            let Some(landed) = &sp.landed else {
                continue;
            };
            if self.picker.have(index) || self.picker.parole_suspects(index).is_some() {
                continue;
            }
            let Some(received) = self.picker.partial_blocks(index) else {
                continue;
            };
            if received.len() != landed.len() {
                continue;
            }
            let mut bits = Bitfield::new(landed.len());
            for i in landed.iter_ones().filter(|&i| received.get(i)) {
                bits.set(i);
            }
            if !bits.none() && !bits.is_full() {
                out.insert(index, bits);
            }
        }
        out
    }

    /// Hands the block maps of the resume record to the picker once the initial check is
    /// done (pieces the check found complete are skipped). A restored piece continues as a
    /// write-through piece: after the missing blocks land, the complete piece is checked in
    /// bounded ranges. Restored blocks have no sender and cannot be attributed to a peer.
    fn restore_partials(&mut self) {
        let maps = std::mem::take(&mut self.restored_partial);
        let mut restored = 0u32;
        for (index, bits) in maps {
            let piece = index.0;
            let plen = self.ctx.piece_len(piece);
            if plen == 0
                || bits.len() != nt_core::blocks_in_piece(plen)
                || self.picker.have(index)
                || self.pieces.contains_key(&piece)
            {
                continue;
            }
            if let Err(e) = self.picker.restore_partial(index, &bits) {
                debug!(piece, error = %e, "skipping a saved partial piece");
                continue;
            }
            self.pieces
                .insert(piece, PieceState::Spill(SpillPiece::restored(bits)));
            self.pieces_spilled += 1;
            restored += 1;
        }
        if restored > 0 {
            info!(restored, "partial pieces restored");
        }
    }

    /// A magnet torrent: look for the `info` dictionary an earlier run saved.
    fn start_saved_metadata(&mut self) {
        let Some(dir) = self.ckpt.dir.clone() else {
            return;
        };
        let wire_id = self.ctx.info_hash;
        let swarm = self.swarm_hash;
        let max = self.shared.cfg.max_metadata_size;
        let io = self.ctx.io.clone();
        let captured = self.pending_magnet_added_at.take();
        tokio::task::spawn_blocking(move || {
            let saved = resume::load_info(&dir, wire_id, swarm, max);
            let added_at = captured.and_then(|captured| {
                let hash = saved
                    .info
                    .as_ref()
                    .filter(|(_, sha1, sha256)| {
                        nt_wire::ut_metadata::MetadataHash::All(swarm)
                            .matches_digests(*sha1, *sha256)
                    })
                    .and_then(|(info, sha1, sha256)| info_hash_variant(info, *sha1, *sha256))
                    .unwrap_or(swarm);
                nt_resume::load(&dir, hash)
                    .ok()
                    .flatten()
                    .map_or(Some(captured), |data| data.stats.added_at)
            });
            // Only sent when it matters, so the usual cache check stays one event.
            if saved.private || saved.unknown {
                let _ = io.send(IoEvent::SavedPrivacy {
                    private: saved.private,
                    unknown: saved.unknown,
                });
            }
            let _ = io.send(IoEvent::SavedMetadata {
                info: saved.info,
                added_at,
            });
        });
    }
}

/// Records a leaf hash in the verifier collecting `piece`, unless it belongs to an earlier
/// verifier generation (the piece was dropped and restarted since the block was hashed).
/// Returns whether it was recorded.
fn record_leaf(
    leaves: &mut HashMap<u32, (u64, PieceVerifier)>,
    piece: u32,
    generation: u64,
    block: u32,
    out: HashOutput,
) -> bool {
    match (leaves.get_mut(&piece), out) {
        (Some((g, v)), HashOutput::Sha256(hash)) if *g == generation => {
            let _ = v.record(block, hash);
            true
        }
        _ => false,
    }
}

/// Dials a finished torrent may start this tick: none while downloads are starved, at most
/// `FINISHED_DIALS_PER_TICK`, and only up to twice the upload slots in peers that can take data.
fn finished_dial_budget(
    starving: bool,
    non_seed_peers: usize,
    upload_slots: usize,
    connects_per_second: usize,
) -> usize {
    if starving {
        return 0;
    }
    (2 * upload_slots)
        .saturating_sub(non_seed_peers)
        .min(connects_per_second.min(FINISHED_DIALS_PER_TICK))
}

#[cfg(test)]
mod finished_dial_tests {
    use super::*;

    #[test]
    fn no_dials_while_downloads_are_starved() {
        assert_eq!(finished_dial_budget(true, 0, 8, 30), 0);
        assert_eq!(
            finished_dial_budget(false, 0, 8, 30),
            FINISHED_DIALS_PER_TICK
        );
    }

    #[test]
    fn stops_at_twice_the_upload_slots() {
        assert_eq!(finished_dial_budget(false, 14, 8, 30), 2);
        assert_eq!(finished_dial_budget(false, 16, 8, 30), 0);
        assert_eq!(finished_dial_budget(false, 40, 8, 30), 0);
        assert_eq!(finished_dial_budget(false, 0, 8, 3), 3);
    }
}

#[cfg(test)]
mod leaf_tests {
    #![allow(clippy::unwrap_used)]

    use std::collections::HashMap;

    use nt_core::Id32;
    use nt_hash::HashOutput;
    use nt_hash::v2::{FileVerifier, PieceVerifier};

    use super::record_leaf;

    #[test]
    fn stale_generation_leaf_is_ignored() {
        let root = Id32([7; 32]);
        let piece = FileVerifier::from_verified_layer(32768, 32768, Some(root), None)
            .unwrap()
            .piece(0)
            .unwrap();
        let mut leaves = HashMap::new();
        leaves.insert(3u32, (5u64, PieceVerifier::new(piece)));
        let digest = HashOutput::Sha256(Id32([1; 32]));

        // An older generation, an unknown piece and a non-SHA-256 output change nothing.
        assert!(!record_leaf(&mut leaves, 3, 4, 0, digest));
        assert!(!record_leaf(&mut leaves, 9, 5, 0, digest));
        assert!(!record_leaf(
            &mut leaves,
            3,
            5,
            0,
            HashOutput::Sha1(nt_core::Id20([1; 20]))
        ));
        assert!(leaves[&3].1.finish(None).is_err());
        assert!(!leaves[&3].1.is_complete());

        // The current generation records both blocks.
        assert!(record_leaf(&mut leaves, 3, 5, 0, digest));
        assert!(!leaves[&3].1.is_complete());
        assert!(record_leaf(&mut leaves, 3, 5, 1, digest));
        assert!(leaves[&3].1.is_complete());
    }
}

/// Bytes the initial check may hold in reads. Read + SHA-1 needs about four pieces in flight
/// to keep the disk and the hashers busy (2.3 / 4.4 / 5.6 GB/s for 1 / 2 / 4 pieces of 4 MiB,
/// #127), so: half the store buffer, or four pieces if that is more, but never more than three
/// quarters of it, so downloads and uploads keep headroom.
fn check_cap(store: usize, piece_length: u32) -> usize {
    let four_pieces = (piece_length as usize).saturating_mul(4);
    (store / 2).max(four_pieces).min(store / 4 * 3)
}

#[cfg(test)]
mod check_cap_tests {
    use super::check_cap;

    const MIB: usize = 1 << 20;

    #[test]
    fn four_pieces_within_half_to_three_quarters_of_the_store() {
        // Small pieces: half the store.
        assert_eq!(check_cap(32 * MIB, 256 * 1024), 16 * MIB);
        assert_eq!(check_cap(32 * MIB, 4 * MIB as u32), 16 * MIB);
        // Larger pieces: four of them, up to three quarters.
        assert_eq!(check_cap(64 * MIB, 8 * MIB as u32), 32 * MIB);
        assert_eq!(check_cap(32 * MIB, 6 * MIB as u32), 24 * MIB);
        assert_eq!(check_cap(32 * MIB, 16 * MIB as u32), 24 * MIB);
        assert_eq!(check_cap(256 * MIB, 16 * MIB as u32), 128 * MIB);
        // Never more than three quarters, even for huge pieces.
        assert_eq!(check_cap(32 * MIB, u32::MAX), 24 * MIB);
    }
}

#[cfg(test)]
mod ban_tests {
    use super::BanKey;

    #[test]
    fn remote_ban_covers_every_port() {
        let a: std::net::SocketAddr = "203.0.113.7:6881".parse().unwrap();
        let b: std::net::SocketAddr = "203.0.113.7:51234".parse().unwrap();
        let mapped: std::net::SocketAddr = "[::ffff:203.0.113.7]:40000".parse().unwrap();
        assert_eq!(BanKey::of(a), BanKey::of(b));
        assert_eq!(BanKey::of(a), BanKey::of(mapped));
    }

    #[test]
    fn loopback_ban_is_per_port() {
        let a: std::net::SocketAddr = "127.0.0.1:7001".parse().unwrap();
        let b: std::net::SocketAddr = "127.0.0.1:7002".parse().unwrap();
        assert_ne!(BanKey::of(a), BanKey::of(b));
    }
}

#[cfg(test)]
mod write_order_tests {
    #![allow(clippy::unwrap_used)]

    use bytes::Bytes;
    use nt_core::{BLOCK_SIZE, BlockRef, PieceIndex};
    use nt_picker::{BlockOutcome, PeerKey, Picker};

    use super::{SpillPiece, SpillStep, zero_pad_ranges};

    fn blk(i: u32) -> BlockRef {
        BlockRef {
            piece: PieceIndex(0),
            offset: i * BLOCK_SIZE,
            len: BLOCK_SIZE,
        }
    }

    /// Mirrors the actor: claim in the picker, queue only an accepted block.
    fn claim(picker: &mut Picker, sp: &mut SpillPiece, peer: u32, b: BlockRef) -> BlockOutcome {
        let out = picker.on_block_received_from(PeerKey(peer), b).outcome;
        match out {
            BlockOutcome::Ignored => {}
            BlockOutcome::Accepted => sp.queued(false),
            BlockOutcome::PieceComplete(_) => sp.queued(true),
        }
        out
    }

    #[test]
    fn duplicate_endgame_block_is_dropped_and_hash_read_waits_for_every_write() {
        let mut picker = Picker::new(1, 2 * BLOCK_SIZE, u64::from(2 * BLOCK_SIZE));
        let mut sp = SpillPiece::default();

        assert_eq!(
            claim(&mut picker, &mut sp, 1, blk(1)),
            BlockOutcome::Accepted
        );
        assert_eq!(
            claim(&mut picker, &mut sp, 1, blk(0)),
            BlockOutcome::PieceComplete(PieceIndex(0))
        );
        // The endgame twin of block 0 arrives from another peer while both writes are still
        // on their disk threads: refused before any write exists.
        assert_eq!(
            claim(&mut picker, &mut sp, 2, blk(0)),
            BlockOutcome::Ignored
        );
        assert_eq!(sp.pending, 2);

        // The writes land in the opposite order; only the last one releases the hash read.
        assert_eq!(sp.written(1, true), SpillStep::Wait);
        assert_eq!(sp.written(1, true), SpillStep::Read);
        // A late duplicate after the read started is refused as well.
        assert_eq!(
            claim(&mut picker, &mut sp, 2, blk(1)),
            BlockOutcome::Ignored
        );
        assert_eq!(sp.pending, 0);
        assert_eq!(sp.step(), SpillStep::Wait, "the read starts only once");
    }

    #[test]
    fn failed_write_resets_the_piece_once_all_writes_landed() {
        let mut sp = SpillPiece::default();
        sp.queued(false);
        sp.queued(true);
        assert_eq!(sp.written(1, false), SpillStep::Wait);
        assert_eq!(sp.written(1, true), SpillStep::Reset);
    }

    #[test]
    fn abandoned_attempt_drains_before_the_piece_is_reused() {
        let mut sp = SpillPiece::default();
        sp.queued(false);
        sp.draining = true;
        assert_eq!(sp.step(), SpillStep::Wait);
        assert_eq!(sp.written(1, true), SpillStep::Forget);
    }

    #[test]
    fn pad_bytes_are_zeroed_before_hashing() {
        let b0 = Bytes::from(vec![1u8; BLOCK_SIZE as usize]);
        let b1 = Bytes::from(vec![2u8; BLOCK_SIZE as usize]);
        // Pad range spans the end of block 0 and the start of block 1.
        let pads = [(BLOCK_SIZE - 4, 8)];
        let out = zero_pad_ranges(&[b0.clone(), b1.clone()], &pads);
        assert_eq!(
            &out[0][..BLOCK_SIZE as usize - 4],
            &b0[..BLOCK_SIZE as usize - 4]
        );
        assert!(out[0][BLOCK_SIZE as usize - 4..].iter().all(|&x| x == 0));
        assert!(out[1][..4].iter().all(|&x| x == 0));
        assert_eq!(&out[1][4..], &b1[4..]);

        // Already-zero pads and untouched blocks are shared, not copied.
        let z = Bytes::from(vec![0u8; BLOCK_SIZE as usize]);
        let out = zero_pad_ranges(&[z.clone(), b1.clone()], &[(0, 16)]);
        assert_eq!(out[0].as_ptr(), z.as_ptr());
        assert_eq!(out[1].as_ptr(), b1.as_ptr());
    }
}

/// Test seam: holds the `VerifyLengths` result of one torrent on the disk thread until the
/// test opens the gate, so a recheck can be requested while the result is in flight.
#[cfg(test)]
pub(crate) mod lengths_gate {
    use std::sync::{Arc, Condvar, Mutex, PoisonError};

    use nt_core::Id20;

    #[derive(Default)]
    pub(crate) struct Gate {
        /// (jobs that reached the gate, open)
        state: Mutex<(u32, bool)>,
        cv: Condvar,
    }

    impl Gate {
        pub(crate) fn entered(&self) -> u32 {
            self.state.lock().unwrap_or_else(PoisonError::into_inner).0
        }

        pub(crate) fn open(&self) {
            self.state.lock().unwrap_or_else(PoisonError::into_inner).1 = true;
            self.cv.notify_all();
        }

        /// Counts the caller in and blocks it until the gate is open.
        pub(crate) fn enter(&self) {
            let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            st.0 += 1;
            while !st.1 {
                st = self.cv.wait(st).unwrap_or_else(PoisonError::into_inner);
            }
        }
    }

    static GATES: Mutex<Vec<(Id20, Arc<Gate>)>> = Mutex::new(Vec::new());

    pub(crate) fn install(ih: Id20) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        GATES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((ih, Arc::clone(&gate)));
        gate
    }

    pub(super) fn pass(ih: Id20) {
        let gate = GATES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .find(|(i, _)| *i == ih)
            .map(|(_, g)| Arc::clone(g));
        let Some(gate) = gate else {
            return;
        };
        let mut st = gate.state.lock().unwrap_or_else(PoisonError::into_inner);
        st.0 += 1;
        while !st.1 {
            st = gate.cv.wait(st).unwrap_or_else(PoisonError::into_inner);
        }
    }
}

/// Test seam: holds a blocking step for one torrent until the test opens the gate.
#[cfg(test)]
pub(crate) mod write_gate {
    use std::sync::{Arc, Mutex, PoisonError};

    use nt_core::Id20;

    pub(crate) use super::lengths_gate::Gate;

    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Point {
        Links,
        Invalidate,
        BoundRoot,
        LegacyPayload,
        RecordBinding,
        CheckpointPrepared,
    }

    static GATES: Mutex<Vec<(Point, Id20, Arc<Gate>)>> = Mutex::new(Vec::new());

    pub(crate) fn install(point: Point, ih: Id20) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        GATES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((point, ih, Arc::clone(&gate)));
        gate
    }

    pub(crate) fn pass(point: Point, ih: Id20) {
        let gate = GATES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .find(|(p, i, _)| *p == point && *i == ih)
            .map(|(_, _, g)| Arc::clone(g));
        if let Some(gate) = gate {
            gate.enter();
        }
    }
}

#[cfg(test)]
mod recheck_race_tests {
    #![allow(clippy::unwrap_used)]

    use std::time::{Duration, Instant};

    use nt_bencode::OwnedValue;
    use nt_metainfo::Metainfo;

    use super::lengths_gate;
    use crate::{Session, SessionConfig, TorrentState};

    const PIECE: usize = 32 * 1024;

    /// A recheck requested while the `VerifyLengths` result of the initial check is in
    /// flight must not be swallowed by that result: the restarted check runs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_recheck_during_an_inflight_length_check_still_restarts_the_check() {
        let payload: Vec<u8> = (0..PIECE * 3).map(|i| (i * 7 % 251) as u8).collect();
        let pieces: Vec<u8> = payload
            .chunks(PIECE)
            .flat_map(|c| nt_hash::sha1(c).0)
            .collect();
        let info = OwnedValue::dict()
            .with("length", payload.len() as i64)
            .with("name", "gate.bin")
            .with("piece length", PIECE as i64)
            .with("pieces", pieces);
        let meta = Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("gate.bin"), &payload).unwrap();

        let gate = lengths_gate::install(meta.info_hash.wire_id());
        let session = Session::new(SessionConfig {
            listen_addr: None,
            enable_trackers: false,
            enable_dht: false,
            enable_portmap: false,
            ..SessionConfig::default()
        })
        .await
        .unwrap();
        let h = session.add_torrent(meta, dir.path()).unwrap();
        // The initial check ends with the length check, held at the gate.
        let deadline = Instant::now() + Duration::from_secs(20);
        while gate.entered() < 1 {
            assert!(Instant::now() < deadline, "no length check started");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(h.stats().state, TorrentState::Checking);
        // Answered once the actor applied it: the recheck is waiting for the drain.
        h.recheck().await.unwrap();
        gate.open();
        // The old result only retires its job; the restarted check asks again.
        let deadline = Instant::now() + Duration::from_secs(20);
        while gate.entered() < 2 {
            assert!(
                Instant::now() < deadline,
                "the recheck was swallowed: {:?}",
                h.stats()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let deadline = Instant::now() + Duration::from_secs(20);
        while h.stats().state != TorrentState::Seeding {
            assert!(Instant::now() < deadline, "{:?}", h.stats());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        h.shutdown().await;
    }
}

#[cfg(test)]
mod clock_tests {
    use super::*;

    #[test]
    fn transfer_clock_accumulates_only_running_intervals() {
        let start = Instant::now();
        let at = |millis| start + Duration::from_millis(millis);
        let mut clock = TransferClock::default();
        clock.set_running(true, at(500));
        clock.set_running(false, at(1000));
        clock.set_running(false, at(2000));
        clock.set_running(true, at(3000));
        clock.set_running(true, at(3100));
        clock.set_running(false, at(3250));
        assert_eq!(clock.elapsed_at(at(5000)), Duration::from_millis(750));
        clock.set_running(true, at(5500));
        assert_eq!(clock.elapsed_at(at(5750)), Duration::from_secs(1));
    }
}
