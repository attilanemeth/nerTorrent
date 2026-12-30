//! One task per peer connection: socket, framing, request pipeline, uploads.

use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use nt_core::{
    BLOCK_SIZE, Bitfield, BlockRef, Id20, InfoHash, MAX_REQUEST_LEN, PieceIndex, SwarmKind,
};
use nt_storage::read_batch::{MAX_BATCH_BLOCKS, ReadBatch, ReadBlocksJob};
use nt_wire::holepunch::{HolepunchMessage, UT_HOLEPUNCH};
use nt_wire::pex::{PeerFlags, PexMessage};
use nt_wire::ut_metadata::{MetadataMessage, serve_request};
use nt_wire::v2hash::{self, HashMessage, HashRequest, HashServePeer};
use nt_wire::{
    Decoder, EXT_HANDSHAKE_ID, ExtendedHandshake, ExtensionIds, Handshake, IncomingExtension,
    LT_DONTHAVE, Message, Reserved, UPLOAD_ONLY, UT_METADATA, UT_PEX, encode, encode_piece_header,
};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::MissedTickBehavior;
use tracing::trace;

use nt_net::bandwidth::Direction;

use crate::bandwidth::PeerBw;
use crate::config::{EncryptionPolicy, UtpPolicy};
use crate::crypt::{self, Crypto};
use crate::fdlimit::DiskErr;
use crate::memory::{ByteCharge, Gauge};
use crate::peer_cmd::{CloseWatch, PeerRx};
use crate::session::network::Network;
use crate::torrent::{BlockPull, PeerEvent, TorrentCtx, TorrentMsg};
use crate::transport::{Transport, TransportKind};

mod recv_lowat;
use recv_lowat::{RecvLowat, piece_recv_lowat};

/// A finished batched upload read: its requests and their data in the same order.
type UploadRead = (Vec<BlockRef>, Result<Vec<Bytes>, DiskErr>);

/// Incoming requests we queue per peer (ARCHITECTURE §5 accepts up to 2000; M1 keeps it small).
const MAX_INCOMING_REQUESTS: usize = 500;
/// BEP 6: size of the Allowed Fast set we advertise to each peer.
const ALLOWED_FAST_K: u32 = 10;
/// Allowed Fast pieces we remember per peer (the cap of `nt_wire::fast::Limits`).
const MAX_ALLOWED_IN: usize = 256;
/// Bytes of upload reads in flight per peer (one batch may overshoot it by up to a block).
/// A peer's queued requests for one piece go to the disk pool as one batched read.
const MAX_UPLOAD_READ_BYTES: usize = 512 * 1024;
/// How long a closing peer waits for its upload reads on the disk threads.
const UPLOAD_DRAIN_LIMIT: Duration = Duration::from_secs(10);
/// The same bound while an upload limit applies: the bytes of a read are charged when they are
/// sent, so a smaller window keeps the burst a peer can take ahead of its quota small.
const LIMITED_UPLOAD_READ_BYTES: usize = 64 * 1024;
const MIN_QUEUE: usize = 4;
/// Ordinary peers use this ceiling. A sustained dominant source can probe beyond it.
const MAX_QUEUE: usize = 128;
const MAX_BDP_QUEUE: usize = 500;
/// Queue depth before we have a rate estimate.
const START_QUEUE: usize = 32;
/// Seconds of transfer the request queue should cover.
const QUEUE_SECONDS: u64 = 3;
/// Control-only peers start small. Bulk reads use power-of-two classes covering about
/// 1/16 s of payload. Pending blocks share the allocation until store space is reserved.
const IDLE_READ_CHUNK: usize = 4 * 1024;
const MIN_READ_CHUNK: usize = MIN_READ.next_power_of_two();
const MAX_READ_CHUNK: usize = 256 * 1024;
const READ_QUIET_TICKS: u8 = 2;
const IDLE_MIN_SPARE: usize = 1024;
/// Capacity of the write buffer a connection starts with (it grows on demand).
const WBUF_START: usize = 4 * 1024;
/// A peer that owes us blocks and sent none for at least this long is snubbed (lower bound;
/// the real threshold follows the peer's earlier rate, see [`Peer::snub_after`]).
const SNUB_MIN: Duration = Duration::from_secs(10);
/// Queue depth of a snubbed peer: it only gets a probe, others take over its blocks.
const SNUBBED_QUEUE: usize = 2;
/// Minimum bulk read capacity for a block and its header.
const MIN_READ: usize = BLOCK_SIZE as usize + 32;
/// Total grace for blocked transport writes after the actor closes the mailbox.
const CLOSE_WRITE_GRACE: Duration = Duration::from_millis(100);
const WRITE_TIMEOUT: Duration = Duration::from_secs(30);
const KEEPALIVE: Duration = Duration::from_secs(60);
/// Largest message accepted before the torrent's metadata is known (a bitfield is kept raw
/// until then, so this bounds what one hostile peer can make us hold).
const PRE_META_MAX_MESSAGE: usize = 256 * 1024;
/// `have` messages kept per peer before the metadata is known (4 bytes each).
const MAX_PRE_HAVES: usize = 64 * 1024;
/// `ut_metadata` data replies we send per peer and second; the rest are rejected.
const META_REPLIES_PER_TICK: u32 = 64;
/// Extended handshakes accepted per connection (BEP 10 allows re-sending them).
const MAX_EXT_HANDSHAKES: u32 = 8;
/// Incoming PEX messages closer together than this are ignored (BEP 11: one per minute).
const PEX_MIN_RECV_INTERVAL: Duration = Duration::from_secs(30);
/// Local BEP 10 id of `ut_holepunch`. Ids 1 and 2 are `ut_metadata` and `ut_pex`; 3 and 4 are
/// reserved for `lt_donthave` and `upload_only`.
const UT_HOLEPUNCH_ID: u8 = 5;
/// `ut_holepunch` messages passed to the torrent per peer and second; the rest are ignored (a
/// relay answers 8 rendezvous per minute per peer at most anyway).
const HOLEPUNCH_MSGS_PER_TICK: u32 = 8;
/// Metadata pieces we may have requested from one peer at once (a 16 MiB info dict).
const MAX_META_REQUESTED: usize = 1024;
/// BEP 52 hash requests we answer per peer and second (one tick); more is a flood and the
/// peer is dropped. The server's own quota already turns most of them into small rejects.
const MAX_HASH_REQS_PER_TICK: u32 = 256;
/// Hash requests we have sent to one peer and not had an answer for.
const MAX_HASH_PENDING: usize = 16;
/// How long a sent hash request stays matchable.
const HASH_PENDING_TTL: Duration = Duration::from_secs(30);
/// Hash replies per connection that matched no request of ours before the peer is dropped.
const MAX_UNSOLICITED_HASHES: u32 = 32;

/// How the connection starts.
#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "Moved once per connection; boxing the stream would only move it"
)]
pub(crate) enum Conn {
    Outgoing {
        swarm_id: Id20,
        /// Skip the MSE attempt (the peer is known not to speak it).
        plaintext_only: bool,
        /// Transports to try in order; the second is used only if the first does not
        /// connect (see [`plan_transports`]).
        order: [Option<TransportKind>; 2],
    },
    /// A BEP 55 simultaneous open over uTP: plaintext only (both ends act as the initiator, so
    /// MSE cannot be negotiated) and no other transport to fall back to.
    Holepunch(Id20),
    Incoming {
        stream: Transport,
        remote: Handshake,
        buf: BytesMut,
        crypto: Box<Crypto>,
    },
}

/// Commands from the torrent actor.
#[derive(Debug)]
pub(crate) enum PeerCmd {
    Interested(bool),
    Blocks(Vec<BlockRef>),
    /// One reply to a streaming-only pull. Queue the cancellation before the replacement.
    StreamBlocks {
        requests: Vec<BlockRef>,
        cancel: Option<BlockRef>,
    },
    Have(PieceIndex),
    /// Our upload-only state changed (BEP 21): tell the peer.
    UploadOnly(bool),
    Cancel(BlockRef),
    /// `true` = choke the peer, `false` = unchoke.
    Choke(bool),
    /// Discard accepted payload and acknowledge after the preceding write completes.
    SuspendUploads(u64),
    /// Blocks went back to the picker: drop the "nothing to request" back-off and ask again.
    Retry,
    /// Pull streaming work even with a full pipeline or during empty-reply backoff.
    StreamPoll,
    /// Ask the peer for one piece of the `info` dictionary (BEP 9).
    MetaRequest(u32),
    /// Ask the peer for a range of BEP 52 hashes.
    HashRequest(HashRequest),
    /// A ready-made `ut_pex` payload to send.
    Pex(Bytes),
    /// A BEP 55 message to send (dropped if the peer has no `ut_holepunch`).
    Holepunch(HolepunchMessage),
    /// The torrent's metadata is known and verified: switch to the full context, send our
    /// pieces and replay what the peer announced before.
    MetadataReady {
        ctx: Arc<TorrentCtx>,
        have: Bitfield,
    },
    Close,
}

/// What a peer told us about its pieces before we knew how many there are.
#[derive(Debug, Default)]
struct PreMeta {
    base: Option<PreBase>,
    haves: Vec<u32>,
}

#[derive(Debug)]
enum PreBase {
    All,
    Empty,
    Bitfield(Bytes),
}

#[derive(Debug)]
enum Exit {
    Closed,
    /// The peer closed an established stream between messages (a zero-byte read with no
    /// partial frame buffered).
    RemoteEof,
    Protocol(&'static str),
    Io(io::Error),
    Timeout(&'static str),
}

impl std::fmt::Display for Exit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed => f.write_str("closed"),
            Self::RemoteEof => f.write_str("closed by peer"),
            Self::Protocol(m) => write!(f, "protocol error: {m}"),
            Self::Io(e) => write!(f, "i/o error: {e}"),
            Self::Timeout(m) => write!(f, "{m} timeout"),
        }
    }
}

impl From<io::Error> for Exit {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

/// Payload bytes this connection moved, written by the peer task and read by the torrent actor
/// (it derives the per-peer rates from deltas; one relaxed add per block read or sent).
#[derive(Debug, Default)]
pub(crate) struct PeerCounters {
    /// Payload bytes received in answer to our requests.
    pub(crate) down: AtomicU64,
    /// Payload bytes sent to the peer.
    pub(crate) up: AtomicU64,
    /// Transfer admission is stronger than choking: it also gates Allowed Fast.
    pub(crate) upload_suspended: AtomicBool,
    /// Accepted requests, outstanding reads, or payload awaiting a completed write.
    pub(crate) upload_work: AtomicUsize,
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run(
    network: Option<Arc<Network>>,
    ctx: Arc<TorrentCtx>,
    info_hash: InfoHash,
    key: u32,
    addr: SocketAddr,
    conn: Conn,
    cmds: PeerRx,
    have: Bitfield,
    gauge: Arc<AtomicUsize>,
    counters: Arc<PeerCounters>,
    upload_only: bool,
) {
    let res = async {
        let network = network.as_deref().ok_or(Exit::Closed)?;
        // A torrent that shuts down must not wait for a peer stuck in the connect or the
        // handshake: the task (and its `ctx`, hence the storage guard) goes away at once.
        let est = tokio::select! {
            biased;
            () = network.cancel.cancelled() => return Err(Exit::Closed),
            r = establish(&ctx, network, &info_hash, addr, conn) => r?,
            () = cmds.closed() => return Err(Exit::Closed),
        };
        let remote = est.remote;
        let swarm_id = est.swarm_id;
        let encrypted = est.crypto.is_encrypted();
        let fell_back = est.fell_back;
        let transport = est.stream.kind();
        let transport_fell_back = est.transport_fell_back;
        let mut p = Peer::new(
            Arc::clone(&ctx),
            key,
            est,
            addr,
            have,
            gauge,
            counters,
            upload_only,
        )?;
        let run = async {
            ctx.events
                .send(TorrentMsg::Peer(
                    key,
                    PeerEvent::Connected {
                        peer_id: remote.peer_id,
                        swarm_id,
                        encrypted,
                        fell_back,
                        transport,
                        transport_fell_back,
                    },
                ))
                .await
                .map_err(|_| Exit::Closed)?;
            p.run(cmds).await
        };
        let res = if network.binding.is_some() {
            tokio::select! {
                biased;
                () = network.cancel.cancelled() => Err(Exit::Closed),
                result = run => result,
            }
        } else {
            run.await
        };
        // Release the socket before waiting for disk reads. The torrent still sees the
        // disconnect only after the reads finish, so storage moves cannot race them.
        drop(p.io);
        Peer::<Transport>::drain_reads(p.up_rx, p.read_bytes_in_flight).await;
        res
    }
    .await;
    match &res {
        Err(Exit::Closed | Exit::RemoteEof) | Ok(()) => trace!(%addr, "peer closed"),
        Err(e) => trace!(%addr, reason = %e, "peer disconnected"),
    }
    if matches!(&res, Err(Exit::Io(e)) if crate::utp::is_pmtu_reset(e)) {
        let _ = ctx
            .events
            .send(TorrentMsg::Peer(key, PeerEvent::PmtuReset))
            .await;
    }
    let event = if network
        .as_ref()
        .is_some_and(|network| network.cancel.is_cancelled())
    {
        PeerEvent::NetworkLost
    } else if is_clean_close(&res) {
        PeerEvent::Closed
    } else {
        PeerEvent::Disconnected
    };
    let _ = ctx.events.send(TorrentMsg::Peer(key, event)).await;
}

/// The connection ended without a failure: we closed it (`PeerCmd::Close`) or the peer
/// closed the stream cleanly. Protocol, I/O and timeout exits, truncated frames and local
/// cancellation are not clean.
fn is_clean_close(res: &Result<(), Exit>) -> bool {
    matches!(res, Ok(()) | Err(Exit::RemoteEof))
}

/// Whether we advertise `ut_holepunch` (BEP 55): the same policy check that admits a punch
/// dial (a peer that cannot punch must not be picked as a target).
fn holepunch_offered(ctx: &TorrentCtx) -> bool {
    crate::torrent::holepunch_advertised(
        &ctx.shared.cfg,
        ctx.is_private(),
        ctx.shared.network().is_some_and(|n| n.has_utp()),
    )
}

fn direct_dht_port(
    dht: Option<&crate::dht::DhtHandle>,
    private: bool,
    proxied: bool,
) -> Option<u16> {
    dht.filter(|_| !private && !proxied).map(|d| d.udp_port())
}

fn our_handshake(
    ctx: &TorrentCtx,
    info_hash: &InfoHash,
    swarm_id: Id20,
    proxied: bool,
    dht: Option<&crate::dht::DhtHandle>,
) -> Handshake {
    Handshake {
        reserved: Reserved::NONE
            .with_extension_protocol(true)
            .with_fast_extension(true)
            .with_dht(direct_dht_port(dht, ctx.is_private(), proxied).is_some())
            .with_v2(matches!(info_hash, InfoHash::Hybrid { v1, .. } if *v1 == swarm_id)),
        info_hash: swarm_id,
        peer_id: ctx.shared.cfg.peer_id,
    }
}

/// A connection with the BitTorrent handshake done.
struct Established<S = Transport> {
    stream: S,
    swarm_id: Id20,
    remote: Handshake,
    buf: BytesMut,
    crypto: Crypto,
    /// Plaintext retry after a failed MSE attempt.
    fell_back: bool,
    /// The first transport in the plan did not connect and the second one did.
    transport_fell_back: bool,
    proxied: bool,
}

/// The order in which an outgoing connection tries the transports (see [`UtpPolicy`]).
/// `last` is what worked for this address before, `utp_hint` whether PEX flagged it as
/// uTP-capable. The second entry is only used when the first does not connect.
pub(crate) fn plan_transports(
    policy: UtpPolicy,
    utp_available: bool,
    last: Option<TransportKind>,
    utp_hint: bool,
) -> [Option<TransportKind>; 2] {
    use TransportKind::{Tcp, Utp};
    if !utp_available || policy == UtpPolicy::Disabled {
        return [Some(Tcp), None];
    }
    let utp_first = match policy {
        UtpPolicy::Prefer => last != Some(Tcp),
        UtpPolicy::Enabled | UtpPolicy::Disabled => {
            last == Some(Utp) || (last.is_none() && utp_hint)
        }
    };
    if utp_first {
        [Some(Utp), Some(Tcp)]
    } else {
        [Some(Tcp), Some(Utp)]
    }
}

/// Why an outgoing attempt over one transport failed.
enum Fail {
    /// The transport never connected: the next one in the plan may.
    Connect(Exit),
    Other(Exit),
}

impl From<Exit> for Fail {
    fn from(e: Exit) -> Self {
        Self::Other(e)
    }
}

impl From<io::Error> for Fail {
    fn from(e: io::Error) -> Self {
        Self::Other(Exit::Io(e))
    }
}

async fn establish(
    ctx: &TorrentCtx,
    network: &Network,
    info_hash: &InfoHash,
    addr: SocketAddr,
    conn: Conn,
) -> Result<Established, Exit> {
    match conn {
        Conn::Outgoing {
            swarm_id,
            plaintext_only,
            order,
        } => {
            establish_with_fallback(order, |kind| {
                establish_outgoing(
                    ctx,
                    network,
                    info_hash,
                    swarm_id,
                    addr,
                    kind,
                    plaintext_only,
                    false,
                )
            })
            .await
        }
        Conn::Holepunch(swarm_id) => establish_outgoing(
            ctx,
            network,
            info_hash,
            swarm_id,
            addr,
            TransportKind::Utp,
            true,
            true,
        )
        .await
        .map_err(|f| match f {
            Fail::Connect(e) | Fail::Other(e) => e,
        }),
        Conn::Incoming {
            mut stream,
            remote,
            buf,
            crypto,
        } => {
            let mut crypto = *crypto;
            stream.set_nodelay()?;
            let matched = remote
                .match_swarm(info_hash)
                .ok_or(Exit::Protocol("info hash mismatch"))?;
            let swarm_id = if matched.upgrade_to_v2 {
                info_hash.v2_swarm_id().unwrap_or(remote.info_hash)
            } else {
                remote.info_hash
            };
            let mut hs = BytesMut::from(
                &our_handshake(ctx, info_hash, swarm_id, false, network.dht_for(addr)).to_bytes()[..],
            );
            crypto.enc.apply(&mut hs);
            stream.write_all(&hs).await?;
            Ok(Established {
                stream,
                swarm_id,
                remote,
                buf,
                crypto,
                fell_back: false,
                transport_fell_back: false,
                proxied: false,
            })
        }
    }
}

async fn establish_with_fallback<S, F>(
    order: [Option<TransportKind>; 2],
    mut attempt: impl FnMut(TransportKind) -> F,
) -> Result<Established<S>, Exit>
where
    F: Future<Output = Result<Established<S>, Fail>>,
{
    let mut last = Exit::Closed;
    for (i, kind) in order.into_iter().flatten().enumerate() {
        match attempt(kind).await {
            Ok(mut est) => {
                est.transport_fell_back = i > 0;
                return Ok(est);
            }
            Err(Fail::Connect(e)) => last = e,
            Err(Fail::Other(e)) => return Err(e),
        }
    }
    Err(last)
}

/// One outgoing connection over `kind`: the MSE attempt if the policy asks for one, and the
/// plaintext retry on a fresh connection when the peer replies without an MSE key or is silent.
#[allow(clippy::too_many_arguments)]
async fn establish_outgoing(
    ctx: &TorrentCtx,
    network: &Network,
    info_hash: &InfoHash,
    swarm_id: Id20,
    addr: SocketAddr,
    kind: TransportKind,
    plaintext_only: bool,
    punch: bool,
) -> Result<Established, Fail> {
    let cfg = &ctx.shared.cfg;
    let proxied = kind == TransportKind::Tcp && ctx.shared.peer_proxy().is_some();
    let ours = our_handshake(ctx, info_hash, swarm_id, proxied, network.dht_for(addr));
    let policy = cfg.encryption;
    // A simultaneous open has no initiator to run MSE (the torrent never starts one under
    // `Required`).
    let try_mse = !punch
        && policy != EncryptionPolicy::Disabled
        && (policy == EncryptionPolicy::Required || !plaintext_only);
    let mut fell_back = false;
    if try_mse {
        let mut stream = connect(ctx, network, kind, addr, punch)
            .await
            .map_err(Fail::Connect)?;
        use crypt::MseFailure;
        match crypt::connect_mse(&mut stream, cfg, &ours, &ctx.shared.mse).await {
            Ok(d) => {
                let swarm_id = match_reply(&ours, &d.remote, info_hash)?;
                return Ok(Established {
                    stream,
                    swarm_id,
                    remote: d.remote,
                    buf: d.buf,
                    crypto: d.crypto,
                    fell_back: false,
                    transport_fell_back: false,
                    proxied,
                });
            }
            Err(MseFailure::MissingKey | MseFailure::KeyTimeout)
                if policy == EncryptionPolicy::Enabled =>
            {
                fell_back = true;
            }
            Err(e) => {
                return Err(match e {
                    MseFailure::MissingKey | MseFailure::HandshakeFailed => {
                        Exit::Protocol("mse handshake failed")
                    }
                    MseFailure::KeyTimeout => Exit::Timeout("mse key exchange"),
                    MseFailure::HandshakeTimeout => Exit::Timeout("mse handshake"),
                }
                .into());
            }
        }
    }
    let mut stream = connect(ctx, network, kind, addr, punch)
        .await
        .map_err(Fail::Connect)?;
    stream.write_all(&ours.to_bytes()).await?;
    let mut crypto = Crypto::plain();
    let mut buf = BytesMut::with_capacity(4096);
    let remote = tokio::time::timeout(
        cfg.handshake_timeout,
        crypt::read_handshake_with(&mut stream, &mut buf, &mut crypto.dec),
    )
    .await
    .map_err(|_| Exit::Timeout("handshake"))?
    .ok_or(Exit::Protocol("bad handshake"))?;
    let swarm_id = match_reply(&ours, &remote, info_hash)?;
    Ok(Established {
        stream,
        swarm_id,
        remote,
        buf,
        crypto,
        fell_back,
        transport_fell_back: false,
        proxied,
    })
}

/// The responder can echo the requested swarm or upgrade a v1 handshake that offered v2.
fn match_reply(ours: &Handshake, remote: &Handshake, info_hash: &InfoHash) -> Result<Id20, Exit> {
    let matched = remote
        .match_swarm(info_hash)
        .ok_or(Exit::Protocol("info hash mismatch"))?;
    if remote.info_hash == ours.info_hash
        || (ours.reserved.supports_v2() && matched.swarm == SwarmKind::V2)
    {
        Ok(remote.info_hash)
    } else {
        Err(Exit::Protocol("info hash mismatch"))
    }
}

async fn connect(
    ctx: &TorrentCtx,
    network: &Network,
    kind: TransportKind,
    addr: SocketAddr,
    punch: bool,
) -> Result<Transport, Exit> {
    let cfg = &ctx.shared.cfg;
    match kind {
        TransportKind::Tcp => {
            let stream = if let Some(proxy) = ctx.shared.peer_proxy() {
                proxy.connect(addr, cfg.connect_timeout).await?
            } else {
                tokio::time::timeout(cfg.connect_timeout, network.connect(addr))
                    .await
                    .map_err(|_| Exit::Timeout("connect"))??
            };
            stream.set_nodelay(true)?;
            Ok(Transport::Tcp(stream))
        }
        TransportKind::Utp => {
            let utp = network.utp_for(addr).ok_or(Exit::Closed)?;
            let opening = async {
                if punch {
                    utp.connect_holepunch(addr).await
                } else {
                    utp.connect(addr).await
                }
            };
            let stream = utp_connect_with_deadline(cfg.utp_connect_timeout, opening).await?;
            Ok(Transport::Utp(stream))
        }
    }
}

async fn utp_connect_with_deadline<S>(
    deadline: Duration,
    opening: impl Future<Output = io::Result<S>>,
) -> Result<S, Exit> {
    Ok(tokio::time::timeout(deadline, opening)
        .await
        .map_err(|_| Exit::Timeout("utp connect"))??)
}

/// The established byte stream's I/O and optional TCP socket.
trait PeerIo {
    async fn read_buf(&mut self, buf: &mut BytesMut) -> io::Result<usize>;
    fn try_read_tcp_buf(&mut self, buf: &mut BytesMut) -> io::Result<usize>;
    async fn write_bytes(&mut self, data: Bytes) -> io::Result<()>;

    fn tcp_socket(&self) -> Option<&TcpStream> {
        None
    }
}

impl PeerIo for Transport {
    async fn read_buf(&mut self, buf: &mut BytesMut) -> io::Result<usize> {
        Transport::read_buf(self, buf).await
    }

    fn try_read_tcp_buf(&mut self, buf: &mut BytesMut) -> io::Result<usize> {
        Transport::try_read_tcp_buf(self, buf)
    }

    async fn write_bytes(&mut self, data: Bytes) -> io::Result<()> {
        Transport::write_bytes(self, data).await
    }

    fn tcp_socket(&self) -> Option<&TcpStream> {
        match self {
            Self::Tcp(socket) => Some(socket),
            Self::Utp(_) => None,
        }
    }
}

struct ReadSizing {
    chunk: usize,
    // The visible capacity can fall to zero as the decoder splits off frames, even while
    // the peer still holds a reference to the original allocation.
    allocated: usize,
    quiet_ticks: u8,
}

impl ReadSizing {
    fn new(capacity: usize) -> Self {
        Self {
            chunk: IDLE_READ_CHUNK,
            allocated: capacity,
            quiet_ticks: 0,
        }
    }

    /// Bytes of allocation the buffer keeps alive. `capacity()` alone reads zero once the
    /// decoder has split off everything, although the allocation is still held.
    fn held(&self, buf: &BytesMut) -> usize {
        let held = self.allocated.max(buf.capacity());
        // The handshake leftover buffer can be a few bytes under the idle class. A live
        // allocation never reads as zero, since the gauge only publishes in 4 KiB steps.
        if held == 0 {
            0
        } else {
            held.max(IDLE_READ_CHUNK)
        }
    }

    fn record_capacity(&mut self, capacity: usize) {
        self.allocated = self.allocated.max(capacity);
    }

    fn prepare(&mut self, buf: &mut BytesMut, decoder: &Decoder) {
        let need = decoder.reservation_hint(buf);
        // Idle connections still want room for a few small frames per read; a spare of a
        // few bytes would turn every control message into several syscalls.
        let min_capacity = if self.chunk > IDLE_READ_CHUNK {
            MIN_READ
        } else {
            IDLE_MIN_SPARE
        };
        let required = (buf.len() + need.max(1)).max(min_capacity);
        // A large frame can temporarily exceed the bulk cap. Once it is consumed, do
        // not reclaim that allocation for subsequent blocks, which could pin it again.
        let oversized = self.allocated > MAX_READ_CHUNK && required <= MAX_READ_CHUNK;
        if !oversized && buf.capacity() >= required {
            return;
        }
        let class = required.min(MAX_READ_CHUNK).next_power_of_two();
        let capacity = self.chunk.max(class).max(required);
        // Reuse a consumed prefix when it is ours alone. Allocate the new class explicitly
        // when it is shared, since reserve can grow beyond the requested capacity.
        if oversized || !buf.try_reclaim(capacity - buf.len()) {
            let mut next = BytesMut::with_capacity(capacity);
            next.extend_from_slice(buf);
            self.allocated = next.capacity();
            *buf = next;
        }
    }

    fn on_tick(&mut self, buf: &mut BytesMut, rate: u64) {
        if rate > 0 {
            self.quiet_ticks = 0;
            self.chunk = ((rate / 16).min(MAX_READ_CHUNK as u64) as usize)
                .next_power_of_two()
                .max(MIN_READ_CHUNK);
        } else {
            self.quiet_ticks = (self.quiet_ticks + 1).min(READ_QUIET_TICKS);
            if self.quiet_ticks == READ_QUIET_TICKS {
                self.chunk = IDLE_READ_CHUNK;
            }
        }
        let oversized = if self.quiet_ticks == READ_QUIET_TICKS {
            self.allocated > IDLE_READ_CHUNK
        } else {
            rate > 0 && self.allocated > 2 * self.chunk
        };
        if buf.is_empty() && oversized {
            *buf = BytesMut::new();
            self.allocated = 0;
        }
    }
}

struct RequestWindow {
    /// `None` until the peer has delivered data or spent a full sample waiting for a reply.
    estimated: Option<usize>,
    peak_outstanding: usize,
    waiting_at_start: bool,
    full_ticks: u8,
    torrent_bytes: u64,
    /// The picker ran dry, the download limiter held us, or we had to wait for store space.
    growth_blocked: bool,
}

impl RequestWindow {
    fn new(torrent_bytes: u64) -> Self {
        Self {
            estimated: None,
            peak_outstanding: 0,
            waiting_at_start: false,
            full_ticks: 0,
            torrent_bytes,
            growth_blocked: false,
        }
    }

    fn target(&self, remote_reqq: usize, snubbed: bool) -> usize {
        request_target(self.estimated.unwrap_or(START_QUEUE), remote_reqq, snubbed)
    }

    fn on_tick(
        &mut self,
        rate: u64,
        torrent_bytes: u64,
        outstanding: usize,
        remote_reqq: usize,
        can_grow: bool,
    ) {
        let peak = std::mem::replace(&mut self.peak_outstanding, outstanding);
        let waited = std::mem::replace(&mut self.waiting_at_start, outstanding > 0);
        let total =
            torrent_bytes.saturating_sub(std::mem::replace(&mut self.torrent_bytes, torrent_bytes));
        let blocked = std::mem::take(&mut self.growth_blocked);
        if self.estimated.is_none() && rate == 0 && !waited {
            return;
        }

        // Delivery counters already belong to the torrent and peer. Their deltas let the
        // peer estimate its share without asking the actor or synchronizing peer ticks.
        let dominant = rate >= total.div_ceil(2);
        let eligible = can_grow && !blocked && dominant && remote_reqq > MAX_QUEUE;
        let target = self.target(remote_reqq, false);
        let full = eligible
            && target >= MAX_QUEUE
            && peak >= target
            && rate >= target as u64 * u64::from(BLOCK_SIZE);
        self.full_ticks = if full {
            (self.full_ticks + 1).min(2)
        } else {
            0
        };
        let ceiling = if self.full_ticks == 2 {
            (target + target / 2).min(MAX_BDP_QUEUE)
        } else if eligible {
            // Keep an earned larger window through a missed sample if the rate supports it.
            target.max(MAX_QUEUE)
        } else {
            MAX_QUEUE
        };
        let by_rate = rate.saturating_mul(QUEUE_SECONDS) / u64::from(BLOCK_SIZE);
        self.estimated = Some(by_rate.clamp(MIN_QUEUE as u64, ceiling as u64) as usize);
    }
}

struct Peer<S> {
    ctx: Arc<TorrentCtx>,
    key: u32,
    io: S,
    rbuf: BytesMut,
    wbuf: BytesMut,
    read_capacity: ByteCharge,
    write_pending: ByteCharge,
    /// Piece payload bytes sitting in `wbuf`, not yet accepted by the transport. They count as
    /// uploaded (torrent total, ratio goal, peer rate) only once `flush` completes the write.
    wbuf_payload: u64,
    /// Set once the command mailbox is at hand: a write stuck on a full socket must not hold
    /// the task (and the storage guard it keeps) past a `Close`.
    close: Option<CloseWatch>,
    /// Cipher for bytes we read (applied in place right after each read) and write (applied
    /// to the write buffer right before it goes out).
    crypto: Crypto,
    decoder: Decoder,
    swarm_id: Id20,
    fast: bool,
    extended: bool,
    addr: SocketAddr,
    /// The peer's handshake had the DHT bit: it understands `port`.
    remote_dht: bool,
    proxied: bool,
    /// The peer's `port` message was handled; later ones are ignored (L5).
    port_seen: bool,
    have: Bitfield,
    /// We only upload (every wanted piece is verified): sent in the extended handshake and
    /// by `upload_only` messages (BEP 21).
    upload_only: bool,
    /// The `upload_only` state the peer was last told.
    upload_only_sent: bool,
    // Extensions (BEP 9, 10, 11).
    ids: ExtensionIds,
    ext_handshakes: u32,
    /// `metadata_size` the peer announced; kept across handshake updates that omit it.
    remote_meta_size: Option<u32>,
    /// `Some` until the torrent's metadata is known.
    pre: Option<PreMeta>,
    meta_requested: HashSet<u32>,
    meta_budget: u32,
    last_pex: Option<Instant>,
    /// `ut_holepunch` messages still accepted from this peer in the current second.
    hp_budget: u32,
    /// BEP 52 serving quota of this connection and the requests it made since the last tick.
    hash_peer: HashServePeer,
    hash_reqs: u32,
    /// Hash requests we sent and wait for an answer to, and replies nobody asked for.
    hash_pending: Vec<(HashRequest, Instant)>,
    hash_unsolicited: u32,
    /// Rate-limit registration and the bytes this connection still owes the limiter.
    bw: PeerBw,
    // Download side.
    am_choked: bool,
    /// Pieces the peer lets us request while it chokes us (BEP 6), bounded by `MAX_ALLOWED_IN`.
    allowed_in: Vec<u32>,
    am_interested: bool,
    outstanding: Vec<BlockRef>,
    /// Mirror of `outstanding.len()` for the torrent's stats (a gauge: the torrent only reads it).
    gauge: Arc<AtomicUsize>,
    /// Payload byte totals for the torrent's per-peer rates.
    counters: Arc<PeerCounters>,
    /// Blocks decoded from the current read, handed to the torrent actor together.
    batch: Vec<(BlockRef, Bytes)>,
    want_pending: bool,
    stream_poll: bool,
    no_blocks_until: Option<Instant>,
    remote_reqq: usize,
    request_window: RequestWindow,
    // Upload side.
    peer_choked: bool,
    /// Our Allowed Fast set for this peer (BEP 6) with whether each piece was advertised
    /// (we only advertise pieces we have). Requests for advertised pieces are served while
    /// the peer is choked.
    allowed_out: Vec<(u32, bool)>,
    /// Bytes of Allowed Fast data served (or queued) to this peer while it was choked, over
    /// the connection's life. Bounded by `allowed_serve_cap` so a choked peer cannot loop on
    /// the same few pieces for free.
    allowed_served: u64,
    requests: VecDeque<BlockRef>,
    /// Bytes of reads in flight, summed over their requests.
    read_bytes_in_flight: usize,
    /// Reads in flight, with `true` once the request was dropped by a choke (and, with the
    /// Fast extension, rejected): the finished read must then neither send nor reject again.
    in_flight: Vec<(BlockRef, bool)>,
    /// Aborted blocks the torrent's mailbox had no room for yet; retried every loop turn.
    pending_abort: Vec<BlockRef>,
    /// Block bytes received for requests we made / that we never made (or already cancelled).
    requested_bytes: u64,
    unrequested_bytes: u64,
    /// Pieces whose data went missing on disk during an upload read, still to be reported to
    /// the torrent (once per piece: it is only queued when it leaves `have`).
    lost: Vec<u32>,
    /// An upload read failed with a verdict on the save location.
    payload_read_error: Option<DiskErr>,
    up_tx: mpsc::UnboundedSender<UploadRead>,
    up_rx: mpsc::UnboundedReceiver<UploadRead>,
    // Timers and rates.
    last_recv: Instant,
    last_block: Instant,
    /// Since when our own download limiter keeps us from reading the socket. The peer cannot
    /// be blamed for that time: it is taken out of the inactivity, request and snub clocks.
    throttled_since: Option<Instant>,
    /// The last time the download limiter was seen holding the socket back (updated when the
    /// throttle starts and at every credit while it lasts). Block timestamps near it are not
    /// latency samples.
    last_throttled: Option<Instant>,
    /// Start of the current silence, for the `request_timeout` disconnect: the last block, an
    /// unchoke, or the first request after nothing was owed. Unlike `last_block` it is not
    /// restarted by snubbing, probing or parole, so a peer that never delivers is dropped.
    silent_since: Instant,
    last_send: Instant,
    bytes_this_tick: u64,
    read_sizing: ReadSizing,
    recv_lowat: RecvLowat,
    /// Last non-zero rate (bytes per second) the peer delivered, for the snub threshold.
    last_rate: u64,
    /// Since when the peer is snubbed (it owed us blocks and delivered none for too long).
    snubbed: Option<Instant>,
    /// The torrent still has to be told that the peer is no longer snubbed.
    unsnub_pending: bool,
}

impl<S: PeerIo> Peer<S> {
    #[allow(clippy::too_many_arguments)]
    fn new(
        ctx: Arc<TorrentCtx>,
        key: u32,
        established: Established<S>,
        addr: SocketAddr,
        have: Bitfield,
        gauge: Arc<AtomicUsize>,
        counters: Arc<PeerCounters>,
        upload_only: bool,
    ) -> Result<Self, Exit> {
        let Established {
            stream,
            remote,
            buf: rbuf,
            crypto,
            swarm_id,
            proxied,
            ..
        } = established;
        let (up_tx, up_rx) = mpsc::unbounded_channel();
        let now = Instant::now();
        let ours = Reserved::NONE
            .with_extension_protocol(true)
            .with_fast_extension(true);
        let bw = PeerBw::register(&ctx.shared.bandwidth, ctx.info_hash);
        let pre = ctx.info.is_none().then(PreMeta::default);
        let decoder = if pre.is_some() {
            Decoder::default()
                .with_max_message_len(PRE_META_MAX_MESSAGE)
                .with_max_block_len(MAX_REQUEST_LEN as usize)
        } else {
            Decoder::for_pieces(ctx.num_pieces).with_max_block_len(MAX_REQUEST_LEN as usize)
        };
        let mut ids = ExtensionIds::with_defaults();
        if holepunch_offered(&ctx) {
            ids.register_local(UT_HOLEPUNCH, UT_HOLEPUNCH_ID);
        }
        let mut read_capacity = ctx.shared.memory.charge(Gauge::PeerRead, 0);
        read_capacity.set_coarse(rbuf.capacity());
        let read_sizing = ReadSizing::new(rbuf.capacity());
        let recv_lowat = RecvLowat::new(
            cfg!(any(target_os = "linux", target_os = "android"))
                && ctx.shared.cfg.tcp_recv_lowat
                && stream.tcp_socket().is_some(),
        );
        let request_window = RequestWindow::new(ctx.downloaded.load(Ordering::Relaxed));
        let write_pending = ctx.shared.memory.charge(Gauge::PeerWrite, 0);
        Ok(Self {
            decoder,
            swarm_id,
            ctx,
            key,
            io: stream,
            rbuf,
            wbuf: BytesMut::with_capacity(WBUF_START),
            read_capacity,
            write_pending,
            wbuf_payload: 0,
            close: None,
            crypto,
            fast: remote.reserved.fast_extension() && ours.fast_extension(),
            extended: remote.reserved.extension_protocol(),
            addr,
            remote_dht: remote.reserved.dht(),
            proxied,
            port_seen: false,
            have,
            upload_only,
            upload_only_sent: false,
            ids,
            ext_handshakes: 0,
            remote_meta_size: None,
            pre,
            meta_requested: HashSet::new(),
            meta_budget: META_REPLIES_PER_TICK,
            last_pex: None,
            hp_budget: HOLEPUNCH_MSGS_PER_TICK,
            hash_peer: HashServePeer::default(),
            hash_reqs: 0,
            hash_pending: Vec::new(),
            hash_unsolicited: 0,
            bw,
            am_choked: true,
            allowed_in: Vec::new(),
            am_interested: false,
            outstanding: Vec::new(),
            gauge,
            counters,
            batch: Vec::new(),
            want_pending: false,
            stream_poll: false,
            no_blocks_until: None,
            remote_reqq: 250,
            request_window,
            peer_choked: true,
            allowed_out: Vec::new(),
            allowed_served: 0,
            requests: VecDeque::new(),
            read_bytes_in_flight: 0,
            in_flight: Vec::new(),
            pending_abort: Vec::new(),
            requested_bytes: 0,
            unrequested_bytes: 0,
            lost: Vec::new(),
            payload_read_error: None,
            up_tx,
            up_rx,
            last_recv: now,
            last_block: now,
            throttled_since: None,
            last_throttled: None,
            silent_since: now,
            last_send: now,
            bytes_this_tick: 0,
            read_sizing,
            recv_lowat,
            last_rate: 0,
            snubbed: None,
            unsnub_pending: false,
        })
    }

    async fn run(&mut self, mut cmds: PeerRx) -> Result<(), Exit> {
        enum Input {
            Read(usize),
            Buffered,
            Mailbox(Option<PeerCmd>),
            Upload(UploadRead),
            Tick,
            Grant(Direction),
        }

        self.close = Some(cmds.close_watch());
        self.send_initial();
        self.flush().await?;
        // Bytes that arrived together with the handshake.
        let mut buffered = !self.rbuf.is_empty();
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            let read_from = self.rbuf.len();
            let input = if std::mem::take(&mut buffered) {
                Input::Buffered
            } else {
                self.read_sizing.prepare(&mut self.rbuf, &self.decoder);
                self.read_capacity
                    .set_coarse(self.read_sizing.held(&self.rbuf));
                let can_read = !self.bw.blocked(Direction::Download);
                if can_read && self.recv_lowat.should_batch() {
                    // The buffer is already plaintext. Post-handshake RC4 transforms the new
                    // bytes in place, so the remaining wire length is the same on encrypted TCP.
                    self.set_recv_lowat(piece_recv_lowat(&self.decoder, &self.rbuf))?;
                }
                tokio::select! {
                    r = self.io.read_buf(&mut self.rbuf), if can_read => Input::Read(r?),
                    cmd = cmds.recv() => Input::Mailbox(cmd),
                    Some(done) = self.up_rx.recv() => Input::Upload(done),
                    _ = tick.tick() => Input::Tick,
                    () = self.bw.granted(Direction::Download), if self.bw.waiting(Direction::Download) => Input::Grant(Direction::Download),
                    () = self.bw.granted(Direction::Upload), if self.bw.waiting(Direction::Upload) => Input::Grant(Direction::Upload),
                }
            };

            // Stage availability before anything that can consult it or append another frame.
            // A magnet first needs its MetadataReady snapshot and initial wire bitfield.
            let deadline = if self.pre.is_none() {
                self.stage_haves(&mut cmds).await?
            } else {
                None
            };
            let have_bytes = self.wbuf.len();
            let ticked = matches!(input, Input::Tick);
            match input {
                Input::Mailbox(Some(PeerCmd::Close)) => return self.flush().await,
                Input::Mailbox(Some(PeerCmd::SuspendUploads(epoch))) => {
                    self.suspend_uploads();
                    self.flush().await?;
                    self.emit(PeerEvent::UploadSuspended(epoch)).await?;
                }
                Input::Buffered => self.process_buffer().await?,
                Input::Read(n) => self.on_socket_read(read_from, n).await?,
                Input::Mailbox(Some(PeerCmd::MetadataReady { ctx, have })) => {
                    if let Some(pre) = self.adopt_metadata(ctx, have) {
                        tokio::select! {
                            biased;
                            // A stopping actor may no longer consume availability events.
                            () = cmds.closed() => {
                                self.stage_haves(&mut cmds).await?;
                                return self.flush().await;
                            }
                            replay = self.replay_availability(pre) => replay?,
                        }
                    }
                }
                Input::Mailbox(Some(cmd)) => self.on_cmd(cmd),
                Input::Mailbox(None) => {}
                Input::Upload((blocks, res)) => self.on_read_done(&blocks, res),
                Input::Tick => {
                    self.check_inactivity(Instant::now(), read_from).await?;
                    if let Err(exit) = self.on_tick().await {
                        self.flush().await?;
                        return Err(exit);
                    }
                }
                Input::Grant(dir) => self.bw.on_grant(dir),
            }
            self.track_throttle();
            self.flush_aborts();
            self.maybe_request().await?;
            self.pump_uploads();
            self.report_lost().await?;
            if ticked
                || self.wbuf.len() > have_bytes
                || deadline.is_some_and(|d| tokio::time::Instant::now() >= d)
            {
                if deadline.is_some() {
                    cmds.finish_have_batch();
                }
                self.flush().await?;
            }
            self.gauge.store(self.outstanding.len(), Ordering::Relaxed);
            self.update_upload_work();
        }
    }

    fn set_recv_lowat(&mut self, want: u32) -> io::Result<()> {
        self.recv_lowat.update(want, |bytes| {
            let socket = self.io.tcp_socket().ok_or(io::ErrorKind::Unsupported)?;
            nt_sockopt::set_recv_lowat(socket, bytes)
        })
    }

    async fn on_socket_read(&mut self, read_from: usize, n: usize) -> Result<(), Exit> {
        if n == 0 {
            // Bytes of an unfinished frame left in the buffer: the peer cut the stream
            // mid-message, which is not a clean close.
            return Err(if self.rbuf.is_empty() {
                Exit::RemoteEof
            } else {
                Exit::Closed
            });
        }
        self.read_sizing.record_capacity(self.rbuf.capacity());
        self.bw.charge(Direction::Download, n);
        // Decoding and handing off blocks can also wait, so reset before entering that path.
        if self.recv_lowat.is_raised() && self.bw.blocked(Direction::Download) {
            self.set_recv_lowat(1)?;
        }
        self.crypto.dec.apply(&mut self.rbuf[read_from..]);
        self.last_recv = Instant::now();
        self.recv_lowat.on_read();
        self.process_buffer().await
    }

    async fn stage_haves(
        &mut self,
        cmds: &mut PeerRx,
    ) -> Result<Option<tokio::time::Instant>, Exit> {
        let (deadline, pieces) = cmds.take_haves();
        for piece in pieces {
            self.on_cmd(PeerCmd::Have(piece));
            // A peer may have a whole handshake's worth of pieces to announce. Bound the
            // encoded buffer independently of the much smaller mailbox bitset.
            if self.wbuf.len() >= WBUF_START {
                self.flush().await?;
            }
        }
        Ok(deadline)
    }

    /// Waits (bounded) for the upload reads in flight; their results are dropped.
    async fn drain_reads(
        mut reads: mpsc::UnboundedReceiver<UploadRead>,
        mut bytes_in_flight: usize,
    ) {
        let wait = async {
            while bytes_in_flight > 0 {
                let Some((blocks, _)) = reads.recv().await else {
                    return;
                };
                let bytes: usize = blocks.iter().map(|b| b.len as usize).sum();
                bytes_in_flight = bytes_in_flight.saturating_sub(bytes);
            }
        };
        let _ = tokio::time::timeout(UPLOAD_DRAIN_LIMIT, wait).await;
    }

    /// Keeps the peer clocks (`last_recv`, `last_block`, `silent_since`) from running while the
    /// download limiter owes bytes and the socket is not read. Costs one atomic load when
    /// nothing is limited; the clock is read only when the throttle state flips (and on ticks).
    #[inline]
    fn track_throttle(&mut self) {
        if self.throttled_since.is_none() && !self.bw.blocked(Direction::Download) {
            return;
        }
        let blocked = self.bw.blocked(Direction::Download);
        match (self.throttled_since, blocked) {
            (None, true) => {
                let now = Instant::now();
                self.request_window.growth_blocked = true;
                self.throttled_since = Some(now);
                self.last_throttled = Some(now);
            }
            (Some(_), false) => self.credit_throttled(Instant::now(), false),
            _ => {}
        }
    }

    /// Moves the peer clocks forward by the time spent throttled since the last credit.
    fn credit_throttled(&mut self, now: Instant, still: bool) {
        let Some(since) = self.throttled_since else {
            return;
        };
        self.request_window.growth_blocked = true;
        let dt = now.saturating_duration_since(since);
        self.last_throttled = Some(now);
        self.last_recv += dt;
        self.last_block += dt;
        self.silent_since += dt;
        self.throttled_since = still.then_some(now);
    }

    /// The timestamp of the latest socket read for request-latency sampling, or `None` when our
    /// download limiter held the socket back during or shortly before it. While throttled, the
    /// reply sat in the kernel buffer for a time that is ours, not the peer's, and the request's
    /// send time is unknown here, so the limiter is assumed to overlap any request that could
    /// still be pending (those older than [`THROTTLE_SAMPLE_HOLDOFF`] are clamped away anyway).
    fn sample_clock(&self) -> Option<Instant> {
        let throttled = self.throttled_since.is_some() || self.bw.blocked(Direction::Download);
        unthrottled_read(self.last_recv, self.last_throttled, throttled)
    }

    /// Our DHT port for a direct connection that negotiated DHT on a public torrent.
    fn dht_udp_port(&self) -> Option<u16> {
        if !self.remote_dht {
            return None;
        }
        let network = self.ctx.shared.network()?;
        direct_dht_port(
            network.dht_for(self.addr),
            self.ctx.is_private(),
            self.proxied,
        )
    }

    fn send_initial(&mut self) {
        if let Some(port) = self.dht_udp_port() {
            encode(&Message::Port(port), &mut self.wbuf);
        }
        if self.extended {
            self.send_ext_handshake(false);
        }
        // Without metadata we don't know our piece count yet: nothing to announce.
        if self.pre.is_none() {
            self.send_have_state();
        }
    }

    /// Our extended handshake: `ut_metadata` always, `ut_pex` unless the torrent is private,
    /// `metadata_size` once we have the metadata, and our listen port if we accept connections.
    fn send_ext_handshake(&mut self, metadata_upgrade: bool) {
        let mut m = self.ids.local_map();
        if self.ctx.is_private() || !self.ctx.shared.cfg.enable_pex {
            m.retain(|(n, _)| n != UT_PEX);
            if metadata_upgrade && self.ctx.shared.cfg.enable_pex {
                // A zero mapping withdraws the PEX extension advertised by the magnet.
                m.push((UT_PEX.to_owned(), 0));
            }
        }
        let hs = ExtendedHandshake {
            m,
            client: Some(concat!("nertorrent ", env!("CARGO_PKG_VERSION")).to_owned()),
            reqq: Some(MAX_INCOMING_REQUESTS as u32),
            listen_port: self
                .ctx
                .shared
                .cfg
                .listen_addr
                .is_some()
                .then(|| *self.ctx.shared.announce_port.borrow()),
            metadata_size: self
                .ctx
                .info
                .as_ref()
                .and_then(|i| u32::try_from(i.len()).ok()),
            upload_only: self.upload_only.then_some(true),
            ..ExtendedHandshake::default()
        };
        self.upload_only_sent = self.upload_only;
        encode(&hs.to_message(), &mut self.wbuf);
    }

    /// Tells the peer which pieces we have (bitfield, or the fast-extension shortcuts).
    fn send_have_state(&mut self) {
        if self.have.is_full() && self.fast {
            encode(&Message::HaveAll, &mut self.wbuf);
        } else if self.have.none() {
            if self.fast {
                encode(&Message::HaveNone, &mut self.wbuf);
            }
        } else {
            encode(&Message::bitfield(&self.have), &mut self.wbuf);
        }
        self.send_allowed_fast();
    }

    /// BEP 6: the Allowed Fast set for the peer's IPv4 address (a v4-mapped IPv6 address
    /// counts as IPv4; real IPv6 gets none), as far as we have the pieces. The rest is sent
    /// when we get them (`PeerCmd::Have`).
    fn send_allowed_fast(&mut self) {
        if !self.fast || !self.allowed_out.is_empty() {
            return;
        }
        let ip = match self.addr.ip() {
            IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
            ip => ip,
        };
        let set =
            nt_wire::fast::allowed_fast_set(ip, self.swarm_id, self.ctx.num_pieces, ALLOWED_FAST_K);
        for piece in set {
            let have = self.have.get(piece.0);
            if have {
                encode(&Message::AllowedFast(piece), &mut self.wbuf);
            }
            self.allowed_out.push((piece.0, have));
        }
    }

    /// We may serve this piece although the peer is choked.
    fn allowed_out_has(&self, piece: u32) -> bool {
        self.allowed_out.iter().any(|&(p, sent)| p == piece && sent)
    }

    async fn flush(&mut self) -> Result<(), Exit> {
        self.update_buffer_gauges();
        if self.wbuf.is_empty() {
            return Ok(());
        }
        self.crypto.enc.apply(&mut self.wbuf);
        let len = self.wbuf.len();
        let payload = std::mem::take(&mut self.wbuf_payload);
        let buf = self.wbuf.split().freeze();
        let written = {
            let write = tokio::time::timeout(WRITE_TIMEOUT, self.io.write_bytes(buf));
            tokio::pin!(write);
            match &self.close {
                Some(close) => tokio::select! {
                    biased;
                    r = &mut write => Some(r),
                    // Finish the same (possibly partial, encrypted) write on graceful close,
                    // without holding shutdown hostage to a peer whose socket stays full.
                    at = close.closed_at() => tokio::time::timeout_at(at + CLOSE_WRITE_GRACE, write).await.ok(),
                },
                None => Some(write.await),
            }
        };
        self.write_pending.set_coarse(0);
        let Some(written) = written else {
            return Err(Exit::Closed);
        };
        written.map_err(|_| Exit::Timeout("write"))??;
        self.last_send = Instant::now();
        // One counter update per completed write, not per block or byte. A failed or timed-out
        // write returns above and never counts its payload.
        if payload > 0 {
            self.ctx.uploaded.fetch_add(payload, Ordering::Relaxed);
            self.counters.up.fetch_add(payload, Ordering::Relaxed);
        }
        self.bw.charge(Direction::Upload, len);
        self.update_upload_work();
        Ok(())
    }

    // Publish buffer changes before yielding to the actor or transport. Encoding and
    // decoding several frames in one poll need no intermediate atomic updates.
    fn update_buffer_gauges(&mut self) {
        self.update_upload_work();
        self.read_capacity
            .set_coarse(self.read_sizing.held(&self.rbuf));
        self.write_pending.set_coarse(self.wbuf.len());
    }

    async fn emit(&mut self, ev: PeerEvent) -> Result<(), Exit> {
        self.update_buffer_gauges();
        self.ctx
            .events
            .send(TorrentMsg::Peer(self.key, ev))
            .await
            .map_err(|_| Exit::Closed)
    }

    async fn process_buffer(&mut self) -> Result<(), Exit> {
        loop {
            let msg = match self.decoder.decode(&mut self.rbuf) {
                Ok(Some(m)) => m,
                Ok(None) => return self.flush_blocks().await,
                Err(_) => return Err(Exit::Protocol("bad message")),
            };
            self.on_message(msg).await?;
        }
    }

    /// Hands the blocks of this read to the torrent actor. Waits for store-buffer space
    /// first, so a full buffer stops us from reading the socket (ARCHITECTURE §1.2).
    /// Reservations are at most `chunk_limit`, made one at a time while holding nothing else.
    /// Webseed blocks use a separate path in `webseed.rs`.
    async fn flush_blocks(&mut self) -> Result<(), Exit> {
        self.update_buffer_gauges();
        if self.batch.is_empty() {
            return Ok(());
        }
        let received = self.sample_clock();
        let limit = self.ctx.shared.chunk_limit;
        let mut rest = std::mem::take(&mut self.batch).into_iter().peekable();
        while rest.peek().is_some() {
            let mut chunk = Vec::new();
            let mut bytes = 0usize;
            while let Some((_, data)) = rest.peek() {
                let len = data.len();
                if !chunk.is_empty() && bytes + len > limit {
                    break;
                }
                bytes += len;
                chunk.extend(rest.next());
            }
            let permit = match self.ctx.shared.store.try_reserve(bytes) {
                Some(permit) => permit,
                None => {
                    self.request_window.growth_blocked = true;
                    self.ctx.shared.store.reserve(bytes).await
                }
            };
            // Keep the permit on the store pipeline's explicit ownership path. Tying it
            // to the last Bytes clone would extend the partial-budget headroom argument
            // to leaf hashes and smart-ban jobs that can outlive their piece state.
            detach_blocks(&mut chunk);
            self.emit(PeerEvent::Blocks {
                blocks: chunk,
                permit,
                received,
            })
            .await?;
        }
        Ok(())
    }

    async fn on_message(&mut self, msg: Message) -> Result<(), Exit> {
        match msg {
            Message::Port(port) => {
                // One per connection: every accepted one costs a DHT ping.
                if first_port(&mut self.port_seen)
                    && self.dht_udp_port().is_some()
                    && port != 0
                    && let Some(network) = self.ctx.shared.network()
                    && let Some(dht) = network.dht_for(self.addr)
                {
                    dht.node(SocketAddr::new(self.addr.ip(), port));
                }
            }
            // BEP 6 Suggest Piece is a hint we do not act on (DECISIONS.md).
            Message::KeepAlive | Message::SuggestPiece(_) => {}
            Message::AllowedFast(p) => {
                // Needs the metadata for the range check; a magnet peer's set is dropped.
                if self.fast
                    && self.pre.is_none()
                    && p.0 < self.ctx.num_pieces
                    && self.allowed_in.len() < MAX_ALLOWED_IN
                    && !self.allowed_in.contains(&p.0)
                {
                    self.allowed_in.push(p.0);
                    self.emit(PeerEvent::AllowedFast(p.0)).await?;
                }
            }
            Message::Unknown { id, payload }
                if (v2hash::HASH_REQUEST..=v2hash::HASH_REJECT).contains(&id) =>
            {
                self.on_hash_msg(id, payload).await?;
            }
            Message::Unknown { .. } => {}
            Message::Choke => {
                if !self.am_choked {
                    self.request_window.growth_blocked = true;
                    self.emit(PeerEvent::RemoteChoke(true)).await?;
                }
                self.am_choked = true;
                // BEP 6: a choke keeps the requests for Allowed Fast pieces alive.
                let aborted = if self.allowed_in.is_empty() {
                    std::mem::take(&mut self.outstanding)
                } else {
                    let allowed = &self.allowed_in;
                    let (keep, drop) = std::mem::take(&mut self.outstanding)
                        .into_iter()
                        .partition(|b| allowed.contains(&b.piece.0));
                    self.outstanding = keep;
                    drop
                };
                if !aborted.is_empty() {
                    self.emit(PeerEvent::Aborted(aborted)).await?;
                }
            }
            Message::Unchoke => {
                if self.am_choked {
                    self.emit(PeerEvent::RemoteChoke(false)).await?;
                }
                self.am_choked = false;
                // A fresh unchoke is a reason to ask again, even inside the empty-reply back-off.
                self.no_blocks_until = None;
                self.last_block = Instant::now();
                self.silent_since = self.last_block;
            }
            Message::Interested => self.emit(PeerEvent::Interested(true)).await?,
            Message::NotInterested => self.emit(PeerEvent::Interested(false)).await?,
            Message::Have(p) => {
                if let Some(pre) = &mut self.pre {
                    if pre.haves.len() >= MAX_PRE_HAVES {
                        return Err(Exit::Protocol("too many have messages before metadata"));
                    }
                    pre.haves.push(p.0);
                    return Ok(());
                }
                if p.0 >= self.ctx.num_pieces {
                    return Err(Exit::Protocol("have out of range"));
                }
                self.emit(PeerEvent::Have(p.0)).await?;
            }
            Message::Bitfield(bytes) => {
                if let Some(pre) = &mut self.pre {
                    // Keep a copy: a view would pin the whole socket read buffer.
                    pre.base = Some(PreBase::Bitfield(Bytes::copy_from_slice(&bytes)));
                    pre.haves.clear();
                    return Ok(());
                }
                let bf = Bitfield::from_bytes(&bytes, self.ctx.num_pieces)
                    .ok_or(Exit::Protocol("bad bitfield"))?;
                if bf.is_full() {
                    self.emit(PeerEvent::HaveAll).await?;
                } else {
                    self.emit(PeerEvent::Bitfield(bf)).await?;
                }
            }
            Message::HaveAll => {
                if let Some(pre) = &mut self.pre {
                    pre.base = Some(PreBase::All);
                    pre.haves.clear();
                } else {
                    self.emit(PeerEvent::HaveAll).await?;
                }
            }
            Message::HaveNone => {
                if let Some(pre) = &mut self.pre {
                    pre.base = Some(PreBase::Empty);
                    pre.haves.clear();
                } else {
                    self.emit(PeerEvent::HaveNone).await?;
                }
            }
            Message::Request(b) => self.on_request(b),
            Message::Cancel(b) => self.requests.retain(|r| *r != b),
            Message::RejectRequest(b) => {
                if let Some(i) = self.outstanding.iter().position(|r| *r == b) {
                    self.outstanding.swap_remove(i);
                    self.emit(PeerEvent::Aborted(vec![b])).await?;
                }
            }
            Message::Piece {
                piece,
                offset,
                data,
            } => self.on_piece(piece, offset, data)?,
            Message::Extended { id, payload } => self.on_extended(id, payload).await?,
        }
        Ok(())
    }

    /// BEP 52 messages 21 to 23. A request is answered inline from the torrent's hash server
    /// (no hashing, one bounded frame); without one (v1 torrent, layers or trees not ready) it
    /// is rejected. Replies that match no request we sent are dropped.
    async fn on_hash_msg(&mut self, id: u8, payload: Bytes) -> Result<(), Exit> {
        let msg = v2hash::decode(id, payload).map_err(|_| Exit::Protocol("bad hash message"))?;
        match msg {
            HashMessage::Request(request) => {
                self.hash_reqs += 1;
                if self.hash_reqs > MAX_HASH_REQS_PER_TICK {
                    return Err(Exit::Protocol("hash request flood"));
                }
                if let Some(server) = self.ctx.hash_server.get() {
                    let frame = server
                        .respond(&mut self.hash_peer, request, Instant::now())
                        .map_err(|_| Exit::Protocol("bad hash request"))?;
                    self.wbuf.extend_from_slice(&frame);
                } else {
                    v2hash::encode(&HashMessage::Reject(request), &mut self.wbuf)
                        .map_err(|_| Exit::Protocol("bad hash request"))?;
                }
            }
            HashMessage::Hashes(h) => {
                if self.take_hash_pending(&h.request)? {
                    self.emit(PeerEvent::Hashes(h)).await?;
                }
            }
            HashMessage::Reject(request) => {
                if self.take_hash_pending(&request)? {
                    self.emit(PeerEvent::HashReject(request)).await?;
                }
            }
        }
        Ok(())
    }

    /// Removes a request we sent; `false` (and a strike) if there was none.
    fn take_hash_pending(&mut self, request: &HashRequest) -> Result<bool, Exit> {
        if let Some(i) = self.hash_pending.iter().position(|(r, _)| r == request) {
            self.hash_pending.swap_remove(i);
            return Ok(true);
        }
        self.hash_unsolicited += 1;
        if self.hash_unsolicited > MAX_UNSOLICITED_HASHES {
            return Err(Exit::Protocol("unsolicited hash replies"));
        }
        Ok(false)
    }

    async fn on_extended(&mut self, id: u8, payload: Bytes) -> Result<(), Exit> {
        if id == EXT_HANDSHAKE_ID {
            self.ext_handshakes += 1;
            if self.ext_handshakes > MAX_EXT_HANDSHAKES {
                return Err(Exit::Protocol("too many extended handshakes"));
            }
            let Ok(hs) = ExtendedHandshake::decode(&payload) else {
                return Ok(());
            };
            if let Some(q) = hs.reqq {
                self.remote_reqq = (q as usize).clamp(1, MAX_BDP_QUEUE);
            }
            self.ids.set_remote(&hs);
            // BEP 10 updates merge: read the capabilities from the merged id map. A peer
            // without the metadata itself may still advertise the extension.
            let metadata_size = merged_metadata_size(
                self.remote_meta_size,
                hs.metadata_size,
                self.ids.remote_id(UT_METADATA),
            );
            self.remote_meta_size = metadata_size;
            // The state may have changed since our handshake went out, before the peer's
            // `upload_only` id was known.
            self.send_upload_only();
            return self
                .emit(PeerEvent::Ext {
                    upload_only: hs.upload_only,
                    metadata_size,
                    pex: self.ids.remote_id(UT_PEX).is_some(),
                    holepunch: self.ids.local_id(UT_HOLEPUNCH).is_some()
                        && self.ids.remote_id(UT_HOLEPUNCH).is_some(),
                    listen_port: hs.listen_port.filter(|p| *p != 0),
                    client: hs
                        .client
                        .as_deref()
                        .and_then(|v| crate::detail::clean_label(v, crate::detail::MAX_CLIENT_LEN)),
                })
                .await;
        }
        let num_pieces = self.pre.is_none().then_some(self.ctx.num_pieces);
        match self.ids.decode_incoming(id, &payload, num_pieces) {
            Some(IncomingExtension::Metadata) => self.on_metadata_msg(payload).await,
            Some(IncomingExtension::Pex) => self.on_pex(&payload).await,
            Some(IncomingExtension::DontHave(piece)) => self.on_dont_have(piece).await,
            Some(IncomingExtension::UploadOnly(on)) => self.emit(PeerEvent::UploadOnly(on)).await,
            Some(IncomingExtension::Holepunch) => self.on_holepunch(&payload).await,
            None => Ok(()),
        }
    }

    /// BEP 54: the peer no longer has the decoded piece.
    async fn on_dont_have(&mut self, piece: u32) -> Result<(), Exit> {
        if let Some(pre) = &mut self.pre {
            // Only a recent individual `have` is taken back before the piece count is known;
            // the scan is bounded so a flood of messages costs O(1) each.
            let start = pre.haves.len().saturating_sub(64);
            if let Some(i) = pre.haves[start..].iter().rposition(|&p| p == piece) {
                pre.haves.swap_remove(start + i);
            }
            return Ok(());
        }
        self.emit(PeerEvent::DontHave(piece)).await
    }

    /// Sends our current `upload_only` state if the peer does not know it yet and offers the
    /// extension message.
    fn send_upload_only(&mut self) {
        if self.upload_only == self.upload_only_sent {
            return;
        }
        if let Some(id) = self.ids.remote_id(UPLOAD_ONLY) {
            self.upload_only_sent = self.upload_only;
            encode(
                &Message::Extended {
                    id,
                    payload: Bytes::copy_from_slice(&[u8::from(self.upload_only)]),
                },
                &mut self.wbuf,
            );
        }
    }

    /// BEP 9: serve requests from our metadata; forward answers to requests we made.
    async fn on_metadata_msg(&mut self, payload: Bytes) -> Result<(), Exit> {
        let msg =
            MetadataMessage::decode_with_max_size(payload, self.ctx.shared.cfg.max_metadata_size)
                .map_err(|_| Exit::Protocol("bad ut_metadata"))?;
        match msg {
            MetadataMessage::Request { piece } => {
                let Some(remote_id) = self.ids.remote_id(UT_METADATA) else {
                    return Ok(());
                };
                let reply = match &self.ctx.info {
                    Some(info) if self.meta_budget > 0 => {
                        self.meta_budget -= 1;
                        serve_request(info, piece)
                    }
                    _ => MetadataMessage::Reject { piece },
                };
                if let Ok(payload) = reply.encode() {
                    encode(
                        &Message::Extended {
                            id: remote_id,
                            payload,
                        },
                        &mut self.wbuf,
                    );
                }
            }
            MetadataMessage::Data {
                piece,
                total_size,
                bytes,
            } => {
                if self.ctx.info.is_none() && self.meta_requested.remove(&piece) {
                    self.emit(PeerEvent::MetaData {
                        piece,
                        total_size,
                        // Copy: a view would pin the whole socket read buffer.
                        bytes: Bytes::copy_from_slice(&bytes),
                    })
                    .await?;
                }
            }
            MetadataMessage::Reject { piece } => {
                if self.meta_requested.remove(&piece) {
                    self.emit(PeerEvent::MetaReject { piece }).await?;
                }
            }
        }
        Ok(())
    }

    /// BEP 11: hand the advertised addresses to the torrent actor (at most one message per
    /// `PEX_MIN_RECV_INTERVAL`, at most 50 addresses each, one per IP).
    async fn on_pex(&mut self, payload: &[u8]) -> Result<(), Exit> {
        if self.ctx.is_private() || !self.ctx.shared.cfg.enable_pex {
            return Ok(());
        }
        let now = Instant::now();
        if self
            .last_pex
            .is_some_and(|t| now.duration_since(t) < PEX_MIN_RECV_INTERVAL)
        {
            return Ok(());
        }
        self.last_pex = Some(now);
        let Ok(msg) = PexMessage::decode(payload) else {
            return Ok(());
        };
        let mut ips = HashSet::new();
        let addrs: Vec<(SocketAddr, PeerFlags)> = msg
            .added
            .iter()
            .filter(|p| ips.insert(p.addr.ip()))
            .map(|p| (p.addr, p.flags))
            .collect();
        if addrs.is_empty() {
            return Ok(());
        }
        let queued = self.ctx.shared.memory.charge(
            Gauge::Pex,
            addrs.capacity() * size_of::<(SocketAddr, PeerFlags)>(),
        );
        self.emit(PeerEvent::Pex(addrs, queued)).await
    }

    /// BEP 55: hand a decoded message to the torrent actor, which owns every decision. A
    /// malformed one is ignored (no reply is defined for it) and at most
    /// `HOLEPUNCH_MSGS_PER_TICK` per second are passed on.
    async fn on_holepunch(&mut self, payload: &[u8]) -> Result<(), Exit> {
        if self.hp_budget == 0 {
            return Ok(());
        }
        self.hp_budget -= 1;
        let Ok(msg) = HolepunchMessage::decode(payload) else {
            return Ok(());
        };
        self.emit(PeerEvent::Holepunch(msg)).await
    }

    /// Install the magnet's full context and announce the snapshot before any later HAVEs.
    fn adopt_metadata(&mut self, ctx: Arc<TorrentCtx>, have: Bitfield) -> Option<PreMeta> {
        let pre = self.pre.take()?;
        self.decoder =
            Decoder::for_pieces(ctx.num_pieces).with_max_block_len(MAX_REQUEST_LEN as usize);
        self.request_window.torrent_bytes = ctx.downloaded.load(Ordering::Relaxed);
        self.ctx = ctx;
        self.have = have;
        self.meta_requested.clear();
        if self.extended {
            self.send_ext_handshake(true);
        }
        self.send_have_state();
        Some(pre)
    }

    async fn replay_availability(&mut self, pre: PreMeta) -> Result<(), Exit> {
        let n = self.ctx.num_pieces;
        match pre.base {
            Some(PreBase::All) => self.emit(PeerEvent::HaveAll).await?,
            Some(PreBase::Empty) => self.emit(PeerEvent::HaveNone).await?,
            Some(PreBase::Bitfield(bytes)) => {
                let bf = Bitfield::from_bytes(&bytes, n).ok_or(Exit::Protocol("bad bitfield"))?;
                if bf.is_full() {
                    self.emit(PeerEvent::HaveAll).await?;
                } else {
                    self.emit(PeerEvent::Bitfield(bf)).await?;
                }
            }
            None => {}
        }
        for p in pre.haves {
            if p >= n {
                return Err(Exit::Protocol("have out of range"));
            }
            self.emit(PeerEvent::Have(p)).await?;
        }
        Ok(())
    }

    /// Counts block bytes as downloaded (tracker stats, snub rate) only once they match an
    /// outstanding request. Anything else (never requested, cancelled, late after a choke)
    /// goes to the torrent's waste counter, and a peer that sends much more of it than it
    /// delivered requested data is disconnected.
    fn on_piece(&mut self, piece: PieceIndex, offset: u32, data: Bytes) -> Result<(), Exit> {
        let len = data.len() as u32;
        let block = BlockRef { piece, offset, len };
        let Some(i) = self.outstanding.iter().position(|r| *r == block) else {
            self.ctx
                .unrequested
                .fetch_add(u64::from(len), Ordering::Relaxed);
            self.unrequested_bytes += u64::from(len);
            if unrequested_excess(self.unrequested_bytes, self.requested_bytes) {
                return Err(Exit::Protocol("unrequested data"));
            }
            return Ok(());
        };
        self.ctx
            .downloaded
            .fetch_add(u64::from(len), Ordering::Relaxed);
        self.counters
            .down
            .fetch_add(u64::from(len), Ordering::Relaxed);
        self.bytes_this_tick += u64::from(len);
        self.requested_bytes += u64::from(len);
        self.outstanding.swap_remove(i);
        self.last_block = Instant::now();
        self.silent_since = self.last_block;
        self.no_blocks_until = None;
        self.unsnub_pending |= self.snubbed.take().is_some();
        self.batch.push((block, data));
        Ok(())
    }

    fn valid_request(&self, b: &BlockRef) -> bool {
        let plen = self.ctx.piece_len(b.piece.0);
        b.len > 0
            && b.len <= BLOCK_SIZE.max(MAX_REQUEST_LEN.min(BLOCK_SIZE * 8))
            && u64::from(b.offset) + u64::from(b.len) <= u64::from(plen)
            && self.have.get(b.piece.0)
    }

    /// Most Allowed Fast bytes a choked peer may get per connection: its whole set twice
    /// (one retry after a failed hash).
    fn allowed_serve_cap(&self) -> u64 {
        2 * u64::from(ALLOWED_FAST_K) * u64::from(self.ctx.piece_len(0))
    }

    fn on_request(&mut self, b: BlockRef) {
        let accept = !self.counters.upload_suspended.load(Ordering::Acquire)
            && (!self.peer_choked
                || (self.allowed_out_has(b.piece.0)
                    && self.allowed_served < self.allowed_serve_cap()))
            && self.valid_request(&b)
            && self.requests.len() < MAX_INCOMING_REQUESTS;
        if accept {
            self.requests.push_back(b);
            self.update_upload_work();
        } else if self.fast {
            encode(&Message::RejectRequest(b), &mut self.wbuf);
        }
    }

    fn update_upload_work(&self) {
        let work = self.requests.len()
            + self
                .in_flight
                .iter()
                .filter(|(_, dropped)| !dropped)
                .count()
            + usize::from(self.wbuf_payload != 0);
        self.counters.upload_work.store(work, Ordering::Release);
    }

    fn suspend_uploads(&mut self) {
        if !self.peer_choked {
            self.peer_choked = true;
            encode(&Message::Choke, &mut self.wbuf);
        }
        for block in self.requests.drain(..) {
            if self.fast {
                encode(&Message::RejectRequest(block), &mut self.wbuf);
            }
        }
        for (block, dropped) in &mut self.in_flight {
            if !*dropped {
                *dropped = true;
                if self.fast {
                    encode(&Message::RejectRequest(*block), &mut self.wbuf);
                }
            }
        }
        self.update_upload_work();
    }

    /// A choke drops every upload request we had accepted: queued ones and reads in flight.
    /// With the Fast extension each gets exactly one `RejectRequest` (BEP 6); the finished
    /// reads are marked so they neither send the piece nor reject a second time.
    fn drop_uploads(&mut self) {
        // BEP 6: requests for our Allowed Fast pieces survive the choke.
        let allowed = &self.allowed_out;
        let is_allowed = |piece: u32| allowed.iter().any(|&(p, sent)| p == piece && sent);
        for b in std::mem::take(&mut self.requests) {
            if is_allowed(b.piece.0) {
                self.requests.push_back(b);
            } else if self.fast {
                encode(&Message::RejectRequest(b), &mut self.wbuf);
            }
        }
        for (b, dropped) in &mut self.in_flight {
            if !*dropped && !is_allowed(b.piece.0) {
                *dropped = true;
                if self.fast {
                    encode(&Message::RejectRequest(*b), &mut self.wbuf);
                }
            }
        }
    }

    fn pump_uploads(&mut self) {
        // Owing the limiter: no new piece data until the earlier bytes are paid for.
        if self.counters.upload_suspended.load(Ordering::Acquire)
            || self.bw.blocked(Direction::Upload)
        {
            return;
        }
        let cap = if self.bw.limited(Direction::Upload) {
            LIMITED_UPLOAD_READ_BYTES
        } else {
            MAX_UPLOAD_READ_BYTES
        };
        // A choked peer only has requests for Allowed Fast pieces queued.
        while self.read_bytes_in_flight < cap {
            let Some(first) = self.requests.front().map(|b| b.piece) else {
                break;
            };
            // Every queued request of the front request's piece, in order, as one batched read
            // (one pread per adjacent run), as far as the in-flight byte bound allows.
            let mut room = cap - self.read_bytes_in_flight;
            let mut blocks: Vec<BlockRef> = Vec::new();
            self.requests.retain(|b| {
                if b.piece != first
                    || blocks.len() >= MAX_BATCH_BLOCKS
                    || (!blocks.is_empty() && (b.len as usize) > room)
                {
                    return true;
                }
                room = room.saturating_sub(b.len as usize);
                blocks.push(*b);
                false
            });
            let bytes: usize = blocks.iter().map(|b| b.len as usize).sum();
            let Ok(batch) = ReadBatch::new(first, &blocks) else {
                // Unreachable for validated requests; never serve it.
                for b in blocks {
                    if self.fast {
                        encode(&Message::RejectRequest(b), &mut self.wbuf);
                    }
                }
                continue;
            };
            let tx = self.up_tx.clone();
            let done_blocks = blocks.clone();
            let payload = self.ctx.disk_payload();
            let len = self.ctx.piece_len(first.0);
            let job = ReadBlocksJob {
                storage: Arc::clone(&self.ctx.storage),
                batch,
                on_done: Box::new(move |r| {
                    let result =
                        r.map_err(|e| payload.range_error("read upload", first, 0, len, &e, true));
                    let _ = tx.send((done_blocks, result));
                }),
            };
            match self.ctx.shared.disk.try_submit_read_blocks(job) {
                Ok(()) => {
                    self.read_bytes_in_flight += bytes;
                    self.in_flight
                        .extend(blocks.into_iter().map(|b| (b, false)));
                }
                Err(_) => {
                    for b in blocks.into_iter().rev() {
                        self.requests.push_front(b);
                    }
                    break;
                }
            }
        }
    }

    fn on_read_done(&mut self, blocks: &[BlockRef], res: Result<Vec<Bytes>, DiskErr>) {
        let bytes: usize = blocks.iter().map(|b| b.len as usize).sum();
        self.read_bytes_in_flight = self.read_bytes_in_flight.saturating_sub(bytes);
        let mut data = match res {
            Ok(data) => Some(data).filter(|data| data.len() == blocks.len()),
            Err(error) => {
                if error.checked_root() {
                    if self
                        .payload_read_error
                        .as_ref()
                        .is_none_or(|pending| !pending.unavailable())
                    {
                        self.payload_read_error = Some(error);
                    }
                } else if matches!(
                    error.kind,
                    io::ErrorKind::NotFound | io::ErrorKind::UnexpectedEof
                ) {
                    for b in blocks {
                        self.lose_piece(b.piece);
                    }
                }
                None
            }
        };
        for (i, &b) in blocks.iter().enumerate() {
            // Prefer a dropped (already rejected) entry when the peer asked for the same block twice.
            let at = self
                .in_flight
                .iter()
                .position(|(x, d)| *x == b && *d)
                .or_else(|| self.in_flight.iter().position(|(x, _)| *x == b));
            if let Some(at) = at
                && self.in_flight.swap_remove(at).1
            {
                continue; // dropped by a choke and rejected already
            }
            let Some(block) = data
                .as_mut()
                .filter(|_| !self.counters.upload_suspended.load(Ordering::Acquire))
                .map(|d| std::mem::take(&mut d[i]))
            else {
                if self.fast {
                    encode(&Message::RejectRequest(b), &mut self.wbuf);
                }
                continue;
            };
            if self.peer_choked {
                if !self.allowed_out_has(b.piece.0)
                    || self.allowed_served >= self.allowed_serve_cap()
                {
                    // BEP 6: a request we will not serve is rejected, not left hanging.
                    if self.fast {
                        encode(&Message::RejectRequest(b), &mut self.wbuf);
                    }
                    continue;
                }
                self.allowed_served += u64::from(b.len);
            }
            encode_piece_header(b.piece, b.offset, b.len, &mut self.wbuf);
            self.wbuf.extend_from_slice(&block);
            self.wbuf_payload += u64::from(b.len);
        }
        debug_assert!(
            !self.in_flight.is_empty() || self.read_bytes_in_flight == 0,
            "upload read bytes leaked"
        );
    }

    /// A piece we announced to this peer cannot be read any more: take it out of our bitfield
    /// (requests for it are refused from now on) and tell the peer with BEP 54 `lt_donthave`
    /// if it understands it.
    fn lose_piece(&mut self, piece: PieceIndex) {
        if !self.have.clear(piece.0) {
            return;
        }
        self.lost.push(piece.0);
        if let Some(id) = self.ids.remote_id(LT_DONTHAVE) {
            encode(
                &Message::Extended {
                    id,
                    payload: Bytes::copy_from_slice(&piece.0.to_be_bytes()),
                },
                &mut self.wbuf,
            );
        }
    }

    /// Tells the torrent about pieces this connection found missing on disk, so the actor (the
    /// owner of the have-set) can recheck, withdraw them from every peer and update its state.
    async fn report_lost(&mut self) -> Result<(), Exit> {
        if let Some(error) = self.payload_read_error.take() {
            self.emit(PeerEvent::PayloadReadError(
                self.ctx.storage_generation,
                error,
            ))
            .await?;
        }
        for piece in std::mem::take(&mut self.lost) {
            self.emit(PeerEvent::StorageLost(self.ctx.storage_generation, piece))
                .await?;
        }
        Ok(())
    }

    fn on_cmd(&mut self, cmd: PeerCmd) {
        match cmd {
            PeerCmd::Interested(on) => {
                if on != self.am_interested {
                    self.am_interested = on;
                    let m = if on {
                        Message::Interested
                    } else {
                        Message::NotInterested
                    };
                    encode(&m, &mut self.wbuf);
                }
            }
            PeerCmd::Blocks(blocks) => {
                self.want_pending = false;
                if blocks.is_empty() {
                    self.request_window.growth_blocked = true;
                    self.no_blocks_until = Some(Instant::now() + Duration::from_secs(1));
                }
                let blocks = if self.am_choked {
                    // Raced with a choke: hand them straight back on the next request round.
                    // If the mailbox is full they are kept and retried (the torrent still
                    // has them reserved for us until it hears of the abort). Allowed Fast
                    // pieces may still be requested.
                    let allowed = &self.allowed_in;
                    let (ok, back): (Vec<_>, Vec<_>) = blocks
                        .into_iter()
                        .partition(|b| allowed.contains(&b.piece.0));
                    self.pending_abort.extend(back);
                    self.flush_aborts();
                    ok
                } else {
                    blocks
                };
                self.send_requests(blocks);
            }
            PeerCmd::StreamBlocks { requests, cancel } => {
                self.want_pending = false;
                if let Some(block) = cancel {
                    self.cancel_request(block);
                }
                if self.am_choked || self.snubbed.is_some() {
                    self.pending_abort.extend(requests);
                } else {
                    self.send_requests(requests);
                }
            }
            PeerCmd::Have(p) => {
                if self.have.set(p.0) {
                    encode(&Message::Have(p), &mut self.wbuf);
                    for (piece, sent) in &mut self.allowed_out {
                        if *piece == p.0 && !*sent {
                            *sent = true;
                            encode(&Message::AllowedFast(p), &mut self.wbuf);
                        }
                    }
                }
            }
            PeerCmd::UploadOnly(on) => {
                self.upload_only = on;
                self.send_upload_only();
            }
            PeerCmd::Cancel(b) => self.cancel_request(b),
            PeerCmd::Retry => self.no_blocks_until = None,
            PeerCmd::StreamPoll => self.stream_poll = true,
            PeerCmd::Choke(choke) => {
                if choke != self.peer_choked {
                    self.peer_choked = choke;
                    if choke {
                        self.drop_uploads();
                        encode(&Message::Choke, &mut self.wbuf);
                    } else {
                        encode(&Message::Unchoke, &mut self.wbuf);
                    }
                }
            }
            PeerCmd::MetaRequest(piece) => {
                if let Some(id) = self.ids.remote_id(UT_METADATA)
                    && self.meta_requested.len() < MAX_META_REQUESTED
                    && let Ok(payload) = (MetadataMessage::Request { piece }).encode()
                {
                    self.meta_requested.insert(piece);
                    encode(&Message::Extended { id, payload }, &mut self.wbuf);
                }
            }
            PeerCmd::HashRequest(request) => {
                if self.hash_pending.len() < MAX_HASH_PENDING
                    && v2hash::encode(&HashMessage::Request(request), &mut self.wbuf).is_ok()
                {
                    self.hash_pending.push((request, Instant::now()));
                }
            }
            PeerCmd::Pex(payload) => {
                if !self.ctx.is_private()
                    && let Some(id) = self.ids.remote_id(UT_PEX)
                {
                    encode(&Message::Extended { id, payload }, &mut self.wbuf);
                }
            }
            PeerCmd::Holepunch(msg) => {
                if let Some(id) = self.ids.remote_id(UT_HOLEPUNCH) {
                    let mut payload = BytesMut::with_capacity(nt_wire::holepunch::MAX_PAYLOAD_LEN);
                    msg.encode(&mut payload);
                    encode(
                        &Message::Extended {
                            id,
                            payload: payload.freeze(),
                        },
                        &mut self.wbuf,
                    );
                }
            }
            PeerCmd::MetadataReady { .. } | PeerCmd::Close | PeerCmd::SuspendUploads(_) => {}
        }
    }

    fn send_requests(&mut self, mut blocks: Vec<BlockRef>) {
        // A rate tick or reqq update may have lowered the target since the picker pull.
        let slots = self
            .request_window
            .target(self.remote_reqq, self.snubbed.is_some())
            .saturating_sub(self.outstanding.len());
        self.pending_abort
            .extend(blocks.drain(slots.min(blocks.len())..));
        if blocks.is_empty() {
            return;
        }
        if self.outstanding.is_empty() {
            // The wait starts with this request, past any earlier idle stretch.
            self.last_block = Instant::now();
            if self.snubbed.is_none() {
                self.silent_since = self.last_block;
            }
        }
        for block in blocks {
            encode(&Message::Request(block), &mut self.wbuf);
            self.outstanding.push(block);
        }
        self.request_window.peak_outstanding = self
            .request_window
            .peak_outstanding
            .max(self.outstanding.len());
    }

    fn cancel_request(&mut self, block: BlockRef) {
        if let Some(index) = self.outstanding.iter().position(|r| *r == block) {
            self.outstanding.swap_remove(index);
            encode(&Message::Cancel(block), &mut self.wbuf);
        }
    }

    /// Delivers kept aborted blocks if the torrent's mailbox has room; otherwise tries again
    /// on the next loop turn (the 1 s tick guarantees one). The torrent releases everything
    /// we still hold when the peer is dropped, so nothing is lost if we exit first.
    fn flush_aborts(&mut self) {
        if self.pending_abort.is_empty() {
            return;
        }
        if let Ok(permit) = self.ctx.events.try_reserve() {
            let blocks = std::mem::take(&mut self.pending_abort);
            permit.send(TorrentMsg::Peer(self.key, PeerEvent::Aborted(blocks)));
        }
    }

    async fn maybe_request(&mut self) -> Result<(), Exit> {
        // Choked: only requests for Allowed Fast pieces (BEP 6) are possible.
        if (self.am_choked && self.allowed_in.is_empty())
            || !self.am_interested
            || self.want_pending
        {
            return Ok(());
        }
        let stream_poll = if self.stream_poll {
            self.stream_poll = false;
            !self.am_choked && self.snubbed.is_none()
        } else {
            false
        };
        let backing_off = self.no_blocks_until.is_some_and(|t| Instant::now() < t);
        if backing_off && !stream_poll {
            return Ok(());
        }
        let target = self
            .request_window
            .target(self.remote_reqq, self.snubbed.is_some());
        // Ask in batches: refill when the queue drops below ~3/4 of the target.
        let outstanding = self.outstanding.len();
        let stream_only = backing_off || outstanding * 4 >= target * 3;
        if stream_only && !stream_poll {
            return Ok(());
        }
        self.want_pending = true;
        if self.am_choked {
            return self
                .emit(PeerEvent::WantAllowed(target.saturating_sub(outstanding)))
                .await;
        }
        self.emit(PeerEvent::WantBlocks(BlockPull {
            target,
            outstanding,
            stream_only,
        }))
        .await
    }

    /// How long a peer that owes us blocks may stay silent before it is snubbed: three times
    /// the time its queue should take at the last rate it delivered, at least [`SNUB_MIN`]
    /// (scaled down with `request_timeout` so tests can use short timeouts) and at most half
    /// of `request_timeout`.
    fn snub_after(&self) -> Duration {
        let cap = self.ctx.shared.cfg.request_timeout / 2;
        let floor = SNUB_MIN.min(cap / 2);
        let queued = self.outstanding.len() as u64 * u64::from(BLOCK_SIZE);
        let expected = (3 * queued)
            .checked_div(self.last_rate)
            .map_or(Duration::ZERO, Duration::from_secs);
        expected.max(floor).min(cap)
    }

    async fn check_inactivity(&mut self, now: Instant, read_from: usize) -> Result<(), Exit> {
        let blocked = self.bw.blocked(Direction::Download);
        self.credit_throttled(now, blocked);
        if blocked || now.duration_since(self.last_recv) <= self.ctx.shared.cfg.peer_timeout {
            return Ok(());
        }
        if self.recv_lowat.is_raised() {
            // Give the normal read a chance to drain bytes queued below the watermark.
            self.set_recv_lowat(1)?;
            self.recv_lowat.suspend_until_read();
            return Ok(());
        }
        if self.recv_lowat.is_suspended() {
            // A tick can win the select, and lowering the watermark may not signal readiness.
            match self.io.try_read_tcp_buf(&mut self.rbuf) {
                Ok(n) => return self.on_socket_read(read_from, n).await,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                // A signal interrupted the read: decide on the next tick.
                Err(error) if error.kind() == io::ErrorKind::Interrupted => return Ok(()),
                Err(error) => return Err(error.into()),
            }
        }
        self.flush().await?;
        Err(Exit::Timeout("inactive"))
    }

    async fn on_tick(&mut self) -> Result<(), Exit> {
        let now = Instant::now();
        self.meta_budget = META_REPLIES_PER_TICK;
        self.hp_budget = HOLEPUNCH_MSGS_PER_TICK;
        self.hash_reqs = 0;
        // The torrent's fetcher gave up on these long ago; free the slots.
        self.hash_pending
            .retain(|(_, at)| now.duration_since(*at) < HASH_PENDING_TTL);
        let cfg = &self.ctx.shared.cfg;
        // While choked only Allowed Fast requests (BEP 6) can be outstanding.
        let waiting = !self.outstanding.is_empty();
        if waiting && now.duration_since(self.silent_since) > cfg.request_timeout {
            return Err(Exit::Timeout("request"));
        }
        if waiting
            && self.snubbed.is_none()
            && now.duration_since(self.last_block) > self.snub_after()
        {
            // Take the blocks back so other peers can fetch them now instead of after
            // `request_timeout`; the peer keeps a small probe queue and is un-snubbed by its
            // next block (or after a while, below).
            self.snubbed = Some(now);
            self.unsnub_pending = false;
            let taken = std::mem::take(&mut self.outstanding);
            for b in &taken {
                encode(&Message::Cancel(*b), &mut self.wbuf);
            }
            self.emit(PeerEvent::Aborted(taken)).await?;
            self.emit(PeerEvent::Snubbed(true)).await?;
        } else if let Some(since) = self.snubbed
            && now.duration_since(since) > cfg.request_timeout / 2
        {
            // Parole: allow normal work again; a peer that is still stuck is snubbed again.
            self.snubbed = None;
            self.unsnub_pending = true;
            self.last_block = now;
        }
        if self.unsnub_pending {
            self.unsnub_pending = false;
            self.emit(PeerEvent::Snubbed(false)).await?;
        }
        if now.duration_since(self.last_send) > KEEPALIVE {
            encode(&Message::KeepAlive, &mut self.wbuf);
        }
        let rate = std::mem::take(&mut self.bytes_this_tick);
        if rate > 0 {
            self.last_rate = rate;
        }
        let can_grow = self.am_interested
            && !self.am_choked
            && self.snubbed.is_none()
            && self.no_blocks_until.is_none_or(|until| now >= until)
            && !self.bw.blocked(Direction::Download);
        self.request_window.on_tick(
            rate,
            self.ctx.downloaded.load(Ordering::Relaxed),
            self.outstanding.len(),
            self.remote_reqq,
            can_grow,
        );
        self.read_sizing.on_tick(&mut self.rbuf, rate);
        Ok(())
    }
}

/// Copy each admitted peer payload once into its own allocation, sized to its byte length.
/// The actor can retain the block without pinning the peer's larger receive allocation.
/// Webseed payloads are assembled separately and do not pass through this helper.
fn detach_blocks(blocks: &mut [(BlockRef, Bytes)]) {
    for (_, data) in blocks {
        *data = Bytes::copy_from_slice(data);
    }
}

/// How long after the download limiter held the socket back reads still give no latency sample.
/// Matches the longest latency the streaming estimator accepts.
const THROTTLE_SAMPLE_HOLDOFF: Duration = Duration::from_secs(10);

/// `read` if it can serve as a latency sample: the limiter is not holding the socket now and
/// was not seen doing so within [`THROTTLE_SAMPLE_HOLDOFF`] before the read (or at all after it).
fn unthrottled_read(
    read: Instant,
    last_throttled: Option<Instant>,
    throttled_now: bool,
) -> Option<Instant> {
    let recent = last_throttled.is_some_and(|t| {
        read.checked_sub(THROTTLE_SAMPLE_HOLDOFF)
            .is_none_or(|from| t > from)
    });
    (!throttled_now && !recent).then_some(read)
}

/// Unrequested block bytes a peer may send beyond what it delivered for our requests before
/// we disconnect it: covers the blocks legitimately in flight when we cancel or get choked,
/// which is up to a full request window ([`MAX_BDP_QUEUE`] blocks of 16 KiB).
const UNREQUESTED_SLACK: u64 = MAX_BDP_QUEUE as u64 * BLOCK_SIZE as u64;

fn unrequested_excess(unrequested: u64, requested: u64) -> bool {
    unrequested > requested.saturating_add(UNREQUESTED_SLACK)
}

/// Request window size: the rate-derived target (at least [`MIN_QUEUE`]), or the small probe
/// queue of a snubbed peer, and in both cases never more than the peer's `reqq`, which is
/// applied last so the minimum cannot exceed what the peer accepts.
fn request_target(queue_target: usize, remote_reqq: usize, snubbed: bool) -> usize {
    let want = if snubbed {
        SNUBBED_QUEUE
    } else {
        queue_target.max(MIN_QUEUE)
    };
    want.min(remote_reqq).max(1)
}

/// The peer's `metadata_size` after an extended handshake: a new non-zero value replaces the
/// old one, an omitted one keeps it, and a peer without `ut_metadata` has none.
fn merged_metadata_size(
    prev: Option<u32>,
    announced: Option<u32>,
    ut_metadata: Option<u8>,
) -> Option<u32> {
    ut_metadata?;
    announced.filter(|s| *s > 0).or(prev)
}

/// True for the first `port` message of a connection only.
fn first_port(seen: &mut bool) -> bool {
    !std::mem::replace(seen, true)
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::io;
    use std::pin::pin;
    use std::task::{Context, Waker};
    use std::time::Duration;

    #[test]
    fn proxied_connections_do_not_exchange_dht_ports() {
        let (dht, _commands) = crate::dht::DhtHandle::test_channel();
        assert_eq!(super::direct_dht_port(Some(&dht), false, false), Some(6881));
        assert_eq!(super::direct_dht_port(Some(&dht), false, true), None);
        assert_eq!(super::direct_dht_port(Some(&dht), true, false), None);
    }

    #[test]
    fn handshake_reply_matches_the_requested_swarm_or_an_offered_upgrade() {
        use nt_core::{Id20, Id32, InfoHash, PeerId};
        use nt_wire::{Handshake, Reserved};

        let v1 = Id20([1; 20]);
        let v2 = Id20([2; 20]);
        let hash = InfoHash::Hybrid {
            v1,
            v2: Id32([2; 32]),
        };
        let handshake = |info_hash, upgrade| Handshake {
            reserved: Reserved::NONE.with_v2(upgrade),
            info_hash,
            peer_id: PeerId::default(),
        };
        let v1_plain = handshake(v1, false);
        let v1_upgrade = handshake(v1, true);
        let v2_plain = handshake(v2, false);
        assert_eq!(
            super::match_reply(&v1_upgrade, &v1_plain, &hash).ok(),
            Some(v1)
        );
        assert_eq!(
            super::match_reply(&v1_upgrade, &v2_plain, &hash).ok(),
            Some(v2)
        );
        assert!(super::match_reply(&v1_plain, &v2_plain, &hash).is_err());
        assert!(super::match_reply(&v2_plain, &v1_plain, &hash).is_err());
        assert!(super::match_reply(&v1_upgrade, &handshake(Id20([3; 20]), false), &hash).is_err());
    }

    #[test]
    fn only_the_first_port_message_counts() {
        let mut seen = false;
        assert!(super::first_port(&mut seen));
        assert!(!super::first_port(&mut seen));
        assert!(!super::first_port(&mut seen));
    }

    use nt_wire::{ExtendedHandshake, ExtensionIds, UT_METADATA};

    use super::{
        Crypto, Established, Exit, Fail, Handshake, IDLE_READ_CHUNK, MAX_BDP_QUEUE, MAX_QUEUE,
        MAX_READ_CHUNK, MIN_QUEUE, MIN_READ, MIN_READ_CHUNK, ReadSizing, RequestWindow, Reserved,
        START_QUEUE, TransportKind,
        TransportKind::{Tcp, Utp},
        UNREQUESTED_SLACK, UtpPolicy, establish_with_fallback, merged_metadata_size,
        plan_transports, request_target, unrequested_excess, utp_connect_with_deadline,
    };
    use bytes::{Bytes, BytesMut};
    use nt_core::{BLOCK_SIZE, BlockRef, Id20, PieceIndex};
    use nt_wire::{Decoder, Message, encode, ut_metadata};

    #[test]
    fn a_read_near_a_throttled_period_is_no_latency_sample() {
        use super::{THROTTLE_SAMPLE_HOLDOFF as HOLD, unthrottled_read};
        use std::time::{Duration, Instant};
        let read = Instant::now() + 2 * HOLD;
        let secs = Duration::from_secs;
        assert_eq!(unthrottled_read(read, None, false), Some(read));
        assert_eq!(unthrottled_read(read, None, true), None);
        // Throttled until shortly before the read, or after it.
        assert_eq!(unthrottled_read(read, Some(read - secs(1)), false), None);
        assert_eq!(unthrottled_read(read, Some(read + secs(1)), false), None);
        // Long ago: no pending request can still be affected.
        assert_eq!(
            unthrottled_read(read, Some(read - HOLD - secs(1)), false),
            Some(read)
        );
    }

    #[test]
    fn request_window_never_exceeds_remote_reqq() {
        // The MIN_QUEUE floor must not lift the window above a tiny reqq.
        assert_eq!(request_target(2, 1, false), 1);
        assert_eq!(request_target(32, 2, false), 2);
        assert_eq!(request_target(2, 250, false), 4); // floor applies under the cap
        assert_eq!(request_target(500, 250, false), 250);
        // Snubbed peers keep the small probe queue, also capped by reqq.
        assert_eq!(request_target(500, 250, true), 2);
        assert_eq!(request_target(500, 1, true), 1);
    }

    #[test]
    fn request_window_probes_then_follows_the_measured_rate() {
        let mut window = RequestWindow::new(0);
        let block = u64::from(BLOCK_SIZE);
        window.on_tick(0, 0, 0, MAX_BDP_QUEUE, true);
        assert_eq!(window.target(MAX_BDP_QUEUE, false), START_QUEUE);
        window.on_tick(2 * block, 2 * block, 0, MAX_BDP_QUEUE, true);
        assert_eq!(window.target(MAX_BDP_QUEUE, false), 6);
        window.on_tick(0, 2 * block, 0, MAX_BDP_QUEUE, true);
        assert_eq!(window.target(MAX_BDP_QUEUE, false), MIN_QUEUE);
        window.on_tick(20 * block, 22 * block, 0, MAX_BDP_QUEUE, true);
        assert_eq!(window.target(MAX_BDP_QUEUE, false), 60);
        window.on_tick(200 * block, 222 * block, 0, MAX_BDP_QUEUE, true);
        assert_eq!(window.target(MAX_BDP_QUEUE, false), MAX_QUEUE);
    }

    #[test]
    fn silent_request_probe_decays_after_a_full_tick_waiting() {
        let mut window = RequestWindow::new(0);
        window.on_tick(0, 0, START_QUEUE, MAX_BDP_QUEUE, true);
        assert_eq!(window.target(MAX_BDP_QUEUE, false), START_QUEUE);
        window.on_tick(0, 0, START_QUEUE, MAX_BDP_QUEUE, true);
        assert_eq!(window.target(MAX_BDP_QUEUE, false), MIN_QUEUE);
    }

    #[test]
    fn dominant_peer_grows_past_the_normal_ceiling_after_two_full_ticks() {
        let mut window = RequestWindow::new(0);
        let rate = MAX_BDP_QUEUE as u64 * u64::from(BLOCK_SIZE);
        window.on_tick(rate, rate, 0, MAX_BDP_QUEUE, true);
        for (tick, expected) in [(2, 128), (3, 192), (4, 288), (5, 432), (6, 500), (7, 500)] {
            window.peak_outstanding = window.target(MAX_BDP_QUEUE, false);
            window.on_tick(rate, tick * rate, 0, MAX_BDP_QUEUE, true);
            assert_eq!(window.target(MAX_BDP_QUEUE, false), expected);
        }
        assert_eq!(window.target(250, false), 250);
        assert_eq!(window.target(1, false), 1);
        window.on_tick(0, 7 * rate, 0, MAX_BDP_QUEUE, true);
        assert_eq!(window.target(MAX_BDP_QUEUE, false), MIN_QUEUE);
    }

    #[test]
    fn request_window_growth_requires_work_dominance_and_no_backpressure() {
        let mut window = RequestWindow::new(0);
        let rate = MAX_BDP_QUEUE as u64 * u64::from(BLOCK_SIZE);
        let mut total = rate;
        window.on_tick(rate, total, 0, MAX_BDP_QUEUE, true);
        for (peak, blocked, can_grow, peers) in [
            (MAX_QUEUE, false, true, 1),
            (MAX_QUEUE - 1, false, true, 1),
            (MAX_QUEUE, false, true, 1),
            (MAX_QUEUE, true, true, 1),
            (MAX_QUEUE, false, true, 1),
            (MAX_QUEUE, false, false, 1),
            (MAX_QUEUE, false, true, 1),
            (MAX_QUEUE, false, true, 3),
        ] {
            total += peers * rate;
            window.peak_outstanding = peak;
            window.growth_blocked = blocked;
            window.on_tick(rate, total, 0, MAX_BDP_QUEUE, can_grow);
            assert_eq!(window.target(MAX_BDP_QUEUE, false), MAX_QUEUE);
        }
    }

    #[test]
    fn read_buffer_grows_for_a_validated_block_and_shrinks_after_quiet_ticks() {
        let mut buf = BytesMut::new();
        let mut sizing = ReadSizing::new(buf.capacity());
        let decoder = Decoder::default();
        sizing.prepare(&mut buf, &decoder);
        assert_eq!(buf.capacity(), IDLE_READ_CHUNK);

        let mut frame = BytesMut::new();
        let block = Message::Piece {
            piece: PieceIndex(0),
            offset: 0,
            data: Bytes::from(vec![7; BLOCK_SIZE as usize]),
        };
        encode(&block, &mut frame);
        buf.extend_from_slice(&frame[..IDLE_READ_CHUNK]);
        assert_eq!(decoder.decode(&mut buf), Ok(None));
        sizing.prepare(&mut buf, &decoder);
        assert_eq!(buf.capacity(), MIN_READ_CHUNK);
        buf.extend_from_slice(&frame[IDLE_READ_CHUNK..]);
        let frozen = decoder.decode(&mut buf);
        assert_eq!(frozen, Ok(Some(block.clone())));

        sizing.on_tick(&mut buf, u64::MAX);
        sizing.prepare(&mut buf, &decoder);
        assert_eq!(buf.capacity(), MAX_READ_CHUNK);
        assert!(buf.capacity() >= MIN_READ);
        sizing.on_tick(&mut buf, 0);
        assert_eq!(buf.capacity(), MAX_READ_CHUNK);
        sizing.on_tick(&mut buf, 0);
        sizing.prepare(&mut buf, &decoder);
        assert_eq!(buf.capacity(), IDLE_READ_CHUNK);
        assert_eq!(frozen, Ok(Some(block)));
    }

    #[test]
    fn detached_block_does_not_pin_receive_chunk() {
        let decoder = Decoder::default();
        let mut buf = BytesMut::with_capacity(MAX_READ_CHUNK);
        for value in [1, 2, 3] {
            encode(
                &Message::Piece {
                    piece: PieceIndex(u32::from(value)),
                    offset: 0,
                    data: Bytes::from(vec![value; BLOCK_SIZE as usize]),
                },
                &mut buf,
            );
        }
        // Keep a nonempty view of the receive allocation to observe its reference count.
        encode(&Message::KeepAlive, &mut buf);
        let mut blocks = Vec::new();
        for _ in 0..3 {
            let Some(Message::Piece {
                piece,
                offset,
                data,
            }) = decoder.decode(&mut buf).unwrap()
            else {
                panic!("expected a Piece frame");
            };
            let len = data.len() as u32;
            blocks.push((BlockRef { piece, offset, len }, data));
        }
        let receive_chunk = buf.freeze();
        assert!(!receive_chunk.is_unique());

        super::detach_blocks(&mut blocks);
        assert!(receive_chunk.is_unique());
        drop(receive_chunk);

        let (block, retained) = blocks.pop().unwrap();
        assert_eq!(block.piece, PieceIndex(3));
        assert_eq!(retained.as_ref(), &[3; BLOCK_SIZE as usize]);
    }

    #[test]
    fn detached_short_tail_has_payload_sized_storage() {
        let tail = b"short tail";
        let mut buf = BytesMut::with_capacity(MAX_READ_CHUNK);
        buf.extend_from_slice(tail);
        let block = BlockRef {
            piece: PieceIndex(0),
            offset: BLOCK_SIZE,
            len: tail.len() as u32,
        };
        let mut blocks = [(block, buf.freeze())];

        super::detach_blocks(&mut blocks);

        let [(actual, data)] = blocks;
        assert_eq!(actual, block);
        let data = data.try_into_mut().expect("independent payload storage");
        assert_eq!(data.as_ref(), tail);
        assert_eq!(data.capacity(), tail.len());
    }

    #[test]
    fn shrunken_read_buffer_can_decode_large_legal_frames() {
        let metadata = ut_metadata::MetadataMessage::Data {
            piece: 0,
            total_size: ut_metadata::PIECE_SIZE,
            bytes: Bytes::from(vec![3; ut_metadata::PIECE_SIZE as usize]),
        };
        let Ok(metadata) = metadata.encode() else {
            panic!("failed to encode the metadata fixture");
        };
        for message in [
            Message::Bitfield(Bytes::from(vec![0xff; MAX_READ_CHUNK + 1])),
            Message::Extended {
                id: 42,
                payload: Bytes::from(vec![1; 64 * 1024]),
            },
            Message::Extended {
                id: 1,
                payload: metadata,
            },
        ] {
            let decoder = Decoder::for_pieces(8 * (MAX_READ_CHUNK as u32 + 1));
            let mut buf = BytesMut::with_capacity(MAX_READ_CHUNK);
            let mut sizing = ReadSizing::new(buf.capacity());
            sizing.on_tick(&mut buf, 0);
            sizing.on_tick(&mut buf, 0);
            sizing.prepare(&mut buf, &decoder);
            assert_eq!(buf.capacity(), IDLE_READ_CHUNK);

            let mut frame = BytesMut::new();
            encode(&message, &mut frame);
            buf.extend_from_slice(&frame[..4]);
            sizing.prepare(&mut buf, &decoder);
            assert_eq!(buf.capacity(), IDLE_READ_CHUNK);
            buf.extend_from_slice(&frame[4..6]);
            assert_eq!(decoder.decode(&mut buf), Ok(None));
            sizing.prepare(&mut buf, &decoder);
            assert!(buf.capacity() >= frame.len());
            buf.extend_from_slice(&frame[6..]);
            assert_eq!(decoder.decode(&mut buf), Ok(Some(message)));
            assert!(buf.is_empty());
            sizing.on_tick(&mut buf, 0);
            sizing.prepare(&mut buf, &decoder);
            assert_eq!(buf.capacity(), IDLE_READ_CHUNK);
        }
    }

    #[test]
    fn unrequested_bytes_are_bounded() {
        let mib = 1024 * 1024;
        let slack = UNREQUESTED_SLACK;
        assert!(slack >= 500 * 16 * 1024);
        assert!(!unrequested_excess(slack, 0));
        assert!(unrequested_excess(slack + 1, 0));
        assert!(!unrequested_excess(10 * mib + slack, 10 * mib));
        assert!(unrequested_excess(10 * mib + slack + 1, 10 * mib));
    }

    /// Applies a handshake the way the peer loop does.
    fn apply(
        ids: &mut ExtensionIds,
        prev: Option<u32>,
        m: &[(&str, u8)],
        size: Option<u32>,
    ) -> Option<u32> {
        let hs = ExtendedHandshake {
            m: m.iter().map(|(n, i)| ((*n).to_owned(), *i)).collect(),
            metadata_size: size,
            ..ExtendedHandshake::default()
        };
        ids.set_remote(&hs);
        merged_metadata_size(prev, hs.metadata_size, ids.remote_id(UT_METADATA))
    }

    #[test]
    fn metadata_size_survives_updates_and_ut_metadata_removal() {
        let mut ids = ExtensionIds::with_defaults();
        let first = apply(&mut ids, None, &[(UT_METADATA, 3)], Some(1000));
        assert_eq!(first, Some(1000));
        // An update that omits both the map entry and the size keeps both.
        assert_eq!(apply(&mut ids, first, &[("ut_pex", 4)], None), Some(1000));
        // A new size replaces the old one.
        assert_eq!(apply(&mut ids, first, &[], Some(2000)), Some(2000));
        // Disabling ut_metadata drops the size, even if the peer repeats it.
        assert_eq!(
            apply(&mut ids, first, &[(UT_METADATA, 0)], Some(1000)),
            None
        );
        // Re-enabling without a size does not resurrect the dropped one.
        assert_eq!(apply(&mut ids, None, &[(UT_METADATA, 5)], None), None);
    }

    #[test]
    fn transport_plans() {
        // No uTP socket or policy: TCP only.
        assert_eq!(
            plan_transports(UtpPolicy::Prefer, false, None, true),
            [Some(Tcp), None]
        );
        assert_eq!(
            plan_transports(UtpPolicy::Disabled, true, Some(Utp), true),
            [Some(Tcp), None]
        );
        // Enabled: TCP first, unless the address is known to speak uTP.
        let tcp_first = [Some(Tcp), Some(Utp)];
        let utp_first = [Some(Utp), Some(Tcp)];
        assert_eq!(
            plan_transports(UtpPolicy::Enabled, true, None, false),
            tcp_first
        );
        assert_eq!(
            plan_transports(UtpPolicy::Enabled, true, Some(Tcp), true),
            tcp_first
        );
        assert_eq!(
            plan_transports(UtpPolicy::Enabled, true, None, true),
            utp_first
        );
        assert_eq!(
            plan_transports(UtpPolicy::Enabled, true, Some(Utp), false),
            utp_first
        );
        // Prefer: uTP first until it has failed for the address.
        assert_eq!(
            plan_transports(UtpPolicy::Prefer, true, None, false),
            utp_first
        );
        assert_eq!(
            plan_transports(UtpPolicy::Prefer, true, Some(Utp), false),
            utp_first
        );
        assert_eq!(
            plan_transports(UtpPolicy::Prefer, true, Some(Tcp), true),
            tcp_first
        );
    }

    fn established_for_test(stream: TransportKind) -> Established<TransportKind> {
        let swarm_id = Id20([1; 20]);
        Established {
            stream,
            swarm_id,
            remote: Handshake {
                reserved: Reserved::NONE,
                info_hash: swarm_id,
                peer_id: Id20([2; 20]),
            },
            buf: BytesMut::new(),
            crypto: Crypto::plain(),
            fell_back: false,
            transport_fell_back: false,
            proxied: false,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn utp_connect_deadline_triggers_tcp_fallback() {
        let order = plan_transports(UtpPolicy::Prefer, true, None, false);
        let (reply, receiver) = tokio::sync::oneshot::channel::<io::Result<()>>();
        let mut receiver = Some(receiver);
        let attempts = RefCell::new(Vec::new());
        let mut run = pin!(establish_with_fallback(order, |kind| {
            attempts.borrow_mut().push(kind);
            let receiver = receiver.take();
            async move {
                if kind == Utp {
                    let receiver = receiver.expect("only one uTP open is planned");
                    utp_connect_with_deadline(Duration::from_millis(700), async {
                        receiver.await.expect("the reply sender stays alive")
                    })
                    .await
                    .map_err(|exit| {
                        assert!(matches!(exit, Exit::Timeout("utp connect")), "{exit:?}");
                        Fail::Connect(exit)
                    })?;
                }
                Ok(established_for_test(kind))
            }
        }));
        let mut cx = Context::from_waker(Waker::noop());

        // Arm the deadline before moving the clock.
        assert!(run.as_mut().poll(&mut cx).is_pending());
        tokio::time::advance(Duration::from_millis(699)).await;
        assert!(run.as_mut().poll(&mut cx).is_pending());
        assert_eq!(*attempts.borrow(), [Utp]);
        assert!(!reply.is_closed());

        tokio::time::advance(Duration::from_millis(1)).await;
        // Advancing the clock does not wait for the timer driver to process expired timers.
        let est = tokio::time::timeout(Duration::from_millis(5), run.as_mut())
            .await
            .expect("the uTP deadline must trigger fallback")
            .expect("TCP must succeed after the uTP deadline");
        assert_eq!(*attempts.borrow(), [Utp, Tcp]);
        assert_eq!(est.stream, Tcp);
        assert!(est.transport_fell_back);
        assert!(
            reply.is_closed(),
            "the timed-out uTP open must be cancelled"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn utp_handshake_failure_does_not_trigger_tcp_fallback() {
        let order = plan_transports(UtpPolicy::Prefer, true, None, false);
        let mut attempts = Vec::new();
        let result = establish_with_fallback(order, |kind| {
            attempts.push(kind);
            async move {
                if kind == Utp {
                    utp_connect_with_deadline(Duration::from_millis(700), async { Ok(()) })
                        .await
                        .map_err(Fail::Connect)?;
                    return Err(Fail::Other(Exit::Protocol("bad handshake")));
                }
                Ok(established_for_test(kind))
            }
        })
        .await;

        assert!(matches!(result, Err(Exit::Protocol("bad handshake"))));
        assert_eq!(attempts, [Utp]);
    }

    #[test]
    fn only_our_close_and_a_clean_remote_eof_are_clean() {
        assert!(super::is_clean_close(&Ok(())));
        assert!(super::is_clean_close(&Err(Exit::RemoteEof)));
        assert!(!super::is_clean_close(&Err(Exit::Closed)));
        assert!(!super::is_clean_close(&Err(Exit::Protocol("bad message"))));
        assert!(!super::is_clean_close(&Err(Exit::Timeout("inactivity"))));
        assert!(!super::is_clean_close(&Err(Exit::Io(io::Error::from(
            io::ErrorKind::ConnectionReset
        )))));
    }
}

#[cfg(test)]
#[path = "peer_have_tests.rs"]
mod have_tests;
