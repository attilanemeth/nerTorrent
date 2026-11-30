//! The simulation engine: a minimal reliable stream transport, the simulated peers, and the
//! event loop. Everything here is private; the public surface is `scenario.rs`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use nt_core::{BLOCK_SIZE, Bitfield, BlockRef, Id20, MAX_REQUEST_LEN, PieceIndex};
use nt_picker::{BlockOutcome, PeerKey, Picker};
use nt_wire::{Decoder, Handshake, Message, Reserved, encode, encode_piece_header};

use crate::data::{checksum, fill};
use crate::scenario::{NodeLink, NodeReport, Pipeline, Report, Role, Scenario};
use crate::{EventQueue, LinkConfig, NodeId, SimInstant, SimNetwork, SimRng};

/// Maximum segment payload.
const MSS: usize = 4096;
/// Per-packet header overhead charged to the uplink (IP + TCP-ish).
const HEADER: usize = 40;
/// Fixed congestion window, in segments (512 KiB). No congestion control: see crate docs.
const CWND: usize = 128;
/// A node stops cutting new segments while its uplink already has this much queued
/// (like TCP small queues): keeps `cancel` effective and the uplink shared fairly.
const BACKLOG: Duration = Duration::from_millis(25);
const MIN_RTO: Duration = Duration::from_millis(100);
const MAX_RTO: Duration = Duration::from_secs(10);
const INITIAL_RTO: Duration = Duration::from_millis(300);
/// Weight of one hash failure of a piece that came entirely from one peer. Failures of
/// pieces assembled from several peers cannot be attributed (the picker has no parole mode
/// yet), so they give no strikes.
const STRIKE_UNIT: u32 = 12;

#[derive(Debug)]
enum Ev {
    Join(u32),
    Segment {
        from: u32,
        to: u32,
        seq: u64,
        data: Bytes,
    },
    Ack {
        from: u32,
        to: u32,
        cum: u64,
        sacks: Vec<u64>,
    },
    Rto {
        node: u32,
        peer: u32,
    },
    Reset {
        from: u32,
        to: u32,
    },
    Wake {
        node: u32,
    },
    HashDone {
        node: u32,
        piece: u32,
        ok: bool,
    },
}

// ---------------------------------------------------------------------------------------
// Fabric: the simulated network plus per-node uplink shaping.
// ---------------------------------------------------------------------------------------

struct Fabric {
    q: EventQueue<Ev>,
    net: SimNetwork,
    up_bps: Vec<u64>,
    busy: Vec<SimInstant>,
    lat: Vec<Duration>,
    wire_sent: Vec<u64>,
}

impl Fabric {
    fn new(seed: u64, links: &[NodeLink]) -> Self {
        let mut net = SimNetwork::new(seed, LinkConfig::default());
        for (a, la) in links.iter().enumerate() {
            for (b, lb) in links.iter().enumerate() {
                if a != b {
                    net.set_link(
                        NodeId(a as u32),
                        NodeId(b as u32),
                        LinkConfig {
                            latency: la.latency + lb.latency,
                            jitter: la.jitter + lb.jitter,
                            bytes_per_sec: 0,
                            loss: 1.0 - (1.0 - la.loss) * (1.0 - lb.loss),
                        },
                    );
                }
            }
        }
        Self {
            q: EventQueue::new(),
            net,
            up_bps: links.iter().map(|l| l.up_bytes_per_sec).collect(),
            busy: vec![SimInstant::ZERO; links.len()],
            lat: links.iter().map(|l| l.latency).collect(),
            wire_sent: vec![0; links.len()],
        }
    }

    /// Serializes `wire_len` bytes on `from`'s shared uplink, then lets the network decide
    /// loss/latency. Returns the time the last byte left the uplink.
    fn emit(&mut self, from: u32, to: u32, wire_len: usize, ev: Ev) -> SimInstant {
        let f = from as usize;
        let start = self.busy[f].max(self.q.now());
        let bps = self.up_bps[f];
        let tx = Duration::from_nanos(
            (wire_len as u64)
                .saturating_mul(1_000_000_000)
                .checked_div(bps)
                .unwrap_or(0),
        );
        let done = start + tx;
        self.busy[f] = done;
        self.wire_sent[f] += wire_len as u64;
        if let Some(d) = self.net.send(done, NodeId(from), NodeId(to), wire_len) {
            self.q.schedule(d.at, ev);
        }
        done
    }
}

struct Shared {
    data_seed: u64,
    piece_count: u32,
    piece_len: u32,
    total_len: u64,
    sums: Vec<u64>,
    pipeline: Pipeline,
    disk_delay: Duration,
    ban_threshold: u32,
    info_hash: Id20,
}

impl Shared {
    fn plen(&self, piece: u32) -> u32 {
        let start = u64::from(piece) * u64::from(self.piece_len);
        self.total_len
            .saturating_sub(start)
            .min(u64::from(self.piece_len)) as u32
    }
}

struct Env {
    fab: Fabric,
    sh: Shared,
}

// ---------------------------------------------------------------------------------------
// Transport: segments, cumulative ack + SACK list, RFC 6298-style RTO, fixed window.
// ---------------------------------------------------------------------------------------

struct Seg {
    data: Bytes,
    sent_at: SimInstant,
    sacked: bool,
    retx: bool,
    fast: bool,
}

struct Tx {
    /// Encoded stream bytes not yet cut into segments.
    buf: BytesMut,
    /// Sequence number of `inflight[0]`.
    base: u64,
    inflight: VecDeque<Seg>,
    srtt: Option<u64>,
    rttvar: u64,
    rto: Duration,
    timer_pending: bool,
}

impl Tx {
    fn new() -> Self {
        Self {
            buf: BytesMut::new(),
            base: 0,
            inflight: VecDeque::new(),
            srtt: None,
            rttvar: 0,
            rto: INITIAL_RTO,
            timer_pending: false,
        }
    }

    fn sample_rtt(&mut self, r: Duration) {
        let r = u64::try_from(r.as_nanos()).unwrap_or(u64::MAX);
        match self.srtt {
            None => {
                self.srtt = Some(r);
                self.rttvar = r / 2;
            }
            Some(s) => {
                self.rttvar = (3 * self.rttvar + s.abs_diff(r)) / 4;
                self.srtt = Some((7 * s + r) / 8);
            }
        }
        let s = self.srtt.unwrap_or(r);
        let rto = Duration::from_nanos(s.saturating_add((4 * self.rttvar).max(10_000_000)));
        self.rto = rto.clamp(MIN_RTO, MAX_RTO);
    }
}

struct Rx {
    next: u64,
    ooo: BTreeMap<u64, Bytes>,
    buf: BytesMut,
}

/// Puts a segment on the wire; returns the time it finished leaving the uplink.
fn send_seg(env: &mut Env, node: u32, peer: u32, seq: u64, data: &Bytes) -> SimInstant {
    let ev = Ev::Segment {
        from: node,
        to: peer,
        seq,
        data: data.clone(),
    };
    env.fab.emit(node, peer, data.len() + HEADER, ev)
}

fn arm(env: &mut Env, node: u32, peer: u32, tx: &mut Tx) {
    if tx.timer_pending {
        return;
    }
    if let Some(head) = tx.inflight.front() {
        let at = head.sent_at + tx.rto;
        env.fab.q.schedule(at, Ev::Rto { node, peer });
        tx.timer_pending = true;
    }
}

// ---------------------------------------------------------------------------------------
// Peers.
// ---------------------------------------------------------------------------------------

struct Pipe {
    depth: usize,
    slow: bool,
    win_start: SimInstant,
    win_bytes: u64,
    last_rate: f64,
}

impl Pipe {
    fn new(mode: Pipeline, now: SimInstant) -> Self {
        Self {
            depth: match mode {
                Pipeline::Fixed(n) => n.max(1),
                Pipeline::RateBased { .. } => 4,
            },
            slow: true,
            win_start: now,
            win_bytes: 0,
            last_rate: 0.0,
        }
    }

    fn on_block(&mut self, mode: Pipeline, now: SimInstant, len: u32) {
        let Pipeline::RateBased { horizon, max } = mode else {
            return;
        };
        if self.slow {
            self.depth = (self.depth + 1).min(max.max(2));
        }
        self.win_bytes += u64::from(len);
        let elapsed = now.duration_since(self.win_start);
        if elapsed >= Duration::from_millis(500) {
            let rate = self.win_bytes as f64 / elapsed.as_secs_f64();
            if self.slow && rate - self.last_rate < 10_000.0 {
                self.slow = false;
            }
            if !self.slow {
                let d = (rate * horizon.as_secs_f64() / f64::from(BLOCK_SIZE)) as usize;
                self.depth = d.clamp(2, max.max(2));
            }
            self.last_rate = rate;
            self.win_start = now;
            self.win_bytes = 0;
        }
    }
}

struct Conn {
    closed: bool,
    tx: Tx,
    rx: Rx,
    got_hs: bool,
    peer_bf: Option<Bitfield>,
    am_interested: bool,
    am_choking: bool,
    peer_choking: bool,
    /// Requests we sent that are unanswered.
    out: BTreeSet<BlockRef>,
    /// Requests from the peer not yet written to the stream.
    pending: VecDeque<BlockRef>,
    pipe: Pipe,
}

#[derive(Default)]
struct Stats {
    block_sent: u64,
    block_recv: u64,
    stream_recv: u64,
    wasted: u64,
    hash_failures: u32,
    retransmits: u64,
}

struct PieceBuf {
    data: Vec<u8>,
    contributors: BTreeSet<u32>,
}

struct Node {
    id: u32,
    role: Role,
    picker: Option<Picker>,
    corrupt: Vec<bool>,
    conns: BTreeMap<u32, Conn>,
    pieces: BTreeMap<u32, PieceBuf>,
    hashing: BTreeMap<u32, BTreeSet<u32>>,
    strikes: BTreeMap<u32, u32>,
    banned: Vec<u32>,
    stats: Stats,
    completed_at: Option<SimInstant>,
    /// Round-robin cursor for `flush`.
    rr: usize,
    wake_pending: bool,
}

fn put(conn: &mut Conn, msg: &Message) {
    encode(msg, &mut conn.tx.buf);
}

impl Node {
    fn new(id: u32, spec_role: Role, sh: &Shared, seed: u64) -> Self {
        let mut rng = SimRng::new(seed ^ (u64::from(id) + 1).wrapping_mul(0x517c_c1b7_2722_0a95));
        let picker = (spec_role == Role::Leecher)
            .then(|| Picker::with_seed(sh.piece_count, sh.piece_len, sh.total_len, rng.next_u64()));
        let corrupt = match spec_role {
            Role::Corrupt { percent } => (0..sh.piece_count)
                .map(|_| rng.below(100) < u64::from(percent))
                .collect(),
            _ => Vec::new(),
        };
        Self {
            id,
            role: spec_role,
            picker,
            corrupt,
            conns: BTreeMap::new(),
            pieces: BTreeMap::new(),
            hashing: BTreeMap::new(),
            strikes: BTreeMap::new(),
            banned: Vec::new(),
            stats: Stats::default(),
            completed_at: None,
            rr: 0,
            wake_pending: false,
        }
    }

    fn has_piece(&self, p: u32) -> bool {
        self.picker.as_ref().is_none_or(|pk| pk.have(PieceIndex(p)))
    }

    fn bitfield(&self, sh: &Shared) -> Bitfield {
        self.picker
            .as_ref()
            .map_or_else(|| Bitfield::full(sh.piece_count), |pk| pk.we_have().clone())
    }

    fn connect(&mut self, env: &mut Env, peer: u32) {
        let mut conn = Conn {
            closed: false,
            tx: Tx::new(),
            rx: Rx {
                next: 0,
                ooo: BTreeMap::new(),
                buf: BytesMut::new(),
            },
            got_hs: false,
            peer_bf: None,
            am_interested: false,
            am_choking: true,
            peer_choking: true,
            out: BTreeSet::new(),
            pending: VecDeque::new(),
            pipe: Pipe::new(env.sh.pipeline, env.fab.q.now()),
        };
        let mut pid = [0u8; 20];
        pid[..4].copy_from_slice(&self.id.to_be_bytes());
        Handshake {
            reserved: Reserved::NONE,
            info_hash: env.sh.info_hash,
            peer_id: Id20(pid),
        }
        .encode(&mut conn.tx.buf);
        put(&mut conn, &Message::bitfield(&self.bitfield(&env.sh)));
        self.conns.insert(peer, conn);
        self.flush(env);
    }

    /// Writes pending serve requests into the streams and cuts segments, one per connection
    /// per round (round-robin, rotating start), while windows allow and the shared uplink
    /// backlog stays under [`BACKLOG`]. If the backlog blocks us, a `Wake` is scheduled for
    /// when it drains below the limit.
    fn flush(&mut self, env: &mut Env) {
        let node = self.id;
        let peers: Vec<u32> = self.conns.keys().copied().collect();
        let n = peers.len();
        if n == 0 {
            return;
        }
        let start = self.rr % n;
        self.rr = self.rr.wrapping_add(1);
        let mut blocked = false;
        loop {
            let mut progress = false;
            for k in 0..n {
                let peer = peers[(start + k) % n];
                let Some(conn) = self.conns.get_mut(&peer) else {
                    continue;
                };
                if conn.closed {
                    continue;
                }
                while conn.tx.buf.len() < MSS {
                    let Some(b) = conn.pending.pop_front() else {
                        break;
                    };
                    let mut data = vec![0u8; b.len as usize];
                    fill(env.sh.data_seed, b.piece.0, b.offset, &mut data);
                    if self.corrupt.get(b.piece.get()).copied().unwrap_or(false) {
                        data[0] ^= 0xff;
                    }
                    encode_piece_header(b.piece, b.offset, b.len, &mut conn.tx.buf);
                    conn.tx.buf.extend_from_slice(&data);
                    self.stats.block_sent += u64::from(b.len);
                }
                if conn.tx.buf.is_empty() || conn.tx.inflight.len() >= CWND {
                    continue;
                }
                if env.fab.busy[node as usize] > env.fab.q.now() + BACKLOG {
                    blocked = true;
                    continue;
                }
                let len = conn.tx.buf.len().min(MSS);
                let data = conn.tx.buf.split_to(len).freeze();
                let seq = conn.tx.base + conn.tx.inflight.len() as u64;
                let sent_at = send_seg(env, node, peer, seq, &data);
                conn.tx.inflight.push_back(Seg {
                    data,
                    sent_at,
                    sacked: false,
                    retx: false,
                    fast: false,
                });
                progress = true;
            }
            if !progress {
                break;
            }
        }
        for (&peer, conn) in &mut self.conns {
            if !conn.closed {
                arm(env, node, peer, &mut conn.tx);
            }
        }
        if blocked && !self.wake_pending {
            self.wake_pending = true;
            let busy = env.fab.busy[node as usize].as_nanos();
            let at = SimInstant::ZERO
                + Duration::from_nanos(busy.saturating_sub(BACKLOG.as_nanos() as u64));
            env.fab.q.schedule(at, Ev::Wake { node });
        }
    }

    fn on_segment(&mut self, env: &mut Env, from: u32, seq: u64, data: Bytes) {
        let node = self.id;
        let Some(conn) = self.conns.get_mut(&from) else {
            return;
        };
        if conn.closed {
            return;
        }
        let rx = &mut conn.rx;
        if seq == rx.next {
            self.stats.stream_recv += data.len() as u64;
            rx.buf.extend_from_slice(&data);
            rx.next += 1;
            while let Some(d) = rx.ooo.remove(&rx.next) {
                self.stats.stream_recv += d.len() as u64;
                rx.buf.extend_from_slice(&d);
                rx.next += 1;
            }
        } else if seq > rx.next {
            rx.ooo.entry(seq).or_insert(data);
        }
        let ev = Ev::Ack {
            from: node,
            to: from,
            cum: rx.next,
            sacks: rx.ooo.keys().take(64).copied().collect(),
        };
        env.fab.emit(node, from, HEADER, ev);
        self.process(env, from);
    }

    fn on_ack(&mut self, env: &mut Env, from: u32, cum: u64, sacks: &[u64]) {
        let node = self.id;
        let now = env.fab.q.now();
        let Some(conn) = self.conns.get_mut(&from) else {
            return;
        };
        if conn.closed {
            return;
        }
        let tx = &mut conn.tx;
        while tx.base < cum {
            let Some(seg) = tx.inflight.pop_front() else {
                break;
            };
            tx.base += 1;
            if !seg.retx {
                tx.sample_rtt(now.duration_since(seg.sent_at));
            }
        }
        let mut highest = None;
        for &s in sacks {
            if s >= tx.base
                && let Some(seg) = tx.inflight.get_mut((s - tx.base) as usize)
            {
                seg.sacked = true;
                highest = highest.max(Some(s));
            }
        }
        if let Some(h) = highest {
            for i in 0..tx.inflight.len() {
                let seq = tx.base + i as u64;
                if seq + 3 > h {
                    break;
                }
                let cur = &mut tx.inflight[i];
                if cur.sacked || cur.fast {
                    continue;
                }
                cur.fast = true;
                cur.retx = true;
                cur.sent_at = send_seg(env, node, from, seq, &cur.data);
                self.stats.retransmits += 1;
            }
        }
        // `tx` borrow ended; reborrow through the map for flush.
        self.flush(env);
    }

    fn on_rto(&mut self, env: &mut Env, peer: u32) {
        let node = self.id;
        let now = env.fab.q.now();
        let Some(conn) = self.conns.get_mut(&peer) else {
            return;
        };
        let tx = &mut conn.tx;
        tx.timer_pending = false;
        if conn.closed {
            return;
        }
        let Some(head) = tx.inflight.front() else {
            return;
        };
        let deadline = head.sent_at + tx.rto;
        if now < deadline {
            arm(env, node, peer, tx);
            return;
        }
        // Timeout: retransmit the first few unsacked segments, back off.
        tx.rto = (tx.rto * 2).min(MAX_RTO);
        let mut sent = 0;
        for i in 0..tx.inflight.len() {
            if sent == 4 {
                break;
            }
            let seq = tx.base + i as u64;
            let cur = &mut tx.inflight[i];
            if cur.sacked {
                continue;
            }
            cur.retx = true;
            cur.sent_at = send_seg(env, node, peer, seq, &cur.data);
            self.stats.retransmits += 1;
            sent += 1;
        }
        arm(env, node, peer, tx);
    }

    /// Decodes and handles every complete message in the connection's receive buffer.
    fn process(&mut self, env: &mut Env, peer: u32) {
        let Some(conn) = self.conns.get_mut(&peer) else {
            return;
        };
        let mut buf = std::mem::take(&mut conn.rx.buf);
        let dec = Decoder::for_pieces(env.sh.piece_count);
        while let Some(conn) = self.conns.get_mut(&peer) {
            if conn.closed {
                break;
            }
            if !conn.got_hs {
                match Handshake::decode(&mut buf) {
                    Ok(Some(h)) if h.info_hash == env.sh.info_hash => conn.got_hs = true,
                    Ok(None) => break,
                    _ => {
                        self.close_conn(env, peer, true);
                        break;
                    }
                }
                continue;
            }
            match dec.decode(&mut buf) {
                Ok(Some(msg)) => self.on_message(env, peer, msg),
                Ok(None) => break,
                Err(_) => {
                    self.close_conn(env, peer, true);
                    break;
                }
            }
        }
        if let Some(conn) = self.conns.get_mut(&peer) {
            // Nothing can have been appended meanwhile (single-threaded), so just put it back.
            conn.rx.buf = buf;
        }
    }

    fn on_message(&mut self, env: &mut Env, peer: u32, msg: Message) {
        match msg {
            Message::Bitfield(b) => {
                let Some(bf) = Bitfield::from_bytes(&b, env.sh.piece_count) else {
                    self.close_conn(env, peer, true);
                    return;
                };
                if let Some(pk) = &mut self.picker {
                    pk.add_peer_bitfield(&bf);
                }
                if let Some(c) = self.conns.get_mut(&peer) {
                    c.peer_bf = Some(bf);
                }
                self.update_interest(env, peer);
            }
            Message::Have(p) => {
                let Some(c) = self.conns.get_mut(&peer) else {
                    return;
                };
                let Some(bf) = &mut c.peer_bf else {
                    return;
                };
                if bf.set(p.0) {
                    if let Some(pk) = &mut self.picker {
                        pk.peer_has(p);
                    }
                    self.update_interest(env, peer);
                }
            }
            Message::Interested => {
                if let Some(c) = self.conns.get_mut(&peer)
                    && c.am_choking
                {
                    // M1 policy: unchoke every interested peer.
                    c.am_choking = false;
                    put(c, &Message::Unchoke);
                    self.flush(env);
                }
            }
            Message::Choke => {
                if let Some(c) = self.conns.get_mut(&peer) {
                    c.peer_choking = true;
                    c.out.clear();
                }
                if let Some(pk) = &mut self.picker {
                    pk.abort_peer(PeerKey(peer));
                }
            }
            Message::Unchoke => {
                if let Some(c) = self.conns.get_mut(&peer) {
                    c.peer_choking = false;
                    c.pipe = Pipe::new(env.sh.pipeline, env.fab.q.now());
                }
                self.fill_requests(env, peer);
            }
            Message::Request(b) => {
                let ok = b.len > 0
                    && b.len <= MAX_REQUEST_LEN
                    && b.piece.0 < env.sh.piece_count
                    && u64::from(b.offset) + u64::from(b.len) <= u64::from(env.sh.plen(b.piece.0))
                    && b.offset.is_multiple_of(8)
                    && self.has_piece(b.piece.0);
                if let Some(c) = self.conns.get_mut(&peer)
                    && ok
                    && !c.am_choking
                {
                    c.pending.push_back(b);
                    self.flush(env);
                }
            }
            Message::Cancel(b) => {
                if let Some(c) = self.conns.get_mut(&peer) {
                    c.pending.retain(|x| *x != b);
                }
            }
            Message::Piece {
                piece,
                offset,
                data,
            } => self.on_block(env, peer, piece, offset, &data),
            _ => {}
        }
    }

    fn update_interest(&mut self, env: &mut Env, peer: u32) {
        let Some(pk) = &self.picker else {
            return;
        };
        let Some(c) = self.conns.get_mut(&peer) else {
            return;
        };
        let Some(bf) = &c.peer_bf else {
            return;
        };
        if c.closed {
            return;
        }
        let want = pk.is_interesting(bf);
        if want != c.am_interested {
            c.am_interested = want;
            put(
                c,
                &if want {
                    Message::Interested
                } else {
                    Message::NotInterested
                },
            );
            self.flush(env);
        }
        self.fill_requests(env, peer);
    }

    fn fill_requests(&mut self, env: &mut Env, peer: u32) {
        let Some(pk) = &mut self.picker else {
            return;
        };
        let Some(c) = self.conns.get_mut(&peer) else {
            return;
        };
        let Some(bf) = &c.peer_bf else {
            return;
        };
        if c.closed || c.peer_choking || !c.am_interested || pk.is_complete() {
            return;
        }
        let want = c.pipe.depth.saturating_sub(c.out.len());
        if want == 0 {
            return;
        }
        let mut picks = Vec::new();
        pk.pick(PeerKey(peer), bf, want, &mut picks);
        if picks.is_empty() {
            return;
        }
        for b in picks {
            c.out.insert(b);
            put(c, &Message::Request(b));
        }
        self.flush(env);
    }

    fn on_block(&mut self, env: &mut Env, peer: u32, piece: PieceIndex, offset: u32, data: &[u8]) {
        let len = data.len() as u32;
        self.stats.block_recv += u64::from(len);
        let b = BlockRef { piece, offset, len };
        let now = env.fab.q.now();
        let Some(c) = self.conns.get_mut(&peer) else {
            return;
        };
        let requested = c.out.remove(&b);
        let Some(pk) = &mut self.picker else {
            self.stats.wasted += u64::from(len);
            return;
        };
        if !requested || c.closed {
            // Unsolicited, or cancelled but already on the wire.
            self.stats.wasted += u64::from(len);
            self.fill_requests(env, peer);
            return;
        }
        c.pipe.on_block(env.sh.pipeline, now, len);
        let requesters = pk.block_requesters(b);
        match pk.on_block_received(b) {
            BlockOutcome::Ignored => self.stats.wasted += u64::from(len),
            outcome => {
                let plen = env.sh.plen(piece.0) as usize;
                let pb = self.pieces.entry(piece.0).or_insert_with(|| PieceBuf {
                    data: vec![0; plen],
                    contributors: BTreeSet::new(),
                });
                pb.data[offset as usize..(offset + len) as usize].copy_from_slice(data);
                pb.contributors.insert(peer);
                for r in requesters.into_iter().flatten() {
                    if r.0 != peer
                        && let Some(oc) = self.conns.get_mut(&r.0)
                        && oc.out.remove(&b)
                    {
                        put(oc, &Message::Cancel(b));
                        self.flush(env);
                    }
                }
                if outcome == BlockOutcome::PieceComplete(piece)
                    && let Some(pb) = self.pieces.remove(&piece.0)
                {
                    let ok = checksum(&pb.data) == env.sh.sums[piece.get()];
                    self.hashing.insert(piece.0, pb.contributors);
                    env.fab.q.schedule_in(
                        env.sh.disk_delay,
                        Ev::HashDone {
                            node: self.id,
                            piece: piece.0,
                            ok,
                        },
                    );
                }
            }
        }
        self.fill_requests(env, peer);
    }

    fn on_hash_done(&mut self, env: &mut Env, piece: u32, ok: bool) {
        let Some(pk) = &mut self.picker else {
            return;
        };
        pk.on_hash_result(PieceIndex(piece), ok);
        let contributors = self.hashing.remove(&piece).unwrap_or_default();
        let peers: Vec<u32> = self.conns.keys().copied().collect();
        if ok {
            if pk.is_complete() && self.completed_at.is_none() {
                self.completed_at = Some(env.fab.q.now());
            }
            for &p in &peers {
                if let Some(c) = self.conns.get_mut(&p)
                    && !c.closed
                {
                    put(c, &Message::Have(PieceIndex(piece)));
                }
                self.flush(env);
                self.update_interest(env, p);
            }
        } else {
            self.stats.hash_failures += 1;
            self.stats.wasted += u64::from(env.sh.plen(piece));
            let sole = if contributors.len() == 1 {
                STRIKE_UNIT
            } else {
                0
            };
            for c in contributors.into_iter().filter(|_| sole > 0) {
                let s = self.strikes.entry(c).or_insert(0);
                *s += sole;
                if *s >= env.sh.ban_threshold && !self.banned.contains(&c) {
                    self.banned.push(c);
                    self.close_conn(env, c, true);
                }
            }
            for &p in &peers {
                self.fill_requests(env, p);
            }
        }
    }

    fn close_conn(&mut self, env: &mut Env, peer: u32, notify: bool) {
        let Some(c) = self.conns.get_mut(&peer) else {
            return;
        };
        if c.closed {
            return;
        }
        c.closed = true;
        c.out.clear();
        c.pending.clear();
        c.tx.inflight.clear();
        c.tx.buf.clear();
        if let (Some(pk), Some(bf)) = (&mut self.picker, c.peer_bf.take()) {
            pk.remove_peer_bitfield(&bf);
            pk.abort_peer(PeerKey(peer));
        }
        if notify {
            let delay = env.fab.lat[self.id as usize] + env.fab.lat[peer as usize];
            env.fab.q.schedule_in(
                delay,
                Ev::Reset {
                    from: self.id,
                    to: peer,
                },
            );
        }
        let peers: Vec<u32> = self.conns.keys().copied().collect();
        for p in peers {
            self.fill_requests(env, p);
        }
    }
}

// ---------------------------------------------------------------------------------------
// Runner.
// ---------------------------------------------------------------------------------------

pub(crate) fn run(sc: &Scenario) -> Report {
    let links: Vec<NodeLink> = sc.nodes.iter().map(|s| s.link).collect();
    let total_len = sc.total_len();
    let data_seed = sc.seed ^ 0xda7a_da7a_da7a_da7a;
    let sums: Vec<u64> = (0..sc.piece_count)
        .map(|p| {
            let start = u64::from(p) * u64::from(sc.piece_len);
            let len = total_len.saturating_sub(start).min(u64::from(sc.piece_len)) as usize;
            let mut buf = vec![0u8; len];
            fill(data_seed, p, 0, &mut buf);
            checksum(&buf)
        })
        .collect();
    let sh = Shared {
        data_seed,
        piece_count: sc.piece_count,
        piece_len: sc.piece_len,
        total_len,
        sums,
        pipeline: sc.pipeline,
        disk_delay: sc.disk_delay,
        ban_threshold: sc.ban_threshold,
        info_hash: Id20([0x5a; 20]),
    };
    let mut nodes: Vec<Node> = sc
        .nodes
        .iter()
        .enumerate()
        .map(|(i, s)| Node::new(i as u32, s.role, &sh, sc.seed))
        .collect();
    let mut env = Env {
        fab: Fabric::new(sc.seed, &links),
        sh,
    };
    for (i, s) in sc.nodes.iter().enumerate() {
        env.fab
            .q
            .schedule(SimInstant::ZERO + s.join_at, Ev::Join(i as u32));
    }
    let leecher_total = nodes.iter().filter(|x| x.role == Role::Leecher).count();
    let mut joined: Vec<u32> = Vec::new();
    let mut events = 0u64;
    let mut hit_limit = false;
    let deadline = SimInstant::ZERO + sc.max_time;
    while let Some((at, ev)) = env.fab.q.pop() {
        events += 1;
        if events > sc.max_events || at > deadline {
            hit_limit = true;
            break;
        }
        match ev {
            Ev::Join(id) => {
                for &o in &joined {
                    nodes[id as usize].connect(&mut env, o);
                    nodes[o as usize].connect(&mut env, id);
                }
                joined.push(id);
            }
            Ev::Segment {
                from,
                to,
                seq,
                data,
            } => nodes[to as usize].on_segment(&mut env, from, seq, data),
            Ev::Ack {
                from,
                to,
                cum,
                sacks,
            } => nodes[to as usize].on_ack(&mut env, from, cum, &sacks),
            Ev::Rto { node, peer } => nodes[node as usize].on_rto(&mut env, peer),
            Ev::Reset { from, to } => nodes[to as usize].close_conn(&mut env, from, false),
            Ev::Wake { node } => {
                nodes[node as usize].wake_pending = false;
                nodes[node as usize].flush(&mut env);
            }
            Ev::HashDone { node, piece, ok } => {
                nodes[node as usize].on_hash_done(&mut env, piece, ok);
            }
        }
        if leecher_total > 0
            && nodes
                .iter()
                .filter(|x| x.role == Role::Leecher)
                .all(|x| x.completed_at.is_some())
        {
            break;
        }
    }
    let mut picker_errors = Vec::new();
    let reports = nodes
        .iter()
        .map(|nd| {
            if let Some(pk) = &nd.picker
                && let Err(e) = pk.check_invariants()
            {
                picker_errors.push(format!("node {}: {e}", nd.id));
            }
            NodeReport {
                node: nd.id,
                role: nd.role,
                completed_at_ns: nd.completed_at.map(SimInstant::as_nanos),
                wire_bytes_sent: env.fab.wire_sent[nd.id as usize],
                stream_bytes_received: nd.stats.stream_recv,
                block_bytes_sent: nd.stats.block_sent,
                block_bytes_received: nd.stats.block_recv,
                wasted_bytes: nd.stats.wasted,
                hash_failures: nd.stats.hash_failures,
                retransmits: nd.stats.retransmits,
                banned: nd.banned.clone(),
                pieces_verified: nd
                    .picker
                    .as_ref()
                    .map_or(env.sh.piece_count, |pk| pk.we_have().count_ones()),
            }
        })
        .collect();
    Report {
        end_ns: env.fab.q.now().as_nanos(),
        events,
        packets_dropped: env.fab.net.dropped,
        nodes: reports,
        picker_errors,
        hit_limit,
    }
}
