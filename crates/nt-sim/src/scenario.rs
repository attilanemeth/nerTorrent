//! Public scenario description and the [`Report`] a run produces.

use std::time::Duration;

use crate::engine;

/// Properties of one node's network attachment. The path `a → b` has latency
/// `a.latency + b.latency`, jitter `a.jitter + b.jitter` and loss
/// `1 - (1 - a.loss)(1 - b.loss)`; upload bandwidth is the *sender's* and is shared by all
/// its connections (one FIFO uplink queue per node). Download bandwidth is not limited.
#[derive(Clone, Copy, Debug)]
pub struct NodeLink {
    /// Upload rate in bytes per second (`0` = unlimited).
    pub up_bytes_per_sec: u64,
    /// One-way latency from this node to the "core" (so RTT between two equal nodes is
    /// `4 × latency`).
    pub latency: Duration,
    /// Uniform extra one-way latency in `[0, jitter)`.
    pub jitter: Duration,
    /// Per-packet loss probability in `[0, 1)`.
    pub loss: f64,
}

impl Default for NodeLink {
    fn default() -> Self {
        Self {
            up_bytes_per_sec: 10 * 1024 * 1024,
            latency: Duration::from_millis(5),
            jitter: Duration::ZERO,
            loss: 0.0,
        }
    }
}

/// What a node does.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Role {
    /// Has every piece from the start and serves them honestly.
    Seeder,
    /// Starts empty, downloads with a real [`nt_picker::Picker`], uploads what it has, and
    /// keeps seeding after completion.
    Leecher,
    /// Claims every piece but serves garbage for `percent` % of them (chosen from the seed).
    Corrupt {
        /// Share of pieces served corrupted, 0..=100.
        percent: u8,
    },
}

/// One node of a scenario.
#[derive(Clone, Copy, Debug)]
pub struct NodeSpec {
    /// Behaviour.
    pub role: Role,
    /// Network attachment.
    pub link: NodeLink,
    /// Virtual time at which the node joins and connects to every node already present.
    pub join_at: Duration,
}

/// Request pipeline sizing (ARCHITECTURE §5).
#[derive(Clone, Copy, Debug)]
pub enum Pipeline {
    /// Always keep exactly this many requests outstanding per connection.
    Fixed(usize),
    /// Slow start (+1 per block received until the rate gain over a 500 ms window drops
    /// below 10 kB/s), then `rate × horizon / 16 KiB` clamped to `[2, max]`.
    RateBased {
        /// How many seconds of data to keep in flight.
        horizon: Duration,
        /// Upper clamp.
        max: usize,
    },
}

impl Default for Pipeline {
    fn default() -> Self {
        Self::RateBased {
            horizon: Duration::from_secs(3),
            max: 64,
        }
    }
}

/// A scenario: torrent geometry, nodes, and knobs. Build with the chained methods, then
/// [`Scenario::run`].
#[derive(Clone, Debug)]
pub struct Scenario {
    pub(crate) seed: u64,
    pub(crate) piece_count: u32,
    pub(crate) piece_len: u32,
    pub(crate) last_piece_trim: u32,
    pub(crate) nodes: Vec<NodeSpec>,
    pub(crate) pipeline: Pipeline,
    pub(crate) disk_delay: Duration,
    pub(crate) ban_threshold: u32,
    pub(crate) max_events: u64,
    pub(crate) max_time: Duration,
}

impl Scenario {
    /// Empty scenario: 16 pieces of 256 KiB, no nodes.
    #[must_use]
    pub fn new(seed: u64) -> Self {
        Self {
            seed,
            piece_count: 16,
            piece_len: 256 * 1024,
            last_piece_trim: 0,
            nodes: Vec::new(),
            pipeline: Pipeline::default(),
            disk_delay: Duration::ZERO,
            ban_threshold: 24,
            max_events: 20_000_000,
            max_time: Duration::from_secs(3600),
        }
    }

    /// Torrent geometry. `piece_len` must be a multiple of 16 KiB.
    #[must_use]
    pub fn pieces(mut self, count: u32, piece_len: u32) -> Self {
        assert!(count > 0 && piece_len > 0 && piece_len.is_multiple_of(16 * 1024));
        self.piece_count = count;
        self.piece_len = piece_len;
        self
    }

    /// Makes the last piece shorter by `trim` bytes (must be `< piece_len`).
    #[must_use]
    pub fn last_piece_trim(mut self, trim: u32) -> Self {
        assert!(trim < self.piece_len);
        self.last_piece_trim = trim;
        self
    }

    /// Adds one node.
    #[must_use]
    pub fn node(mut self, role: Role, link: NodeLink, join_at: Duration) -> Self {
        self.nodes.push(NodeSpec {
            role,
            link,
            join_at,
        });
        self
    }

    /// Adds `n` seeders present from time zero.
    #[must_use]
    pub fn seeders(mut self, n: usize, link: NodeLink) -> Self {
        for _ in 0..n {
            self = self.node(Role::Seeder, link, Duration::ZERO);
        }
        self
    }

    /// Adds `n` leechers present from time zero.
    #[must_use]
    pub fn leechers(mut self, n: usize, link: NodeLink) -> Self {
        for _ in 0..n {
            self = self.node(Role::Leecher, link, Duration::ZERO);
        }
        self
    }

    /// Adds one leecher joining at `join_at`.
    #[must_use]
    pub fn leecher_at(self, link: NodeLink, join_at: Duration) -> Self {
        self.node(Role::Leecher, link, join_at)
    }

    /// Adds a peer that corrupts `percent` % of the pieces it serves.
    #[must_use]
    pub fn corrupt_peer(self, percent: u8, link: NodeLink) -> Self {
        self.node(Role::Corrupt { percent }, link, Duration::ZERO)
    }

    /// Request pipeline policy.
    #[must_use]
    pub fn pipeline(mut self, p: Pipeline) -> Self {
        self.pipeline = p;
        self
    }

    /// Simulated disk: delay between "last block received" and "hash result known".
    /// This is the hook for a future disk model; it is zero by default.
    #[must_use]
    pub fn disk_delay(mut self, d: Duration) -> Self {
        self.disk_delay = d;
        self
    }

    /// Safety valve against runaway runs.
    #[must_use]
    pub fn limits(mut self, max_events: u64, max_time: Duration) -> Self {
        self.max_events = max_events;
        self.max_time = max_time;
        self
    }

    /// Number of pieces.
    #[must_use]
    pub fn piece_count(&self) -> u32 {
        self.piece_count
    }

    /// Total content length in bytes.
    #[must_use]
    pub fn total_len(&self) -> u64 {
        u64::from(self.piece_count) * u64::from(self.piece_len) - u64::from(self.last_piece_trim)
    }

    /// Runs the scenario to completion (all leechers done, event queue empty, or a limit
    /// hit). Pure function of the scenario: same input, same [`Report`].
    #[must_use]
    pub fn run(&self) -> Report {
        engine::run(self)
    }
}

/// Per-node results.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct NodeReport {
    /// Node index (order of addition).
    pub node: u32,
    /// Role.
    pub role: Role,
    /// Virtual time (ns) the node verified its last piece; `None` for seeders and for
    /// leechers that never finished.
    pub completed_at_ns: Option<u64>,
    /// Bytes put on the wire (segments incl. headers and retransmissions, plus acks).
    pub wire_bytes_sent: u64,
    /// Stream bytes delivered in order to the protocol layer.
    pub stream_bytes_received: u64,
    /// Block payload bytes this node uploaded (first transmission, per `piece` message).
    pub block_bytes_sent: u64,
    /// Block payload bytes this node received.
    pub block_bytes_received: u64,
    /// Received block bytes that were not used: duplicates (endgame), blocks cancelled too
    /// late, and the bytes of pieces that failed their hash.
    pub wasted_bytes: u64,
    /// Number of pieces that failed verification here.
    pub hash_failures: u32,
    /// Transport segments retransmitted.
    pub retransmits: u64,
    /// Peers this node banned for serving bad data.
    pub banned: Vec<u32>,
    /// Pieces verified at the end (seeders report all).
    pub pieces_verified: u32,
}

/// Results of a run. Contains no floats so `==` is exact.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Report {
    /// Virtual time (ns) when the run stopped.
    pub end_ns: u64,
    /// Events processed.
    pub events: u64,
    /// Packets dropped by the network.
    pub packets_dropped: u64,
    /// One entry per node.
    pub nodes: Vec<NodeReport>,
    /// Picker invariant violations found at the end (should be empty).
    pub picker_errors: Vec<String>,
    /// True if a limit (events/time) stopped the run.
    pub hit_limit: bool,
}

impl Report {
    /// Leecher reports.
    pub fn leechers(&self) -> impl Iterator<Item = &NodeReport> {
        self.nodes.iter().filter(|n| n.role == Role::Leecher)
    }

    /// True if every leecher verified every piece.
    #[must_use]
    pub fn all_complete(&self, piece_count: u32) -> bool {
        self.leechers()
            .all(|n| n.completed_at_ns.is_some() && n.pieces_verified == piece_count)
    }

    /// Latest leecher completion time (ns), if all finished.
    #[must_use]
    pub fn last_completion_ns(&self) -> Option<u64> {
        self.leechers()
            .map(|n| n.completed_at_ns)
            .collect::<Option<Vec<_>>>()?
            .into_iter()
            .max()
    }

    /// Sum of block bytes received by leechers.
    #[must_use]
    pub fn total_downloaded(&self) -> u64 {
        self.leechers().map(|n| n.block_bytes_received).sum()
    }

    /// Sum of wasted bytes at leechers.
    #[must_use]
    pub fn total_wasted(&self) -> u64 {
        self.leechers().map(|n| n.wasted_bytes).sum()
    }

    /// Block bytes uploaded by nodes whose role satisfies `pred`.
    #[must_use]
    pub fn uploaded_by(&self, pred: impl Fn(Role) -> bool) -> u64 {
        self.nodes
            .iter()
            .filter(|n| pred(n.role))
            .map(|n| n.block_bytes_sent)
            .sum()
    }
}
