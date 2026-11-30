//! Deterministic simulated swarm with fault injection.
//!
//! Everything runs on a virtual-time [`EventQueue`]: no tokio, no sockets, no threads, no
//! clock reads. A run is a pure function of its [`Scenario`] (including the seed), so a
//! failing scenario replays exactly.
//!
//! # What is modelled
//!
//! * **Peers** drive the real sans-IO crates: `nt_wire` (`encode`, `Decoder`, `Handshake`)
//!   for every byte on the stream and `nt_picker::Picker` for leechers. Seeders and
//!   verified leechers serve requests; leechers keep seeding after completion.
//! * **Transport**: one reliable in-order byte stream per connection, built on
//!   [`SimNetwork`] packets (which can be lost, delayed and jittered/reordered): segments
//!   with sequence numbers, cumulative ACK plus a SACK list, SACK-driven fast retransmit,
//!   an RFC 6298 style adaptive RTO with back-off, and a *fixed* window of 128 × 4 KiB
//!   segments. There is deliberately no congestion control: the interesting variable is the
//!   protocol above, and a fixed window over a shaped uplink is stable and cheap.
//! * **Bandwidth**: each node has one FIFO uplink queue shared by all its connections
//!   (data and ACKs). Download bandwidth is unlimited.
//! * **Piece data** is synthetic: a pure function of `(seed, piece, offset)`; "hashing" is
//!   a 64-bit checksum compared with a per-piece table. A [`Role::Corrupt`] peer serves
//!   wrong bytes for some pieces. Leechers attribute hash failures to the peers that
//!   contributed blocks (strikes split evenly) and ban repeat offenders.
//! * **Choking**: unchoke-all. A peer unchokes every peer that sends `interested`; nobody
//!   chokes afterwards (choke messages are still honoured when received). No tit-for-tat.
//! * **Pipelining**: [`Pipeline::Fixed`] or rate-based with slow start (ARCHITECTURE §5).
//!   Endgame duplicates come from the picker; the receiver sends `cancel` to the other
//!   requester when a block arrives.
//! * **Joins**: nodes join at `join_at` and connect to every node already present (a
//!   perfect tracker, unlimited peer slots).
//!
//! # What is not modelled (yet)
//!
//! uTP/LEDBAT, congestion control, download-rate limits, a simulated disk (the
//! [`Scenario::disk_delay`] hook delays hash results by a fixed time; that is where a disk
//! queue model plugs in), DHT/PEX/trackers, fast extension, peer disconnects/churn, request
//! timeouts (streams are reliable, so requests are only lost when a connection closes).
//!
//! # Adding a scenario
//!
//! Build a [`Scenario`] with the chained builder (`seeders`, `leechers`, `corrupt_peer`,
//! `leecher_at`, `pieces`, ...), call [`Scenario::run`], and assert on the [`Report`].
//! Keep a scenario under ~2 s in a debug build: scale piece counts rather than piece
//! sizes. Add it to `tests/swarm.rs`. Always also assert `report.picker_errors.is_empty()`
//! and `!report.hit_limit`.

#![forbid(unsafe_code)]

mod data;
mod engine;
pub mod many_torrents;
mod net;
mod rng;
mod scenario;
mod time;

pub use net::{Delivery, LinkConfig, NodeId, SimNetwork};
pub use rng::SimRng;
pub use scenario::{NodeLink, NodeReport, NodeSpec, Pipeline, Report, Role, Scenario};
pub use time::{EventQueue, SimInstant};
