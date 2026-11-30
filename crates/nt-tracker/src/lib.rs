//! HTTP and UDP (BEP 15) tracker client.
//!
//! The protocol logic is sans-IO: [`http`] builds announce/scrape URLs and parses bencoded
//! responses, [`udp`] encodes/decodes BEP 15 packets and holds the connection-id validity and
//! retransmit rules (time is passed in). [`client`] is a thin tokio/reqwest layer on top.

#![forbid(unsafe_code)]

pub mod client;
mod dns;
pub mod http;
mod limits;
mod policy;
pub use limits::ResponseLimits;
pub use policy::{TrackerPolicy, is_public_peer_addr, tracker_log_origin};
pub mod scheduler;
mod types;
pub mod udp;
pub mod udp_client;

pub use client::{
    ClientConfig, ClientLimits, ConnectionCache, DualAnnounce, DualAnnounceOptions, HttpTracker,
    TrackerClient, UdpAnnounceEndpoints, UdpTracker, announce,
};
pub use types::{
    AnnounceRequest, AnnounceResponse, Event, HttpTrackerSource, ScrapeEntry, ScrapeResponse,
    TrackerError,
};
