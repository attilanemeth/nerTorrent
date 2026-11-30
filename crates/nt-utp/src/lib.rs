//! Sans-IO uTP transport (BEP 29) with LEDBAT congestion control.
//!
//! The caller supplies datagrams, randomness and time. After packet, timer or
//! application input, drain transmits and events, and schedule the next timeout.
//! Poll for a transmit only when the caller can take ownership of the datagram.
//!
//! Use [`conn::Connection`] directly for one stream or [`socket::Socket`] to
//! route datagrams for several peers. The UDP mux should pass owned
//! [`bytes::Bytes`] to `handle_datagram` to retain incoming payloads without
//! copying. Outgoing DATA uses one copy from a queued `Bytes` slice into the
//! contiguous datagram required by the UDP interface. Socket-managed
//! transmissions share a bounded pool of encoding slabs. Use
//! `poll_transmit_into` when the driver owns the reusable output buffer.
//!
//! A driver opens a connection, drains transmits to the network, feeds arriving
//! datagrams back with their receive times, and calls `handle_timeout` when
//! `poll_timeout` is due. Drain `read` on a readable event and retry an
//! incomplete `write` on a writable event. After a close event, continue driving
//! a registered connection until it is reapable to acknowledge late FINs.
//!
//! ```
//! use std::time::Instant;
//! use nt_utp::{Config, Time, conn::Connection};
//!
//! # fn initiate(now: Instant, timestamp_microseconds: u32, random_id: u16, random_seq: u16) {
//! let time = Time { now, timestamp_microseconds };
//! let mut connection = Connection::connect(Config::default(), random_id, random_seq, now);
//! if let Some(syn) = connection.poll_transmit(time) {
//!     assert_eq!(syn.datagram[0], 0x41);
//!     // The caller sends the datagram and later passes the reply back in.
//! }
//! assert!(connection.poll_timeout().is_some());
//! # }
//! # initiate(Instant::now(), 10, 5, 1);
//! ```

#![forbid(unsafe_code)]

pub mod conn;
pub mod ledbat;
pub mod packet;
pub mod pmtu;
pub mod rtt;
pub mod socket;

mod config;

pub use config::{Config, IncomingConfig, Time};
