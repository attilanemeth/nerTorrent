//! Sans-IO Mainline DHT. Drive one DHT per address family with caller-supplied
//! time, datagrams and startup entropy, then drain its outgoing datagrams and events.
//! The caller owns UDP I/O, bandwidth limits and periodic torrent announces.
//! [`driver::DualStackDhtDriver`] coordinates IPv4 and IPv6 instances for BEP 32.
//!
//! For BEP 44, build mutable signing input with [`item::signing_buffer`], sign
//! it outside this crate, and pass the resulting [`Item`] to [`Dht::start_put_item`].
//! Use [`Dht::start_get_item`] for immutable and unsalted targets and
//! [`Dht::start_get_salted_item`] when the public key and salt are known.
//! For BEP 46, [`bep46::sign_item`] builds a publishable item using the
//! caller's signing key. Consumers start a lookup with [`Dht::resolve_mutable`]
//! and drain updates through [`Dht::poll_mutable_event`]. Use
//! [`Dht::poll_resolve_mutable`] from a caller-owned timer to check for updates.
//! Publishers can reuse their signed item for periodic BEP 44 republication.
//! Outgoing requests use four-byte transaction IDs. BEP 44 puts with a large
//! value, salt, CAS, long sequence numbers, or a large remote token can exceed
//! the 1232-byte UDP payload budget of an IPv6 path with a 1280-byte MTU.
//! Puts are capped at 1452 bytes, which fits a 1500-byte IPv6 MTU with UDP
//! and no extension headers. Such a put may fragment or fail on smaller paths.
//! Item replies are capped at 1232 bytes and trim referrals and optional
//! envelope metadata as needed to fit the item.
//! [`Dht::start_sample_infohashes`] emits [`Event::SamplesFound`] for each
//! BEP 51 response, followed by [`Event::LookupDone`].
//! [`Dht::scrape`] merges BEP 33 filters and emits an [`Event::ScrapeDone`]
//! with the lookup ID and separate seed and non-seed estimates.
//! [`driver::DualStackDhtDriver::start_scrape`] combines filters from both
//! address families and returns merged and per-family estimates in
//! [`driver::DualStackOut::ScrapeDone`].

#![forbid(unsafe_code)]

pub mod bep46;
pub mod driver;
pub mod id;
pub mod item;
pub mod krpc;
pub mod lookup;
pub mod node;
pub mod routing;
mod scrape;
pub mod token;

pub use id::{InfoHash, NodeId};
pub use item::{Item, ItemError, MutableItem};
pub use node::{Config, Dht, DhtLimits, Event, IncomingError, Outgoing, QueryRates, StartError};
