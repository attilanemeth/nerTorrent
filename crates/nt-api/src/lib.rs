//! Runtime-independent commands, snapshots and alerts for the engine and its clients.
//!
//! This crate is the data contract between the engine (`nt-engine`) and a user interface.
//! It has no runtime and no I/O; every type is plain data with serde support, so a UI can
//! also receive it as JSON (the desktop app does).
//!
//! - [`command`]: what a client asks the engine to do ([`command::Command`]) and the reply.
//! - [`snapshot`]: the state a client shows ([`snapshot::Snapshot`]), sampled about once a
//!   second and published when displayed state changes or a command has a visible effect.
//! - [`alert`]: small notifications about events (state changes, finished, removed, errors).
//! - [`diff`]: computes and applies the changes between two snapshots, for clients that
//!   send updates over a wire.
//!
//! See `docs/ENGINE_API.md` in the repository for a guide to embedding the engine.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod alert;
pub mod command;
pub mod diff;
pub mod labels;
pub mod read;
pub mod snapshot;

mod id;

pub use id::{FileIndex, PeerId, TorrentId, TrackerRevision};
pub use snapshot::FileStatus;

/// Version of the public data format, independent of a snapshot's sequence number.
pub const API_VERSION: u32 = 1;
