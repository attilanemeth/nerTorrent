//! `ntd`: a headless nertorrent daemon with a Transmission-compatible RPC.
//!
//! The binary (`src/main.rs`) is a thin shell around this library so the integration tests
//! can start the HTTP server in-process. See `docs/DAEMON.md` for the design.

#![forbid(unsafe_code)]
// The `session-get` reply is one big `json!` literal.
#![recursion_limit = "256"]

mod cache;
pub mod config;
pub mod http;
pub use ntweb::paths;
pub mod rpc;
pub mod state;
pub mod update;
mod web;

#[cfg(test)]
pub(crate) mod testutil;
