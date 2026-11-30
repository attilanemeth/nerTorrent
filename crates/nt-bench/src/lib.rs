//! Criterion micro-benchmarks and the local swarm macro-harness.
//!
//! Micro-benchmarks live in `benches/` (`cargo bench -p nt-bench`). The macro harness
//! (ARCHITECTURE.md §8 item 4) is this library plus the `nt-harness` binary:
//!
//! - [`data`]: deterministic test data and v1 `.torrent` builder (streams to disk),
//! - [`scenario`]: in-process N-seeder / M-leecher / K-torrent runner on loopback,
//! - [`proc`]: process CPU time and RSS without `unsafe` or extra dependencies,
//! - [`report`]: human table and hand-written JSON output.

#![forbid(unsafe_code)]

pub mod data;
pub mod proc;
pub mod report;
pub mod scenario;
