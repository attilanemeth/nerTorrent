//! Hasher trait, SHA-1/SHA-256 backends and the hasher thread pool.
//!
//! Hashing never runs on async worker threads: callers submit a [`HashJob`] to a
//! [`HasherPool`] (dedicated `std::thread`s, bounded queue) and get the result through a
//! callback. This crate has no async runtime dependency.

#![forbid(unsafe_code)]

mod backend;
mod check;
mod pool;
pub mod v2;

pub use backend::{
    HashAlgo, HashOutput, Hasher, RustCryptoHasher, sha1, sha1_chunks, sha256, sha256_chunks,
};
pub use check::{BlockDigests, PieceCheck, PieceCheckResult, PieceDigest};
pub use pool::{HashCallback, HashJob, HasherPool, PoolFull};
