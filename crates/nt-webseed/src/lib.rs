//! GetRight-style (BEP 19) and Hoffman-style (BEP 17) HTTP(S) web seeds.
//!
//! Build a [`planner::Planner`] from parsed metainfo and plan a batch of torrent blocks.
//! [`url::TorrentPaths`] maps the plan's file indices to URLs from `Metainfo::url_list`.
//! [`response`] validates range responses independently of the HTTP client.
//! [`httpseed`] builds piece requests from `Metainfo::http_seeds` endpoints and validates
//! their responses. It uses the v1 info hash for hybrids and rejects v2-only torrents.
//!
//! With the `fetch` feature, `fetch::Fetcher` drives one range or piece request at a time. The
//! caller owns scheduling, padding, block assembly, integrity verification and storage.

#![forbid(unsafe_code)]
#![cfg_attr(test, allow(clippy::unwrap_used))]

#[cfg(feature = "fetch")]
pub mod fetch;
pub mod httpseed;
pub mod planner;
pub mod response;
pub mod url;
