//! Sans-IO [BEP 14](https://www.bittorrent.org/beps/bep_0014.html) Local Service Discovery.
//!
//! The caller owns multicast sockets, chooses interfaces and supplies monotonic
//! timestamps. Register only torrents eligible for LAN discovery, excluding
//! private torrents. Register the v1 SHA-1 for v1 torrents and the first 20
//! bytes of the v2 SHA-256 for v2 torrents. For hybrids, register both
//! 20-byte identifiers, as libtorrent announces both.
//!
//! Incoming packets are limited to IPv4 private (RFC 1918), link-local and
//! loopback addresses and IPv6 unique-local, link-local and loopback addresses.
//! IPv4-mapped addresses follow the IPv4 rules. The driver should restrict
//! reception to the intended LAN interfaces.

mod codec;
mod rate;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, VecDeque};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::num::NonZeroU16;
use std::ops::Bound::{Excluded, Unbounded};
use std::time::{Duration, Instant};

use bytes::Bytes;

use self::codec::{encode_announce, encode_cookie};
use self::rate::{Sources, WINDOW};
pub use self::{
    codec::{
        Announce, MAX_DATAGRAM_SIZE, MAX_HEADERS, MAX_INFOHASHES, build_announce, parse_announce,
    },
    rate::{MAX_INCOMING_PER_SOURCE, MAX_INCOMING_SOURCES},
};

/// BEP 14's regular announce cadence. A registration cannot reset this timer.
pub const ANNOUNCE_INTERVAL: Duration = Duration::from_secs(5 * 60);
/// Maximum transmits across both families in a rolling second.
pub const MAX_OUTGOING_PER_SECOND: usize = 4;

/// The two BEP 14 multicast groups.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Family {
    V4,
    V6,
}

impl Family {
    const ALL: [Self; 2] = [Self::V4, Self::V6];

    /// Multicast destination. For IPv6, the driver selects the interface.
    pub const fn group(self) -> SocketAddr {
        match self {
            Self::V4 => SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(239, 192, 152, 143), 6771)),
            Self::V6 => SocketAddr::V6(SocketAddrV6::new(
                Ipv6Addr::new(0xff15, 0, 0, 0, 0, 0, 0xefc0, 0x988f),
                6771,
                0,
                0,
            )),
        }
    }

    const fn other(self) -> Self {
        match self {
            Self::V4 => Self::V6,
            Self::V6 => Self::V4,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Config {
    /// The local BitTorrent listening port to advertise.
    pub listen_port: NonZeroU16,
    /// Enable IPv4 sends and receives.
    pub ipv4: bool,
    /// Enable IPv6 sends and receives.
    pub ipv6: bool,
}

impl Config {
    /// Enable both address families for an already assigned listen port.
    pub const fn new(listen_port: NonZeroU16) -> Self {
        Self {
            listen_port,
            ipv4: true,
            ipv6: true,
        }
    }

    const fn enabled(self, family: Family) -> bool {
        match family {
            Family::V4 => self.ipv4,
            Family::V6 => self.ipv6,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Discovered {
    pub info_hash: [u8; 20],
    pub peer: SocketAddr,
}

#[derive(Debug)]
struct Torrent {
    active: bool,
    last_announce: [Option<Instant>; 2],
}

/// Single-owner LSD state. After registering a torrent or waking at a
/// deadline, drain [`Self::poll_transmit`] before arming the next timer.
#[derive(Debug)]
pub struct Lsd {
    config: Config,
    cookie: [u8; 16],
    torrents: BTreeMap<[u8; 20], Torrent>,
    last_poll: Option<Instant>,
    next_family: Family,
    last_hash: [Option<[u8; 20]>; 2],
    outgoing: VecDeque<Instant>,
    incoming: Sources,
}

impl Lsd {
    /// Pass an independently generated random cookie for each instance.
    /// The caller supplies the entropy so the state machine stays deterministic.
    pub fn new(config: Config, cookie: u64) -> Self {
        Self {
            config,
            cookie: encode_cookie(cookie),
            torrents: BTreeMap::new(),
            last_poll: None,
            next_family: Family::V4,
            last_hash: [None; 2],
            outgoing: VecDeque::new(),
            incoming: Sources::default(),
        }
    }

    /// Schedule a 20-byte wire identifier. Registering it twice is idempotent.
    pub fn add_torrent(&mut self, info_hash: [u8; 20]) {
        self.torrents
            .entry(info_hash)
            .and_modify(|torrent| torrent.active = true)
            .or_insert(Torrent {
                active: true,
                last_announce: [None; 2],
            });
    }

    /// Stop sending and receiving announcements for this identifier.
    pub fn remove_torrent(&mut self, info_hash: [u8; 20]) {
        if let Some(torrent) = self.torrents.get_mut(&info_hash) {
            if torrent.last_announce.iter().any(Option::is_some) {
                // Preserve the cooldown across a quick remove and re-add.
                torrent.active = false;
            } else {
                self.torrents.remove(&info_hash);
            }
        }
    }

    /// Take one due datagram and its destination. Taking the datagram charges
    /// both the per-identifier and global send budgets.
    pub fn poll_transmit(&mut self, now: Instant) -> Option<(SocketAddr, Bytes)> {
        self.last_poll = Some(now);
        self.outgoing
            .retain(|sent| now.saturating_duration_since(*sent) < WINDOW);
        self.torrents.retain(|_, torrent| {
            torrent.active
                || torrent
                    .last_announce
                    .iter()
                    .flatten()
                    .any(|sent| now.saturating_duration_since(*sent) < ANNOUNCE_INTERVAL)
        });
        if self.outgoing.len() >= MAX_OUTGOING_PER_SECOND {
            return None;
        }

        for family in [self.next_family, self.next_family.other()] {
            if !self.config.enabled(family) {
                continue;
            }
            let index = family as usize;
            // Resume at the previous batch's successor and wrap around.
            let cursor = self.last_hash[index];
            let start = cursor.map_or(Unbounded, Excluded);
            let mut hashes = [[0; 20]; MAX_INFOHASHES];
            let mut count = 0;
            for (hash, torrent) in self.torrents.range((start, Unbounded)).chain(
                cursor
                    .into_iter()
                    .flat_map(|hash| self.torrents.range(..=hash)),
            ) {
                if !torrent.active
                    || torrent.last_announce[index]
                        .is_some_and(|sent| now.saturating_duration_since(sent) < ANNOUNCE_INTERVAL)
                {
                    continue;
                }
                hashes[count] = *hash;
                count += 1;
                if count == MAX_INFOHASHES {
                    break;
                }
            }
            if count != 0 {
                let batch = &hashes[..count];
                for hash in batch {
                    if let Some(torrent) = self.torrents.get_mut(hash) {
                        torrent.last_announce[index] = Some(now);
                    }
                }
                self.last_hash[index] = Some(hashes[count - 1]);
                self.next_family = family.other();
                self.outgoing.push_back(now);
                let packet = encode_announce(family, self.config.listen_port, batch, &self.cookie);
                return Some((family.group(), packet));
            }
        }
        None
    }

    /// Earliest transmit deadline, accounting for the shared burst limit.
    /// Call [`Self::poll_transmit`] to supply the initial clock reading.
    pub fn poll_timeout(&self) -> Option<Instant> {
        let now = self.last_poll?;
        let due = self
            .torrents
            .values()
            .filter(|torrent| torrent.active)
            .flat_map(|torrent| {
                Family::ALL.into_iter().filter_map(move |family| {
                    if !self.config.enabled(family) {
                        return None;
                    }
                    match torrent.last_announce[family as usize] {
                        Some(sent) => sent.checked_add(ANNOUNCE_INTERVAL),
                        None => Some(now),
                    }
                })
            })
            .min()?;
        if self.outgoing.len() == MAX_OUTGOING_PER_SECOND {
            let available = self.outgoing.front()?.checked_add(WINDOW)?;
            return Some(due.max(available));
        }
        Some(due)
    }

    /// Report one peer per matching registered hash in a LAN announcement.
    /// The UDP source determines the peer IP and IPv6 scope. The advertised
    /// port determines the peer's listening port.
    pub fn handle_datagram(
        &mut self,
        mut src: SocketAddr,
        bytes: &[u8],
        now: Instant,
    ) -> Vec<Discovered> {
        let ip = src.ip().to_canonical();
        let allowed = match ip {
            IpAddr::V4(ip) => {
                self.config.ipv4 && (ip.is_private() || ip.is_link_local() || ip.is_loopback())
            }
            IpAddr::V6(ip) => {
                self.config.ipv6
                    && (ip.is_unique_local() || ip.is_unicast_link_local() || ip.is_loopback())
            }
        };
        if !allowed || bytes.len() > MAX_DATAGRAM_SIZE || !self.incoming.admit(ip, now) {
            return Vec::new();
        }
        let Some(announce) = parse_announce(bytes) else {
            return Vec::new();
        };
        if announce.cookie == Some(self.cookie.as_slice()) {
            return Vec::new();
        }
        if let IpAddr::V4(ip) = ip {
            src = SocketAddr::V4(SocketAddrV4::new(ip, announce.port));
        } else {
            src.set_port(announce.port);
        }
        let mut discovered = Vec::new();
        for info_hash in announce.infohashes {
            let peer = Discovered {
                info_hash,
                peer: src,
            };
            if self
                .torrents
                .get(&info_hash)
                .is_some_and(|torrent| torrent.active)
                && !discovered.contains(&peer)
            {
                discovered.push(peer);
            }
        }
        discovered
    }
}
