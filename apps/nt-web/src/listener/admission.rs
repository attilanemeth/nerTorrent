use std::collections::HashMap;
use std::net::{IpAddr, Ipv6Addr};

/// Bound the total number of HTTP tasks and their buffers.
pub const MAX_CONNECTIONS: usize = 64;
// Keep space for local clients, including a same-host reverse proxy, under remote load.
const LOOPBACK_RESERVE: usize = 8;
// Leave room for other hosts while permitting parallel clients. A browser opens up to
// ~6 connections per host plus the SSE stream, Sonarr/Radarr in Docker can share one bridge
// IP, and a reverse proxy on another host funnels all its clients through a single IP.
const MAX_CONNECTIONS_PER_KEY: usize = 16;
// Keep most remote slots available for authenticated traffic and new logins.
const MAX_UNAUTHENTICATED: usize = 24;
// Fit one browser's ~6 parallel HTTP connections plus the event stream while
// limiting each source's share of the pre-login pool.
pub(super) const MAX_UNAUTHENTICATED_PER_KEY: usize = 8;

#[derive(Clone, Copy)]
pub(super) enum Peer {
    Loopback,
    Remote(IpAddr),
}

impl From<IpAddr> for Peer {
    fn from(ip: IpAddr) -> Self {
        match ip.to_canonical() {
            ip if ip.is_loopback() => Self::Loopback,
            IpAddr::V6(v6) => {
                // Like the engine's per-IP rules, group IPv6 clients by /64 because
                // a subscriber controls the whole prefix.
                let [a, b, c, d, ..] = v6.segments();
                Self::Remote(IpAddr::V6(Ipv6Addr::new(a, b, c, d, 0, 0, 0, 0)))
            }
            v4 => Self::Remote(v4),
        }
    }
}

#[derive(Default)]
struct Counts {
    total: usize,
    unauthenticated: usize,
}

/// Admission counters for one listener. The caller supplies the free global slot count.
#[derive(Default)]
pub(super) struct Admission {
    remote: Counts,
    keys: HashMap<IpAddr, Counts>,
}

impl Admission {
    pub(super) fn admit(&mut self, peer: Peer, free: usize) -> bool {
        if free == 0 {
            return false;
        }
        let Peer::Remote(key) = peer else {
            return true;
        };
        if self.remote.total >= MAX_CONNECTIONS - LOOPBACK_RESERVE
            || self.remote.unauthenticated >= MAX_UNAUTHENTICATED
        {
            return false;
        }
        let counts = self.keys.entry(key).or_default();
        if counts.total >= MAX_CONNECTIONS_PER_KEY
            || counts.unauthenticated >= MAX_UNAUTHENTICATED_PER_KEY
        {
            return false;
        }
        counts.total += 1;
        counts.unauthenticated += 1;
        self.remote.total += 1;
        self.remote.unauthenticated += 1;
        true
    }

    pub(super) fn authenticate(&mut self, key: IpAddr) {
        self.remote.unauthenticated -= 1;
        self.keys
            .get_mut(&key)
            .expect("admitted key")
            .unauthenticated -= 1;
    }

    pub(super) fn disconnect(&mut self, key: IpAddr, authenticated: bool) {
        if !authenticated {
            self.authenticate(key);
        }
        self.remote.total -= 1;
        let counts = self.keys.get_mut(&key).expect("admitted key");
        counts.total -= 1;
        if counts.total == 0 {
            self.keys.remove(&key);
        }
    }
}

#[cfg(test)]
mod tests;
