#![no_main]

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, VecDeque},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::{Duration, Instant},
};

use libfuzzer_sys::fuzz_target;
use nt_dht::{
    Config, Dht, NodeId,
    driver::{AddressFamily, DhtDriver, DriverConfig, DualStackDhtDriver, DualStackOut, Out},
    krpc::{
        self, BLOOM_BYTES, Body, ItemResponse, Message, MutableFields, NodeContact, Query,
        Response, Want,
    },
};

/// Upper bound on operations per input.
const MAX_OPS: usize = 256;
/// Two families, each capped at 256 peers per traversal (`MAX_MERGED_PEERS`).
const MAX_MERGED_PEERS: usize = 512;
/// Outgoing queries kept for fuzzed replies.
const MAX_PENDING: usize = 64;
/// Hashes started through the merged paths; `TRACKED` is kept separate so
/// per-family events never alias the merged-lookup bookkeeping.
const HASHES: u8 = 4;
const TRACKED: u8 = 200;

/// Cursor over the fuzz bytes. Reads past the end yield zero.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn u8(&mut self) -> u8 {
        match self.0.split_first() {
            Some((&byte, rest)) => {
                self.0 = rest;
                byte
            }
            None => 0,
        }
    }

    fn u16(&mut self) -> u16 {
        u16::from_be_bytes([self.u8(), self.u8()])
    }

    fn array<const N: usize>(&mut self) -> [u8; N] {
        std::array::from_fn(|_| self.u8())
    }

    fn take(&mut self, len: usize) -> &'a [u8] {
        let (head, rest) = self.0.split_at(len.min(self.0.len()));
        self.0 = rest;
        head
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Mostly clustered addresses so lookups and tables collide, sometimes arbitrary.
    fn addr(&mut self) -> SocketAddr {
        let kind = self.u8() % 5;
        let (a, b) = (self.u8(), self.u8());
        let port = 6881 + u16::from(self.u8() % 3);
        match kind {
            0 => SocketAddr::from(([10, 0, a, b], port)),
            1 => SocketAddr::from((
                Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, u16::from(a), u16::from(b)),
                port,
            )),
            2 => SocketAddr::from((Ipv4Addr::new(10, 0, a, b).to_ipv6_mapped(), port)),
            3 => SocketAddr::from((Ipv4Addr::from(self.array::<4>()), self.u16())),
            _ => SocketAddr::from((Ipv6Addr::from(self.array::<16>()), self.u16())),
        }
    }

    fn hash(&mut self) -> NodeId {
        NodeId([self.u8() % HASHES; 20])
    }
}

fn contact(r: &mut Reader<'_>) -> NodeContact {
    let addr = r.addr();
    let id = if r.u8() & 1 == 0 {
        NodeId::for_ip(addr.ip().to_canonical(), [r.u8(); 20])
    } else {
        NodeId(r.array())
    };
    NodeContact { id, addr }
}

fn driver_for(ip: IpAddr, seed: u8, now: Instant) -> DhtDriver {
    DhtDriver::new(
        Dht::new(ip, [seed; 32], now, Config::default()),
        DriverConfig {
            jitter_seed: u64::from(seed),
            bootstrap_min_nodes: 1,
            ..DriverConfig::default()
        },
    )
}

/// Builds a reply to `request` from fuzz bytes. Returns the datagram.
fn build_reply(request: &[u8], r: &mut Reader<'_>) -> Option<Vec<u8>> {
    let request = krpc::decode(request).ok()?;
    if !matches!(request.body, Body::Query { .. }) {
        return None;
    }
    let flags = r.u16();
    let id = NodeId(r.array());
    let nodes: Vec<_> = (0..usize::from(r.u8() % 9)).map(|_| contact(r)).collect();
    let nodes6: Vec<_> = (0..usize::from(r.u8() % 9)).map(|_| contact(r)).collect();
    // A flood of distinct peers drives the merged cap; otherwise a handful.
    let count = if flags & 0x100 != 0 {
        300 + usize::from(r.u8())
    } else {
        usize::from(r.u8() % 8)
    };
    let base = u32::from_be_bytes(r.array());
    let host = r.array::<16>();
    let values: Vec<SocketAddr> = (0..count)
        .map(|i| {
            let n = base.wrapping_add(i as u32);
            if (flags >> 9) & 1 == 0 {
                SocketAddr::from((Ipv4Addr::from(n), 6881))
            } else {
                let mut octets = host;
                octets[12..].copy_from_slice(&n.to_be_bytes());
                SocketAddr::from((Ipv6Addr::from(octets), 6881))
            }
        })
        .collect();
    let token_len = usize::from(r.u8() % 9);
    let token = r.take(token_len).to_vec();
    let fill = r.u8();
    let seeds = std::array::from_fn::<u8, BLOOM_BYTES, _>(|i| {
        if flags & 0x400 != 0 {
            fill
        } else {
            fill.wrapping_mul(i as u8)
        }
    });
    let peers = std::array::from_fn::<u8, BLOOM_BYTES, _>(|i| {
        if flags & 0x800 != 0 {
            !fill
        } else {
            fill.wrapping_add(i as u8)
        }
    });
    let key: [u8; 32] = r.array();
    let signature: [u8; 64] = r.array();
    let value_len = usize::from(r.u8());
    let raw = r.take(value_len);
    let value = if flags & 0x1000 != 0 {
        let mut encoded = format!("{}:", raw.len()).into_bytes();
        encoded.extend_from_slice(raw);
        encoded
    } else {
        raw.to_vec()
    };
    let seq = i64::from(r.u8()) - 8;

    let mut reply = Response::new(id);
    reply.nodes = (flags & 1 != 0).then_some(nodes);
    reply.nodes6 = (flags & 2 != 0).then_some(nodes6);
    reply.values = (flags & 4 != 0).then_some(values);
    reply.token = (flags & 8 != 0).then_some(&token);
    reply.bf_seeds = (flags & 0x10 != 0).then_some(&seeds);
    reply.bf_peers = (flags & 0x20 != 0).then_some(&peers);
    reply.item = match (flags >> 6) & 3 {
        0 => None,
        1 => Some(ItemResponse::Immutable(Cow::Borrowed(&value))),
        2 => Some(ItemResponse::Mutable {
            value: Cow::Borrowed(&value),
            signed: MutableFields {
                key: &key,
                seq,
                signature: &signature,
            },
        }),
        _ => Some(ItemResponse::Sequence(seq)),
    };
    Some(krpc::encode(&Message::new(
        request.transaction,
        Body::Response(reply),
    )))
}

fuzz_target!(|data: &[u8]| {
    if data.len() > 64 * 1024 {
        return;
    }
    let start = Instant::now();
    let mut now = start;
    let v4 = IpAddr::from([10, 0, 0, 1]);
    let v6 = IpAddr::from(Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 1));
    let Ok(mut dual) = DualStackDhtDriver::new(driver_for(v4, 1, now), driver_for(v6, 2, now))
    else {
        return;
    };
    dual.set_bootstrap_nodes(
        AddressFamily::V4,
        [SocketAddr::from(([10, 0, 1, 1], 6881))],
        now,
    );
    dual.set_bootstrap_nodes(
        AddressFamily::V6,
        [SocketAddr::from((
            Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 1, 1),
            6881,
        ))],
        now,
    );

    let mut r = Reader(data);
    let mut pending: VecDeque<(SocketAddr, Vec<u8>)> = VecDeque::new();
    // Started merged lookups and scrapes that have not completed yet.
    let mut lookups: BTreeSet<NodeId> = BTreeSet::new();
    let mut scrapes: BTreeSet<NodeId> = BTreeSet::new();
    let mut delivered: BTreeMap<NodeId, usize> = BTreeMap::new();

    let mut ops = 0;
    while !r.is_empty() && ops < MAX_OPS {
        ops += 1;
        match r.u8() % 14 {
            0 => {
                let hash = r.hash();
                if dual.start_get_peers(hash, now).is_ok() {
                    assert!(lookups.insert(hash) && !scrapes.contains(&hash));
                }
            }
            1 => {
                let hash = r.hash();
                let port = r.u16();
                if dual.start_announce(hash, port, now).is_ok() {
                    assert!(lookups.insert(hash) && !scrapes.contains(&hash));
                }
            }
            2 => {
                let hash = r.hash();
                if dual.start_scrape(hash, now).is_ok() {
                    assert!(scrapes.insert(hash) && !lookups.contains(&hash));
                }
            }
            3 => {
                let key: [u8; 32] = [r.u8() % 3; 32];
                let salt_len = usize::from(r.u8() % 70);
                let salt = r.take(salt_len);
                let _ = dual.resolve_mutable(&key, salt, now);
                let key2 = [r.u8() % 3; 32];
                let _ = dual.poll_resolve_mutable(&key2, &[], Duration::from_secs(1), now);
            }
            4 => {
                // Raw datagram from an arbitrary source.
                let from = r.addr();
                let len = usize::from(r.u8());
                let bytes = r.take(len);
                let _ = dual.handle(bytes, from, now);
            }
            5 => {
                // Structured query from a peer, possibly asking for both families.
                let from = r.addr();
                let id = NodeId::for_ip(from.ip().to_canonical(), [r.u8(); 20]);
                let want = match r.u8() % 4 {
                    0 => None,
                    n => Some(Want {
                        ipv4: n & 1 != 0,
                        ipv6: n & 2 != 0,
                    }),
                };
                let target = r.hash();
                let method = if r.u8() & 1 == 0 {
                    Query::GetPeers {
                        info_hash: target,
                        want,
                    }
                } else {
                    Query::FindNode { target, want }
                };
                let bytes = krpc::encode(&Message::new(b"q", Body::Query { id, method }));
                let _ = dual.handle(&bytes, from, now);
            }
            6 => {
                let delta = r.u8();
                now += if delta < 200 {
                    Duration::from_millis(u64::from(delta) * 10)
                } else {
                    Duration::from_secs(u64::from(delta - 199) * 30)
                };
            }
            7..=9 => {
                // Answer one outgoing query with a fuzzed reply.
                let index = usize::from(r.u8()) % pending.len().max(1);
                if let Some((to, request)) = pending.remove(index)
                    && let Some(reply) = build_reply(&request, &mut r)
                {
                    let from = match (r.u8() & 3, to) {
                        // Replies from the IPv4-mapped form of the target.
                        (0, SocketAddr::V4(v4)) => {
                            SocketAddr::from((v4.ip().to_ipv6_mapped(), v4.port()))
                        }
                        (1, _) => r.addr(),
                        _ => to,
                    };
                    let _ = dual.handle(&reply, from, now);
                }
            }
            10 => {
                let addr = r.addr();
                let id = (r.u8() & 1 == 0).then(|| NodeId(r.array()));
                let _ = dual.add_node(addr, id, now);
                let _ = dual.set_external_ip(r.addr().ip(), now);
            }
            11 => {
                let family = if r.u8() & 1 == 0 {
                    AddressFamily::V4
                } else {
                    AddressFamily::V6
                };
                let hash = NodeId([TRACKED + r.u8() % 4; 20]);
                match r.u8() % 4 {
                    0 => drop(dual.track(family, hash, Some(r.u16()), now)),
                    1 => drop(dual.refresh(family, hash, now)),
                    2 => drop(dual.set_port(family, hash, Some(r.u16()))),
                    _ => drop(dual.untrack(family, hash)),
                }
            }
            12 => {
                let target = NodeId([r.u8() % 3; 20]);
                let _ = dual.forget_mutable(target);
                while dual.poll_mutable_event().is_some() {}
            }
            _ => {
                let _ = dual.next_deadline();
                for family in [AddressFamily::V4, AddressFamily::V6] {
                    let _ = dual.driver(family);
                }
            }
        }

        // Poll after every op so queued work is reachable by later replies.
        for out in dual.poll(now) {
            match out {
                DualStackOut::Family(_, Out::Send { to, bytes }) => {
                    if pending.len() >= MAX_PENDING {
                        pending.pop_front();
                    }
                    pending.push_back((to, bytes));
                }
                DualStackOut::Family(..) => {}
                DualStackOut::Peers {
                    info_hash,
                    family,
                    peers,
                } => {
                    assert!(lookups.contains(&info_hash));
                    let total = delivered.entry(info_hash).or_default();
                    *total += peers.len();
                    assert!(*total <= MAX_MERGED_PEERS);
                    for peer in peers {
                        assert_eq!(AddressFamily::from(peer.ip()), family);
                    }
                }
                DualStackOut::LookupDone {
                    info_hash,
                    peers_found,
                } => {
                    // At most once per started lookup.
                    assert!(lookups.remove(&info_hash));
                    assert!(peers_found <= MAX_MERGED_PEERS);
                    assert_eq!(delivered.remove(&info_hash).unwrap_or(0), peers_found);
                }
                DualStackOut::ScrapeDone { info_hash, .. } => {
                    assert!(scrapes.remove(&info_hash));
                }
            }
        }
    }
});
