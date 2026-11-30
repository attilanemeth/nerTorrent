//! Deterministic Kademlia topology and UDP round trips, shared with the startup benchmark.

use std::{
    collections::{BTreeMap, VecDeque},
    net::SocketAddr,
    time::{Duration, Instant},
};

use nt_dht::{
    Config, Dht, NodeId,
    driver::{DhtDriver, DriverConfig, Out},
    krpc::{self, Body, Message, NodeContact, Query, Response},
};

const SIZE: usize = 1_000;
const STEP: Duration = Duration::from_millis(10);
const LIMIT: Duration = Duration::from_secs(120);
const ROUTERS: [usize; 3] = [0, 6, 7];

pub struct Network {
    contacts: Vec<NodeContact>,
    routing: Vec<Vec<usize>>,
    storage: Vec<usize>,
    target: NodeId,
    peer: SocketAddr,
}

impl Network {
    pub fn new() -> Self {
        let contacts: Vec<_> = (0..SIZE)
            .map(|index| {
                let mut id = [0; 20];
                for (part, bytes) in id.chunks_mut(8).enumerate() {
                    let random = mix((index + part * SIZE) as u64).to_be_bytes();
                    bytes.copy_from_slice(&random[..bytes.len()]);
                }
                NodeContact {
                    id: NodeId(id),
                    addr: ([10, 1, (index / 256) as u8, index as u8], 6881).into(),
                }
            })
            .collect();
        let routing = contacts
            .iter()
            .enumerate()
            .map(|(index, local)| {
                let mut buckets = [0; 160];
                // Before the churn, each node learned up to eight contacts in
                // each XOR distance band, in a different order per node.
                (1..SIZE)
                    .map(|offset| (index + 137 * offset) % SIZE)
                    .filter(|&other| {
                        let bit = local.id.common_prefix_len(contacts[other].id);
                        let used = &mut buckets[bit];
                        *used += 1;
                        *used <= 8
                    })
                    .collect()
            })
            .collect();
        let target = contacts[823].id;
        let mut storage: Vec<_> = (0..SIZE).collect();
        storage.sort_unstable_by_key(|&index| target.distance(contacts[index].id));
        storage.truncate(8);
        Self {
            contacts,
            routing,
            storage,
            target,
            peer: ([10, 2, 0, 1], 51413).into(),
        }
    }

    pub fn first_peers(&self, start: Instant) -> Duration {
        let local: SocketAddr = ([10, 0, 0, 1], 6881).into();
        let mut driver = DhtDriver::new(
            Dht::new(local.ip(), [91; 32], start, Config::default()),
            DriverConfig {
                bootstrap_nodes: ROUTERS.map(|index| self.contacts[index].addr).to_vec(),
                ..DriverConfig::default()
            },
        );
        assert!(driver.track(self.target, None, start));
        let mut wire: BTreeMap<Instant, VecDeque<(SocketAddr, Vec<u8>)>> = BTreeMap::new();
        let mut now = start;
        while now - start < LIMIT {
            while let Some(mut delivery) = wire.first_entry().filter(|entry| *entry.key() <= now) {
                while let Some((from, bytes)) = delivery.get_mut().pop_front() {
                    driver.handle(&bytes, from, now).expect("valid reply");
                }
                delivery.remove();
            }
            for event in driver.poll(now) {
                match event {
                    Out::Send { to, bytes } => {
                        let index = self.index(to);
                        // Exactly 30% of the nodes, including one router, are offline.
                        if index * 137 % SIZE < 300 {
                            continue;
                        }
                        let rtt = Duration::from_millis(50 + mix(index as u64 + 1_000) % 251);
                        wire.entry(now + rtt)
                            .or_default()
                            .push_back((to, self.answer(index, &bytes)));
                    }
                    Out::Peers { info_hash, peers } => {
                        assert_eq!(info_hash, self.target);
                        assert_eq!(peers, [self.peer]);
                        return now - start;
                    }
                    _ => {}
                }
            }
            now += STEP;
        }
        panic!("no peers within {LIMIT:?}");
    }

    fn index(&self, addr: SocketAddr) -> usize {
        let std::net::IpAddr::V4(ip) = addr.ip() else {
            panic!("unknown endpoint {addr}");
        };
        let [_, _, high, low] = ip.octets();
        let index = usize::from(u16::from_be_bytes([high, low]));
        assert_eq!(addr, self.contacts[index].addr);
        index
    }

    fn answer(&self, index: usize, bytes: &[u8]) -> Vec<u8> {
        let packet = krpc::decode(bytes).expect("valid query");
        let Body::Query { method, .. } = packet.body else {
            panic!("expected query");
        };
        let mut reply = Response::new(self.contacts[index].id);
        let search = match method {
            Query::FindNode { target, .. } => Some(target),
            Query::GetPeers { info_hash, .. } => {
                reply.token = Some(b"token");
                if self.storage.contains(&index) && info_hash == self.target {
                    reply.values = Some(vec![self.peer]);
                    None
                } else {
                    Some(info_hash)
                }
            }
            Query::Ping => None,
            _ => panic!("unexpected query: {method:?}"),
        };
        if let Some(target) = search {
            let mut nodes: Vec<_> = self.routing[index]
                .iter()
                .map(|&other| self.contacts[other])
                .collect();
            nodes.sort_unstable_by_key(|node| target.distance(node.id));
            nodes.truncate(8);
            reply.nodes = Some(nodes);
        }
        krpc::encode(&Message::new(packet.transaction, Body::Response(reply)))
    }
}

fn mix(mut value: u64) -> u64 {
    value ^= value >> 30;
    value = value.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value ^= value >> 27;
    value = value.wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}
