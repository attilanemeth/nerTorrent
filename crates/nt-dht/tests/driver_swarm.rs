#![allow(clippy::unwrap_used)]

use std::{
    collections::BTreeMap,
    error::Error,
    net::{Ipv4Addr, SocketAddr},
    time::{Duration, Instant},
};

use nt_dht::{
    Config, Dht, InfoHash, NodeId,
    driver::{DhtDriver, DriverConfig, ExternalAddressVoteConfig, Out},
};

const SWARM_SIZE: usize = 200;
const SEEKER: usize = 133;
const STEP: Duration = Duration::from_millis(10);
type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct Swarm {
    now: Instant,
    nodes: Vec<DhtDriver>,
    addresses: Vec<SocketAddr>,
    index: BTreeMap<SocketAddr, usize>,
    datagrams: usize,
    bytes: usize,
    seeker_votes: usize,
}

impl Swarm {
    fn new() -> (Self, InfoHash) {
        let now = Instant::now();
        // Simulated public addresses from distinct /16 networks.
        let addresses: Vec<SocketAddr> = (1..=SWARM_SIZE)
            .map(|i| (Ipv4Addr::new(44, i as u8, 0, 1), 6881).into())
            .collect();
        let mut target = None;
        let nodes = addresses
            .iter()
            .enumerate()
            .map(|(index, addr)| {
                // The seeker starts with an ID based on its LAN address.
                let ip = if index == SEEKER {
                    [10, 0, 0, 1].into()
                } else {
                    addr.ip()
                };
                let dht = Dht::new(
                    ip,
                    [index as u8; 32],
                    now,
                    Config {
                        enforce_bep42: true,
                        ..Config::default()
                    },
                );
                if index == 47 {
                    target = Some(dht.id());
                }
                let seeds = [1, 19, 73].map(|offset| addresses[(index + offset) % SWARM_SIZE]);
                DhtDriver::new_with_external_address_voting(
                    dht,
                    DriverConfig {
                        bootstrap_nodes: seeds.to_vec(),
                        bootstrap_min_nodes: 3,
                        jitter_seed: index as u64,
                        ..DriverConfig::default()
                    },
                    ExternalAddressVoteConfig {
                        auto_rekey: index == SEEKER,
                        ..ExternalAddressVoteConfig::default()
                    },
                )
            })
            .collect();
        let index = addresses
            .iter()
            .copied()
            .enumerate()
            .map(|(i, addr)| (addr, i))
            .collect();
        (
            Self {
                now,
                nodes,
                addresses,
                index,
                datagrams: 0,
                bytes: 0,
                seeker_votes: 0,
            },
            target.unwrap(),
        )
    }

    fn step(&mut self) -> TestResult<Vec<(usize, Out)>> {
        let mut wire = Vec::new();
        let mut events = Vec::new();
        for (index, node) in self.nodes.iter_mut().enumerate() {
            let (out, vote) = node.poll_with_external_address_vote(self.now);
            if index == SEEKER
                && let Some(ip) = vote
            {
                assert_eq!(ip, self.addresses[SEEKER].ip());
                self.seeker_votes += 1;
            }
            for event in out {
                match event {
                    Out::Send { to, bytes } => wire.push((self.addresses[index], to, bytes)),
                    other => events.push((index, other)),
                }
            }
        }
        self.now += STEP;
        self.datagrams += wire.len();
        for (from, to, bytes) in wire {
            self.bytes += bytes.len();
            let index = self
                .index
                .get(&to)
                .ok_or("datagram escaped the simulated swarm")?;
            self.nodes[*index].handle(&bytes, from, self.now)?;
        }
        Ok(events)
    }

    fn bootstrap(&mut self) -> TestResult {
        let mut quiet = 0;
        for _ in 0..1024 {
            let before = self.datagrams;
            self.step()?;
            if self.datagrams == before {
                quiet += 1;
                // Allow time for a full send budget to refill before declaring quiet.
                if quiet > 100 {
                    return Ok(());
                }
            } else {
                quiet = 0;
            }
        }
        Err("simulated swarm did not quiesce".into())
    }

    fn lookup(&mut self, node: usize, hash: InfoHash, port: Option<u16>) -> TestResult<Vec<Out>> {
        assert!(self.nodes[node].track(hash, port, self.now));
        let mut results = Vec::new();
        for _ in 0..1024 {
            for (index, event) in self.step()? {
                if index == node {
                    let complete =
                        matches!(event, Out::LookupDone { info_hash, .. } if info_hash == hash);
                    results.push(event);
                    if complete {
                        return Ok(results);
                    }
                }
            }
        }
        Err("simulated torrent lookup did not complete".into())
    }
}

#[test]
fn a_session_discovers_an_announced_peer_in_a_200_driver_swarm() -> TestResult {
    let (mut swarm, hash) = Swarm::new();
    let initial_id = swarm.nodes[SEEKER].id();
    let external = swarm.addresses[SEEKER].ip();
    swarm.bootstrap()?;
    let bootstrap_datagrams = swarm.datagrams;
    assert_ne!(swarm.nodes[SEEKER].id(), initial_id);
    assert_eq!(
        swarm.nodes[SEEKER].id(),
        NodeId::for_ip(external, initial_id.0)
    );
    assert!(swarm.nodes[SEEKER].node_counts(swarm.now).good >= 3);

    let publisher = 197;
    let announcement_started = swarm.now;
    let announced = SocketAddr::new(swarm.addresses[publisher].ip(), 51413);
    swarm.lookup(publisher, hash, Some(announced.port()))?;
    let search_started = swarm.now;
    let events = swarm.lookup(SEEKER, hash, None)?;
    let torrent_events: Vec<_> = events
        .into_iter()
        .filter(|event| matches!(event, Out::Peers { .. } | Out::LookupDone { .. }))
        .collect();
    assert_eq!(
        torrent_events,
        [
            Out::Peers {
                info_hash: hash,
                peers: vec![announced]
            },
            Out::LookupDone {
                info_hash: hash,
                peers_found: 1
            },
        ]
    );
    assert_eq!(swarm.seeker_votes, 1);

    println!(
        "{SWARM_SIZE} nodes, {bootstrap_datagrams} bootstrap datagrams, {} torrent datagrams, {} total payload bytes, {:?} simulated announce, {:?} simulated discovery",
        swarm.datagrams - bootstrap_datagrams,
        swarm.bytes,
        search_started - announcement_started,
        swarm.now - search_started,
    );
    Ok(())
}
