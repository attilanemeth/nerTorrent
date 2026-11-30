#[path = "swarm/bep46.rs"]
mod bep46;

use std::{
    collections::{BTreeMap, VecDeque},
    error::Error,
    net::{Ipv4Addr, SocketAddr},
    time::{Duration, Instant},
};

use nt_dht::{
    Config, Dht, Event, Item, MutableItem, Outgoing,
    item::signing_buffer,
    krpc::{self, Body, Message, Query},
};
use ring::signature::{Ed25519KeyPair, KeyPair};

const SWARM_SIZE: usize = 200;
type TestResult = Result<(), Box<dyn Error>>;

struct Swarm {
    now: Instant,
    nodes: Vec<Dht>,
    events: Vec<VecDeque<Event>>,
    addresses: Vec<SocketAddr>,
    index: BTreeMap<SocketAddr, usize>,
}

impl Swarm {
    fn new() -> Self {
        let now = Instant::now();
        let addresses: Vec<SocketAddr> = (1..=SWARM_SIZE)
            .map(|i| (Ipv4Addr::new(10, 0, 0, i as u8), 6881).into())
            .collect();
        let nodes = addresses
            .iter()
            .enumerate()
            .map(|(index, addr)| Dht::new(addr.ip(), [index as u8; 32], now, Config::default()))
            .collect();
        let index = addresses
            .iter()
            .copied()
            .enumerate()
            .map(|(i, addr)| (addr, i))
            .collect();
        Self {
            now,
            nodes,
            events: vec![VecDeque::new(); SWARM_SIZE],
            addresses,
            index,
        }
    }

    fn exchange(&mut self) -> TestResult {
        let mut wire = VecDeque::new();
        for _ in 0..1024 {
            for (index, node) in self.nodes.iter_mut().enumerate() {
                node.tick(self.now);
                drain_events(node, &mut self.events[index]);
                while let Some(out) = node.poll_transmit(self.now) {
                    wire.push_back((self.addresses[index], out));
                }
            }
            if wire.is_empty() {
                return Ok(());
            }
            self.now += Duration::from_millis(10);
            while let Some((from, Outgoing { to, bytes })) = wire.pop_front() {
                let index = self
                    .index
                    .get(&to)
                    .ok_or("datagram escaped the simulated swarm")?;
                let node = &mut self.nodes[*index];
                node.handle_incoming(from, &bytes, self.now)?;
                drain_events(node, &mut self.events[*index]);
            }
        }
        Err("simulated swarm did not quiesce".into())
    }
}

fn drain_events(node: &mut Dht, events: &mut VecDeque<Event>) {
    events.extend(
        std::iter::from_fn(|| node.poll_event())
            .filter(|event| !matches!(event, Event::ExternalAddress { .. })),
    );
}

#[test]
fn scrape_unions_overlapping_filters_across_storage_nodes() -> TestResult {
    let mut swarm = Swarm::new();
    let [first, second, seeker] = [20, 21, 22];
    let info_hash = swarm.nodes[first].id();
    swarm.nodes[seeker].bootstrap([swarm.addresses[first], swarm.addresses[second]], swarm.now)?;
    swarm.exchange()?;
    swarm.events[seeker].clear();

    let mut announce_to = |publisher: usize, storage: usize, seed: bool| -> TestResult {
        let source = swarm.addresses[publisher];
        let id = swarm.nodes[publisher].id();
        let request = |method| krpc::encode(&Message::new(b"ap", Body::Query { id, method }));
        let receiver = &mut swarm.nodes[storage];
        receiver.handle_incoming(
            source,
            &request(Query::GetPeers {
                info_hash,
                want: None,
            }),
            swarm.now,
        )?;
        let out = receiver
            .poll_transmit(swarm.now)
            .ok_or("missing get_peers response")?;
        let Body::Response(reply) = krpc::decode(&out.bytes)?.body else {
            return Err("expected get_peers response".into());
        };
        let token = reply.token.ok_or("missing token")?;
        let method = if seed {
            Query::AnnounceSeed {
                info_hash,
                port: Some(51413),
                implied_port: None,
                token,
            }
        } else {
            Query::AnnouncePeer {
                info_hash,
                port: Some(51413),
                implied_port: None,
                token,
            }
        };
        receiver.handle_incoming(source, &request(method), swarm.now)?;
        let out = receiver
            .poll_transmit(swarm.now)
            .ok_or("missing announce response")?;
        assert!(matches!(krpc::decode(&out.bytes)?.body, Body::Response(_)));
        Ok(())
    };

    // Each storage node has only part of the swarm, with overlap in both filters.
    for (storage, seeds, peers) in [
        (first, &[0, 1], &[3, 4][..]),
        (second, &[0, 2], &[3, 5, 6][..]),
    ] {
        for &seed in seeds {
            announce_to(seed, storage, true)?;
        }
        for &peer in peers {
            announce_to(peer, storage, false)?;
        }
    }

    let lookup_id = swarm.nodes[seeker].scrape(info_hash, swarm.now)?;
    let second_lookup = swarm.nodes[seeker].scrape(info_hash, swarm.now)?;
    assert_ne!(lookup_id, second_lookup);
    swarm.exchange()?;
    let mut completed = Vec::new();
    for event in swarm.events[seeker].drain(..) {
        assert!(matches!(event, Event::ScrapeDone {
            info_hash: hash, seeds: Some(3), peers: Some(4), ..
        } if hash == info_hash));
        if let Event::ScrapeDone { lookup_id, .. } = event {
            completed.push(lookup_id);
        }
    }
    completed.sort_unstable();
    assert_eq!(completed, [lookup_id, second_lookup]);
    Ok(())
}

#[test]
fn announces_and_finds_a_peer_over_a_200_node_simulated_network() -> TestResult {
    let mut swarm = Swarm::new();
    for i in 0..SWARM_SIZE {
        let seeds = [1, 19, 73].map(|offset| swarm.addresses[(i + offset) % SWARM_SIZE]);
        swarm.nodes[i].bootstrap(seeds, swarm.now)?;
    }
    swarm.exchange()?;
    for events in &mut swarm.events {
        assert!(
            matches!(events.pop_front(), Some(Event::LookupDone { nodes, .. }) if nodes.len() >= 3)
        );
    }

    let publisher = 197;
    let seeker = 133;
    let info_hash = swarm.nodes[47].id();
    let peer = SocketAddr::new(swarm.addresses[publisher].ip(), 51413);
    swarm.nodes[publisher].start_announce(info_hash, peer.port(), swarm.now)?;
    swarm.exchange()?;
    assert!(matches!(
        swarm.events[publisher].pop_front(),
        Some(Event::AnnounceDone { info_hash: key, acknowledged }) if key == info_hash && acknowledged >= 3
    ));

    swarm.nodes[seeker].start_get_peers(info_hash, swarm.now)?;
    swarm.exchange()?;
    assert_eq!(
        swarm.events[seeker].pop_front(),
        Some(Event::PeersFound {
            info_hash,
            peers: vec![peer]
        })
    );
    assert!(matches!(
        swarm.events[seeker].pop_front(),
        Some(Event::LookupDone { target, .. }) if target == info_hash
    ));

    swarm.nodes[seeker].start_sample_infohashes(info_hash, swarm.now)?;
    swarm.exchange()?;
    let mut sampled = false;
    for event in swarm.events[seeker].drain(..) {
        if let Event::SamplesFound { sample, .. } = event {
            sampled |= sample.samples.contains(&info_hash);
        }
    }
    assert!(sampled);

    let item = Item::Immutable(b"d3:onei1ee".to_vec());
    let target = item.target();
    swarm.nodes[publisher].start_put_item(item.clone(), swarm.now)?;
    swarm.exchange()?;
    assert!(matches!(
        swarm.events[publisher].pop_front(),
        Some(Event::PutItemDone { target: published, attempted, acknowledged })
            if published == target && attempted == acknowledged && acknowledged >= 3
    ));
    swarm.nodes[seeker].start_get_item(target, None, swarm.now)?;
    swarm.exchange()?;
    assert!(matches!(
        swarm.events[seeker].pop_front(),
        Some(Event::GetItemDone { target: found, item: Some(found_item), .. })
            if found == target && found_item == item
    ));

    let signer = Ed25519KeyPair::from_seed_unchecked(&[22; 32])
        .map_err(|_| "could not construct test signer")?;
    let key = signer.public_key().as_ref().try_into()?;
    let value = [&b"996:"[..], &[b'x'; 996]].concat();
    for salt in [b"".as_slice(), &[0x55; 64]] {
        let seq = i64::MAX;
        let signature = signer.sign(&signing_buffer(salt, seq, &value)?);
        let item = Item::Mutable(MutableItem {
            key,
            signature: signature.as_ref().try_into()?,
            seq,
            salt: salt.to_vec(),
            value: value.clone(),
        });
        let target = item.target();
        // Empty destinations do not receive the CAS guard on the initial write.
        swarm.nodes[publisher].start_put_item_with_cas(item.clone(), seq - 1, swarm.now)?;
        swarm.exchange()?;
        assert!(matches!(
            swarm.events[publisher].pop_front(),
            Some(Event::PutItemDone { target: published, attempted, acknowledged })
                if published == target && attempted == acknowledged && acknowledged >= 3
        ));

        if salt.is_empty() {
            swarm.nodes[seeker].start_get_item(target, Some(seq - 1), swarm.now)?;
        } else {
            swarm.nodes[seeker].start_get_salted_item(&key, salt, Some(seq - 1), swarm.now)?;
        }
        swarm.exchange()?;
        assert!(matches!(
            swarm.events[seeker].pop_front(),
            Some(Event::GetItemDone { target: found, item: Some(found_item), responses })
                if found == target && found_item == item && responses >= 3
        ));
    }
    Ok(())
}
