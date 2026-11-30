use super::*;
use nt_dht::{StartError, driver::ScrapeEstimates, krpc::BLOOM_BYTES};

const SCRAPE: Query<'static> = Query::GetPeersWithFlags {
    info_hash: HASH,
    want: None,
    scrape: Some(true),
    noseed: None,
};

fn learn_routes(
    nodes: &mut [DualStackDhtDriver; 2],
    addresses: &[[SocketAddr; 2]; 2],
    families: &[AddressFamily],
    now: Instant,
) {
    for &family in families {
        let id = nodes[1].driver(family).id();
        assert!(nodes[0].add_node(addresses[1][family as usize], Some(id), now));
    }
    for _ in 0..3 {
        step_network(nodes, addresses, now, |_, _, _| true);
    }
    for &family in families {
        assert_eq!(nodes[0].driver(family).good_nodes(now).len(), 1);
    }
}

#[test]
fn scrape_unions_each_filter_and_waits_for_both_families() {
    let now = Instant::now();
    let addresses = [endpoints(1), endpoints(2)];
    let mut nodes = [driver(1, now), driver(2, now)];
    learn_routes(&mut nodes, &addresses, &[V4, V6], now);

    // Overlapping bits make estimating the union observably different from
    // adding the independently rounded estimates.
    let mut seeds = [[0; BLOOM_BYTES]; 2];
    seeds[0][0] = 0b0000_1111;
    seeds[1][0] = 0b0011_1100;
    let mut peers = [[0; BLOOM_BYTES]; 2];
    peers[0][BLOOM_BYTES - 1] = 0b0011_1111;
    peers[1][BLOOM_BYTES - 1] = 0b1111_1100;

    nodes[0].start_scrape(HASH, now).expect("start scrape");
    assert_eq!(nodes[0].next_deadline(), Some(now));
    assert_eq!(nodes[0].start_scrape(HASH, now), Err(StartError::Busy));
    let mut replies = [None, None];
    assert!(
        step_network(&mut nodes, &addresses, now, |sender, family, bytes| {
            let packet = krpc::decode(bytes).expect("scrape traffic");
            if sender == 0 {
                assert!(matches!(packet.body, Body::Query { method, .. } if method == SCRAPE));
                return true;
            }
            let Body::Response(mut reply) = packet.body else {
                panic!("expected scrape reply");
            };
            let slot = family as usize;
            reply.bf_seeds = Some(&seeds[slot]);
            reply.bf_peers = Some(&peers[slot]);
            let reply = Message::new(packet.transaction, Body::Response(reply));
            assert!(replies[slot].replace(krpc::encode(&reply)).is_none());
            false
        })
        .is_empty()
    );

    let [ipv4, ipv6] = replies.map(|reply| reply.expect("one response from each family"));
    nodes[0]
        .handle(&ipv4, addresses[1][0], now)
        .expect("IPv4 response");
    assert!(nodes[0].poll(now).is_empty());
    assert_eq!(nodes[0].start_get_peers(HASH, now), Err(StartError::Busy));

    let later = now + Duration::from_millis(10);
    nodes[0]
        .handle(&ipv6, addresses[1][1], later)
        .expect("IPv6 response");
    let events = nodes[0].poll(later);
    let [
        DualStackOut::ScrapeDone {
            info_hash: HASH,
            estimates,
            ipv4,
            ipv6,
            filters,
        },
    ] = events.as_slice()
    else {
        panic!("expected one merged completion, got {events:?}");
    };
    let union = |[v4, v6]: [[u8; BLOOM_BYTES]; 2]| std::array::from_fn(|i| v4[i] | v6[i]);
    assert_eq!(filters.seeds(), Some(&union(seeds)));
    assert_eq!(filters.peers(), Some(&union(peers)));
    assert_eq!(
        *ipv4,
        ScrapeEstimates {
            seeds: Some(2),
            peers: Some(3)
        }
    );
    assert_eq!(ipv4, ipv6);
    assert_eq!(
        *estimates,
        ScrapeEstimates {
            seeds: Some(3),
            peers: Some(4)
        }
    );
    assert!(nodes[0].poll(later).is_empty());
}

#[test]
fn scrape_skips_families_without_a_usable_table() {
    let now = Instant::now();
    let addresses = [endpoints(1), endpoints(2)];
    let mut nodes = [driver(1, now), driver(2, now)];
    nodes[0].start_scrape(HASH, now).expect("empty scrape");
    assert_eq!(nodes[0].next_deadline(), Some(now));
    assert_eq!(
        nodes[0].poll(now),
        [DualStackOut::ScrapeDone {
            info_hash: HASH,
            estimates: ScrapeEstimates::default(),
            ipv4: ScrapeEstimates::default(),
            ipv6: ScrapeEstimates::default(),
            filters: Default::default(),
        }]
    );
    assert!(nodes[0].poll(now).is_empty());

    learn_routes(&mut nodes, &addresses, &[V4], now);
    let source = endpoints(3)[0];
    let reply = ask(&mut nodes[1], source, SCRAPE, now);
    let token = response(&reply).token.expect("announce token");
    response(&ask(
        &mut nodes[1],
        source,
        Query::AnnouncePeer {
            info_hash: HASH,
            port: Some(6881),
            implied_port: None,
            token,
        },
        now,
    ));
    let reply = ask(&mut nodes[1], source, SCRAPE, now);
    let expected = response(&reply);

    // An unresolved bootstrap attempt does not make IPv6's table usable.
    nodes[0].set_bootstrap_nodes(V6, [addresses[1][1]], now);
    nodes[0].start_scrape(HASH, now).expect("IPv4 scrape");
    let events: Vec<_> = (0..6)
        .flat_map(|step| {
            step_network(
                &mut nodes,
                &addresses,
                now + Duration::from_millis(step),
                |_, family, bytes| {
                    if family == V6 {
                        assert!(!matches!(krpc::decode(bytes).expect("IPv6 traffic").body,
                    Body::Query { method, .. } if method == SCRAPE));
                    }
                    family == V4
                },
            )
        })
        .collect();
    let [
        (
            0,
            DualStackOut::ScrapeDone {
                info_hash: HASH,
                estimates,
                ipv4,
                ipv6,
                filters,
            },
        ),
    ] = events.as_slice()
    else {
        panic!("expected one IPv4-only completion, got {events:?}");
    };
    assert_eq!(filters.seeds(), expected.bf_seeds);
    assert_eq!(filters.peers(), expected.bf_peers);
    assert_eq!(
        *estimates,
        ScrapeEstimates {
            seeds: Some(0),
            peers: Some(1)
        }
    );
    assert_eq!(estimates, ipv4);
    assert_eq!(*ipv6, ScrapeEstimates::default());
}
