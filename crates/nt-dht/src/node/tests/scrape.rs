use super::*;
use crate::{krpc::BLOOM_BYTES, scrape::BloomFilter};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn ask(dht: &mut Dht, source: SocketAddr, method: Query<'_>, now: Instant) -> Outgoing {
    dht.handle_incoming(source, &query(method), now).unwrap();
    dht.poll_transmit(now).expect("reply")
}

#[test]
fn scrape_and_noseed_follow_the_latest_announce_for_each_ip() -> TestResult {
    let now = Instant::now();
    let mut dht = Dht::new(LOCAL, [17; 32], now, Config::default());
    let leecher = ([127, 0, 0, 3], 6881).into();
    let get = || Query::GetPeers {
        info_hash: HASH,
        want: None,
    };
    let scrape = |noseed| Query::GetPeersWithFlags {
        info_hash: HASH,
        want: None,
        scrape: Some(true),
        noseed,
    };

    let initial = ask(&mut dht, REMOTE, scrape(Some(true)), now);
    let initial = response(&initial)?;
    assert_eq!((initial.bf_seeds, initial.bf_peers), (None, None));
    let seed_token = initial.token.ok_or("missing token")?;
    let initial = ask(&mut dht, leecher, get(), now);
    let peer_token = response(&initial)?.token.ok_or("missing token")?;
    let seed_port = 6920;
    response(&ask(
        &mut dht,
        REMOTE,
        Query::AnnounceSeed {
            info_hash: HASH,
            port: Some(seed_port),
            implied_port: None,
            token: seed_token,
        },
        now,
    ))?;
    response(&ask(
        &mut dht,
        leecher,
        Query::AnnouncePeer {
            info_hash: HASH,
            port: None,
            implied_port: Some(true),
            token: peer_token,
        },
        now,
    ))?;

    let seed_addr = SocketAddr::new(REMOTE.ip(), seed_port);
    let plain = ask(&mut dht, REMOTE, get(), now);
    let plain = response(&plain)?;
    assert_eq!(plain.values, Some(vec![seed_addr, leecher]));
    assert_eq!((plain.bf_seeds, plain.bf_peers), (None, None));

    let mut seeds = BloomFilter::default();
    seeds.insert(seed_addr.ip());
    let mut peers = BloomFilter::default();
    peers.insert(leecher.ip());
    let out = ask(&mut dht, REMOTE, scrape(Some(true)), now);
    let reply = response(&out)?;
    assert_eq!(reply.values, Some(vec![leecher]));
    assert_eq!(reply.bf_seeds, Some(seeds.bytes()));
    assert_eq!(reply.bf_peers, Some(peers.bytes()));
    let out = ask(
        &mut dht,
        REMOTE,
        Query::GetPeersWithFlags {
            info_hash: HASH,
            want: None,
            scrape: None,
            noseed: Some(true),
        },
        now,
    );
    let reply = response(&out)?;
    assert_eq!(reply.values, Some(vec![leecher]));
    assert_eq!((reply.bf_seeds, reply.bf_peers), (None, None));

    let later = now + Duration::from_secs(1);
    response(&ask(
        &mut dht,
        REMOTE,
        Query::AnnouncePeer {
            info_hash: HASH,
            port: None,
            implied_port: Some(true),
            token: seed_token,
        },
        later,
    ))?;
    peers.insert(REMOTE.ip());
    let out = ask(&mut dht, REMOTE, scrape(Some(true)), later);
    let reply = response(&out)?;
    assert_eq!(reply.values, Some(vec![REMOTE, leecher]));
    assert_eq!(reply.bf_seeds, Some(&[0; BLOOM_BYTES]));
    assert_eq!(reply.bf_peers, Some(peers.bytes()));

    // The unrefreshed peer is excluded even before maintenance removes it.
    let expires = now + dht.config.peer_ttl;
    let out = ask(&mut dht, REMOTE, scrape(None), expires);
    let reply = response(&out)?;
    let mut peers = BloomFilter::default();
    peers.insert(REMOTE.ip());
    assert_eq!(reply.values, Some(vec![REMOTE]));
    assert_eq!(reply.bf_peers, Some(peers.bytes()));
    Ok(())
}

#[test]
fn ipv6_scrape_reply_keeps_full_filters_when_values_are_trimmed() -> TestResult {
    let now = Instant::now();
    let mut dht = Dht::new(Ipv6Addr::LOCALHOST.into(), [17; 32], now, Config::default());
    let addr = |host| SocketAddr::from((Ipv6Addr::new(0x2001, 0xdb8, 0, host, 0, 0, 0, 1), 6881));
    for n in 1..=K {
        let contact = NodeContact {
            id: NodeId([n as u8; 20]),
            addr: addr(100 + n as u16),
        };
        dht.routing.heard_response(contact, now);
    }
    let mut expected = BloomFilter::default();
    for n in 1..=32 {
        assert!(dht.peers.insert(HASH, addr(n), false, now));
        expected.insert(addr(n).ip());
    }
    let out = ask(
        &mut dht,
        addr(99),
        Query::GetPeersWithFlags {
            info_hash: HASH,
            want: None,
            scrape: Some(true),
            noseed: None,
        },
        now,
    );
    assert!(out.bytes.len() <= MAX_DATAGRAM);
    let reply = response(&out)?;
    assert_eq!(reply.nodes6.ok_or("missing IPv6 referrals")?.len(), K);
    assert!(reply.values.ok_or("missing peer values")?.len() < 24);
    assert_eq!(reply.bf_seeds, Some(&[0; BLOOM_BYTES]));
    assert_eq!(reply.bf_peers, Some(expected.bytes()));
    Ok(())
}

#[test]
fn cold_scrape_accepts_a_filter_only_reply_and_reports_unavailable_counts() -> TestResult {
    let now = Instant::now();
    let mut dht = Dht::new(LOCAL, [17; 32], now, Config::default());
    let empty = dht.scrape(HASH, now)?;
    assert_eq!(
        dht.poll_event(),
        Some(Event::ScrapeDone {
            lookup_id: empty,
            info_hash: HASH,
            seeds: None,
            peers: None,
        })
    );

    dht.set_bootstrap_nodes([REMOTE], now);
    let scrape = dht.scrape(HASH, now)?;
    assert_ne!(empty, scrape);
    let out = dht.poll_transmit(now).ok_or("missing scrape query")?;
    assert_eq!(out.to, REMOTE);
    let request = krpc::decode(&out.bytes)?;
    assert!(matches!(
        request.body,
        Body::Query {
            method: Query::GetPeersWithFlags {
                scrape: Some(true),
                ..
            },
            ..
        }
    ));
    let reply = Response {
        bf_seeds: Some(&[0; BLOOM_BYTES]),
        bf_peers: Some(&[0xff; BLOOM_BYTES]),
        ..Response::new(REMOTE_ID)
    };
    let reply = krpc::encode(&Message::new(request.transaction, Body::Response(reply)));
    dht.handle_incoming(REMOTE, &reply, now)?;
    assert_eq!(
        dht.poll_event(),
        Some(Event::ScrapeDone {
            lookup_id: scrape,
            info_hash: HASH,
            seeds: Some(0),
            peers: None,
        })
    );
    assert_eq!(dht.poll_event(), None);
    Ok(())
}
