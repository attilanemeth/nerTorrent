use std::borrow::Cow;

use nt_dht::{
    Item, StartError,
    bep46::{MutableUpdate, TorrentInfoHash, sign_item},
    item::mutable_target,
    krpc::{MutableFields, MutablePut},
};
use ring::signature::{Ed25519KeyPair, KeyPair};

use super::*;

#[test]
fn merged_resolve_waits_for_both_families_and_reuses_the_highest_sequence() {
    let now = Instant::now();
    let interval = Duration::from_secs(5);
    let addresses = [endpoints(1), endpoints(2)];
    let mut nodes = [driver(1, now), driver(2, now)];
    let signer = Ed25519KeyPair::from_seed_unchecked(&[33; 32]).expect("test signer");
    let key = signer.public_key().as_ref().try_into().expect("public key");
    let salt = b"updates";
    let target = mutable_target(&key, salt);
    let latest = TorrentInfoHash::V2([22; 32]);

    for (family, [source, destination], hash, seq) in [
        (
            V4,
            [addresses[0][0], addresses[1][0]],
            TorrentInfoHash::V1([11; 20]),
            1,
        ),
        (V6, [addresses[0][1], addresses[1][1]], latest, 2),
    ] {
        let Item::Mutable(item) = sign_item(hash, seq, salt, &signer).expect("signed update")
        else {
            panic!("expected mutable item");
        };
        let reply = ask(&mut nodes[1], source, Query::Get { target, seq: None }, now);
        let token = response(&reply).token.expect("write token");
        let put = Query::Put {
            value: Cow::Borrowed(&item.value),
            token,
            mutable: Some(MutablePut {
                signed: MutableFields {
                    key: &key,
                    signature: &item.signature,
                    seq,
                },
                salt: Some(salt),
                cas: None,
            }),
        };
        response(&ask(&mut nodes[1], source, put, now));
        let id = nodes[1].driver(family).id();
        assert!(nodes[0].add_node(destination, Some(id), now));
    }
    step_network(&mut nodes, &addresses, now, |_, _, _| true);
    step_network(&mut nodes, &addresses, now, |_, _, _| true);

    nodes[0].resolve_mutable(&key, salt, now).expect("resolve");
    assert_eq!(
        nodes[0].resolve_mutable(&key, salt, now),
        Err(StartError::Busy)
    );
    let mut requests: Vec<_> = nodes[0].poll(now).into_iter().filter_map(|out| {
        let DualStackOut::Family(family, Out::Send { bytes, .. }) = out else { return None };
        let request = krpc::decode(&bytes).expect("request");
        matches!(request.body, Body::Query { method: Query::Get { target: found, seq: None }, .. }
            if found == target).then_some((family, bytes))
    }).collect();
    requests.sort_by_key(|(family, _)| *family as usize);
    assert_eq!(
        requests
            .iter()
            .map(|(family, _)| *family)
            .collect::<Vec<_>>(),
        [V4, V6]
    );

    nodes[0]
        .start_scrape(target, now)
        .expect("scrape alongside the mutable lookup for the same target");
    let mut events = step_network(&mut nodes, &addresses, now, |_, _, _| true);
    events.extend(step_network(&mut nodes, &addresses, now, |_, _, _| true));
    assert!(matches!(
        events.as_slice(),
        [(0, DualStackOut::ScrapeDone { info_hash, .. })] if *info_hash == target
    ));
    assert_eq!(nodes[0].poll_mutable_event(), None);

    for (family, bytes) in requests {
        let index = family as usize;
        nodes[1]
            .handle(&bytes, addresses[0][index], now)
            .expect("deliver query");
        for out in nodes[1].poll(now) {
            if let DualStackOut::Family(sent, Out::Send { to, bytes }) = out {
                assert_eq!((sent, to), (family, addresses[0][index]));
                nodes[0]
                    .handle(&bytes, addresses[1][index], now)
                    .expect("deliver reply");
            }
        }
        nodes[0].poll(now);
        assert_eq!(
            nodes[0].poll_mutable_event(),
            (family == V6).then_some(MutableUpdate {
                target,
                info_hash: latest,
                seq: 2,
            })
        );
    }

    assert!(
        !nodes[0]
            .poll_resolve_mutable(&key, salt, interval, now)
            .expect("before interval")
    );
    let later = now + interval;
    assert!(
        nodes[0]
            .poll_resolve_mutable(&key, salt, interval, later)
            .expect("interval elapsed")
    );
    let mut gets = 0;
    step_network(&mut nodes, &addresses, later, |sender, _, bytes| {
        if sender == 0
            && let Body::Query {
                method: Query::Get { target: found, seq },
                ..
            } = krpc::decode(bytes).expect("request").body
        {
            assert_eq!((found, seq), (target, Some(2)));
            gets += 1;
        }
        true
    });
    assert_eq!(gets, 2);
    nodes[0].poll(later);
    assert_eq!(nodes[0].poll_mutable_event(), None);
    assert!(nodes[0].forget_mutable(target));
}
