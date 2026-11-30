use std::borrow::Cow;

use nt_dht::{
    StartError,
    bep46::{MutableUpdate, TorrentInfoHash, sign_item},
    item::mutable_target,
    krpc::{ItemResponse, MutableFields, Response},
};

use super::*;

#[test]
fn resolves_published_versions_at_the_callers_poll_interval() -> TestResult {
    let mut swarm = Swarm::new();
    let [publisher, seeker, storage_a, storage_b] = [10, 11, 12, 13];
    let seeds = [swarm.addresses[storage_a], swarm.addresses[storage_b]];
    for index in [publisher, seeker] {
        swarm.nodes[index].bootstrap(seeds, swarm.now)?;
    }
    swarm.exchange()?;
    swarm.events[publisher].clear();

    let signer = Ed25519KeyPair::from_seed_unchecked(&[29; 32]).map_err(|_| "test signer")?;
    let key = signer.public_key().as_ref().try_into()?;
    let salt = b"\x00release\xff";
    let target = mutable_target(&key, salt);
    let v1 = TorrentInfoHash::V1([31; 20]);
    let v2 = TorrentInfoHash::V2([32; 32]);
    let interval = Duration::from_secs(5);

    publish(&mut swarm, publisher, sign_item(v1, 0, salt, &signer)?)?;
    let first_poll = swarm.now;
    assert!(swarm.nodes[seeker].poll_resolve_mutable(&key, salt, interval, first_poll)?);
    assert!(!swarm.nodes[seeker].poll_resolve_mutable(&key, salt, Duration::ZERO, first_poll)?);
    assert_eq!(
        swarm.nodes[seeker].resolve_mutable(&key, salt, first_poll),
        Err(StartError::Busy)
    );
    swarm.exchange()?;
    assert_eq!(
        swarm.nodes[seeker].poll_mutable_event(),
        Some(MutableUpdate {
            target,
            info_hash: v1,
            seq: 0
        })
    );

    publish(&mut swarm, publisher, sign_item(v2, 2, salt, &signer)?)?;
    assert!(!swarm.nodes[seeker].poll_resolve_mutable(&key, salt, interval, swarm.now)?);
    swarm.now = first_poll + interval;
    assert!(swarm.nodes[seeker].poll_resolve_mutable(&key, salt, interval, swarm.now)?);
    swarm.exchange()?;
    assert_eq!(
        swarm.nodes[seeker].poll_mutable_event(),
        Some(MutableUpdate {
            target,
            info_hash: v2,
            seq: 2
        })
    );
    assert_eq!(swarm.nodes[seeker].poll_mutable_event(), None);

    swarm.nodes[seeker].resolve_mutable(&key, salt, swarm.now)?;
    swarm.exchange()?;
    assert_eq!(swarm.nodes[seeker].poll_mutable_event(), None);
    assert!(swarm.nodes[seeker].forget_mutable(target));
    swarm.nodes[seeker].resolve_mutable(&key, salt, swarm.now)?;
    swarm.exchange()?;
    assert_eq!(
        swarm.nodes[seeker]
            .poll_mutable_event()
            .map(|event| event.seq),
        Some(2)
    );
    Ok(())
}

fn publish(swarm: &mut Swarm, publisher: usize, item: Item) -> TestResult {
    let target = item.target();
    swarm.nodes[publisher].start_put_item(item, swarm.now)?;
    swarm.exchange()?;
    assert!(
        matches!(swarm.events[publisher].pop_front(), Some(Event::PutItemDone {
        target: found, acknowledged, ..
    }) if found == target && acknowledged >= 2)
    );
    Ok(())
}

#[test]
fn resolves_highest_valid_candidate_and_ignores_replayed_lower_sequences() -> TestResult {
    let mut swarm = Swarm::new();
    let seeker = 10;
    let seeds = [11, 12, 13, 14];
    swarm.nodes[seeker].bootstrap(seeds.map(|index| swarm.addresses[index]), swarm.now)?;
    swarm.exchange()?;

    let signer = Ed25519KeyPair::from_seed_unchecked(&[29; 32]).map_err(|_| "test signer")?;
    let key = signer.public_key().as_ref().try_into()?;
    let winner = TorrentInfoHash::V1([32; 20]);
    let target = mutable_target(&key, &[]);
    let old = mutable(sign_item(TorrentInfoHash::V1([31; 20]), 1, &[], &signer)?);
    let latest = mutable(sign_item(winner, 2, &[], &signer)?);
    let mut tampered = mutable(sign_item(winner, 10, &[], &signer)?);
    tampered.signature[0] ^= 1;
    let mut malformed = mutable(sign_item(winner, 100, &[], &signer)?);
    malformed.value = b"d2:ihi1ee".to_vec();
    malformed.signature = signer
        .sign(&signing_buffer(&[], 100, &malformed.value)?)
        .as_ref()
        .try_into()?;

    swarm.nodes[seeker].resolve_mutable(&key, &[], swarm.now)?;
    let candidates = BTreeMap::from([
        (swarm.addresses[seeds[0]], &old),
        (swarm.addresses[seeds[1]], &latest),
        (swarm.addresses[seeds[2]], &tampered),
        (swarm.addresses[seeds[3]], &malformed),
    ]);
    answer_resolve(&mut swarm, seeker, target, None, |addr| candidates[&addr])?;
    assert_eq!(
        swarm.nodes[seeker].poll_mutable_event(),
        Some(MutableUpdate {
            target,
            info_hash: winner,
            seq: 2
        })
    );

    swarm.nodes[seeker].resolve_mutable(&key, &[], swarm.now)?;
    // A responder can send a complete older value even when the query specifies a floor.
    answer_resolve(&mut swarm, seeker, target, Some(2), |_| &old)?;
    assert_eq!(swarm.nodes[seeker].poll_mutable_event(), None);
    Ok(())
}

fn mutable(item: Item) -> MutableItem {
    let Item::Mutable(item) = item else {
        panic!("expected a signed mutable item")
    };
    item
}

fn answer_resolve<'a>(
    swarm: &mut Swarm,
    seeker: usize,
    target: nt_dht::NodeId,
    floor: Option<i64>,
    candidate: impl Fn(SocketAddr) -> &'a MutableItem,
) -> TestResult {
    let mut responses = 0;
    while let Some(request) = swarm.nodes[seeker].poll_transmit(swarm.now) {
        let message = krpc::decode(&request.bytes)?;
        assert!(
            matches!(message.body, Body::Query { method: Query::Get { target: found, seq }, .. }
            if found == target && seq == floor)
        );
        let item = candidate(request.to);
        let mut reply = Response::new(swarm.nodes[swarm.index[&request.to]].id());
        reply.item = Some(ItemResponse::Mutable {
            value: Cow::Borrowed(&item.value),
            signed: MutableFields {
                key: &item.key,
                signature: &item.signature,
                seq: item.seq,
            },
        });
        let response = krpc::encode(&Message::new(message.transaction, Body::Response(reply)));
        swarm.nodes[seeker].handle_incoming(request.to, &response, swarm.now)?;
        responses += 1;
    }
    assert_eq!(responses, 4);
    Ok(())
}
