use super::*;
use proptest::prelude::*;

fn pair(seeders: u32, leechers: u32) -> SwarmCounts {
    SwarmCounts { seeders, leechers }
}

#[test]
fn endpoints_and_hybrid_swarms_expire_independently() {
    let start = Instant::now();
    let late = start + Duration::from_secs(60);
    let (sender, receiver) = watch::channel(Snapshot::default());
    let source = Source::new(receiver, CancellationToken::new());
    let mut store = Observations::new(sender);
    let a = Arc::new(Url::parse("https://a.example/announce").unwrap());
    let b = Arc::new(Url::parse("https://b.example/announce").unwrap());
    let v1 = Id20([1; 20]);
    let v2 = Id20([2; 20]);

    store.record(v1, &a, pair(50, 1), start);
    store.record(v2, &a, pair(50, 1), start);
    store.record(v1, &b, pair(0, 100), late);
    assert_eq!(
        source.counts_at(start + FRESH_FOR - Duration::from_nanos(1)),
        Some(pair(50, 100))
    );
    assert_eq!(source.counts_at(start + FRESH_FOR), Some(pair(0, 100)));
    assert_eq!(source.counts_at(late + FRESH_FOR), None);
}

#[test]
fn only_the_latest_pair_per_swarm_and_url_is_published() {
    let now = Instant::now();
    let later = now + Duration::from_secs(1);
    let (sender, receiver) = watch::channel(Snapshot::default());
    let source = Source::new(receiver, CancellationToken::new());
    let mut store = Observations::new(sender);
    let url = Arc::new(Url::parse("https://tracker.example/announce").unwrap());
    let id = Id20([1; 20]);
    store.record(id, &url, pair(15, 2), now);
    store.record(id, &url, pair(1, 0), later);
    store.record(id, &url, pair(u32::MAX, u32::MAX), now);
    assert_eq!(source.receiver.borrow().len(), 1);
    assert_eq!(source.counts_at(later), Some(pair(1, 0)));
}

proptest! {
    #[test]
    fn aggregation_is_permutation_invariant_and_duplicate_idempotent(
        values in proptest::collection::vec((any::<u32>(), any::<u32>(), 0..9000u64, any::<u8>()), 0..64),
    ) {
        let start = Instant::now();
        let now = start + Duration::from_secs(9000);
        let mut keyed: Vec<_> = values.into_iter().map(|(seeders, leechers, age, order)| {
            (order, Observation::new(pair(seeders, leechers), now - Duration::from_secs(age)))
        }).collect();
        let samples: Vec<_> = keyed.iter().map(|(_, sample)| *sample).collect();
        let expected = aggregate(&samples, now);
        keyed.sort_unstable_by_key(|(order, _)| *order);
        let shuffled: Vec<_> = keyed.into_iter().map(|(_, sample)| sample).collect();
        prop_assert_eq!(aggregate(&shuffled, now), expected);
        let doubled: Vec<_> = shuffled.into_iter().chain(samples).collect();
        prop_assert_eq!(aggregate(&doubled, now), expected);
    }

    #[test]
    fn expired_observations_never_affect_aggregation(
        values in proptest::collection::vec((any::<u32>(), any::<u32>(), 0..4500u64), 0..32),
        extra_age in 0..4500u64,
    ) {
        let start = Instant::now();
        let now = start + Duration::from_secs(9000);
        let mut samples: Vec<_> = values.into_iter().map(|(seeders, leechers, age)| {
            Observation::new(pair(seeders, leechers), now - Duration::from_secs(age))
        }).collect();
        let expected = aggregate(&samples, now);
        samples.push(Observation::new(pair(u32::MAX, u32::MAX), now - FRESH_FOR));
        samples.push(Observation::new(
            pair(u32::MAX, u32::MAX),
            now - FRESH_FOR - Duration::from_secs(extra_age),
        ));
        prop_assert_eq!(aggregate(&samples, now), expected);
    }
}
