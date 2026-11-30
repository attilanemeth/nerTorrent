use super::*;
use crate::udp::{decode_response, encode_connect_response, encode_error_response};
use crate::{AnnounceResponse, ScrapeEntry};

#[test]
fn caches_connection_per_endpoint_for_one_minute() {
    let start = Instant::now();
    let config = UdpTrackerConfig::default();
    let mut cache = Cache::new(&config);
    let endpoint = ([127, 0, 0, 1], 1).into();
    let other_port = ([127, 0, 0, 1], 2).into();
    let id = ConnectionId::new(9, start);
    cache.insert(endpoint, id);

    assert_eq!(cache.get(endpoint, start), Some(id));
    assert_eq!(cache.get(other_port, start), None);
    assert_eq!(
        cache.get(endpoint, start + Duration::from_millis(59_999)),
        Some(id)
    );
    assert_eq!(cache.get(endpoint, start + Duration::from_secs(60)), None);

    let new_id = ConnectionId::new(10, start + Duration::from_secs(60));
    cache.insert(endpoint, new_id);
    cache.invalidate(endpoint, id);
    assert_eq!(cache.get(endpoint, new_id.obtained), Some(new_id));
    cache.invalidate(endpoint, new_id);
    assert_eq!(cache.get(endpoint, new_id.obtained), None);
}

#[test]
fn cache_evicts_oldest_entry_at_capacity() {
    let start = Instant::now();
    let config = UdpTrackerConfig {
        max_cached_endpoints: 2,
        ..UdpTrackerConfig::default()
    };
    let mut cache = Cache::new(&config);
    let first = ([127, 0, 0, 1], 1).into();
    let second = ([127, 0, 0, 1], 2).into();
    let third = ([127, 0, 0, 1], 3).into();
    cache.insert(first, ConnectionId::new(1, start));
    cache.insert(second, ConnectionId::new(2, start + Duration::from_secs(1)));
    let now = start + Duration::from_secs(2);
    cache.insert(third, ConnectionId::new(3, now));

    assert_eq!(cache.get(first, now), None);
    assert_eq!(cache.get(second, now).map(|id| id.id), Some(2));
    assert_eq!(cache.get(third, now).map(|id| id.id), Some(3));
}

#[test]
fn retransmit_deadlines_double_through_attempt_eight() {
    let config = UdpTrackerConfig::default();
    let mut retry = Retry::new(0);
    let mut time = Instant::now();
    for n in 0..=8 {
        let delay = Duration::from_secs(15 << n);
        assert_eq!(retry.ready(time, &config, true), Ok(Some(delay)));
        assert_eq!(retry.attempt(), n);
        retry.sent(time, delay);
        time += delay;
        assert_eq!(
            retry.ready(time - Duration::from_millis(1), &config, true),
            Ok(None)
        );
    }
    assert_eq!(
        retry.ready(time, &config, true),
        Err(UdpTrackerError::Timeout)
    );
}

#[test]
fn blocked_registration_retries_on_tick_without_spending_a_wire_attempt() {
    let config = UdpTrackerConfig::default();
    let start = Instant::now();
    let mut retry = Retry::new(2);
    let delay = retry
        .ready(start, &config, false)
        .expect("attempt is within the budget")
        .expect("attempt is ready");
    retry.registration_blocked(start);
    assert!(!retry.has_sent());
    assert_eq!(retry.ready(start + config.tick, &config, false), Ok(None));
    assert_eq!(
        retry.ready(start + config.tick, &config, true),
        Ok(Some(delay))
    );
    retry.registration_blocked(start + config.tick);
    assert_eq!(retry.attempt(), 2);
    retry.restart_wire();
    assert_eq!(
        retry.ready(start + config.backpressure_timeout, &config, true),
        Err(UdpTrackerError::Backpressure)
    );
}

#[test]
fn retransmit_timer_starts_when_the_mux_accepts_the_packet() {
    let config = UdpTrackerConfig::default();
    let start = Instant::now();
    let mut retry = Retry::new(0);
    retry.waiting_for_mux(start);

    let accepted = start + Duration::from_secs(5);
    let delay = Duration::from_secs(15);
    assert_eq!(retry.ready(accepted, &config, false), Ok(Some(delay)));
    assert_eq!(retry.attempt(), 0);
    retry.sent(accepted, delay);
    assert!(retry.has_sent());
    assert_eq!(retry.ready(start + delay, &config, true), Ok(None));
    assert_eq!(
        retry.ready(accepted + delay, &config, true),
        Ok(Some(delay * 2))
    );
}

#[test]
fn replies_match_transaction_and_action() {
    let connect =
        decode_response(&encode_connect_response(15, 42), false).expect("valid tracker response");
    let announce = UdpResponse::Announce {
        transaction_id: 15,
        response: AnnounceResponse::default(),
    };
    let scrape = UdpResponse::Scrape {
        transaction_id: 15,
        entries: vec![ScrapeEntry::default()],
    };

    assert!(Expected::Connect.matches(15, &connect));
    assert!(!Expected::Connect.matches(14, &connect));
    assert!(!Expected::Connect.matches(15, &announce));
    assert!(Expected::Announce.matches(15, &announce));
    assert!(!Expected::Announce.matches(15, &connect));
    assert!(Expected::Scrape.matches(15, &scrape));
    assert!(!Expected::Scrape.matches(16, &scrape));
}

#[test]
fn action_three_matches_any_request_kind_with_equal_transaction_id() {
    let response = decode_response(&encode_error_response(15, "denied"), false)
        .expect("valid tracker response");
    for expected in [Expected::Connect, Expected::Announce, Expected::Scrape] {
        assert!(expected.matches(15, &response));
        assert!(!expected.matches(16, &response));
    }
    assert_eq!(
        tracker_result(response),
        Err(UdpTrackerError::TrackerFailure("denied".into()))
    );
}
