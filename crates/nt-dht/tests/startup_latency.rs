#[path = "support/startup_network.rs"]
mod startup_network;

use std::time::{Duration, Instant};

use startup_network::Network;

#[test]
fn finds_peers_on_a_cold_1000_node_dht() {
    let latency = Network::new().first_peers(Instant::now());
    println!("first PeersFound: {latency:?} virtual (baseline: 12.00 s)");
    assert!(latency < Duration::from_secs(5));
}
