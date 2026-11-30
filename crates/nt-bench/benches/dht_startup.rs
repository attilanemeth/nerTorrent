//! Run with `cargo test --release -p nt-bench --bench dht_startup -- --ignored --nocapture`.

#[path = "../../nt-dht/tests/support/startup_network.rs"]
mod startup_network;

use std::{hint::black_box, time::Instant};

use criterion::Criterion;
use startup_network::Network;

#[test]
#[ignore = "Criterion benchmark"]
fn cold_dht_startup() {
    let network = Network::new();
    let start = Instant::now();
    Criterion::default().without_plots().bench_function(
        "dht_driver/cold_start_to_first_peers",
        |b| {
            b.iter(|| black_box(network.first_peers(start)));
        },
    );
}
