//! Isolated reply construction, serialization, and destruction; no network or disk I/O.
use super::*;
use nt_api::TorrentId;
use std::hint::black_box;
use std::time::Instant;

fn values(trackers: usize) -> Values {
    let mut values = Values::new(None, Default::default(), Default::default());
    values.trackers = (0..trackers)
        .map(|id| {
            json!({
                "id": id, "tier": id, "announce": format!("https://tracker{id}.example/announce"),
                "scrape": format!("https://tracker{id}.example/scrape"),
                "sitename": format!("tracker{id}.example"),
            })
        })
        .collect();
    values.tracker_stats = values
        .trackers
        .iter()
        .map(|tracker| detail::tracker_stats(tracker.clone(), None, 1_800_000_000))
        .collect();
    values
}

#[test]
#[ignore = "release-mode RPC reply benchmark; run on a quiet machine"]
fn rpc_reply_benchmark() {
    let count = 1706;
    let rows: Vec<_> = (0..count)
        .map(|id| {
            TorrentRow::new(
                TorrentId(id as u64),
                format!("seed-{id}"),
                "/data".into(),
                TorrentState::Seeding,
            )
        })
        .collect();
    for (name, requested, trackers) in [
        ("snapshot", vec!["id", "name", "status", "rateUpload"], 0),
        ("tracker_stats", vec!["id", "name", "trackerStats"], 4),
        ("both_trackers", vec!["id", "trackers", "trackerStats"], 4),
    ] {
        for format in ["objects", "table"] {
            let args = json!({"fields": requested, "format": format});
            let projection = Projection::parse(args.as_object().unwrap()).unwrap();
            for iteration in 0..9 {
                // Input preparation is outside the timer: measure the production projection
                // that owns Values, including disposal of those values and the serialized reply.
                let prepared: Vec<_> = (0..count).map(|_| values(trackers)).collect();
                let started = Instant::now();
                let reply = projection.render(rows.iter().zip(prepared));
                let encoded = serde_json::to_vec(black_box(&reply)).unwrap();
                let bytes = encoded.len();
                drop(black_box(encoded));
                drop(black_box(reply));
                let nanos = started.elapsed().as_nanos();
                if iteration > 0 {
                    println!(
                        "RPC_BENCH {}",
                        json!({
                            "case": name, "format": format, "iteration": iteration,
                            "rows": count, "trackers_per_row": trackers, "bytes": bytes,
                            "elapsed_ns": nanos,
                        })
                    );
                }
            }
        }
    }
}
