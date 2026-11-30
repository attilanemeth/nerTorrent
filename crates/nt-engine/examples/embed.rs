//! A minimal UI that adds one torrent, shows its progress and new tracker issues,
//! and stops when the download finishes.
//!
//! ```sh
//! cargo run -p nt-engine --example embed -- <file.torrent | magnet:?…> [download dir]
//! ```
//!
//! It uses its own state directory (`./embed-state`), so it does not touch the desktop
//! app's torrent list. This file is quoted in `docs/ENGINE_API.md`; keep the two in sync.

use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;

use nt_engine::nt_api::alert::Alert;
use nt_engine::nt_api::command::{Command, CommandOutcome, MetainfoSource};
use nt_engine::{Engine, EngineConfig, EngineSettings};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let Some(source) = args.next() else {
        eprintln!("usage: embed <file.torrent | magnet:?…> [download dir]");
        std::process::exit(2);
    };
    let save_path = args
        .next()
        .map_or_else(|| PathBuf::from("downloads"), PathBuf::from);

    // The engine runs on its own runtime threads. `start` is a plain function; this small
    // runtime only drives our own loop and awaits the engine's replies.
    let engine = Engine::start(EngineConfig {
        state_dir: PathBuf::from("embed-state"),
        settings: EngineSettings::default(),
    })?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    let result = rt.block_on(run(&engine, source, save_path));
    // Lets every torrent write its resume data before the process exits.
    rt.block_on(engine.shutdown());
    result
}

async fn run(
    engine: &Engine,
    source: String,
    save_path: PathBuf,
) -> Result<(), Box<dyn std::error::Error>> {
    let add = if source.starts_with("magnet:") {
        Command::AddMagnet {
            uri: source,
            save_path,
            paused: false,
            preallocation: None,
            labels: vec!["embed-example".into()], // optional tags; Command::SetLabels changes them later
        }
    } else {
        Command::AddTorrent {
            source: MetainfoSource::Path(source.into()),
            save_path,
            paused: false,
            preallocation: None,
            labels: vec!["embed-example".into()], // optional tags; Command::SetLabels changes them later
        }
    };
    // A torrent that is already in `embed-state` from an earlier run comes back as
    // `Duplicate`; remove the directory to start over.
    let CommandOutcome::Added { id } = engine.command(add).await? else {
        return Err("unexpected reply to an add".into());
    };

    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut last_version = 0;
    let mut previous_issues = HashSet::new();
    loop {
        tick.tick().await;

        // Alerts: events since the last poll. They are hints; the snapshot is the truth.
        for alert in engine.drain_alerts(256).await {
            match alert {
                Alert::TorrentFinished { id: done } if done == id => {
                    println!("finished");
                    return Ok(());
                }
                Alert::TorrentError { id: failed, code } if failed == id => {
                    let snapshot = engine.snapshot();
                    let message = snapshot.torrents.get(&id).and_then(|t| t.row.error.clone());
                    eprintln!("error ({code:?}): {}", message.unwrap_or_default());
                }
                other => println!("alert: {other:?}"),
            }
        }

        // Snapshot: the latest state, cheap to read (an `Arc`). Skip it if nothing changed.
        let snapshot = engine.snapshot();
        if snapshot.version == last_version {
            continue;
        }
        last_version = snapshot.version;
        let Some(t) = snapshot.torrents.get(&id) else {
            previous_issues.clear();
            continue;
        };
        let r = &t.row;
        for issue in &r.tracker_issues {
            if !previous_issues.contains(&issue.key) {
                eprintln!("{} | tracker {} | {}", r.name, issue.origin, issue.reason);
            }
        }
        // Keep just the current keys so a cleared issue can notify again if it returns.
        previous_issues = r.tracker_issues.iter().map(|issue| issue.key).collect();
        println!(
            "{} ({}) | {:?} | {:.1}% | down {} KiB/s | up {} KiB/s | {} peers | all-time up {} B / down {} B | seeded {} s | labels {:?}",
            r.name,
            r.info_hash,
            r.state,
            f64::from(r.progress.as_ppm()) / 10_000.0,
            r.download_rate / 1024,
            r.upload_rate / 1024,
            r.peers,
            r.total_uploaded,
            r.total_downloaded,
            r.seeding_secs, // whole minutes
            r.labels,
        );
    }
}
