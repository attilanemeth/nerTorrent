# Engine API guide

This guide is for developers who want to build their own user interface (desktop, web,
terminal, …) on top of the nertorrent engine, used as a Rust library. The desktop app in
`apps/nertorrent-desktop` is built exactly this way and is the reference user of the API.

The full reference is the rustdoc of the two crates:

```sh
cargo doc -p nt-engine -p nt-api --no-deps --open
```

## The two crates

| Crate | What it is |
|---|---|
| `nt-engine` | The engine. [`Engine`](../crates/nt-engine/src/lib.rs) starts its own tokio runtime, restores the saved torrents and takes commands. Also: `EngineSettings`, `default_state_dir()`, `Engine::detail` / `Engine::status`, and `create` (make a `.torrent`). |
| `nt-api` | The data contract: `Command`, `CommandOutcome` / `CommandError`, `Snapshot` and its rows, `Alert`. Plain data with serde, no runtime and no I/O. Re-exported as `nt_engine::nt_api`. |

A UI talks to the engine in three ways:

1. **Commands in.** `engine.command(Command::…).await` adds, pauses, resumes, removes torrents
   and changes limits. Most commands only start the operation and reply `Accepted`.
2. **Snapshots out.** `engine.snapshot()` returns the latest `Arc<Snapshot>` with session totals
   and one `TorrentRow` per torrent. The engine samples about once a second. It keeps the
   same `Arc` and version while the rows, session fields and engine status are unchanged.
   Command effects on those fields are published before the reply. Identical or failed
   commands advance the version only if the sampled publication changes. The underlying
   `nt_session::TorrentHandle` publishes stats about once a second for active torrents.
   Settled, peerless torrents publish on change and at least
   every 10 seconds. Their elapsed active and seeding times can advance in larger steps,
   and transfer rates use the elapsed time between samples.
   Session integrations can use `TorrentHandle::observe()` to poll independent cursors
   for stats, metainfo, and tracker issues. Each cursor starts with the current value
   and coalesces newer publications. `TorrentHandle::queue_position_and_management()`
   reads both queue fields together.
3. **Alerts out.** `engine.drain_alerts(n).await` takes the queued events (state changed,
   finished, removed, error). The queue is bounded; when it is full the oldest alert is
   dropped and counted in `snapshot.session.alerts_dropped`.

The engine runs on its own threads. `Engine` is `Send + Sync`; share it with an `Arc`. Its
`async` methods just send a message to the engine and wait for the reply, so any executor
can await them (tokio, your UI framework's executor, or `futures::executor::block_on`).

Engine startup works without a system CA store. Tracker and web seed clients prefer the platform
verifier and fall back to bundled Mozilla roots if the system store is unavailable. The first
client to use the fallback emits a warning through `tracing`. When distributing an embedded
engine, include the [Mozilla root data license](../LICENSE-CDLA-Permissive-2.0) with it.

## Adding the dependency

The engine crates are not on crates.io yet. Depend on them through git and pin a commit, since
the API is still young (`nt_api::API_VERSION` is 1):

```toml
[dependencies]
nt-engine = { git = "https://github.com/attilanemeth/nerTorrent", rev = "<commit>" }
# The example below also drives its own loop with tokio:
tokio = { version = "1.54", features = ["rt", "time"] }
```

Cargo finds `nt-engine` (and `nt-api`, which it pulls in) inside the workspace. Requirements:
Rust 1.100 or newer (see `rust-toolchain.toml`). If the repository is private for you, Cargo
needs git credentials (for example `CARGO_NET_GIT_FETCH_WITH_CLI=true` with your usual git
login).

## A minimal program

This is [`crates/nt-engine/examples/embed.rs`](../crates/nt-engine/examples/embed.rs). It
adds one torrent from a file, magnet link or HTTP(S) URL, prints its progress, content
warning and new tracker issues, and stops when the download and any completion move finish.
Run it from the repository with:

```sh
cargo run -p nt-engine --example embed -- ~/Downloads/some.torrent ~/Downloads
```

Pass `--tracker-list <file>` to replace the added torrent's trackers. Use one URL per line
and a blank line between tiers. On Linux and macOS, pass an interface name or local IP
after the download directory, or use `--interface <name or IP>`, to restrict torrent networking.
Pass `--incomplete-dir <path>` to store the download in a separate directory until it is complete.

<!-- embed.rs begins (kept in sync by crates/nt-engine/tests/guide.rs) -->
```rust
//! A minimal UI that adds one torrent, shows its progress and new tracker issues,
//! and stops when the download and any completion move finish.
//!
//! ```sh
//! cargo run -p nt-engine --example embed -- <file.torrent | magnet:?… | https://…> [download dir] [interface name or IP] [--tracker-list <file>] [--incomplete-dir <path>]
//! ```
//!
//! Each run needs exclusive access to `./embed-state`, a directory separate from the
//! desktop app's torrent list. The engine resolves that relative path at startup.
//! This file is quoted in `docs/ENGINE_API.md`; keep the two in sync.
//! Integration tests can hold a library save with `Engine::gate_label_save` or
//! `Engine::gate_removal_save` with the `nt-engine/test-util` feature.
//! A host choosing files after metadata arrives can start with
//! `Engine::start_with_magnet_selection` and submit a held magnet through
//! `Engine::add_auto_confirm_magnet`. Its policy can return `None` to keep the torrent
//! held for manual selection.
//! Snapshot rows expose `webseeds_sending`, sampled `activity_date`, and check progress
//! (`pieces_checked` / `pieces_check_total`). Check progress includes failed or missing
//! pieces, unlike valid download progress; see `docs/ENGINE_API.md` for their semantics.

use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;

use nt_engine::create::parse_tiers;
use nt_engine::nt_api::FileIndex;
use nt_engine::nt_api::alert::Alert;
use nt_engine::nt_api::command::{
    Command, CommandErrorCode, CommandOutcome, DetailParts, FetchedMetainfo, MetainfoSource,
    MetainfoUrl, StreamingRange,
};
use nt_engine::nt_api::read::ReadMode;
use nt_engine::nt_api::snapshot::TorrentState;
use nt_engine::{Engine, EngineConfig, EngineSettings, NetworkInterface};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let Some(source) = args.next() else {
        let binding_arg = if NetworkInterface::is_supported() {
            " [interface name or IP]"
        } else {
            ""
        };
        eprintln!(
            "usage: embed <file.torrent | magnet:?… | https://…> [download dir]{binding_arg} [--tracker-list <file>] [--incomplete-dir <path>]"
        );
        std::process::exit(2);
    };
    let Options {
        save_path,
        network_interface,
        tracker_list,
        incomplete_path,
    } = options(args)?;
    let tracker_tiers = tracker_list
        .map(|path| std::fs::read_to_string(path).map(|text| parse_tiers(&text)))
        .transpose()?;

    // The engine runs on its own runtime threads. `start` is a plain function; this small
    // runtime only drives our own loop and awaits the engine's replies.
    let engine = Engine::start(EngineConfig {
        state_dir: PathBuf::from("embed-state"),
        settings: EngineSettings {
            network_interface,
            announce_to_all_tiers: true, // default for public torrents
            announce_to_all_trackers: false,
            ..EngineSettings::default()
        },
    })?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    let result = rt.block_on(run(
        &engine,
        source,
        save_path,
        incomplete_path,
        tracker_tiers,
    ));
    // Lets torrents write their resume data and gives background removals time to finish.
    rt.block_on(engine.shutdown());
    result
}

async fn run(
    engine: &Engine,
    source: String,
    save_path: PathBuf,
    incomplete_path: Option<PathBuf>,
    tracker_tiers: Option<Vec<Vec<String>>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let network = engine.session_network_status().await?;
    println!(
        "Peer connection ceilings: {} globally, {} per torrent",
        network.peer_limit_global, network.peer_limit_per_torrent
    );

    enum AddSource {
        Torrent(MetainfoSource),
        Magnet(String),
    }
    let source = if source.starts_with("https://") || source.starts_with("http://") {
        match engine.fetch_metainfo(MetainfoUrl::new(source)).await? {
            FetchedMetainfo::Torrent(bytes) => AddSource::Torrent(MetainfoSource::Bytes(bytes)),
            FetchedMetainfo::Magnet(uri) => AddSource::Magnet(uri),
        }
    } else if source.starts_with("magnet:") {
        AddSource::Magnet(source)
    } else {
        AddSource::Torrent(MetainfoSource::Path(source.into()))
    };
    // For read-only cross-seeding, use Command::AddSeed with source, save_path,
    // paused, and labels. All overlapping owners must also be seed-only.
    let add = match source {
        AddSource::Magnet(uri) => Command::AddMagnet {
            uri,
            save_path,
            incomplete_path,
            paused: false,
            preallocation: None,
            select_files_before_download: false, // enable to hold payload for ConfirmFileSelection
            file_priorities: vec![],             // optional (FileIndex, FilePriority) overrides
            labels: vec!["embed-example".into()], // optional tags; Command::SetLabels changes them later
        },
        AddSource::Torrent(source) => Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source,
            save_path,
            incomplete_path,
            paused: false,
            preallocation: None,
            file_priorities: vec![], // optional (FileIndex, FilePriority) overrides
            labels: vec!["embed-example".into()], // optional tags; Command::SetLabels changes them later
        },
    };
    // Added confirms the library entry is saved. Progress arrives through snapshots.
    // Conflicting outputs, including filesystem aliases, can fail an add or later magnet adoption.
    let id = match engine.command(add).await {
        Ok(CommandOutcome::Added { id }) => id,
        Ok(_) => return Err("unexpected reply to an add".into()),
        Err(error) => {
            if error.code == CommandErrorCode::Duplicate
                && let Some(id) = error.existing_id
            {
                println!("torrent {} is already in embed-state", id.0);
                return Ok(());
            }
            return Err(error.into());
        }
    };

    if let Some(tiers) = tracker_tiers {
        let detail = engine
            .detail_summary(id)
            .await
            .ok_or("torrent is missing")?;
        // Acceptance includes settling the removed trackers' in-flight announces.
        engine
            .command(Command::ReplaceTrackers {
                id,
                tiers,
                if_current: Some(detail.tracker_revision),
            })
            .await?;
    }

    // A chooser using AddMagnet with select_files_before_download can read verified
    // metainfo without sampling progress or binding storage.
    // This read can proceed while another torrent's removal is being saved.
    if engine
        .snapshot()
        .torrents
        .get(&id)
        .is_some_and(|torrent| torrent.row.awaiting_file_selection)
        && let Some(meta) = engine.held_magnet_metainfo(id).await?
    {
        println!("Previewing {}", meta.name);
        // Keep the original indices when passing choices to ConfirmFileSelection.
        for (index, file) in meta
            .files
            .iter()
            .enumerate()
            .filter(|(_, file)| !file.pad)
            .take(120)
        {
            println!("File {index}: {} bytes", file.length);
        }
    }

    let settings = engine.torrent_settings(&[id]).await?;
    if let Some(torrent) = settings.torrents.get(&id) {
        println!("Torrent {} rate caps: {:?}", id.0, torrent.limits);
    }

    // A file selection UI can use the same indices for add-time overrides and later edits.
    // Read the file count without allocating paths or progress rows.
    match engine.file_table(id, Default::default()).await {
        Ok(table) => {
            if let Some(count) = table.count {
                println!("{count} metainfo files");
            }
        }
        Err(error) if error.code == CommandErrorCode::Busy => {
            eprintln!("File count is temporarily unavailable");
        }
        Err(error) => return Err(error.into()),
    }

    // Keep metainfo for browsing, and sample only the indices shown in the UI.
    // An unresolved magnet returns no metainfo until the info dictionary is verified.
    if let Some(meta) = engine.metainfo(id).await? {
        let visible = meta
            .files
            .iter()
            .enumerate()
            .filter(|(_, file)| !file.pad && !file.is_symlink())
            .take(3)
            .map(|(index, _)| FileIndex(index as u64))
            .collect();
        for file in engine.file_status(id, visible).await? {
            println!("File {}: {} verified bytes", file.index.0, file.downloaded);
        }
    }

    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut last_version = 0;
    let mut previous_issues = HashSet::new();
    let mut showed_piece_map = false;
    let mut finished = false;
    let mut previous_move_error = None;
    loop {
        tick.tick().await;

        // Alerts: events since the last poll. They are hints; the snapshot is the truth.
        for alert in engine.drain_alerts(256).await {
            match alert {
                Alert::TorrentFinished { id: done } if done == id => {
                    finished = true;
                }
                Alert::TorrentError { id: failed, code } if failed == id => {
                    let snapshot = engine.snapshot();
                    let message = snapshot.torrents.get(&id).and_then(|t| t.row.error.clone());
                    eprintln!("error ({code:?}): {}", message.unwrap_or_default());
                }
                Alert::SuspiciousContent { id: flagged, risk } if flagged == id => {
                    eprintln!("torrent contains suspicious files ({risk:?})");
                }
                Alert::NetworkInterfaceUnavailable => {
                    let selection = engine.status().network_binding.and_then(|binding| {
                        binding
                            .interface
                            .or_else(|| binding.address.map(|ip| ip.to_string()))
                    });
                    eprintln!(
                        "network binding unavailable: {}",
                        selection.as_deref().unwrap_or("unknown")
                    );
                }
                other => println!("alert: {other:?}"),
            }
        }

        // Snapshot: the latest state, cheap to read (an `Arc`). Skip it if nothing changed.
        let snapshot = engine.snapshot();
        if finished
            && let Some(torrent) = snapshot.torrents.get(&id)
            && torrent.row.complete_path.is_none()
            && torrent.row.state == TorrentState::Seeding
        {
            println!("finished in {}", torrent.row.save_path.display());
            read_verified_prefix(engine, id).await?;
            return Ok(());
        }
        if snapshot.version == last_version {
            continue;
        }
        last_version = snapshot.version;
        if snapshot.session.network_interface_unavailable {
            continue;
        }
        let Some(t) = snapshot.torrents.get(&id) else {
            previous_issues.clear();
            continue;
        };
        let r = &t.row;
        if r.move_error != previous_move_error {
            if let Some(error) = &r.move_error {
                eprintln!("completion move: {error}");
            }
            previous_move_error.clone_from(&r.move_error);
        }
        // Request detail when needed. A magnet may need time to install its picker.
        // GetTorrentDetail with files requested returns InvalidState if a held
        // magnet's file preview exceeds its limits. Page the metainfo as shown above.
        if !showed_piece_map
            && r.pieces_total > 0
            && let (detail, _) = engine
                .detail_tables(
                    id,
                    DetailParts {
                        pieces: true,
                        rate_history: true,
                        ..DetailParts::default()
                    },
                    0,
                )
                .await?
            && let Some(map) = detail.pieces
        {
            let torrent_samples = detail.rate_history.map_or(0, |h| h.one_second.len());
            let session = engine.session_rate_history().await?;
            let session_download = session.one_second.last().map_or(0, |s| s.download);
            println!(
                "piece map: {} pieces in {} bytes | {} torrent and {} session samples | last session download: {} B/s",
                map.piece_count,
                map.packed.len(),
                torrent_samples,
                session.one_second.len(),
                session_download,
            );
            showed_piece_map = true;
        }
        for issue in &r.tracker_issues {
            if !previous_issues.contains(&issue.key) {
                eprintln!("{} | tracker {} | {}", r.name, issue.origin, issue.reason);
            }
        }
        // Keep just the current keys so a cleared issue can notify again if it returns.
        previous_issues = r.tracker_issues.iter().map(|issue| issue.key).collect();
        // Include the current seed interval using the same clock as seeding goals.
        let seeding_secs = engine
            .transfer_seconds([id])
            .await
            .get(&id)
            .map_or(r.seeding_secs, |&(_, seeding)| seeding);
        println!(
            "{} ({}) | {:?} | verification {:?} | {:.1}% of total | {} / {} wanted B verified | down {} KiB/s | up {} KiB/s | {} peers | all-time up {} B / down {} B | seeded {} s | labels {:?}",
            r.name,
            r.info_hash,
            r.state,
            r.verification,
            f64::from(r.progress.as_ppm()) / 10_000.0,
            r.wanted_verified_bytes,
            r.wanted_bytes,
            r.download_rate / 1024,
            r.upload_rate / 1024,
            r.peers,
            r.total_uploaded,
            r.total_downloaded,
            seeding_secs,
            r.labels,
        );
    }
}

// Pick a wanted payload file in metainfo order. This example reads after completion.
// Applications with a selected file can start the same read while it is downloading.
async fn read_verified_prefix(
    engine: &Engine,
    id: nt_engine::nt_api::TorrentId,
) -> Result<(), Box<dyn std::error::Error>> {
    let table = engine
        .file_table(
            id,
            nt_engine::files::FileTableRequest {
                max_rows: 1024,
                max_bytes: 64 * 1024,
                row_cost: std::mem::size_of::<nt_engine::files::FileTableRow>(),
                ..Default::default()
            },
        )
        .await?;
    for (index, file) in table.rows.iter().enumerate() {
        if file.size == 0 {
            continue;
        }
        let mut reader = match engine
            .open_reader(id, FileIndex(index as u64), ReadMode::Passive)
            .await
        {
            Ok(reader) => reader,
            Err(
                nt_engine::nt_api::read::ReadError::Skipped
                | nt_engine::nt_api::read::ReadError::InvalidFile,
            ) => continue,
            Err(error) => return Err(error.into()),
        };
        reader.seek_range(StreamingRange {
            offset: 0,
            len: reader.file_len().min(4096),
        })?;
        let mut read = 0;
        while let Some(chunk) = reader.next_chunk().await? {
            read += chunk.len();
        }
        println!("Read {read} verified bytes from file {index}");
        break;
    }
    Ok(())
}

#[derive(Debug)]
struct Options {
    save_path: PathBuf,
    network_interface: NetworkInterface,
    tracker_list: Option<PathBuf>,
    incomplete_path: Option<PathBuf>,
}

fn options(args: impl Iterator<Item = String>) -> Result<Options, Box<dyn std::error::Error>> {
    let mut args = args.peekable();
    let save_path = args
        .next_if(|arg| !arg.starts_with("--"))
        .map_or_else(|| PathBuf::from("downloads"), PathBuf::from);
    let mut binding = args.next_if(|arg| !arg.starts_with("--"));
    let mut tracker_list = None;
    let mut incomplete_path = None;
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--interface" if binding.is_none() => {
                binding = Some(
                    args.next_if(|arg| !arg.starts_with("--"))
                        .ok_or("--interface requires a name or IP")?,
                );
            }
            "--tracker-list" if tracker_list.is_none() => {
                tracker_list = Some(PathBuf::from(
                    args.next_if(|arg| !arg.starts_with("--"))
                        .ok_or("--tracker-list requires a file")?,
                ));
            }
            "--incomplete-dir" if incomplete_path.is_none() => {
                incomplete_path = Some(PathBuf::from(
                    args.next_if(|arg| !arg.starts_with("--"))
                        .ok_or("--incomplete-dir requires a directory")?,
                ));
            }
            _ => return Err("unknown or repeated embed option".into()),
        }
    }
    let network_interface = binding.map_or(NetworkInterface::Any, |selection| {
        selection.parse().map_or(
            NetworkInterface::Interface(selection),
            NetworkInterface::Address,
        )
    });
    network_interface.validate_address()?;
    Ok(Options {
        save_path,
        network_interface,
        tracker_list,
        incomplete_path,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positional_interface_and_named_tracker_list_are_independent() {
        for (args, expected) in [
            (&["downloads", "utun4"][..], None),
            (
                &["downloads", "utun4", "--tracker-list", "trackers.txt"][..],
                Some("trackers.txt"),
            ),
            (
                &["--tracker-list", "trackers.txt", "--interface", "utun4"][..],
                Some("trackers.txt"),
            ),
        ] {
            let options =
                options(args.iter().map(|arg| (*arg).to_owned())).expect("valid embed options");
            assert_eq!(options.save_path, PathBuf::from("downloads"));
            assert_eq!(
                options.network_interface,
                NetworkInterface::Interface("utun4".into())
            );
            assert_eq!(options.tracker_list, expected.map(PathBuf::from));
        }
    }

    #[test]
    fn tracker_list_keeps_interface_address_validation() {
        let error = options(
            ["downloads", "0.0.0.0", "--tracker-list", "trackers.txt"]
                .map(str::to_owned)
                .into_iter(),
        )
        .expect_err("an unspecified interface address must be rejected");
        assert_eq!(
            error
                .downcast_ref::<std::io::Error>()
                .map(std::io::Error::kind),
            Some(std::io::ErrorKind::InvalidInput)
        );
    }
}
```
<!-- embed.rs ends -->

## Starting and stopping

```rust,ignore
let engine = Engine::start(EngineConfig {
    state_dir,                          // torrents.json, kept .torrent files, resume data
    settings: EngineSettings::default(),
})?;
// …
engine.shutdown().await;                // stop torrents cleanly, write resume data
```

- `Engine::start` is a plain (not `async`) function and is safe to call from any thread,
  including from inside another tokio runtime. If the listen port is taken, it returns
  `StartError::Io` and the desktop app retries once with `listen_port: 0` (a random port).
- The `test-util` feature provides `Engine::start_with_test_clock` for integration tests.
  It returns the engine and its current-thread Tokio runtime handle for virtual-time tests.
  `Engine::gate_label_save` lets a test hold or fail one library save that matches a
  torrent ID and its proposed labels. `Engine::gate_removal_save` matches a torrent ID
  and either the removal publication or the journal clear. Both hold the blocking worker
  before publication. Dropping the release sender lets the save proceed. Use
  `Engine::queued_commands` while a save is held to verify that a command reached the engine.
- `state_dir` holds the engine's torrent list. Every torrent added there comes back on the next
  start, and paused ones stay paused. The desktop app uses `nt_engine::default_state_dir()`.
  Use your own directory if your UI should have its own list. The engine resolves the
  directory to an absolute, canonical path at startup and
  uses it for both persistence and the exclusive OS lock on `<state_dir>/.lock`.
  `engine.state_dir()` returns that path for embedders that keep their own state alongside the
  engine. A competing engine gets `StartError::StateDirInUse { path, pid }`. The PID is
  diagnostic and may be unavailable when the OS or filesystem denies reading a locked file.
  Keep the lock file in place. It must be a regular file with one link, and
  `engine.save_torrent(id, path)` rejects equivalent destinations. The OS releases the lock
  when the process exits, including after a crash.
- The desktop app and `ntd` acquire this lock through `Engine::start`. `nt download` and
  `nt download-batch` bypass `.lock` by starting a session directly. Both CLI commands can
  write resume and DHT state in the desktop app's default directory. Pass a separate
  `--state-dir` or use `--no-state` when running either command alongside the desktop app.
- Cross-host exclusion on network storage requires the mount and server to propagate OS locks.
  For example, an NFS client can be configured to keep locks local. Use separate state
  directories for each host when lock propagation is unavailable.
  [Linux file-lock behavior](https://man7.org/linux/man-pages/man2/flock.2.html)
- Startup reports and moves aside an invalid torrent list or one exceeding 64 MiB or
  100,000 entries. The original is kept as `torrents.json.corrupt`.
- Always `shutdown().await` before dropping the engine. When it returns, the state directory
  is available for a new start. Dropping alone shuts down the runtime in the background
  without a final resume checkpoint and releases the lock once outstanding work has stopped.

## Settings

External changes to managed payload files or directories while the engine runs
are unsupported. Stop the engine before modifying those paths from another
program, including replacing files or adding hardlinks. This ownership contract
applies to local disks, removable volumes, and network filesystems alike.
Hosts that create save directories while the engine runs use
`Engine::create_save_directory(scope)` so those changes update the ownership index.
The standalone `SavePathScope::create_directory()` helper is for setup before
starting the engine.

`EngineSettings::ownership_check_secs` controls staggered structure checks of
active torrents (default 60 seconds; 0 disables periodic checks). A check compares
filesystem structure with the ownership index rather than hashing payloads.
Checks yield between bounded chunks and can take longer than the configured
interval on a slow filesystem. An ownership mismatch stops the torrent and
reports `Alert::TorrentError`; Resume or Recheck explicitly retries reconciliation
after shutdown of that torrent's old storage handle.

The ownership-only benchmark separates startup indexing from distinct incoming
torrents:

```sh
python3 scripts/bench-output-admission.py --description "ownership scaling" --case scaling
```

For end-to-end admission, the RPC benchmark launches an isolated daemon, creates
synthetic payloads, and keeps additions paused. This example measures additions
while four torrents verify their existing data:

```sh
python3 scripts/bench-rpc-admission.py --binary /path/to/ntd \
  --description "single additions during verification" \
  --torrents 1223 --files 7342 --verifiers 4
```

Both scripts archive raw results and environment details under `.bench-results/`.
RPC setup and restart are excluded from admission timings; verification counts
are recorded before and after each measured add. `--fixture-directory` selects
an existing parent for disposable synthetic payloads, including on a network share.

`EngineSettings` provides startup values and derives `Serialize`/`Deserialize` with
`#[serde(default)]`, so a saved JSON file can omit fields and use their defaults. For
startup-only settings such as the listen port, shut down the engine and start it again with
the same state directory to restore its torrents.

Set `EngineSettings::initial_global_limits` to an `nt_api::command::Limits` pair to cap
upload and download traffic before any saved torrent is restored. The values are in bytes
per second. Each direction defaults to unlimited (`None`), and `Some(0)` stops that
direction. Send `Command::SetLimits` with `LimitScope::Global` to change the running
limits. The desktop app and `ntd` supply this pair from their own saved speed settings.

### Torrent network binding

Set `EngineSettings::network_interface` to `NetworkInterface::Interface("wg0".into())` or
`NetworkInterface::Address("10.8.0.2".parse()?)` to restrict the engine on Linux or macOS.
`NetworkInterface::Any` is the default. The JSON forms are `"any"`,
`{"interface":"wg0"}`, and `{"address":"10.8.0.2"}`. Restart the engine to change the setting.

Use `NetworkInterface::is_supported()` before offering the restricted modes. It reports
support for strict socket pinning on the engine host. The engine supports this on Linux
and macOS. A Windows socket bound only to a source IP can send through another adapter
under weak-host routing. On Windows and other unsupported platforms, `Engine::start`
rejects both restricted modes with
`StartError::Io` wrapping `std::io::ErrorKind::Unsupported`. `NetworkInterface::Any` uses
normal OS routing on every platform. [Windows interface routing](https://learn.microsoft.com/en-us/windows-server/administration/windows-commands/netsh-interface)

Call `NetworkInterface::validate_address()` before saving a new exact address.
It rejects unspecified, link-local, IPv4-mapped IPv6, multicast and broadcast addresses.
Valid addresses can be saved while the device is offline. Check platform support separately
with `NetworkInterface::validate()`.

Interface names follow address changes. Address mode waits for the exact IP to be assigned
again. The engine checks availability at startup and every three seconds, and checks again
on selected socket errors. If the binding cannot be resolved or opened, it closes
peer connections and suspends transfers and discovery, then resumes automatically when
binding succeeds. Local checking and storage operations continue. An interface with only
IPv6 link-local addresses has no usable source for torrent traffic. Linux and macOS pin
sockets to the selected device in addition to selecting the source IP. Linux also requires
`/sys/class/net/<interface>/operstate` to read `up`. Any other state, including `unknown`,
or a read error suspends networking even if the device still holds its IP address.
[Linux interface operational states](https://docs.kernel.org/networking/operstates.html)

Existing desktop settings must load successfully before the desktop engine can restore
torrents. If the file cannot be read or decoded, the app reports the error and blocks
settings writes and engine restarts until the app is relaunched.

In restricted mode LSD and UPnP/NAT-PMP/PCP are disabled. Configuring a proxy together
with a network restriction returns a startup error. Tracker and web seed URLs and DHT
bootstrap resolve using the local hosts file and direct, bound DNS requests to numeric
servers. The resolver reads macOS interface configuration, `/etc/resolv.conf`, or
systemd-resolved's upstream list.
It bypasses loopback DNS stubs and the system resolver. Hostnames may be unavailable on systems with DNS servers
configured only through a stub or a platform-specific split-DNS service. Literal IP
endpoints still work where permitted by the endpoint policy. UDP tracker announces and scrapes
require a bound socket for the destination family. Restricted HTTPS verifies certificates locally
using bundled Mozilla roots.

Read `Snapshot::session.network_interface_unavailable` or
`EngineStatus::network_interface_unavailable` for current availability.
`EngineStatus::network_binding` describes the running engine's binding. It is absent
with normal OS routing. When the binding is active, it contains the resolved interface
name and a source address (IPv4 first). During an outage it retains the configured name
or IP and the last resolved name for an IP, if known. Use `Engine::snapshot_with_status`
to read both views from the same publication. The engine queues
`Alert::NetworkInterfaceUnavailable` for an outage, including at startup.

`nt_engine::network_interfaces()` is a synchronous OS query for UI pickers. It returns
interface names and their assigned IP addresses in sorted order, including interfaces
with no assigned IP. Call it on a blocking worker from async hosts. An interface's presence
in the list says nothing about whether the engine can currently use it.

`EngineSettings::tcp_recv_lowat` defaults to `true`. On Linux and Android it reduces TCP
wakeups during Piece transfers by waiting for the remaining bytes of a partially received
Piece body. Set it to `false` at startup to use the normal one-byte TCP readiness threshold.

### Live settings

Some settings change live, through commands:

| Live setting | Command |
|---|---|
| Global upload/download limits | `Command::SetLimits { scope: LimitScope::Global, limits }` |
| Per-torrent limits | `Command::SetLimits { scope: LimitScope::Torrent { id }, limits }` |
| Queue slots (active downloads/seeds/checking) | `Command::SetSessionSettings { settings }` |
| Default seeding goals | `Command::SetSessionSettings { settings }` (`seeding_goals`) |
| Public tracker announce policy | `Command::SetSessionSettings { settings }` (`announce_to_all_tiers`, `announce_to_all_trackers`) |
| Per-torrent seeding goals | `Command::SetSeedingGoals` / `Command::ClearSeedingGoals` |

`announce_to_all_tiers` defaults to `true`. When it is disabled, lower tiers are
fallbacks. `announce_to_all_trackers` defaults to `false`, selecting one working tracker
per eligible tier. Private torrents and magnets with unknown privacy use BEP 12 fallback.
A magnet switches to the public policy when verified metadata confirms it is public. With a
state directory, the session checks for saved magnet metadata before the first announce. Live updates
replan queued announces, keeping in-flight requests and per-tracker timing. The session retains
the current policy through a binding outage. Private torrents get fresh peer lists from their
trackers when the binding returns. Embeddings that want
the policy to survive a restart save it in their serialized `EngineSettings`.

Use `Engine::update_torrent_settings` for partial edits from an embedding that shares the
engine with other clients. It computes a `TorrentSettingsUpdate` from current rate limits
and effective seeding goals in the same actor turn as the write. The callback should
only compute values. The method saves both settings together and returns the previous rate
limits after a successful edit.

Use `engine.torrent_settings(&ids).await` to read rate caps and effective seeding goals
for multiple torrents in a single actor request. It returns a `TorrentSettingsSnapshot`
with a map of known IDs and the session's per-torrent peer ceiling. An empty ID list
returns only the peer ceiling. This read leaves the snapshot version unchanged. The ID list
shares the engine's 16 MiB mailbox payload budget with file priority vectors and ordered
file selection edits.

With `SetSeedingGoals`, use `inherit_ratio` or `inherit_time` to follow that session
threshold while overriding the other. Each flag defaults to false. An absent threshold
with its flag false disables that goal. `SeedingGoalsView` returns the effective
thresholds with `source` of `ratio_inherited` or `time_inherited` for mixed settings.
A time goal stops the torrent once its whole seeding seconds exceed the target.

Limits are in bytes per second; `None` is unlimited and `Some(0)` stops that direction. In
`SessionSettings` a `None` field keeps its value and a zero queue limit means *no* slots
(unlike `EngineSettings`, where 0 means unlimited). Per-torrent limits, per-torrent seeding
goals and the default seeding goals are saved with the torrent list, but global limits and
queue slots are not: apply them again after
every start, as the desktop app's `apply_live` does.

## Adding torrents

```rust,ignore
use nt_engine::nt_api::FileIndex;
use nt_engine::nt_api::command::{Command, CommandOutcome, FilePriority, MetainfoSource};

let reply = engine
    .command(Command::AddTorrent {
        source: MetainfoSource::Path("bundle.torrent".into()), // or ::Bytes(vec)
        root_name: None, // or an existing multi-file directory name
        path_mappings: vec![], // original/local file or folder paths below that root
        save_path: "/data/downloads".into(),
        incomplete_path: Some("/data/incomplete".into()),
        paused: false,
        preallocation: None, // use the session default
        file_priorities: vec![(FileIndex(1), FilePriority::Skip)],
        labels: vec![], // optional tags, see "Labels" below
    })
    .await;
match reply {
    Ok(CommandOutcome::Added { id }) => { /* remember `id` */ }
    Ok(_) => unreachable!(),
    Err(e) => eprintln!("{:?}: {}", e.code, e.message),
}
```

`Command::AddMagnet` takes the same options except `root_name` and `path_mappings`,
with a `uri` in place of `source`. Both commands
return `Added` after durably saving the torrent library. A save failure returns `Io`.
When the add is rolled back, it releases the output claim and preserves existing metainfo,
payload and parts files. This includes adds whose initial priorities would push the
serialized library over 64 MiB. If the proposed list was published and two attempts to
republish the previous list fail before rename, the torrent stays in the library and the
error reports that outcome.
A magnet shows `FetchingMetadata` until a peer sends the metadata, and every torrent
with data on disk shows `Checking` first. The returned
`TorrentId` is the key of the torrent in `Snapshot::torrents` and the target of later
commands. Ids are saved in the state directory, so a torrent keeps its id across restarts.
The engine parses metainfo and verifies its hashes on a blocking worker. Adding an
existing info hash returns `Duplicate` with the library entry's ID in `existing_id`.
Adding a different torrent whose output paths overlap a library entry returns
`InvalidState`, including when either entry is paused or the overlap is through a filesystem
alias such as a Windows short name. A magnet with an output conflict discovered after fetching
its metadata enters `Error` before opening payload files.

To reuse a renamed multi-file folder, set `root_name: Some("Existing folder".into())`
and keep `save_path` at its parent. The root name must be a portable path component;
single-file torrents and invalid names return `InvalidInput`. The local mapping
survives restart and applies to all payload operations, but the original metadata,
info hash, web-seed paths, and exported torrent remain unchanged. Import with
`paused: true`, recheck, and inspect progress before resuming.
Snapshot and detail names use the local root so Reveal and importers can resolve
the payload under `save_path`. Libraries are written with state version 4; versions
1–3 are accepted and upgraded on save, and older binaries reject version 4.

New incomplete payload files use an appended `.part` suffix. Existing `.part`
files are read and verified in place when the normal name is absent. A writable
file receives its normal name only after its covering pieces verify and its data
is durable; seed-only files keep their physical names. Both variants remain
reserved for ownership checks, and publication never overwrites an existing file.
Metadata and file-table paths continue to describe the logical local layout.

To reuse individual renamed files or nested folders, set `path_mappings` to
`Vec<(String, String)>` pairs of original and local paths. Paths use `/`, and are
relative to the multi-file root (or are the original filename for a single-file
torrent). A folder rule applies to its descendants; a more specific original
path overrides it. Rules are applied once, not chained. For example:

```rust,ignore
path_mappings: vec![
    ("Published.Season.01".into(), "Season 01".into()),
    ("Published.Season.01/Episode.01.mkv".into(), "Season 01/S01E01.mkv".into()),
],
```

The engine validates the complete mapped layout before reserving storage.
Invalid paths, unmatched sources, duplicate sources, and colliding output paths
return `InvalidInput`. Mapping an import selects existing paths without moving
the payload. Mappings persist in the library and deletion journal, and apply to
verification, file display, playback, moves, and removal. Original metadata,
file indices, and web-seed paths remain unchanged.
`Command::AddSeed` accepts the same `root_name` and `path_mappings` options.
Converting a paused torrent to seed-only preserves its mappings. Shared owners
claim the mapped payload paths and retain those claims across restart.
Sources use parsed, sanitized metainfo paths. Mappings that touch padding,
BEP 47 links, or link-target subtrees are rejected; unrelated files can still
be mapped. Limits are 4,096 rules, 1 MiB of mapping text, and the metainfo
budgets for the expanded layout.

### Fetch metainfo from an HTTP(S) URL

```rust,ignore
use nt_engine::nt_api::command::{FetchedMetainfo, MetainfoUrl};

let request = MetainfoUrl::new("https://example.org/bundle.torrent");
match engine.fetch_metainfo(request).await? {
    FetchedMetainfo::Torrent(bytes) => { /* use MetainfoSource::Bytes(bytes) with AddTorrent */ }
    FetchedMetainfo::Magnet(uri) => { /* use the redirect URI with AddMagnet */ }
}
```

`Engine::fetch_metainfo` returns the original bytes of a `.torrent` after parsing them on a
blocking worker, or a validated magnet from an HTTP redirect. Fetching leaves the library
unchanged. The engine can process commands during the HTTP exchange.

The engine applies the selected network binding. It uses the configured proxy if either
`proxy.trackers` or `proxy.web_seeds` is enabled. By default the fetcher permits public
addresses only. With a proxy, the engine checks literal target IPs. The configured
proxy resolves hostnames, and the engine trusts its DNS results. Enable
`EngineSettings::metainfo_url_allow_local` at startup to allow private, loopback and
link-local destinations. A redirect from a public or unknown peer, including through a
proxy, restricts the remaining hops to public addresses.

Responses are capped at 32 MiB, with a shared 64 MiB reservation budget per network
generation. The 30-second HTTP deadline includes waiting for a reservation, following up to
five redirects and reading the response body. Set `MetainfoUrl::cookie` to send an optional
Cookie header of at most 4 KiB. A redirect to a different origin clears the cookie for the
rest of the exchange. Request debug output and fetch errors omit the cookie and URL.

Malformed URLs, invalid cookies, oversized responses and invalid torrent bytes return
`InvalidInput`. Blocked destinations, timeouts and HTTP or transport failures return
`Network`. The new `CommandErrorCode::Network` variant is a breaking change for callers
that exhaustively match `CommandErrorCode`.

### Completion moves

Both add commands accept an optional `incomplete_path`. The library captures the final
`save_path` for that torrent at add time. Magnets start in the incomplete directory. For
a `.torrent`, existing payload files only in the final directory cause the engine to use
that directory directly. When both paths resolve to the same directory spelling, the final
path is used directly.

The move starts once all selected pieces are verified and flushed and the torrent is
unpaused. `Alert::TorrentFinished` reports durable selection completion. Observe the row
to follow the storage move. `save_path` is the current location, and `complete_path` is
the pending final directory. The engine publishes the new `save_path` and clears
`complete_path` together. A move that rolls back leaves the torrent seeding at the
incomplete path and reports `move_error`. Retries start at 30 seconds, double up to ten
minutes, and run immediately on `Resume` when the torrent is ready to move.
Snapshots omit absent `complete_path` and `move_error` fields. A patch sends `null`
when clearing either field.

The engine matches the destination's volume before writing any payload. A restart during
the move keeps the torrent paused until recovery settles at the final directory, then
restores its saved pause setting. An unavailable target leaves it paused with a
`move_error`. A successful explicit `MoveStorage` cancels a pending completion move.
`MoveStorage` returns `Busy` while a move is running. Removal with data waits for a
running move and considers both recorded roots if the completion move remains interrupted.

### Initial file priorities

Both add commands take a sparse `file_priorities: Vec<(FileIndex, FilePriority)>`. Omit
the field in JSON or pass an empty list in Rust for the default selection. Indices are
zero-based in metainfo order. JSON uses decimal strings for indices, for example
`"file_priorities": [["1", "skip"], ["3", "high"]]`. Priorities are `skip`, `low`,
`normal` and `high`. The last entry for each index wins. Unlisted files use `Normal`,
or the magnet's BEP 53 `so=` selection if it names files in the torrent. Explicit
entries override `so=` at their indices.

The session sets the priorities before checking, creating or preallocating payload
files and before requesting their pieces. Pieces shared with wanted files may still
be transferred. Their skipped portion is stored in the torrent's parts store if
the skipped file is absent. Initial priorities are saved with the library entry,
including paused adds and magnets waiting for metadata. Once the session has saved
a resume selection, it takes precedence on restart.

An out-of-range index returns `InvalidInput` on a `.torrent` add or a magnet add with
cached metadata. If the file list becomes known after the magnet add returns, the
torrent enters `Error` and emits `Alert::TorrentError` with code `InvalidInput`.

`Command::SetFilePriorities { id, files }` updates a running torrent's sparse priorities in
one transaction. Unlisted priorities stay unchanged. All indices are validated before any
change is applied, and repeated indices use the last priority in the batch. Adds,
confirmations and batch edits share a 16 MiB engine mailbox budget, charged by the
priority vector's allocated capacity. A vector larger than 16 MiB returns `InvalidInput`.
A command that exceeds the bytes currently available returns `Busy`. The session also
limits the bytes its torrent actors can queue.

For clients with separate wanted and priority controls, `Engine::edit_file_selection`
takes ordered `files::FileSelectionEdit` lists. The torrent actor applies them together
against its latest selection. An empty index list targets every metainfo entry.
A priority edit keeps a skipped file skipped. Re-wanting a skipped file uses normal
priority unless the same batch specifies a priority. The first list with an invalid
index still applies its valid entries before the engine returns `InvalidInput`.
This method shares the file priority mailbox budget.

`Engine::file_table` samples rows in the same metainfo index space, including explicit
padding. Set `FileTableRequest::max_rows` to zero for a count-only query. Set a path byte
cost to request names, and enable `completed_bytes` to sample verified pieces and received
blocks held by the actor. A stopped torrent uses the matching resume checkpoint. The
request supplies a row limit, byte budget, and per-row and per-path-byte costs. When the
table exceeds the budget, the reply includes the total count and an empty row vector.
During removal, stopped torrents' file tables stay readable until the torrent leaves the
library. A table that needs a torrent actor held for payload removal can return `Busy`.

For a paged Files view, read `Engine::metainfo(id)` and keep its immutable `Arc<Metainfo>`
for navigation. This works for running torrents, held magnets and stopped entries.
An unresolved magnet returns `Ok(None)`. Match subsequent UI requests against the
full info hash, and keep original metainfo indices when omitting padding and symlinks.

Poll visible files with `Engine::file_status(id, indices)` and display each
`nt_api::FileStatus` in the same order as the request. The method reads at most 1,000
indices, rejects unknown, padding and symlink indices with `InvalidInput`, and uses the
shared engine mailbox byte budget. It returns verified bytes only, with progress in
millionths and zero-length files complete. For stopped entries, it uses the same
priorities and zero-byte baseline as `detail_tables`. Pending metadata, an in-progress
move or removal, and an exhausted mailbox byte budget return `Busy`.

### Choose files from a magnet

Set `select_files_before_download: true` on `Command::AddMagnet` and leave
`file_priorities` empty. The magnet discovers peers and fetches metadata even when the add
records `paused: true`. While `TorrentRow::awaiting_file_selection` is true, the engine
keeps the magnet in the library across restarts without opening, checking, allocating or
requesting payload. The detail summary reports `has_metadata` and connected peer counts.
Use `Engine::held_magnet_metainfo(id)` for a preview. It returns `Ok(None)` while verified
metadata is pending and `Ok(Some(Arc<Metainfo>))` once available. The engine checks that the
hold is active and shares its immutable publication without sampling progress or opening
storage. Project bounded pages on the caller's worker using original indices and omitting
padding. Unknown IDs return `NotFound`, resolved holds return `InvalidState`, and an ongoing
removal of the requested torrent can return `Busy`. A previously returned snapshot can
outlive the hold, so the confirmation command still checks its state.

For host-driven selection, start with `Engine::start_with_magnet_selection(config, policy)`
and submit the held add through `Engine::add_auto_confirm_magnet(command, scopes)`.
The engine persists `auto_confirm: true` alongside the ordinary hold in `torrents.json`.
Older entries without that field remain manual. The engine runs one policy evaluation at a
time on a blocking worker, with the verified metainfo and no payload access. This includes
restored holds whose metainfo was already available before shutdown. Have the policy return
sparse priority overrides to confirm or `None` to leave the entry held for manual selection
without further evaluation in the same run. The engine checks that the hold is still
active, claims output paths and saves the selection using the
stored paused preference before releasing payload work. A successful confirmation clears
the persisted flag. An engine started without a policy leaves these magnets held.

Send `Command::ConfirmFileSelection { id, files, paused }` to release the hold. The engine
claims any known output paths and durably saves the selection before acknowledging success.
A failed library save returns `Io`. If the selection was published and both attempts to
republish the previous list failed before rename, the engine applies the published
selection, keeps its output claim, and retries the save. Otherwise the hold stays active.
Indices refer to the unfiltered metainfo order, and unlisted files use `Normal` regardless
of the magnet's `so=` value. An empty list selects all files and can release the hold
while metadata is still fetching. The torrent then claims its output paths when verified
metadata becomes available.

The confirmation's `paused` value controls whether the payload starts. A move can complete
while the initial check is still deferred. The library stores later edits to a confirmed
selection, including edits made while the initial check is paused. The library selection
takes precedence over checkpoint priorities on restart. Use `Command::CancelFileSelection { id }`
to remove the pending entry, including after reopening it from the library. It preserves
existing files in the download directory. Resume and recheck require confirmation first.

### Labels

Both add commands take `labels: Vec<String>` (empty by default, and left out of the JSON
then). `Command::SetLabels { id, labels }` replaces a torrent's labels; an empty list clears
them. The row shows them in `TorrentRow::labels` and the engine saves them with the torrent.
A list is valid when it has at most 32 labels, each 1 to 128 bytes of UTF-8 without control
characters or `,`; otherwise the command fails with `InvalidInput`. Labels that differ only
in case count as duplicates: the first spelling and the order are kept.
`nt_api::labels::normalize_labels` applies the same rules, for UIs that want to check input
before sending it.

Trusted remote hosts can run adds and moves with `Engine::command_with_save_scopes`. The
host authorizes each command path and supplies a `SaveScopes` with `save` and, for an
add with `incomplete_path`, `incomplete`. Each `SavePathScope` holds the canonical
destination and its allowed root. The engine retains the client-visible spellings,
persists the scopes, and verifies them when it binds storage or deletes payload.
`Engine::command_with_save_scope` delegates with only `save` set. The host can use
`SavePathScope::create_directory` on a blocking worker when updating a default download folder.

## Controlling torrents

| Action | Command |
|---|---|
| Pause / resume | `Pause { id }`, `Resume { id }` |
| Remove (optionally delete the payload) | `Remove { id, delete_files }` |
| Re-check data on disk | `Recheck { id }` |
| Announce now | `ForceReannounce { id }` |
| Edit tracker tiers | `ReplaceTrackers { id, tiers, if_current }` |
| Move the payload to another folder | `MoveStorage { id, save_path }` (the reply waits for the move) |
| File priorities (or skip a file) | `SetFilePriority { id, file_index, priority }`, `SetFilePriorities { id, files }` |
| Sequential download | `SetSequential { id, enabled }` |
| Stream a file range first (watch while downloading) | `SetStreamingRange { … }`, `ClearStreaming { id }` |
| Queue order / queue management | `QueueMove { id, to }`, `SetAutoManaged { id, enabled }` |

Pause, resume, labels, per-torrent limits, seeding goals and sequential mode report success
after a durable library save. A save failure returns `Io` and leaves the previous setting in
effect. File priorities and queue controls use the session's own records. Both file-priority
commands return `Busy` while the torrent's storage is moving.

When a move happens before a deferred initial check, the engine must also invalidate the old
resume record. If that write fails after the library save succeeds, `MoveStorage` returns `Io`
and the library still points to the installed destination.

Read the effective tracker tiers from `Engine::detail_summary(id).await` in
`TorrentDetail::trackers`. Send the full intended list in `ReplaceTrackers`. Each
tier must have at least one URL. An empty outer list removes all trackers. The
engine accepts up to `MAX_EDITED_TRACKERS` (32) distinct HTTP, HTTPS or UDP URLs,
each at most 4,096 UTF-8 bytes. UDP URLs require an explicit nonzero port. URLs
with fragments are rejected. `validate_tracker_tiers` exposes the same validation.

The override is saved in the torrent library and takes effect on a running torrent.
It works on paused torrents and magnets awaiting metadata, including across restart.
New trackers use the active network binding. Edits made during an outage take effect when
the torrent registers with the new network generation.
A URL that remains configured keeps its announce state. The edit waits for removed
trackers' in-flight announces to settle. Requests already handed off for transmission
can still arrive. Known tracker registrations can receive a best-effort `stopped`
announce. A private torrent disconnects peers when its selected tracker is removed.
Set `if_current` to the opaque `TorrentDetail::tracker_revision`
read before editing. The engine returns `InvalidState` if that revision is stale. Tracker edits
are validated before enqueueing and share the engine's 16 MiB mailbox payload budget.
Magnet links and saved torrent files include the current trackers. Saving a torrent preserves
its original info bytes and hash.

A move checks for conflicting claims at both the source and destination, including aliases,
before starting a paused torrent. It reports success after saving the new path. If that save
fails, the session uses the original relocation journal to put back the files it changed before
replying with `Io`.
Existing copies in the destination are preserved. If undo fails, the error also reports what
failed. If the destination list was published and both attempts to republish the previous
list fail before rename, the engine returns `Io`, keeps the files at the published
destination, and retries saving the list.

`Remove` replies after publishing the updated torrent list and attempting the directory sync.
It also waits for any in-progress move. The filesystem commit can take several seconds on a
busy disk. During the save, getters and alert drains continue, and snapshots keep sampling.
These reads include bounded detail tables and held-magnet metainfo for other torrents.
The actor applies the save result before processing queued mutations or shutdown. If a
transfer-time selection cannot fit in the mailbox byte budget, the query requests a library-wide
sample and the caller filters the result by ID. Both paths sample the clocks at one instant.

Add preparation runs concurrently with other commands, with four bounded preparation slots.
At most one many-file candidate prepares at a time; a bounded large-candidate backlog leaves
capacity for small additions. Output claims are checked and published atomically against the
current ownership index. Unrelated new claims do not restart an existing candidate's filesystem
probe; retiring or rebinding claims can require a fresh probe. Library publication stays
serialized, and a pending add becomes visible only after its commit.
Metainfo loading also reserves a slot and backlog capacity for small in-memory requests,
including scoped RPC requests, so stalled metainfo-file reads cannot consume their loading
capacity. Scope validation still runs before loading.

Verification startup also runs outside the command loop. Admission publishes
`verification = queued`; a paused torrent starts paused before any automatic check, allocation,
or transfer, then receives the explicit verification request. Up to 16 startups can be pending;
this is not a limit on running verifications. Mutating commands for the same torrent return
`Busy` during startup, while read queries and commands for other torrents continue. A startup
failure publishes an error rather than a clean idle row. Shutdown cancels ordinary ownership
probes and drains recovery or session binding that has already started.

Detail and file queries that
wait on a torrent actor use at most 16 concurrent reply tasks; additional forwarded queries
return `Busy` and can be retried. Cached reads continue even when those tasks are full.
Forwarded replies retain the engine-side context captured when the query was admitted.

For a payload deletion, the engine keeps the output claim and prepares the removal in the
background. Commands for other torrents continue during preparation. Detailed reads can return
`Busy` during removal. File tables that need the actor can return `Busy` while it prepares or
is held for deletion. Cached reads can still show that torrent until publication.
Shutdown cancels removals still in preparation
and lets a publication in progress settle before releasing the state-directory lock.
A failure before publication returns `Io` and leaves the torrent in the library. Once the
list is published, the torrent disappears from the next snapshot. If the directory sync
fails, the command is accepted and background cleanup waits for a durable save. If another
library entry references the same output through an overlapping path or a filesystem alias,
the removal preserves the payload. This also protects the save directory of a restored
magnet whose verified metadata is unavailable. A pending recovery reservation can return
`CommandErrorCode::Busy` for `Remove` with `delete_files: true`, leaving the entry in the
library for a retry. The same list save records pending payload deletions, which the engine
retries in the background on the next start. Empty directories are pruned when their recorded
identities match. This covers storage-created directories and directories containing listed
files of a complete multi-file seed. After cleanup, getters also continue during the
journal-clear save. The engine releases the output claim and kept metadata after that
clear is durable. A cleanup failure
arrives as `Alert::TorrentError` for the removed ID. Adding the same torrent or claiming
overlapping output can return `CommandErrorCode::Busy` until cleanup completes, including
after a cleanup error.

## Reading verified file data

Use `Engine::open_reader(id, file, mode)` with a metainfo-order `FileIndex`. The
returned `VerifiedReader` starts with the entire file selected. `seek_range`
replaces that interval and sets the file-relative `position()`.
`next_chunk().await` returns the next verified piece extent or `None` at EOF.
The range can be arbitrarily large. A chunk is at most 256 KiB and ends at the
piece boundary or the end of the range, whichever comes first.

```rust
use nt_engine::{Engine, nt_api::{
    FileIndex, TorrentId,
    command::StreamingRange,
    read::{ReadError, ReadMode},
}};

async fn consume_prefix(engine: &Engine, id: TorrentId, file: FileIndex)
    -> Result<u64, ReadError>
{
    let mut reader = engine.open_reader(id, file, ReadMode::Passive).await?;
    reader.seek_range(StreamingRange { offset: 0, len: reader.file_len().min(64 * 1024) })?;
    let mut consumed = 0;
    while let Some(chunk) = reader.next_chunk().await? {
        // Consume or await your sink's capacity before requesting another chunk.
        consumed += chunk.len() as u64;
    }
    Ok(consumed)
}
```

`ReadMode::Passive` keeps the ordinary download order. `ReadMode::Playback {
bytes_per_sec }` gives the piece under the cursor priority on eligible peers,
followed by a moving read-ahead window of at most 128 MiB and 1,024 pieces.
The most recent playback open or seek owns the single automatic window. Its
previous owner continues as a passive reader. Explicit `SetStreamingRange` and
`ClearStreaming` supersede the current automatic lease. A user pause during
playback takes effect immediately. Opening or seeking in playback mode can
resume a paused torrent through the same persistent command path as the UI,
subject to the normal download queue. The torrent stays resumed after the
reader drops. A seek updates the range synchronously. If the command mailbox
is full, the next pull submits its resume request when space becomes available.

| Situation | Reader behavior |
|---|---|
| Piece missing | Wait for the torrent to verify and write the whole piece. V1 boundary pieces include neighboring files, while the result contains only bytes from the selected file. |
| File skipped | `Skipped`, including when a wanted file shares a verified piece. Reads recheck the applied priority after selection changes and at delivery. |
| Selection changing | New disk submissions wait for selection to settle. Results are checked against the applied selection before delivery. |
| Paused or queued live torrent | Verified bytes are available. For missing pieces, a user pause returns `Paused` and a queue hold returns `Queued` to a passive reader. The playback owner waits for a slot after a resume joins the queue. |
| Inactive torrent | A passive open returns `Stopped`. A playback open can start an inactive, paused entry through Resume. |
| Checking or rechecking | Wait for current verification before issuing a read. Playback deadlines are suspended during the check. |
| Magnet | `NoMetadata` while metadata is unavailable, or `Busy` while the torrent is held for file selection. |
| Removal | New opens return `NotFound` while removal is pending. A committed removal cancels existing readers with `Stopped`, including keep-files removal. A rolled-back removal preserves them. |
| Storage move | New opens return `Busy`. An existing reader waits for the move to settle and reads against the resulting storage and verification. |
| Storage loss | `StorageUnavailable` for pending reads and stale completions. Reads after recovery require current verification. |
| Disk error or short read | `Io` for ordinary read failures. Error messages contain no filesystem paths or OS errors. |
| Padding and symlinks | Opening an explicit pad or symlink index returns `InvalidFile`. |
| End of file and overflow | Empty intervals are valid at any position through EOF. Offsets and lengths outside the file return `InvalidRange`. |
| Engine shutdown | Existing readers and new opens return `EngineStopped`. |

There are 16 readers per engine and four per torrent. Opening beyond either
limit returns `Busy`. A reader can hold two allocations, up to 512 KiB, and
the engine can hold up to 8 MiB across all readers. A further pull waits until
a chunk credit is available. Drop every clone and slice of a chunk to return
its credit. Dropping the reader releases its playback lease, with admission
still charged to retained chunks and issued disk jobs. Cancelling a
`next_chunk()` future leaves the cursor unchanged. Issued jobs drain, and
their credits are released even if the caller cancelled. Apply a caller-side
timeout if the consumer has a deadline.

The file is verified according to the torrent actor's current have-set,
including trusted resume records. This also applies to the aligned tails of
pure v2 files and the existing verification rules for hybrid torrents.
Reads do not hash the file again or detect external changes made after
verification. Webseed-only torrents remain readable as pieces verify. The
automatic deadline priority applies to peer requests.

## Reading state

### The snapshot (torrent list and status bar)

```rust,ignore
let (snapshot, status) = engine.snapshot_with_status(); // one coherent publication
if snapshot.version != last_rendered { /* redraw */ }
let s = &snapshot.session;                 // download_rate, upload_rate, peer_count, …
for (id, t) in &snapshot.torrents {
    let r = &t.row;                        // name, state, progress, rates, peers, peers_sending, peers_receiving, eta_secs, …
}
```

Rates are in bytes per second, sizes in bytes, `Progress` in millionths
(`progress.as_ppm() / 10_000` is a percentage), and ratios in thousandths.

Use `TorrentRow::content_size` to display and sort by the size of all content files, including
skipped files and excluding padding. The field is absent until metadata is available.
For snapshots from older hosts, fall back to `total_bytes`, which counts the entire piece
space including padding.

`TorrentRow::progress` covers the whole torrent, including skipped files. `wanted_bytes`
and `wanted_verified_bytes` count the full lengths of wanted pieces, including pieces shared by
wanted and skipped files. Subtract them to get the bytes still needed for the selection.
Both counters are zero before metadata arrives. `Seeding` covers torrents that finished
their selection. `seeding_goal_reached` records a stop caused by a seeding goal and is
cleared on resume. A later selection change or recheck can make the current selection
incomplete. Paused entries recover their progress and selection from the durable resume
record when available, including entries saved before the selection counters were introduced.
A legacy list with no recorded stop cause uses the session queue's saved cause for paused
torrents. A path-only change for an offline magnet clears the old location's verified
progress and seeding goal stop.
`Engine::desired_available(id)` reads the latest published count of missing wanted bytes that
connected BitTorrent peers advertise. A pause keeps the count at zero until its peers disconnect,
including when a resume arrives before the disconnects.

`TorrentRow::state`
is a `TorrentState` (`FetchingMetadata`, `Checking`, `Queued`, `Paused`, `Downloading`,
`Seeding`, `Error`, `Moving`); with `Error`, `TorrentRow::error` holds the message.

`TorrentRow::verification` reports verification independently of the operational
state: `Idle`, `Queued`, or `Checking` (serialized as `idle`, `queued`, or
`checking`). Idle is omitted from JSON and is the default when reading older
snapshots. A paused torrent can be checking its existing payload while its
operational state remains `Paused`. Clients should display the verification
phase without treating it as permission to resume transfers. When verification
finishes, the phase returns to idle and the original pause setting still applies.
An active check can have zero progress; use the phase rather than progress
counters to distinguish it from a queued check.
Snapshot patches explicitly carry `verification: "idle"` when a check ends;
clients must apply that reset even though idle is omitted from full rows.
Session active/paused totals retain operational meaning. A paused torrent doing
verification can therefore count as paused in session totals and appear under
Checking in the native client's filter.

`TorrentRow::info_hash` is the torrent's 20-byte wire id as 40 lowercase hex digits.
`uploaded` and `downloaded` count this run only; `total_uploaded` and `total_downloaded` are
all-time (they include earlier runs when the engine has a state directory). `active_secs` and
`seeding_secs` count whole lifetime seconds from completed transfer intervals. `active_secs`
combines downloading and seeding. An ongoing transfer interval is folded in when the
torrent changes phase or stops. Use `engine.transfer_seconds(ids).await` to sample exact
whole seconds, including running intervals. It returns a map from torrent ID to
`(downloading_seconds, seeding_seconds)` and omits unknown IDs. A clock read leaves the
snapshot version unchanged. The clocks exclude verification, pauses, queue holds and
time between runs. Seeding time goals and the reported lifetime seeding time share a
clock that credits at most five seconds per observation gap. `added_at` and
`completed_at` are Unix seconds, absent until known.
Paused torrents show the saved values after a restart.

`TorrentRow::activity_date` is the Unix time when a session sample last observed an
increase in either run-scoped payload counter. Polling, checking, and counter resets
alone do not update it. It is absent until a transfer is observed and is not persisted.
`webseeds_sending` counts running web-seed download tasks and is zero outside downloading.
During checking, `pieces_checked / pieces_check_total` reports settled check decisions:
failed or missing data counts as examined, trusted or policy-skipped pieces count as
settled, and in-flight reads/hashes remain outstanding. This differs from
`pieces_have / pieces_total`, which measures valid data. Older snapshots default the
three counters to zero and the activity date to absent.

`EngineStatus` includes the listen port, router mapping and search state, uTP connections
and DHT nodes. `engine.status()` reads the latest status on its own. Use
`engine.snapshot_with_status()` when sending or displaying both values together. Versions
strictly increase within an engine instance. A status-only change advances the version
with an empty snapshot patch (only the base and target versions). Clients that track
restarts should compare the engine generation before comparing versions.

`engine.session_network_status().await` samples the global and per-torrent peer
connection ceilings, the active IP filter's merged range count, and whether DHT,
Local Service Discovery, uTP and automatic port mapping are running. The global
ceiling accounts for the session's file descriptor budget. This read leaves the
snapshot version unchanged.

The `peers` and `files` maps of a `TorrentSnapshot` are always empty in snapshots from
`nt-engine`. Use the detail calls below for the selected torrent instead.

#### Tracker issues

`TorrentRow::tracker_issues` lists current tracker rejections that may need user action.
They can appear after an announce or a scrape, independently of the torrent's transfer
state. Each `TrackerIssue` includes an opaque `key`, the tracker's `origin` (scheme, host
and effective port), and a normalized `reason`. The engine currently recognizes these
labels in rejection text, ignoring ASCII case.

| `reason` | Meaning |
|---|---|
| `client not allowed` | The tracker does not accept this client. |
| `banned client` | The tracker reports a client ban. |
| `unregistered torrent` | The tracker reports that the torrent is unregistered. |
| `torrent not found` | The tracker could not find the torrent. |
| `passkey invalid` | The tracker rejected the passkey. |
| `not authorized` | The tracker denied authorization. |

The engine tracks the latest outcome for each configured tracker URL, swarm and request
type. A later success or a different failure replaces that outcome. Matching rejections
across swarms or request types share one entry, which clears when none of those outcomes
still reports it. A missing `tracker_issues` field in a serialized row means an empty list.
A snapshot patch carries the replacement list when it changes, including `[]` for a clear.

Compare issue keys with the previous snapshot **per torrent**. Show a notification when a
key first appears. Replace the remembered keys with the current set on each update and
discard them when a torrent disappears, so a cleared issue can notify again if it returns.
The key identifies the configured URL and exact rejection text within an engine run and
is serialized as a decimal string. Keep the keys in memory for that run, as shown in
`embed.rs` above.

### Details of one torrent

- `engine.detail_summary(id).await` → `nt_engine::TorrentDetail`: metainfo facts (info hashes,
  piece size, trackers, comment, …) and counters (`StatsDetail`), with an empty file list.
  Use this for a General or Info tab. Call `engine.detail(id).await` when you need the full
  metainfo file list.
- `StatsDetail::known_peers` counts distinct retained, non-dead socket addresses, including
  queued and active addresses and addresses waiting for retry. An incoming connection
  without a retained listen address only contributes to the connection counts. `peers`,
  `connecting` and `known_peers` are independent. `candidates` is the raw pending dial queue
  length, which can include stale entries and excludes addresses waiting for retry. A missing
  or null `known_peers` in an older response deserializes as `None`. A current engine reports
  `Some(0)` for an empty address book.
- `engine.command(Command::GetTorrentDetail { id, include }).await` →
  `CommandOutcome::TorrentDetail(nt_api::snapshot::TorrentDetail)`: select the live peer,
  tracker, file, piece map, and rate history parts with `DetailParts`. The detail also
  includes the torrent's limits and seeding goals. When the requested list for a magnet
  held for initial file selection exceeds the preview limits, the command returns
  `InvalidState`. Use `held_magnet_metainfo` to page the complete list. For a bounded view, use
  `engine.detail_tables(id, include, max_files).await`. It returns the same detail type
  with at most `max_files` rows in metainfo order, along with the total number of listable files.
  A magnet held for initial file selection further caps those rows at 120 and 256 KiB of
  estimated JSON. Bounded detail requests can run during a removal save.
  Poll only the data needed by the visible tab.
- Set `pieces: true` for `PieceMap { piece_count, packed }`. Piece `i` uses
  `(packed[i / 4] >> (2 * (i % 4))) & 3`. Codes are 0 missing, 1 verified, 2 downloading,
  and 3 skipped. Verified takes precedence over skipped, then downloading.
  The piece map is available once the torrent actor has installed metainfo and a picker.
  A map uses at most 512 KiB for 2,097,152 pieces. JSON represents `packed` as padded
  standard base64. The decoder requires exactly `ceil(piece_count / 4)` decoded bytes
  and zero unused high bits in the last byte.
- Set `rate_history: true` for the torrent's `RateHistory`, or call
  `engine.session_rate_history().await` for the session sum. The equivalent
  `Command::GetSessionRateHistory` replies with `CommandOutcome::RateHistory`.
  Both session reads copy the existing history without sampling the torrent library.
  Each history holds up to 300 one-second samples and 180 complete ten-second averages
  as `u64` payload bytes per second, oldest first. Rates are rounded down to a multiple
  of 1,024 B/s after summing or averaging and capped at `u32::MAX` KiB/s.
  Histories start when nonzero traffic is first sampled, count idle seconds as zero,
  and reset on restart.

Also: `engine.magnet_uri(id).await` (copy a magnet link) and
`engine.save_torrent(id, path).await` (export the `.torrent`).

### Suspicious content warnings

The engine checks the torrent name, paths and file sizes once when verified metainfo
becomes available. The warning is a heuristic. Files are never scanned, and an absent
warning provides no assurance of safety. The check leaves downloads and file selection
under the caller's control.

- `TorrentRow::content_risk` is the highest risk in the torrent. Its JSON values are
  `"none"`, `"caution"` and `"danger"`. An omitted value defaults to `None`.
- `nt_api::snapshot::TorrentDetail::content_warning` is available via
  `GetTorrentDetail` and `detail_tables`, independently of the requested tables. It is
  absent while metadata is unknown or when the check finds nothing. The warning contains
  the highest `risk`, whether the classifier treated it as `media`, the whole-torrent
  `flagged_files` count, distinct `reasons`, and up to
  20 `samples` ordered by decreasing risk and size, then increasing file index. A
  sample contains the original metainfo `index`, its primary `reason`, its `risk`,
  and a root-relative display `path` (the file name in a single-file torrent).
  The display path makes directional and zero-width characters visible.
- `FileSnapshot::flag` contains the primary `ContentReason` for files in the sample.
  Additional files can contribute to the count and reasons. Reasons serialize as
  snake_case strings such as `"installer_next_to_media"`.
- `Alert::SuspiciousContent { id, risk }` is queued once per torrent added in the
  current run when the engine first sees a `Caution` or `Danger` result. For a magnet
  this can happen after the add, when metadata arrives. Restored torrents regain their
  warnings from metainfo and produce no suspicious-content alert.

### Alerts

```rust,ignore
for alert in engine.drain_alerts(256).await {
    match alert {
        Alert::TorrentStateChanged { id, state } => { /* also sent for new torrents */ }
        Alert::TorrentFinished { id } => { /* also re-sent after a restart; see below */ }
        Alert::SuspiciousContent { id, risk } => { /* see the torrent detail for findings */ }
        Alert::TorrentRemoved { id } => {}
        Alert::TorrentError { id, code } => { /* message in the row, if still listed */ }
        Alert::SessionError { code } => { /* e.g. the torrent list could not be saved */ }
        Alert::NetworkInterfaceUnavailable => {}
    }
}
```

`TorrentFinished` is sent whenever an engine run first sees a torrent finished, so an
already complete torrent is reported again shortly after every start. To show a "download
complete" notification only once, check that you had not shown the torrent as finished before.

Alerts are small `Copy` values without messages. Treat them as hints and the snapshot as the
truth. Have one consumer drain them (each alert is delivered once), for example the same loop
that reads the snapshot, as the desktop app's `push_snapshots` does. Drain alerts even when
the snapshot version is unchanged.

## Errors

Engine startup returns `nt_engine::StartError`. Match `StateDirInUse` to let the user
choose a different state directory or close the engine using it. `Io` carries the
underlying `std::io::Error` for other setup failures.

Every rejected command returns a `CommandError { code, message, existing_id }`. Use
`message` for display and `code` for control flow. A duplicate add sets `existing_id`
to the existing torrent's ID. Other errors omit this field in JSON.

| `CommandErrorCode` | Meaning |
|---|---|
| `InvalidInput` | Bad metainfo or magnet link, empty path, bad range, … |
| `Duplicate` | The add matched an existing torrent by info hash. |
| `NotFound` | No torrent has that id. |
| `Unsupported` | Not implemented (for example per-peer limits). |
| `InvalidState` | The operation conflicts with the current state, for example overlapping library output paths or `ForceReannounce` on a torrent that has never been started. |
| `Io` | A file system operation failed. |
| `Network` | A network request failed, timed out, or was blocked by the destination policy. |
| `Busy` | A removal or move of the same torrent is still running. |
| `EngineStopped` | The engine has shut down. |
| `Internal` | Unexpected engine failure. |

## Creating torrents

`nt_engine::create::create_torrent(&options, &cancel, |progress| …)` hashes a file or folder
and writes a `.torrent`. It blocks, so run it on a separate thread (for example
`std::thread::spawn` or `tokio::task::spawn_blocking`), and it does not need a running engine.
`CancelToken::cancel` stops it from another thread. To seed the result, add it with
`Command::AddTorrent` and the source's parent directory as `save_path`.

## Web and remote UIs

All `nt-api` types serialize with serde, so a webview or remote UI can receive commands,
snapshots and alerts as JSON (the desktop app sends them to its webview this way). Ids and
versions are decimal strings in JSON so JavaScript does not lose precision. To send updates
instead of full snapshots, `nt_api::diff::diff(prev, next)` produces the changes and
`nt_api::diff::apply` rebuilds the next snapshot on the other side.

## Where to look in the desktop app

`apps/nertorrent-desktop/src/main.rs` uses every part of this API:

- `start_engine`: start with a fallback port.
- `apply_live`: global limits, queue slots and seeding goals after every start.
- `push_snapshots`: the once-a-second loop that reads the snapshot and drains alerts.
  Desktop pushes and pulls carry the engine generation alongside the snapshot, so a
  restarted engine can publish a lower version.
- `restart_engine`: apply startup settings by stopping and starting the engine.
- `RunEvent::Exit` in `main`: `shutdown()` before the process exits.
