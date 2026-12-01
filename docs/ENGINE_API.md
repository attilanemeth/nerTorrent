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
adds one torrent or magnet link, prints its progress and new tracker issues, and stops
when the download finishes. Run it from the repository with:

```sh
cargo run -p nt-engine --example embed -- ~/Downloads/some.torrent ~/Downloads
```

<!-- embed.rs begins (kept in sync by crates/nt-engine/tests/guide.rs) -->
```rust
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
  including from inside another tokio runtime. It fails with an `io::Error` if, for example,
  the listen port is taken. The desktop app then retries once with `listen_port: 0` (a random
  port); see `start_engine` in `apps/nertorrent-desktop/src/main.rs`.
- `state_dir` holds the engine's torrent list. Every torrent added there comes back on the next
  start, paused ones stay paused. `nt_engine::default_state_dir()` is the directory the
  desktop app and the `nt` CLI share; use your own directory if your UI should have its own
  list. Two running engines must not share a state directory.
- Startup reports and moves aside an invalid torrent list or one exceeding 64 MiB or
  100,000 entries. The original is kept as `torrents.json.corrupt`.
- Always `shutdown().await` before dropping the engine. Dropping alone stops the runtime
  without the final resume checkpoint, so the next start may have to re-check data.

## Settings

`EngineSettings` (listen port, encryption, uTP, DHT/PEX/LSD, proxy, thread counts, buffer
sizes, …) is read **once**, at start. It derives `Serialize`/`Deserialize` with
`#[serde(default)]`, so you can store it as JSON and missing fields take their defaults. To
change one of these settings, shut the engine down and start a new one with the same state
directory; the torrents are restored. That is what the desktop app's "restart engine" does.

`EngineSettings::tcp_recv_lowat` defaults to `true`. On Linux and Android it reduces TCP
wakeups during Piece transfers by waiting for the remaining bytes of a partially received
Piece body. Set it to `false` at startup to use the normal one-byte TCP readiness threshold.

Some settings change live, through commands:

| Live setting | Command |
|---|---|
| Global upload/download limits | `Command::SetLimits { scope: LimitScope::Global, limits }` |
| Per-torrent limits | `Command::SetLimits { scope: LimitScope::Torrent { id }, limits }` |
| Queue slots (active downloads/seeds/checking) | `Command::SetSessionSettings { settings }` |
| Default seeding goals | `Command::SetSessionSettings { settings }` (`seeding_goals`) |
| Per-torrent seeding goals | `Command::SetSeedingGoals` / `Command::ClearSeedingGoals` |

Use `Engine::update_torrent_settings` for partial edits from an embedding that shares the
engine with other clients. It computes a `TorrentSettingsUpdate` from current rate limits
and effective seeding goals in the same actor turn as the write. The callback should
only compute values. The method returns the previous rate limits after a successful edit.

Limits are in bytes per second; `None` is unlimited and `Some(0)` stops that direction. In
`SessionSettings` a `None` field keeps its value and a zero queue limit means *no* slots
(unlike `EngineSettings`, where 0 means unlimited). Per-torrent limits, per-torrent seeding
goals and the default seeding goals are saved with the torrent list, but global limits and
queue slots are not: apply them again after
every start, as the desktop app's `apply_live` does.

## Adding torrents

```rust,ignore
use nt_engine::nt_api::command::{Command, CommandOutcome, MetainfoSource};

let reply = engine
    .command(Command::AddTorrent {
        source: MetainfoSource::Path("ubuntu.torrent".into()), // or ::Bytes(vec)
        save_path: "/data/downloads".into(),
        paused: false,
        preallocation: None, // use the session default
        labels: vec![],      // optional tags, see "Labels" below
    })
    .await;
match reply {
    Ok(CommandOutcome::Added { id }) => { /* remember `id` */ }
    Ok(_) => unreachable!(),
    Err(e) => eprintln!("{:?}: {}", e.code, e.message), // e.g. Duplicate, InvalidInput, Io
}
```

`Command::AddMagnet { uri, save_path, paused, preallocation, labels }` works the same. The reply
comes as soon as the input is validated. A magnet then shows `FetchingMetadata` until a peer
sends the metadata, and every torrent with data on disk shows `Checking` first. The returned
`TorrentId` is the key of the torrent in `Snapshot::torrents` and the target of later
commands. Ids are saved in the state directory, so a torrent keeps its id across restarts.
The engine parses metainfo and verifies its hashes on a blocking worker. Adding a
torrent whose output paths overlap a library entry returns `Duplicate`, including when
either entry is paused. A magnet with an output conflict discovered after fetching its
metadata enters `Error` before opening payload files.

### Labels

Both add commands take `labels: Vec<String>` (empty by default, and left out of the JSON
then). `Command::SetLabels { id, labels }` replaces a torrent's labels; an empty list clears
them. The row shows them in `TorrentRow::labels` and the engine saves them with the torrent.
A list is valid when it has at most 32 labels, each 1 to 128 bytes of UTF-8 without control
characters or `,`; otherwise the command fails with `InvalidInput`. Labels that differ only
in case count as duplicates: the first spelling and the order are kept.
`nt_api::labels::normalize_labels` applies the same rules, for UIs that want to check input
before sending it.

Trusted remote hosts can run adds and moves with `Engine::command_with_save_scope`. The
host authorizes the client path and supplies a `SavePathScope` with the canonical
destination and matching allowed root. The engine retains the client-visible spelling,
persists the scope, and verifies it when it binds storage or deletes payload. The host
can use `SavePathScope::create_directory` on a blocking worker when updating a default
download folder.

## Controlling torrents

| Action | Command |
|---|---|
| Pause / resume | `Pause { id }`, `Resume { id }` |
| Remove (optionally delete the payload) | `Remove { id, delete_files }` |
| Re-check data on disk | `Recheck { id }` |
| Announce now | `ForceReannounce { id }` |
| Move the payload to another folder | `MoveStorage { id, save_path }` (the reply waits for the move) |
| File priorities (or skip a file) | `SetFilePriority { id, file_index, priority }`, `SetFilePriorities { id, files }` |
| Sequential download | `SetSequential { id, enabled }` |
| Stream a file range first (watch while downloading) | `SetStreamingRange { … }`, `ClearStreaming { id }` |
| Queue order / queue management | `QueueMove { id, to }`, `SetAutoManaged { id, enabled }` |

`Remove` replies after saving the updated torrent list (and after any in-progress move).
A list save failure returns `Io` and leaves the torrent in the library. After a successful
save, the torrent disappears from the next snapshot and the engine stops it and cleans up
in the background. If another library entry references an overlapping output path,
the removal preserves the payload. This also protects the save directory of a restored
magnet whose verified metadata is unavailable. A cleanup failure arrives as `Alert::TorrentError` for
the removed id. Adding the same torrent again meanwhile fails with `CommandErrorCode::Busy`.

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

Units: rates in bytes per second, sizes in bytes, `Progress` in millionths
(`progress.as_ppm() / 10_000` is a percentage), ratios in thousandths. `TorrentRow::progress`
covers the whole torrent, skipped files included, so use `state == Seeding` (not 100%) to
tell that a download is done. `TorrentRow::state`
is a `TorrentState` (`FetchingMetadata`, `Checking`, `Queued`, `Paused`, `Downloading`,
`Seeding`, `Error`, `Moving`); with `Error`, `TorrentRow::error` holds the message.

`TorrentRow::info_hash` is the torrent's 20-byte wire id as 40 lowercase hex digits.
`uploaded` and `downloaded` count this run only; `total_uploaded` and `total_downloaded` are
all-time (they include earlier runs when the engine has a state directory). `active_secs` and
`seeding_secs` are all-time too, rounded down to whole minutes. `added_at` and `completed_at`
are Unix seconds, absent until known. A paused torrent shows the values last seen, also
after a restart, so you can compute its ratio and seeding time.

`EngineStatus` includes the listen port, router mapping and search state, uTP connections
and DHT nodes. `engine.status()` reads the latest status on its own. Use
`engine.snapshot_with_status()` when sending or displaying both values together. Versions
strictly increase within an engine instance. A status-only change advances the version
with an empty snapshot patch (only the base and target versions). Clients that track
restarts should compare the engine generation before comparing versions.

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
- `engine.command(Command::GetTorrentDetail { id, include }).await` →
  `CommandOutcome::TorrentDetail(nt_api::snapshot::TorrentDetail)`: live peer, tracker and
  file tables (select them with `DetailParts { peers, trackers, files }`), plus the torrent's
  limits and seeding goals. For a bounded view, use
  `engine.detail_tables(id, include, max_files).await`. It returns the same detail type
  with at most `max_files` rows in metainfo order, along with the total number of listable files.
  Poll only the data needed by the visible tab.

Also: `engine.magnet_uri(id).await` (copy a magnet link) and
`engine.save_torrent(id, path).await` (export the `.torrent`).

### Alerts

```rust,ignore
for alert in engine.drain_alerts(256).await {
    match alert {
        Alert::TorrentStateChanged { id, state } => { /* also sent for new torrents */ }
        Alert::TorrentFinished { id } => { /* also re-sent after a restart; see below */ }
        Alert::TorrentRemoved { id } => {}
        Alert::TorrentError { id, code } => { /* message in the row, if still listed */ }
        Alert::SessionError { code } => { /* e.g. the torrent list could not be saved */ }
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

Every rejected command returns a `CommandError { code, message }`. `message` is meant for the
user; `code` is for your logic:

| `CommandErrorCode` | Meaning |
|---|---|
| `InvalidInput` | Bad metainfo or magnet link, empty path, bad range, … |
| `Duplicate` | The torrent is already added or its outputs overlap a library entry. |
| `NotFound` | No torrent has that id. |
| `Unsupported` | Not implemented (for example per-peer limits). |
| `InvalidState` | Not possible in the torrent's current state (for example `ForceReannounce`, `QueueMove` or `SetAutoManaged` on a torrent that was added paused and never started). |
| `Io` | A file system operation failed. |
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
