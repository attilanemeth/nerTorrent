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
