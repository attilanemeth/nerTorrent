use std::collections::BTreeMap;
use std::fmt::Debug;

use nt_api::alert::{Alert, AlertQueue, DEFAULT_ALERT_CAPACITY};
use nt_api::command::{
    Command, CommandError, CommandErrorCode, CommandOutcome, CommandResult, DetailParts,
    FetchedMetainfo, FilePriority, LimitScope, Limits, MetainfoSource, MetainfoUrl, Preallocation,
    QueueMove, SeedingGoalAction, SeedingGoals, SessionSettings, StreamingRange,
};
use nt_api::snapshot::{
    ContentReason, ContentRisk, ContentWarning, FileSnapshot, FlaggedFile, PeerFlags, PeerRow,
    PeerSnapshot, PeerSource, PeerTransport, PieceMap, Progress, RateHistory, RateSample,
    SeedingGoalsSource, SeedingGoalsView, Snapshot, SymlinkCounts, TorrentDetail, TorrentRow,
    TorrentSnapshot, TorrentState, TrackerSnapshot, TrackerStatus,
};
use nt_api::{FileIndex, PeerId, TorrentId, TrackerRevision};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::json;

fn round_trip<T: Serialize + DeserializeOwned + Debug + PartialEq>(value: &T) {
    let bytes = serde_json::to_vec(value).expect("serializable value");
    let decoded: T = serde_json::from_slice(&bytes).expect("valid JSON");
    assert_eq!(value, &decoded);
}

#[test]
fn metainfo_url_round_trips_and_redacts_debug_output() {
    let url = "https://example.test/torrent?passkey=private-query";
    let mut request = MetainfoUrl::new(url);
    assert_eq!(
        serde_json::to_value(&request).expect("serializable request"),
        json!({"url": url})
    );
    round_trip(&request);
    request.cookie = Some("session=private-cookie".into());
    round_trip(&request);
    let debug = format!("{request:?}");
    assert!(!debug.contains("private-query"));
    assert!(!debug.contains("private-cookie"));

    let magnet = FetchedMetainfo::Magnet("magnet:?xt=private-query".into());
    round_trip(&magnet);
    assert!(!format!("{magnet:?}").contains("private-query"));
    round_trip(&FetchedMetainfo::Torrent(vec![0, 255]));
    round_trip(&CommandErrorCode::Network);
}

#[test]
fn commands_and_results_round_trip() {
    let id = TorrentId(u64::MAX);
    let file = "example.torrent";
    for command in [
        Command::AddTorrent {
            source: MetainfoSource::Bytes(vec![0, 255]),
            root_name: None,
            path_mappings: Vec::new(),
            incomplete_path: None,
            save_path: "downloads".into(),
            paused: true,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        },
        Command::AddTorrent {
            source: MetainfoSource::Path(file.into()),
            root_name: Some("Existing folder".into()),
            path_mappings: Vec::new(),
            save_path: "downloads".into(),
            incomplete_path: Some("incomplete".into()),
            paused: false,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        },
        Command::AddMagnet {
            uri: "magnet:?xt=urn:btih:0123456789012345678901234567890123456789".into(),
            save_path: "downloads".into(),
            incomplete_path: Some("incomplete".into()),
            paused: true,
            preallocation: None,
            select_files_before_download: false,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        },
        Command::AddMagnet {
            uri: "magnet:?xt=urn:btih:0123456789012345678901234567890123456789".into(),
            incomplete_path: None,
            save_path: "downloads".into(),
            paused: false,
            preallocation: None,
            select_files_before_download: false,
            file_priorities: Vec::new(),
            labels: vec!["tv".into(), "Ünï".into()],
        },
        Command::SetLabels {
            id,
            labels: vec!["a".into()],
        },
        Command::SetLabels {
            id,
            labels: Vec::new(),
        },
        Command::Pause { id },
        Command::Resume { id },
        Command::Remove {
            id,
            delete_files: true,
        },
        Command::SetFilePriority {
            id,
            file_index: FileIndex(0),
            priority: FilePriority::High,
        },
        Command::Recheck { id },
        Command::MoveStorage {
            id,
            save_path: "new location".into(),
        },
        Command::ForceReannounce { id },
        Command::ReplaceTrackers {
            id,
            tiers: vec![vec!["https://tracker.example/announce".into()]],
            if_current: Some(TrackerRevision(u64::MAX)),
        },
    ] {
        round_trip(&command);
    }
    for scope in [
        LimitScope::Global,
        LimitScope::Torrent { id },
        LimitScope::Peer {
            id,
            peer_id: PeerId(u64::MAX),
        },
    ] {
        round_trip(&Command::SetLimits {
            scope,
            limits: Limits {
                upload: Some(0),
                download: None,
            },
        });
    }
    let added: CommandResult = Ok(CommandOutcome::Added { id });
    let accepted: CommandResult = Ok(CommandOutcome::Accepted);
    let failed: CommandResult = Err(CommandError {
        code: CommandErrorCode::Duplicate,
        message: "torrent already added".into(),
        existing_id: Some(id),
    });
    round_trip(&added);
    round_trip(&accepted);
    round_trip(&failed);
    assert_eq!(
        serde_json::from_value::<CommandError>(
            json!({"code": "invalid_state", "message": "output path conflicts"})
        )
        .expect("error without an existing ID")
        .existing_id,
        None
    );
}

#[test]
fn command_defaults_do_not_delete_data_or_start_paused() {
    let remove: Command =
        serde_json::from_value(json!({"remove": {"id": "42"}})).expect("valid removal command");
    assert_eq!(
        remove,
        Command::Remove {
            id: TorrentId(42),
            delete_files: false
        }
    );
    let magnet: Command = serde_json::from_value(json!({
        "add_magnet": {"uri": "magnet:?", "save_path": "downloads"}
    }))
    .expect("valid command shape");
    assert_eq!(
        magnet,
        Command::AddMagnet {
            uri: "magnet:?".into(),
            incomplete_path: None,
            save_path: "downloads".into(),
            paused: false,
            preallocation: None,
            select_files_before_download: false,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        }
    );
}

#[test]
fn import_path_mappings_default_and_round_trip() {
    let legacy = json!({"add_torrent": {
        "source": {"bytes": [1, 2]}, "save_path": "downloads"
    }});
    let command: Command = serde_json::from_value(legacy.clone()).unwrap();
    assert!(
        matches!(&command, Command::AddTorrent { path_mappings, .. } if path_mappings.is_empty())
    );
    assert!(
        serde_json::to_value(command).unwrap()["add_torrent"]
            .get("path_mappings")
            .is_none()
    );
    let mut mapped = legacy.clone();
    mapped["add_torrent"]["path_mappings"] =
        json!([["folder", "existing"], ["folder/a", "other/b"]]);
    let command: Command = serde_json::from_value(mapped).unwrap();
    round_trip(&command);
    for invalid in [json!(null), json!({}), json!([["a"]]), json!([["a", 1]])] {
        let mut value = legacy.clone();
        value["add_torrent"]["path_mappings"] = invalid;
        assert!(serde_json::from_value::<Command>(value).is_err());
    }
}

#[test]
fn add_commands_round_trip_all_preallocation_modes() {
    for (mode, field) in [
        (Some(Preallocation::Sparse), json!("sparse")),
        (Some(Preallocation::Full), json!("full")),
        (Some(Preallocation::None), json!("none")),
        (None, serde_json::Value::Null),
    ] {
        for (name, command) in [
            (
                "add_torrent",
                Command::AddTorrent {
                    source: MetainfoSource::Bytes(vec![0, 255]),
                    root_name: None,
                    path_mappings: Vec::new(),
                    incomplete_path: None,
                    save_path: "downloads".into(),
                    paused: false,
                    preallocation: mode,
                    file_priorities: Vec::new(),
                    labels: Vec::new(),
                },
            ),
            (
                "add_magnet",
                Command::AddMagnet {
                    uri: "magnet:?".into(),
                    incomplete_path: None,
                    save_path: "downloads".into(),
                    paused: false,
                    preallocation: mode,
                    select_files_before_download: false,
                    file_priorities: Vec::new(),
                    labels: Vec::new(),
                },
            ),
        ] {
            round_trip(&command);
            let wire = serde_json::to_value(&command).expect("valid JSON");
            assert_eq!(wire[name].get("preallocation"), mode.map(|_| &field));
        }
    }
}

#[test]
fn add_commands_round_trip_sparse_file_priorities() {
    let priorities = vec![
        (FileIndex(3), FilePriority::Skip),
        (FileIndex(0), FilePriority::High),
    ];
    for (name, command) in [
        (
            "add_torrent",
            Command::AddTorrent {
                source: MetainfoSource::Path("example.torrent".into()),
                root_name: None,
                path_mappings: Vec::new(),
                incomplete_path: None,
                save_path: "downloads".into(),
                paused: false,
                preallocation: None,
                file_priorities: priorities.clone(),
                labels: Vec::new(),
            },
        ),
        (
            "add_magnet",
            Command::AddMagnet {
                uri: "magnet:?".into(),
                incomplete_path: None,
                save_path: "downloads".into(),
                paused: false,
                preallocation: None,
                select_files_before_download: false,
                file_priorities: priorities,
                labels: Vec::new(),
            },
        ),
    ] {
        round_trip(&command);
        let wire = serde_json::to_value(&command).expect("valid JSON");
        assert_eq!(
            wire[name]["file_priorities"],
            json!([["3", "skip"], ["0", "high"]])
        );
    }
}

#[test]
fn torrent_control_commands_round_trip() {
    let id = TorrentId(u64::MAX);
    for (to, wire) in [
        (QueueMove::Up, "up"),
        (QueueMove::Down, "down"),
        (QueueMove::Top, "top"),
        (QueueMove::Bottom, "bottom"),
    ] {
        let command = Command::QueueMove { id, to };
        round_trip(&command);
        assert_eq!(
            serde_json::to_value(command).unwrap(),
            json!({"queue_move": {"id": id.0.to_string(), "to": wire}})
        );
    }
    for enabled in [false, true] {
        round_trip(&Command::SetAutoManaged { id, enabled });
        round_trip(&Command::SetSequential { id, enabled });
    }
    for (range, playback_bytes_per_sec) in [
        (
            StreamingRange {
                offset: 0,
                len: u64::MAX,
            },
            u64::MAX,
        ),
        (
            StreamingRange {
                offset: u64::MAX - 1,
                len: 1,
            },
            1,
        ),
    ] {
        let command = Command::SetStreamingRange {
            id,
            file: FileIndex(u64::MAX),
            range,
            playback_bytes_per_sec,
        };
        round_trip(&command);
        assert_eq!(
            serde_json::to_value(command).unwrap(),
            json!({"set_streaming_range": {
                "id": id.0.to_string(),
                "file": u64::MAX.to_string(),
                "range": {"offset": range.offset, "len": range.len},
                "playback_bytes_per_sec": playback_bytes_per_sec
            }})
        );
    }
    round_trip(&Command::ClearStreaming { id });
}

#[test]
fn seeding_goals_and_session_settings_round_trip() {
    let id = TorrentId(0);
    let clear = Command::ClearSeedingGoals { id };
    round_trip(&clear);
    assert_eq!(
        serde_json::to_value(clear).unwrap(),
        json!({"clear_seeding_goals": {"id": "0"}})
    );
    let old = json!({"set_seeding_goals": {"id": "0", "goals": {"ratio_milli": 1500}}});
    assert_eq!(
        serde_json::from_value::<Command>(old).unwrap(),
        Command::SetSeedingGoals {
            id,
            goals: SeedingGoals {
                ratio_milli: Some(1500),
                ..SeedingGoals::default()
            },
        }
    );
    for goals in [
        SeedingGoals::default(),
        SeedingGoals {
            ratio_milli: Some(0),
            seed_time_secs: None,
            action_on_reach: SeedingGoalAction::Pause,
            ..SeedingGoals::default()
        },
        SeedingGoals {
            ratio_milli: Some(u32::MAX),
            seed_time_secs: Some(u64::MAX),
            action_on_reach: SeedingGoalAction::Pause,
            ..SeedingGoals::default()
        },
        SeedingGoals {
            seed_time_secs: Some(60),
            inherit_ratio: true,
            ..SeedingGoals::default()
        },
    ] {
        round_trip(&Command::SetSeedingGoals { id, goals });
        round_trip(&Command::SetSessionSettings {
            settings: SessionSettings {
                active_downloads: Some(u32::MAX),
                active_seeds: Some(0),
                active_checking: Some(1),
                active_limit: Some(u32::MAX),
                seeding_goals: Some(goals),
                announce_to_all_tiers: Some(false),
                announce_to_all_trackers: Some(true),
            },
        });
    }

    let sparse = json!({"set_session_settings": {"settings": {"active_checking": 0}}});
    let command: Command = serde_json::from_value(sparse.clone()).unwrap();
    assert_eq!(
        command,
        Command::SetSessionSettings {
            settings: SessionSettings {
                active_checking: Some(0),
                ..SessionSettings::default()
            },
        }
    );
    assert_eq!(serde_json::to_value(command).unwrap(), sparse);
    assert_eq!(
        serde_json::from_value::<SeedingGoals>(json!({})).unwrap(),
        SeedingGoals::default()
    );
    assert_eq!(
        serde_json::to_value(SeedingGoalAction::Pause).unwrap(),
        json!("pause")
    );
}

#[test]
fn detail_commands_round_trip() {
    let id = TorrentId(u64::MAX);
    let include = DetailParts {
        peers: true,
        trackers: false,
        files: true,
        pieces: false,
        rate_history: false,
    };
    round_trip(&include);
    round_trip(&DetailParts::default());
    let request = Command::GetTorrentDetail { id, include };
    round_trip(&request);
    round_trip(&Command::GetSessionRateHistory);
    round_trip(&DetailParts {
        pieces: true,
        rate_history: true,
        ..Default::default()
    });
    assert_eq!(
        serde_json::from_value::<Command>(json!({
            "get_torrent_detail": {"id": u64::MAX.to_string(), "include": {"peers": true, "files": true}}
        }))
        .unwrap(),
        request
    );

    let batch = Command::SetFilePriorities {
        id,
        files: vec![
            (FileIndex(0), FilePriority::Skip),
            (FileIndex(1), FilePriority::Low),
            (FileIndex(2), FilePriority::Normal),
            (FileIndex(u64::MAX), FilePriority::High),
        ],
    };
    round_trip(&batch);
    assert_eq!(
        serde_json::to_value(batch).unwrap(),
        json!({"set_file_priorities": {"id": u64::MAX.to_string(), "files": [
            ["0", "skip"], ["1", "low"], ["2", "normal"], [u64::MAX.to_string(), "high"]
        ]}})
    );
    round_trip(&Command::SetFilePriorities { id, files: vec![] });
}

#[test]
fn detail_rows_and_result_round_trip() {
    let flags = PeerFlags {
        am_interested: true,
        peer_choking: true,
        seed: true,
        optimistic: true,
        endgame: true,
        upload_only: true,
        holepunched: true,
        ..PeerFlags::default()
    };
    round_trip(&flags);
    let peers = vec![
        PeerSnapshot {
            addr: "[2001:db8::1]:65535".parse().unwrap(),
            client: Some("Minta kliens α".into()),
            flags,
            up_rate: u64::MAX,
            down_rate: 0,
            progress: Some(Progress::COMPLETE),
            transport: PeerTransport::Utp,
            encrypted: true,
            source: PeerSource::Holepunch,
        },
        PeerSnapshot {
            addr: "192.0.2.1:1".parse().unwrap(),
            client: None,
            flags: PeerFlags::default(),
            up_rate: 0,
            down_rate: u64::MAX,
            progress: None,
            transport: PeerTransport::Tcp,
            encrypted: false,
            source: PeerSource::Tracker,
        },
    ];
    let trackers = vec![
        TrackerSnapshot {
            url: "udp://tracker.example:80/announce".into(),
            tier: u32::MAX,
            status: TrackerStatus::Error,
            last_error: Some("announce timed out".into()),
            seeders: Some(u32::MAX),
            leechers: Some(0),
            downloaded: Some(u32::MAX),
            next_announce_secs: Some(0),
            last_announce_secs: Some(u64::MAX),
        },
        TrackerSnapshot {
            url: "https://tracker.example/announce".into(),
            tier: 0,
            status: TrackerStatus::NotContacted,
            last_error: None,
            seeders: None,
            leechers: None,
            downloaded: None,
            next_announce_secs: None,
            last_announce_secs: None,
        },
    ];
    let files = vec![
        FileSnapshot {
            index: FileIndex(u64::MAX),
            path: "példa/minta.bin".into(),
            size: u64::MAX,
            downloaded: 1,
            progress: Progress::ZERO,
            priority: FilePriority::Skip,
            flag: Some(ContentReason::ProgramInMedia),
        },
        FileSnapshot {
            index: FileIndex(0),
            path: "empty.txt".into(),
            size: 0,
            downloaded: 0,
            progress: Progress::COMPLETE,
            priority: FilePriority::Normal,
            flag: None,
        },
    ];
    for peer in &peers {
        round_trip(peer);
    }
    for tracker in &trackers {
        round_trip(tracker);
    }
    for file in &files {
        round_trip(file);
    }

    let detail = TorrentDetail {
        id: TorrentId(u64::MAX),
        limits: Limits {
            upload: Some(0),
            download: Some(2048),
        },
        seeding_goals: SeedingGoalsView {
            source: SeedingGoalsSource::Custom,
            ratio_milli: Some(1234),
            seed_time_secs: None,
            action_on_reach: SeedingGoalAction::Pause,
        },
        symlinks: SymlinkCounts {
            created: 1,
            skipped: 2,
            errors: 3,
        },
        content_warning: Some(ContentWarning {
            media: true,
            risk: ContentRisk::Danger,
            flagged_files: 1,
            reasons: vec![ContentReason::ProgramInMedia],
            samples: vec![FlaggedFile {
                index: FileIndex(u64::MAX),
                reason: ContentReason::ProgramInMedia,
                risk: ContentRisk::Danger,
                path: "movie.exe".into(),
            }],
        }),
        peers,
        trackers,
        files,
        pieces: Some(PieceMap {
            piece_count: 5,
            packed: vec![0b1110_0100, 0b0000_0010],
        }),
        rate_history: Some(RateHistory {
            sampled_through: 10,
            one_second: vec![RateSample {
                download: 30,
                upload: 70,
            }],
            ten_seconds: vec![RateSample {
                download: 3,
                upload: 7,
            }],
        }),
    };
    round_trip(&detail);
    let json = serde_json::to_value(&detail).unwrap();
    assert_eq!(
        json["content_warning"],
        json!({
            "risk": "danger",
            "flagged_files": 1,
            "media": true,
            "reasons": ["program_in_media"],
            "samples": [{
                "index": u64::MAX.to_string(),
                "reason": "program_in_media",
                "risk": "danger",
                "path": "movie.exe"
            }]
        })
    );
    assert_eq!(json["files"][0]["flag"], "program_in_media");
    assert!(json["files"][1].get("flag").is_none());
    assert_eq!(json["pieces"], json!({"piece_count": 5, "packed": "5AI="}));
    assert_eq!(
        json["rate_history"]["ten_seconds"],
        json!([{"download": 3, "upload": 7}])
    );
    round_trip(&CommandOutcome::RateHistory(
        detail.rate_history.clone().unwrap(),
    ));
    let result: CommandResult = Ok(CommandOutcome::TorrentDetail(detail));
    round_trip(&result);
    assert_eq!(
        serde_json::to_value(&result).unwrap()["Ok"]["torrent_detail"]["id"],
        u64::MAX.to_string()
    );
    let empty = TorrentDetail {
        id: TorrentId(0),
        limits: Limits::default(),
        seeding_goals: SeedingGoalsView::default(),
        symlinks: SymlinkCounts::default(),
        content_warning: None,
        peers: vec![],
        trackers: vec![],
        files: vec![],
        pieces: None,
        rate_history: None,
    };
    assert_eq!(
        serde_json::from_value::<TorrentDetail>(json!({"id": "0"})).unwrap(),
        empty
    );
    round_trip(&empty);
    let empty_json = serde_json::to_value(&empty).unwrap();
    assert!(empty_json.get("content_warning").is_none());
    assert!(empty_json.get("pieces").is_none());
    assert!(empty_json.get("rate_history").is_none());
    assert_eq!(
        serde_json::from_value::<TorrentDetail>(json!({"id": "0", "peers": []})).unwrap(),
        empty
    );
}

#[test]
fn suspicious_content_alert_and_risks_round_trip() {
    let alert = Alert::SuspiciousContent {
        id: TorrentId(42),
        risk: ContentRisk::Caution,
    };
    round_trip(&alert);
    assert_eq!(
        serde_json::to_value(alert).unwrap(),
        json!({"suspicious_content": {"id": "42", "risk": "caution"}})
    );
    round_trip(&ContentRisk::None);
    assert!(ContentRisk::None < ContentRisk::Caution);
    assert!(ContentRisk::Caution < ContentRisk::Danger);
}

#[test]
fn piece_map_rejects_malformed_packing() {
    for (count, packed) in [
        (1, ""),
        (5, "AA=="),
        (1, "AAA="),
        (0, "AA=="),
        (1, "AA"),
        (1, "BA=="),
        (u32::MAX, ""),
    ] {
        let json = json!({"piece_count": count, "packed": packed});
        assert!(
            serde_json::from_value::<PieceMap>(json.clone()).is_err(),
            "{json}"
        );
    }

    round_trip(&PieceMap {
        piece_count: 0,
        packed: vec![],
    });
    round_trip(&PieceMap {
        piece_count: 1,
        packed: vec![3],
    });
}

#[test]
fn piece_map_enforces_the_packed_size_limit() {
    const MAX_BYTES: usize = 512 * 1024;
    const MAX_PIECES: u32 = 2_097_152;

    round_trip(&PieceMap {
        piece_count: MAX_PIECES,
        packed: vec![0; MAX_BYTES],
    });
    for (count, len) in [
        (MAX_PIECES + 1, MAX_BYTES + 1),
        (MAX_PIECES, MAX_BYTES + 1),
        (1, MAX_BYTES + 2),
    ] {
        let json = serde_json::to_value(PieceMap {
            piece_count: count,
            packed: vec![0; len],
        })
        .unwrap();
        assert!(serde_json::from_value::<PieceMap>(json).is_err());
    }
}

#[test]
fn limits_deserialize_with_missing_fields_defaulted() {
    assert_eq!(
        serde_json::from_value::<Limits>(json!({})).unwrap(),
        Limits::default()
    );
    assert_eq!(
        serde_json::from_value::<Limits>(json!({"upload": 5})).unwrap(),
        Limits {
            upload: Some(5),
            download: None,
        }
    );
}

#[test]
fn peer_sources_and_tracker_statuses_round_trip() {
    for (source, wire) in [
        (PeerSource::Tracker, "tracker"),
        (PeerSource::Dht, "dht"),
        (PeerSource::Pex, "pex"),
        (PeerSource::Lsd, "lsd"),
        (PeerSource::Incoming, "incoming"),
        (PeerSource::Manual, "manual"),
        (PeerSource::Holepunch, "holepunch"),
    ] {
        round_trip(&source);
        assert_eq!(serde_json::to_value(source).unwrap(), json!(wire));
    }
    for (status, wire) in [
        (TrackerStatus::NotContacted, "not_contacted"),
        (TrackerStatus::Updating, "updating"),
        (TrackerStatus::Working, "working"),
        (TrackerStatus::Error, "error"),
        (TrackerStatus::Disabled, "disabled"),
    ] {
        round_trip(&status);
        assert_eq!(serde_json::to_value(status).unwrap(), json!(wire));
    }
}

#[test]
fn legacy_peer_rows_and_single_file_priority_deserialize() {
    let peer: PeerRow = serde_json::from_value(json!({
        "addr": "192.0.2.1:6881",
        "flags": {"incoming": true, "peer_choking": false, "peer_interested": false,
                  "am_choking": true, "am_interested": false, "snubbed": false},
        "download_rate": 0, "upload_rate": 1, "transport": "tcp", "encryption": "plaintext",
        "client": null, "progress": 0
    }))
    .unwrap();
    assert_eq!(
        peer.flags,
        PeerFlags {
            incoming: true,
            am_choking: true,
            ..PeerFlags::default()
        }
    );
    assert_eq!(peer.progress, Some(Progress::ZERO));

    let legacy = json!({"set_file_priority": {"id": "42", "file_index": "0", "priority": "high"}});
    let command: Command = serde_json::from_value(legacy.clone()).unwrap();
    assert_eq!(
        command,
        Command::SetFilePriority {
            id: TorrentId(42),
            file_index: FileIndex(0),
            priority: FilePriority::High,
        }
    );
    assert_eq!(serde_json::to_value(command).unwrap(), legacy);
}

#[test]
fn snapshots_and_full_width_ids_round_trip() {
    let id = TorrentId(u64::MAX);
    let mut row = TorrentRow::new(
        id,
        "árvíztűrő".into(),
        "downloads".into(),
        TorrentState::Moving,
    );
    row.auto_managed = true;
    row.sequential = true;
    row.queue_position = Some(u32::MAX);
    row.info_hash = "0123456789abcdef0123456789abcdef01234567".into();
    row.total_uploaded = u64::MAX;
    row.total_downloaded = u64::MAX - 1;
    row.active_secs = 120;
    row.seeding_secs = 60;
    row.added_at = Some(1_700_000_000);
    row.completed_at = Some(-1);
    row.labels = vec!["tv".into(), "Ünï".into()];
    let snapshot = Snapshot {
        version: u64::MAX,
        torrents: BTreeMap::from([(id, TorrentSnapshot::new(row))]),
        ..Snapshot::default()
    };

    let wire = serde_json::to_value(&snapshot).expect("serializable snapshot");
    assert_eq!(wire["version"], u64::MAX.to_string());
    assert_eq!(
        wire["torrents"][u64::MAX.to_string()]["row"]["id"],
        u64::MAX.to_string()
    );
    assert_eq!(
        wire["torrents"][u64::MAX.to_string()]["row"]["state"],
        "moving"
    );
    round_trip(&snapshot);
    assert!(serde_json::from_value::<TorrentId>(json!("01")).is_err());
    assert!(serde_json::from_value::<TorrentId>(json!("18446744073709551616")).is_err());
    assert!(serde_json::from_value::<Progress>(json!(1_000_001)).is_err());
}

#[test]
fn legacy_snapshot_defaults_torrent_controls() {
    let snapshot: Snapshot = serde_json::from_value(json!({
        "version": "1",
        "session": Snapshot::default().session,
        "torrents": {
            "42": {
                "row": {
                    "id": "42", "name": "example", "save_path": "downloads", "state": "paused",
                    "progress": 0, "download_rate": 0, "upload_rate": 0, "downloaded": 0,
                    "uploaded": 0, "peers": 0, "seeds": 0, "pieces_have": 0,
                    "pieces_total": 0, "verified_bytes": 0, "total_bytes": 0
                },
                "peers": {}, "files": {}
            }
        }
    }))
    .unwrap();
    let row = &snapshot.torrents[&TorrentId(42)].row;
    assert!(!row.auto_managed);
    assert!(!row.awaiting_file_selection);
    assert!(!row.sequential);
    assert_eq!(row.queue_position, None);
    assert!(row.info_hash.is_empty());
    assert_eq!((row.total_uploaded, row.total_downloaded), (0, 0));
    assert_eq!((row.active_secs, row.seeding_secs), (0, 0));
    assert_eq!((row.added_at, row.completed_at), (None, None));
    assert!(row.labels.is_empty());
}

#[test]
fn alert_fifo_drops_new_alerts_when_full() {
    let first = Alert::TorrentFinished { id: TorrentId(1) };
    let second = Alert::TorrentRemoved { id: TorrentId(1) };
    let mut queue = AlertQueue::with_capacity(2);
    assert!(queue.push(first));
    assert!(queue.push(second));
    assert!(!queue.push(first));
    assert_eq!(queue.len(), 2);
    assert_eq!(queue.dropped(), 1);
    round_trip(&queue);
    assert_eq!(queue.pop(), Some(first));
    assert_eq!(queue.pop(), Some(second));
    assert_eq!(queue.pop(), None);
    assert!(queue.is_empty());
    assert_eq!(queue.dropped(), 1);
}

#[test]
fn alert_queue_default_capacity_and_drop_counter_saturation() {
    let alert = Alert::SessionError {
        code: CommandErrorCode::Io,
    };
    let mut queue = AlertQueue::default();
    for _ in 0..DEFAULT_ALERT_CAPACITY {
        assert!(queue.push(alert));
    }
    assert_eq!(queue.len(), 2_000);
    assert!(!queue.push(alert));
    assert_eq!(queue.dropped(), 1);

    let mut saturated: AlertQueue = serde_json::from_value(json!({
        "capacity": 0, "dropped": u64::MAX, "alerts": []
    }))
    .expect("valid zero-capacity queue");
    assert!(!saturated.push(alert));
    assert_eq!(saturated.dropped(), u64::MAX);
    assert!(
        serde_json::from_value::<AlertQueue>(json!({
            "capacity": 0, "dropped": 0, "alerts": [alert]
        }))
        .is_err()
    );
}

#[test]
fn labels_are_omitted_when_empty_and_default_when_absent() {
    let add = Command::AddMagnet {
        uri: "magnet:?".into(),
        incomplete_path: None,
        save_path: "downloads".into(),
        paused: false,
        preallocation: None,
        select_files_before_download: false,
        file_priorities: Vec::new(),
        labels: Vec::new(),
    };
    let wire = serde_json::to_value(&add).unwrap();
    assert!(wire["add_magnet"].get("labels").is_none());
    let labelled: Command = serde_json::from_value(json!({
        "add_magnet": {"uri": "magnet:?", "save_path": "d", "labels": ["x", "y"]}
    }))
    .unwrap();
    let Command::AddMagnet { labels, .. } = labelled else {
        panic!("expected AddMagnet");
    };
    assert_eq!(labels, ["x", "y"]);
    let set: Command = serde_json::from_value(json!({
        "set_labels": {"id": "7", "labels": ["x"]}
    }))
    .unwrap();
    assert_eq!(
        set,
        Command::SetLabels {
            id: TorrentId(7),
            labels: vec!["x".into()]
        }
    );
}

#[test]
fn held_magnet_selection_commands_round_trip() {
    let id = TorrentId(7);
    let add = Command::AddMagnet {
        uri: "magnet:?xt=urn:btih:0000000000000000000000000000000000000001".into(),
        incomplete_path: None,
        save_path: "downloads".into(),
        paused: true,
        preallocation: None,
        select_files_before_download: true,
        file_priorities: Vec::new(),
        labels: Vec::new(),
    };
    round_trip(&add);
    assert_eq!(
        serde_json::to_value(add).unwrap()["add_magnet"]["select_files_before_download"],
        true
    );
    let confirm = Command::ConfirmFileSelection {
        id,
        files: vec![(FileIndex(2), FilePriority::Skip)],
        paused: false,
    };
    round_trip(&confirm);
    assert_eq!(
        serde_json::to_value(confirm).unwrap(),
        json!({"confirm_file_selection": {"id": "7", "files": [["2", "skip"]], "paused": false}})
    );
    round_trip(&Command::CancelFileSelection { id });
}
