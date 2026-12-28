use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use super::*;

fn accepts<T: DeserializeOwned>(name: &str, mut args: Value) -> T {
    let args_ok = serde_json::from_value(args.clone())
        .unwrap_or_else(|e| panic!("{name} rejected its IPC payload: {e}"));
    args["unknown"] = json!(true);
    let error = serde_json::from_value::<T>(args)
        .err()
        .unwrap_or_else(|| panic!("{name} accepted an unknown field"));
    assert!(
        error.to_string().contains("unknown field"),
        "{name}: {error}"
    );
    args_ok
}

#[test]
fn file_browser_commands_round_trip() {
    let page = json!({
        "id": "42", "infoHash": "verified", "folder": {"index": "2100", "folderDepth": 2}, "cursor": 123,
    });
    let args = accepts::<GetFileChildrenArgs>("get_file_children", page.clone());
    assert_eq!(args.folder.as_ref().unwrap().index, FileIndex(2100));
    assert_eq!(serde_json::to_value(args).unwrap(), page);
    let status =
        json!({"id": "42", "infoHash": "verified", "indices": ["18446744073709551615", "0"]});
    let args = accepts::<GetFileStatusArgs>("get_file_status", status.clone());
    assert_eq!(args.indices, [FileIndex(u64::MAX), FileIndex(0)]);
    assert_eq!(serde_json::to_value(args).unwrap(), status);
    let edit = json!({
        "id": "42", "infoHash": "verified", "folder": {"index": "2100", "folderDepth": 2}, "priority": "skip",
    });
    let args = accepts::<SetFolderPriorityArgs>("set_folder_priority", edit.clone());
    assert_eq!(args.priority, FilePriority::Skip);
    assert_eq!(serde_json::to_value(args).unwrap(), edit);
}

#[test]
fn desktop_invoke_payloads() {
    // main.js: pull() invokes without arguments. The corresponding JSON object is empty.
    accepts::<SnapshotArgs>("get_snapshot", json!({}));
    // main.js and sheets.js: { id: one.id } and { id: r.id }.
    for name in ["magnet_uri", "get_torrent_settings"] {
        assert_eq!(
            accepts::<TorrentArgs>(name, json!({"id": "42"})).id,
            TorrentId(42)
        );
    }
    // main.js and detail.js: { ids }, { ids: idsOf(...) }, { ids: [this.pane.id] }.
    for name in [
        "pause",
        "resume",
        "recheck",
        "force_reannounce",
        "clear_seeding_goals",
    ] {
        assert_eq!(
            accepts::<TorrentIdsArgs>(name, json!({"ids": ["42"]})).ids,
            [TorrentId(42)]
        );
    }

    let args = accepts::<ReplaceTrackersArgs>(
        "replace_trackers",
        json!({"id": "42", "tiers": [["http://tracker.example/announce"]], "ifCurrent": "18446744073709551615"}),
    );
    assert_eq!(args.id, TorrentId(42));
    assert_eq!(args.tiers, [["http://tracker.example/announce"]]);
    assert_eq!(args.if_current, Some(nt_api::TrackerRevision(u64::MAX)));
    assert!(
        serde_json::from_value::<ReplaceTrackersArgs>(
            json!({"id": "42", "tiers": [], "ifCurrent": []})
        )
        .is_err()
    );

    // detail.js: { id, general: tab !== 'files', parts: PARTS[tab] }.
    for (general, parts, expected) in [
        (true, json!({}), DetailParts::default()),
        (
            false,
            json!({"files": true}),
            DetailParts {
                files: true,
                ..DetailParts::default()
            },
        ),
        (
            true,
            json!({"trackers": true}),
            DetailParts {
                trackers: true,
                ..DetailParts::default()
            },
        ),
        (
            true,
            json!({"peers": true}),
            DetailParts {
                peers: true,
                ..DetailParts::default()
            },
        ),
        (
            false,
            json!({"pieces": true, "rateHistory": true}),
            DetailParts {
                pieces: true,
                rate_history: true,
                ..DetailParts::default()
            },
        ),
    ] {
        let args = accepts::<DetailArgs>(
            "get_detail",
            json!({"id": "42", "general": general, "parts": parts}),
        );
        assert_eq!(args.parts, expected);
    }
    let desktop =
        serde_json::from_value::<DetailParts>(json!({"pieces": true, "rateHistory": true}))
            .expect("desktop detail parts");
    assert!(desktop.pieces && desktop.rate_history);
    accepts::<SessionRateHistoryArgs>("get_session_rate_history", json!({}));

    // sheets.js: { uri: input.value.trim(), savePath: folder.input.value, paused: paused.input.checked }.
    let args = accepts::<AddMagnetArgs>(
        "add_magnet",
        json!({
            "uri": "magnet:?xt=urn:btih:0123456789012345678901234567890123456789",
            "savePath": "/downloads",
            "paused": true
        }),
    );
    assert!(args.preallocation.is_none());
    assert_eq!(args.save_path.to_str(), Some("/downloads"));

    // sheets.js: { ids: rows.map((r) => r.id), deleteFiles: del.input.checked }.
    assert!(
        accepts::<RemoveArgs>("remove", json!({"ids": ["42"], "deleteFiles": true})).delete_files
    );
    // main.js: { id: r.id, savePath: dir }.
    accepts::<MoveStorageArgs>("move_storage", json!({"id": "42", "savePath": "/moved"}));
    // main.js: { ids: idsOf(sel), enabled: checkOf(sel, key) !== true }.
    for name in ["set_sequential", "set_auto_managed"] {
        accepts::<SetEnabledArgs>(name, json!({"ids": ["42"], "enabled": false}));
    }
    // sheets.js: { ids: rows.map((r) => r.id), labels }.
    let args = accepts::<SetLabelsArgs>(
        "set_labels",
        json!({"ids": ["42", "7"], "labels": ["linux", "ISO"]}),
    );
    assert_eq!(args.ids, [TorrentId(42), TorrentId(7)]);
    assert_eq!(args.labels, ["linux", "ISO"]);
    // main.js: { ids: idsOf(list), to }.
    accepts::<QueueMoveArgs>("queue_move", json!({"ids": ["42", "1"], "to": "bottom"}));
    // sheets.js: { ids: rows.map((r) => r.id), setDownload: d.changed, downloadKib: d.kib,
    //             setUpload: u.changed, uploadKib: u.kib }.
    let args = accepts::<SetTorrentLimitsArgs>(
        "set_torrent_limits",
        json!({
            "ids": ["42"], "setDownload": true, "downloadKib": null, "setUpload": false, "uploadKib": 64
        }),
    );
    assert!(args.set_download);
    assert_eq!(args.download_kib, None);
    assert!(!args.set_upload);
    assert_eq!(args.upload_kib, Some(64));
    // sheets.js: { ids, goals: goals.value() }.
    let args = accepts::<SetSeedingGoalsArgs>(
        "set_seeding_goals",
        json!({
            "ids": ["42"], "goals": {"ratio_milli": 1500, "seed_time_secs": null, "action_on_reach": "pause"}
        }),
    );
    assert_eq!(args.goals.ratio_milli, Some(Some(1500)));
    assert_eq!(args.goals.seed_time_secs, Some(None));
    let limits = serde_json::from_value::<SetTorrentLimitsArgs>(json!({
        "ids": ["42"], "setDownload": true, "downloadKib": 64,
    }))
    .expect("an omitted flag leaves that direction unchanged");
    assert!(!limits.set_upload);

    let seeding = serde_json::from_value::<SetSeedingGoalsArgs>(json!({
        "ids": ["42"], "goals": {"ratio_milli": null},
    }))
    .expect("a patch can disable one threshold and omit the other");
    assert_eq!(seeding.goals.ratio_milli, Some(None));
    assert_eq!(seeding.goals.seed_time_secs, None);
    assert_eq!(seeding.goals.action_on_reach, None);

    // detail.js: { id: this.pane.id, files: keys.map((k) => [k, priority]) }.
    accepts::<SetFilePrioritiesArgs>(
        "set_file_priorities",
        json!({"id": "42", "files": [["0", "high"]]}),
    );
}

#[test]
fn binary_operations_use_metainfo_bytes_and_ids() {
    let args = accepts::<AddTorrentFileArgs>(
        "add_torrent_file",
        json!({
            "bytes": [100, 101], "savePath": "/downloads", "paused": false
        }),
    );
    assert_eq!(args.bytes, b"de");
    assert!(args.labels.is_empty());
    assert!(args.path_mappings.is_empty());
    let args = accepts::<AddTorrentFileArgs>(
        "add_torrent_file",
        json!({
            "bytes": [100, 101], "savePath": "/downloads", "paused": true,
            "pathMappings": [["original", "local"]]
        }),
    );
    assert_eq!(args.path_mappings, [("original".into(), "local".into())]);
    for value in [
        json!(null),
        json!("original=local"),
        json!([["original", 1]]),
    ] {
        assert!(
            serde_json::from_value::<AddTorrentFileArgs>(json!({
                "bytes": [100, 101], "savePath": "/downloads", "paused": true,
                "pathMappings": value
            }))
            .is_err()
        );
    }
    accepts::<TorrentArgs>("save_torrent_bytes", json!({"id": "42"}));
}

#[test]
fn nested_command_options_reject_unknown_fields() {
    assert!(
        serde_json::from_value::<DetailArgs>(json!({
            "id": "42", "general": true, "parts": {"tracker": true}
        }))
        .is_err()
    );
    assert!(
        serde_json::from_value::<SetSeedingGoalsArgs>(json!({
            "ids": ["42"], "goals": {"ratioMilli": 1500}
        }))
        .is_err()
    );
}
