use super::*;

#[tokio::test]
async fn bytes_preview_rejects_bad_base64_and_previews_metainfo() {
    let _preview = PREVIEW_TESTS.lock().await;
    assert_eq!(
        preview_torrent_bytes("***".into(), None)
            .await
            .expect_err("reject invalid base64"),
        "Invalid base64 torrent metainfo."
    );
    let metainfo = STANDARD.encode(preview_fixture::many_files("from-link", 2, "", false));
    let ntops::TorrentPreviewReply::Page(preview) =
        preview_torrent_bytes(metainfo.clone(), Some(ntops::PreviewPageArgs::default()))
            .await
            .expect("preview bytes")
    else {
        panic!("expected a preview page");
    };
    assert_eq!(preview.name, "from-link");
    assert_eq!(preview.files_total, 2);
    let rules = ntops::PreviewSelectionRules {
        info_hash: preview.info_hash,
        default_wanted: false,
        danger_selection: None,
        include_flagged: false,
        edits: vec![ntops::PreviewSelectionEdit {
            index: FileIndex(1),
            folder_depth: None,
            wanted: Some(true),
            priority: Some(FilePriority::High),
        }],
    };
    assert_eq!(
        torrent_selection_summary_bytes(metainfo, rules, None)
            .await
            .expect("summarize the selected file"),
        ntops::PreviewSelectionSummary {
            flagged_selected: None,
            selected: 1,
            size: 1,
            folder: None
        }
    );
}

#[test]
fn add_ipc_returns_ids_and_duplicate_details_with_preview_selection_and_labels() {
    use serde_json::{Value, json};
    use tauri::ipc::{CallbackFn, InvokeBody};
    use tauri::test::{INVOKE_KEY, get_ipc_response, mock_builder, mock_context, noop_assets};

    let _preview = PREVIEW_TESTS.blocking_lock();
    let dir = tempfile::tempdir().expect("test directory");
    let target = dir.path().join("from-link");
    let mut saved = settings::SavedSettings::default();
    saved.app.download_dir = dir.path().to_path_buf();
    saved.app.engine.listen_port = 0;
    saved.app.engine.enable_trackers = false;
    saved.app.engine.enable_dht = false;
    saved.app.engine.enable_lsd = false;
    saved.app.engine.enable_portmap = false;
    saved.app.engine.proxy = nt_engine::ProxySettings {
        kind: nt_engine::ProxyKind::Socks5,
        host: "127.0.0.1".into(),
        port: 1,
        force_proxy: true,
        ..nt_engine::ProxySettings::default()
    };
    saved.app.label_definitions = vec![ntops::LabelDefinition {
        name: "Link".into(),
        download_dir: Some(target.clone()),
    }];
    let engine = Arc::new(
        start_engine(
            &dir.path().join("state"),
            &saved.app,
            Default::default(),
            ntops::magnet_selection_policy(|| true),
        )
        .expect("engine"),
    );
    let context = mock_context(noop_assets());
    let app = mock_builder()
        .manage(AppState {
            engine: Mutex::new(EngineSlot {
                engine: Some(Arc::clone(&engine)),
                generation: 0,
            }),
            active: Mutex::new(saved.app.engine.clone()),
            settings: Arc::new(SettingsStore::new(
                dir.path().join("settings.json"),
                Ok(saved),
            )),
            remote: RemoteServer::default(),
            playback: tauri::async_runtime::block_on(async {
                playback::PlaybackService::new(None, |_| {})
            }),
            removal_toasts: broadcast::channel(remote::TOAST_CAPACITY).0,
            startup_error: Mutex::new(None),
            pending: Mutex::new(Vec::new()),
            create_cancel: Mutex::new(None),
            log_file: None,
            #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
            updates: updates::Updates::new(context.config()),
        })
        .invoke_handler(tauri::generate_handler![
            preview_torrent_bytes,
            add_torrent_bytes,
            add_magnet_for_selection,
        ])
        .build(context)
        .expect("mock desktop app");
    let window = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
        .build()
        .expect("mock window");
    let invoke = |cmd: &str, body| {
        let url = if cfg!(target_os = "windows") {
            "http://tauri.localhost"
        } else {
            "tauri://localhost"
        };
        get_ipc_response(
            &window,
            tauri::webview::InvokeRequest {
                cmd: cmd.into(),
                callback: CallbackFn(0),
                error: CallbackFn(1),
                url: url.parse().expect("IPC origin"),
                body: InvokeBody::Json(body),
                headers: Default::default(),
                invoke_key: INVOKE_KEY.into(),
            },
        )
        .map(|body| body.deserialize::<Value>().expect("JSON response"))
    };

    let metainfo = STANDARD.encode(preview_fixture::many_files("from-link", 2, "", false));
    let preview = invoke(
        "preview_torrent_bytes",
        json!({"metainfo": metainfo, "page": {}}),
    )
    .expect("preview through IPC");
    let mut args = json!({
        "metainfo": metainfo,
        "labels": ["link"],
        "paused": true,
        "previewInfoHash": "0000000000000000000000000000000000000000",
        "skipDefault": { "infoHash": preview["info_hash"], "exceptions": [["1", "high"]] },
    });
    let error = invoke("add_torrent_bytes", args.clone()).expect_err("reject a stale preview");
    assert!(
        error["message"]
            .as_str()
            .is_some_and(|message| message.contains("metadata changed"))
    );
    assert!(engine.snapshot().torrents.is_empty());

    args["previewInfoHash"] = preview["info_hash"].clone();
    let added = invoke("add_torrent_bytes", args.clone()).expect("add the selected file");
    let duplicate = json!({
        "message": "torrent already added",
        "code": "duplicate",
        "existing_id": added["id"],
    });
    assert_eq!(invoke("add_torrent_bytes", args).unwrap_err(), duplicate);
    let magnet = |uri: String| json!({"uri": uri, "paused": true, "autoConfirm": true});
    assert_eq!(
        invoke(
            "add_magnet_for_selection",
            magnet(format!(
                "magnet:?xt=urn:btih:{}",
                preview["info_hash"].as_str().unwrap()
            )),
        )
        .unwrap_err(),
        duplicate
    );
    let pending = invoke(
        "add_magnet_for_selection",
        magnet(format!("magnet:?xt=urn:btih:{:040x}", 10)),
    )
    .expect("add a held auto-confirming magnet");
    let saved: Value =
        serde_json::from_slice(&std::fs::read(engine.state_dir().join("torrents.json")).unwrap())
            .unwrap();
    assert!(
        saved["torrents"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["id"] == pending["id"] && entry["auto_confirm"] == true)
    );

    tauri::async_runtime::block_on(async {
        let snapshot = engine.snapshot();
        let id = serde_json::from_value(added["id"].clone()).expect("assigned torrent ID");
        let torrent = &snapshot.torrents[&id];
        assert_eq!(torrent.row.name, "from-link");
        assert_eq!(torrent.row.save_path, target);
        assert_eq!(torrent.row.labels, ["link"]);
        let (detail, _) = engine
            .detail_tables(
                id,
                DetailParts {
                    files: true,
                    ..DetailParts::default()
                },
                2,
            )
            .await
            .expect("read file priorities");
        assert_eq!(
            detail
                .files
                .iter()
                .map(|file| file.priority)
                .collect::<Vec<_>>(),
            [FilePriority::Skip, FilePriority::High]
        );
        engine.shutdown().await;
    });
}
