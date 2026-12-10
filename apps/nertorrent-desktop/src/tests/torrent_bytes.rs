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
            selected: 1,
            size: 1,
            folder: None
        }
    );
}

#[test]
fn add_torrent_bytes_ipc_preserves_preview_selection() {
    use serde_json::{Value, json};
    use tauri::ipc::{CallbackFn, InvokeBody};
    use tauri::test::{INVOKE_KEY, get_ipc_response, mock_builder, mock_context, noop_assets};

    let _preview = PREVIEW_TESTS.blocking_lock();
    let dir = tempfile::tempdir().expect("test directory");
    let active = EngineSettings::default();
    let engine = Arc::new(start_engine(&dir.path().join("state"), &active).expect("engine"));
    let context = mock_context(noop_assets());
    let app = mock_builder()
        .manage(AppState {
            engine: Mutex::new(EngineSlot {
                engine: Some(Arc::clone(&engine)),
                generation: 0,
            }),
            active: Mutex::new(active),
            settings: Arc::new(SettingsStore::new(
                dir.path().join("settings.json"),
                Ok(settings::SavedSettings::default()),
            )),
            remote: RemoteServer::default(),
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
            add_torrent_bytes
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
        "savePath": dir.path(),
        "paused": true,
        "previewInfoHash": "0000000000000000000000000000000000000000",
        "skipDefault": { "infoHash": preview["info_hash"], "exceptions": [["1", "high"]] },
    });
    let error = invoke("add_torrent_bytes", args.clone()).expect_err("reject a stale preview");
    assert!(
        error
            .as_str()
            .is_some_and(|message| message.contains("metadata changed"))
    );
    assert!(engine.snapshot().torrents.is_empty());

    args["previewInfoHash"] = preview["info_hash"].clone();
    assert_eq!(
        invoke("add_torrent_bytes", args).expect("add the selected file"),
        Value::Null
    );
    tauri::async_runtime::block_on(async {
        let snapshot = engine.snapshot();
        let (&id, torrent) = snapshot.torrents.iter().next().expect("added torrent");
        assert_eq!(torrent.row.name, "from-link");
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
