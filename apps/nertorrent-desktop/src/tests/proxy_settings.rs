use super::*;

const PASSWORD: &str = "sentinel-pw-7f3a";

#[test]
fn get_settings_redacts_proxy_password() {
    use serde_json::{Value, json};
    use tauri::ipc::{CallbackFn, InvokeBody};
    use tauri::test::{INVOKE_KEY, get_ipc_response, mock_builder, mock_context, noop_assets};

    let dir = tempfile::tempdir().expect("test directory");
    let mut saved = settings::SavedSettings::default();
    saved.app.engine.proxy = nt_engine::ProxySettings {
        kind: nt_engine::ProxyKind::Http,
        host: "proxy.example".into(),
        port: 8080,
        username: Some("alice".into()),
        password: Some(PASSWORD.into()),
        ..nt_engine::ProxySettings::default()
    };
    let path = dir.path().join("settings.json");
    let context = mock_context(noop_assets());
    let app = mock_builder()
        .manage(AppState {
            engine: Mutex::new(EngineSlot {
                engine: None,
                generation: 0,
            }),
            active: Mutex::new(EngineSettings::default()),
            settings: Arc::new(SettingsStore::new(path.clone(), Ok(saved))),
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
        .invoke_handler(tauri::generate_handler![get_settings, set_settings])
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

    let reply = invoke("get_settings", json!({})).expect("get settings");
    assert!(!reply.to_string().contains(PASSWORD), "{reply}");
    let proxy = &reply["engine"]["proxy"];
    assert_eq!(proxy["password_set"], true);
    assert_eq!(proxy["host"], "proxy.example");
    assert!(proxy.get("password").is_none());
    // Other settings still come through.
    assert!(reply["engine"]["listen_port"].is_number());
    assert!(reply["network_interface_supported"].is_boolean());
    assert!(reply["player_path"].is_null());

    // The UI sends the redacted view back with its draft; the stored password survives, and a
    // `proxyUpdate` changes only what it names.
    let mut draft = reply.clone();
    draft["player_path"] = json!("/a/player/from/generic/ipc");
    draft["engine"]["listen_port"] = json!(51413);
    let saved = invoke(
        "set_settings",
        json!({
            "baseline": reply,
            "settings": draft,
            "proxyUpdate": {"peers": false},
        }),
    )
    .expect("set settings");
    assert_eq!(saved["restart"], true);
    let stored = settings::load(&path).expect("saved settings");
    assert_eq!(stored.app.engine.listen_port, 51413);
    assert!(!stored.app.engine.proxy.peers);
    assert_eq!(stored.app.engine.proxy.password.as_deref(), Some(PASSWORD));
    assert!(stored.player_path.is_none());
    let error = invoke(
        "set_settings",
        json!({
            "baseline": stored.app,
            "settings": settings::load(&path).expect("saved settings").app,
            "proxyUpdate": {"port": 9},
        }),
    )
    .expect_err("a saved password cannot follow a new port");
    assert!(!error.to_string().contains(PASSWORD));
}
