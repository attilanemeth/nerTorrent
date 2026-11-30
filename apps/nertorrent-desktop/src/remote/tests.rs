use nt_engine::{EngineConfig, EngineSettings};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::time::{Duration, timeout};

use super::*;
use crate::settings;

fn update_json() -> Value {
    json!({
        "enabled": true, "port": 9092, "allowLan": false, "username": "admin",
        "allowedDirs": [],
    })
}

fn update(value: Value) -> RemoteAccessUpdate {
    serde_json::from_value(value).unwrap()
}

#[test]
fn validates_password_and_keeps_it_when_omitted_or_null() {
    let default = RemoteAccessSettings::default();
    assert!(update(update_json()).apply(&default).is_err());
    let mut input = update_json();
    input["password"] = json!("");
    assert!(update(input.clone()).apply(&default).is_err());

    input["password"] = json!("secret");
    for name in ["", "a:b", "a\nb"] {
        let mut bad = input.clone();
        bad["username"] = json!(name);
        assert!(update(bad).apply(&default).is_err(), "{name:?}");
    }
    let config = update(input.clone()).apply(&default).unwrap();
    assert!(config.password.as_ref().unwrap().verify(b"secret"));
    assert_eq!(update(update_json()).apply(&config).unwrap(), config);
    input["password"] = Value::Null;
    assert_eq!(update(input.clone()).apply(&config).unwrap(), config);
    input["enabled"] = json!(false);
    input["password"] = json!("");
    assert!(
        update(input.clone())
            .apply(&config)
            .unwrap()
            .password
            .is_none()
    );
    input["passwordSet"] = json!(true);
    assert!(serde_json::from_value::<RemoteAccessUpdate>(input).is_err());
}

#[test]
fn only_changes_to_listener_configuration_trigger_restart() {
    let config = RemoteAccessSettings::default();
    let mut next = config.clone();
    next.allowed_dirs = vec![std::env::temp_dir()];
    assert!(!config.listener_changed(&next));
    for changed in [
        RemoteAccessSettings {
            enabled: true,
            ..config.clone()
        },
        RemoteAccessSettings {
            port: 9093,
            ..config.clone()
        },
        RemoteAccessSettings {
            allow_lan: true,
            ..config.clone()
        },
        RemoteAccessSettings {
            username: "another-user".into(),
            ..config.clone()
        },
        RemoteAccessSettings {
            password: Some(PasswordHash::new("secret").unwrap()),
            ..config.clone()
        },
    ] {
        assert!(config.listener_changed(&changed));
    }
}

#[test]
fn session_settings_use_web_units_and_preserve_native_precision() {
    let dir = tempfile::tempdir().unwrap();
    let mut settings = SavedSettings::default();
    settings.app.download_dir = dir.path().to_owned();
    settings.app.limits.download_kib = Some(1000);
    settings.app.limits.upload_kib = Some(0);
    settings.app.seeding.ratio_milli = Some(1250);
    settings.app.seeding.seed_time_secs = Some(251);

    let web = session_settings(&settings);
    assert_eq!(web.speed_limit_down, Some(1024));
    assert_eq!(web.speed_limit_up, Some(0));
    assert_eq!(web.speed_limit_up_enabled, Some(true));
    assert_eq!(web.seed_ratio_limit, Some(1.25));
    assert_eq!(web.idle_seeding_limit, Some(4));
    assert_eq!(web.allowed_dirs, Some(vec![dir.path().to_owned()]));
    update_session(&mut settings, web).unwrap();
    assert_eq!(settings.app.limits.download_kib, Some(1000));
    assert_eq!(settings.app.seeding.seed_time_secs, Some(251));

    update_session(
        &mut settings,
        SessionSettings {
            speed_limit_up_enabled: Some(false),
            speed_limit_down: Some(512),
            seed_ratio_limit: Some(1.5),
            idle_seeding_limit: Some(8),
            download_queue_size: Some(0),
            seed_queue_enabled: Some(false),
            allowed_dirs: Some(vec![dir.path().join("ignored")]),
            ..SessionSettings::default()
        },
    )
    .unwrap();
    assert_eq!(settings.app.limits.download_kib, Some(500));
    assert_eq!(settings.app.limits.upload_kib, None);
    assert_eq!(settings.app.seeding.ratio_milli, Some(1500));
    assert_eq!(settings.app.seeding.seed_time_secs, Some(480));
    assert_eq!(settings.app.queue.active_downloads, 0);
    assert_eq!(settings.app.queue.active_seeds, u32::MAX);
    assert_eq!(session_settings(&settings).seed_queue_enabled, Some(false));
    assert!(settings.remote_access.allowed_dirs.is_empty());
}

fn offline_engine(dir: &Path) -> Arc<Engine> {
    Arc::new(
        Engine::start(EngineConfig {
            state_dir: dir.join("state"),
            settings: EngineSettings {
                listen_port: 0,
                enable_dht: false,
                enable_lsd: false,
                enable_portmap: false,
                enable_trackers: false,
                worker_threads: Some(2),
                ..EngineSettings::default()
            },
        })
        .unwrap(),
    )
}

async fn info(port: u16, path: &str, auth: &str) -> String {
    timeout(Duration::from_secs(10), async {
        let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
            .await
            .unwrap();
        stream.write_all(format!(
            "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n{auth}\r\n"
        ).as_bytes()).await.unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        response
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn starts_reports_bind_failure_restarts_and_releases_ports() {
    let dir = tempfile::tempdir().unwrap();
    let engine = offline_engine(dir.path());
    let mut input = update_json();
    input["password"] = json!("secret");
    let mut config = update(input)
        .apply(&RemoteAccessSettings::default())
        .unwrap();
    config.port = 0;
    let settings = Arc::new(SettingsStore::new(
        dir.path().join("settings.json"),
        SavedSettings::default(),
    ));
    let (toasts, _) = broadcast::channel(TOAST_CAPACITY);
    let server = RemoteServer::default();
    let restart = |config: RemoteAccessSettings| {
        let (engine, settings, toasts) =
            (Arc::clone(&engine), Arc::clone(&settings), toasts.clone());
        let server = &server;
        async move { server.restart(&config, Ok(engine), settings, toasts).await }
    };
    restart(config.clone()).await;
    let status = server.status(&config).await;
    assert!(status.running);
    assert!(status.error.is_none());
    let first_port = active_port(&lock(&server.runtime)).unwrap();
    let status = serde_json::to_value(status).unwrap();
    assert_eq!(
        status,
        json!({
            "enabled": true, "port": 0, "allowLan": false, "username": "admin",
            "passwordSet": true, "allowedDirs": [], "running": true,
            "urls": [format!("http://127.0.0.1:{first_port}/")], "error": null
        })
    );
    let response = info(first_port, "/api/v1/info", "").await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.contains("\"auth_required\":true"));
    let response = info(
        first_port,
        "/api/v1/info",
        "Authorization: Basic YWRtaW46c2VjcmV0\r\n",
    )
    .await;
    assert!(response.contains("\"logged_in\":true"), "{response}");
    assert!(
        info(first_port, "/not-owned", "")
            .await
            .starts_with("HTTP/1.1 404")
    );

    let taken = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let other_port = taken.local_addr().unwrap().port();
    config.port = other_port;
    assert_ne!(first_port, other_port);
    restart(config.clone()).await;
    let status = server.status(&config).await;
    assert!(!status.running);
    assert!(status.error.unwrap().contains("Cannot listen"));
    assert!(
        TcpListener::bind((Ipv4Addr::LOCALHOST, first_port))
            .await
            .is_ok()
    );
    drop(taken);

    restart(config.clone()).await;
    assert_eq!(active_port(&lock(&server.runtime)).unwrap(), other_port);
    assert!(
        info(other_port, "/api/v1/info", "")
            .await
            .starts_with("HTTP/1.1 200")
    );
    server.stop().await;
    assert!(!server.status(&config).await.running);
    assert!(
        TcpListener::bind((Ipv4Addr::LOCALHOST, other_port))
            .await
            .is_ok()
    );
    engine.shutdown().await;
}

#[tokio::test]
async fn host_checks_paths_and_persists_live_updates() {
    let dir = tempfile::tempdir().unwrap();
    let engine = offline_engine(dir.path());
    let path = dir.path().join("settings.json");
    let mut initial = SavedSettings::default();
    initial.app.download_dir = dir.path().join("downloads");
    let download_dir = initial.app.download_dir.join("subdir");
    let store = Arc::new(SettingsStore::new(path.clone(), initial));
    let host = DesktopHost {
        engine: Arc::clone(&engine),
        settings: store,
    };
    assert!(host.check_save_path(dir.path()).is_err());
    assert_eq!(
        host.check_save_path(&download_dir).unwrap().path,
        download_dir
    );
    host.set_session_settings(SessionSettings {
        download_dir: Some(download_dir.clone()),
        speed_limit_down_enabled: Some(true),
        speed_limit_down: Some(1024),
        idle_seeding_limit_enabled: Some(true),
        idle_seeding_limit: Some(7),
        ..SessionSettings::default()
    })
    .await
    .unwrap();
    assert!(download_dir.is_dir());
    let saved = settings::load(&path);
    assert_eq!(saved.app.download_dir, download_dir);
    assert_eq!(saved.app.limits.download_kib, Some(1000));
    assert_eq!(saved.app.seeding.seed_time_secs, Some(420));
    assert_eq!(
        host.get_session_settings().allowed_dirs,
        Some(vec![download_dir])
    );
    engine.shutdown().await;
}

#[tokio::test]
async fn desktop_settings_save_preserves_web_edits_made_while_the_sheet_was_open() {
    let dir = tempfile::tempdir().unwrap();
    let engine = offline_engine(dir.path());
    let path = dir.path().join("settings.json");
    let mut initial = SavedSettings::default();
    initial.app.download_dir = dir.path().join("downloads");
    let download_dir = initial.app.download_dir.join("remote");
    let store = Arc::new(SettingsStore::new(path.clone(), initial));
    let host = DesktopHost {
        engine: Arc::clone(&engine),
        settings: Arc::clone(&store),
    };

    let baseline = store.app();
    let mut draft = baseline.clone();
    draft.start_paused = true;
    draft.limits.upload_kib = Some(123);
    draft.queue.active_checking = 4;
    draft.seeding.ratio_milli = Some(1900);
    host.set_session_settings(SessionSettings {
        download_dir: Some(download_dir.clone()),
        speed_limit_down: Some(1024),
        speed_limit_down_enabled: Some(true),
        download_queue_size: Some(8),
        idle_seeding_limit: Some(7),
        idle_seeding_limit_enabled: Some(true),
        ..SessionSettings::default()
    })
    .await
    .unwrap();

    assert_eq!(
        store
            .update_app(|| Some(Arc::clone(&engine)), baseline, draft)
            .await
            .unwrap(),
        None
    );
    let saved = crate::settings::load(&path).app;
    assert!(saved.start_paused);
    assert_eq!(saved.download_dir, download_dir);
    assert_eq!(saved.limits.download_kib, Some(1000));
    assert_eq!(saved.limits.upload_kib, Some(123));
    assert_eq!(saved.queue.active_downloads, 8);
    assert_eq!(saved.queue.active_checking, 4);
    assert_eq!(saved.seeding.seed_time_secs, Some(420));
    assert_eq!(saved.seeding.ratio_milli, Some(1900));
    engine.shutdown().await;
}

#[test]
fn desktop_draft_merges_individual_fields_into_current_web_settings() {
    let dir = tempfile::tempdir().unwrap();
    let mut current = SavedSettings::default();
    current.app.download_dir = dir.path().into();
    let baseline = current.app.clone();
    let mut draft = baseline.clone();
    draft.seeding.ratio_milli = Some(1800);
    let remote_folder = dir.path().join("remote");
    update_session(
        &mut current,
        SessionSettings {
            download_dir: Some(remote_folder.clone()),
            speed_limit_down: Some(1024),
            speed_limit_down_enabled: Some(true),
            download_queue_size: Some(8),
            idle_seeding_limit: Some(7),
            idle_seeding_limit_enabled: Some(true),
            ..SessionSettings::default()
        },
    )
    .unwrap();

    current.app.apply_edits(&baseline, draft);
    assert_eq!(current.app.download_dir, remote_folder);
    assert_eq!(current.app.limits.download_kib, Some(1000));
    assert_eq!(current.app.queue.active_downloads, 8);
    assert_eq!(current.app.seeding.seed_time_secs, Some(420));
    assert_eq!(current.app.seeding.ratio_milli, Some(1800));
}
