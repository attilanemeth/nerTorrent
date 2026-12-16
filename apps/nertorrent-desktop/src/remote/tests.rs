use std::pin::pin;
use std::task::{Context, Poll, Waker};

use nt_api::command::Preallocation;
use nt_engine::{EngineConfig, EngineSettings, ProxyKind, ProxySettings};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::time::{Duration, timeout};

use super::*;
use crate::{drain_services, finish_shutdown, settings};

fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

fn fake_listener(server: &RemoteServer, events: &Arc<Mutex<Vec<&'static str>>>) {
    let (stop, stopped) = oneshot::channel();
    let events = Arc::clone(events);
    let task = tokio::spawn(async move {
        stopped.await.expect("listener stop signal");
        lock(&events).push("remote stopped");
        Ok(())
    });
    lock(&server.runtime).running = Some(Running {
        task,
        stop,
        port: 1,
    });
}

async fn installer_and_exit_share_shutdown(installer_first: bool) {
    let server = RemoteServer::default();
    let edits = Semaphore::new(1);
    let events = Arc::new(Mutex::new(Vec::new()));
    fake_listener(&server, &events);

    let engine = Mutex::new(Some(()));
    let (taken, taking_engine) = oneshot::channel();
    let (release, drain) = oneshot::channel();
    let mut first = pin!(drain_services(&server, &edits, async {
        lock(&engine).take().expect("take engine once");
        taken.send(()).expect("signal engine taken");
        drain.await.expect("release engine drain");
        lock(&events).push("engine drain completed");
    }));
    tokio::select! {
        _ = &mut first => panic!("shutdown finished before the engine drain"),
        result = taking_engine => result.expect("engine taken before completion"),
    }

    let mut second = pin!(async {
        if let Some(operation) = drain_services(&server, &edits, async {
            panic!("second caller must not drain services");
        })
        .await
        {
            finish_shutdown(&server, operation, || panic!("log joined twice"));
        }
        if !installer_first {
            lock(&events).push("installer launched");
        }
    });
    let mut restart = pin!(async {
        let _operation = server.operation().await?;
        lock(&events).push("engine restarted");
        Ok::<(), String>(())
    });
    assert!(poll_once(first.as_mut()).is_pending());
    assert!(poll_once(second.as_mut()).is_pending());
    assert!(poll_once(restart.as_mut()).is_pending());
    assert_eq!(*lock(&events), ["remote stopped"]);
    assert!(lock(&engine).is_none());
    assert_eq!(
        edits.try_acquire().unwrap_err(),
        tokio::sync::TryAcquireError::Closed
    );

    release.send(()).expect("release engine drain");
    let operation = first.await.expect("first caller owns shutdown");
    finish_shutdown(&server, operation, || {
        assert!(poll_once(second.as_mut()).is_pending());
        assert!(poll_once(restart.as_mut()).is_pending());
        lock(&events).push("log joined");
    });
    if installer_first {
        lock(&events).push("installer launched");
    }
    assert!(poll_once(second.as_mut()).is_ready());
    assert!(matches!(poll_once(restart.as_mut()), Poll::Ready(Err(_))));
    assert_eq!(
        *lock(&events),
        [
            "remote stopped",
            "engine drain completed",
            "log joined",
            "installer launched",
        ]
    );
}

#[tokio::test]
async fn installer_finishes_shutdown_before_launch_when_it_arrives_first() {
    installer_and_exit_share_shutdown(true).await;
}

#[tokio::test]
async fn installer_waits_for_exit_to_finish_shutdown_and_rejects_queued_restart() {
    installer_and_exit_share_shutdown(false).await;
}

#[tokio::test]
async fn shutdown_stops_listener_and_log_even_without_an_engine() {
    let server = RemoteServer::default();
    let edits = Semaphore::new(1);
    let events = Arc::new(Mutex::new(Vec::new()));
    fake_listener(&server, &events);

    let operation = drain_services(&server, &edits, async {})
        .await
        .expect("shutdown owns the operation");
    finish_shutdown(&server, operation, || lock(&events).push("log joined"));
    assert_eq!(*lock(&events), ["remote stopped", "log joined"]);
    assert!(!server.is_running());
    assert!(server.operation().await.is_err());
}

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

    let web = session_settings(&settings, false);
    assert_eq!(web.speed_limit_down, Some(1024));
    assert_eq!(web.speed_limit_up, Some(0));
    assert_eq!(web.speed_limit_up_enabled, Some(true));
    assert_eq!(web.seed_ratio_limit, Some(1.25));
    assert_eq!(web.idle_seeding_limit, Some(4));
    assert_eq!(web.allowed_dirs, Some(vec![dir.path().to_owned()]));
    assert_eq!(web.network_interface_editable, Some(true));
    update_session(&mut settings, web).unwrap();
    assert_eq!(settings.app.limits.download_kib, Some(1000));
    assert_eq!(settings.app.seeding.seed_time_secs, Some(251));
    assert!(
        serde_json::to_value(&settings)
            .unwrap()
            .get("implicit_remote_root")
            .is_none()
    );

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
    assert_eq!(
        session_settings(&settings, false).seed_queue_enabled,
        Some(false)
    );
    assert!(settings.remote_access.allowed_dirs.is_empty());
}

#[test]
fn session_settings_never_expose_the_proxy_password_and_apply_proxy_updates() {
    let dir = tempfile::tempdir().unwrap();
    let mut settings = SavedSettings::default();
    settings.app.download_dir = dir.path().to_owned();
    settings.app.engine.proxy = ProxySettings {
        kind: ProxyKind::Socks5,
        host: "proxy.example".into(),
        port: 1080,
        username: Some("alice".into()),
        password: Some("sentinel-pw-7f3a".into()),
        ..ProxySettings::default()
    };
    let view = serde_json::to_value(session_settings(&settings, false)).unwrap();
    assert!(!view.to_string().contains("sentinel-pw-7f3a"));
    assert_eq!(view["proxy"]["password_set"], true);
    assert!(view.get("proxy_update").is_none());

    let change = |json: &str| SessionSettings {
        proxy_update: Some(serde_json::from_str(json).unwrap()),
        ..SessionSettings::default()
    };
    // A read-only `proxy` echoed back by a client changes nothing.
    let mut echo = session_settings(&settings, false);
    echo.proxy_update = None;
    update_session(&mut settings, echo).unwrap();
    assert_eq!(
        settings.app.engine.proxy.password.as_deref(),
        Some("sentinel-pw-7f3a")
    );
    update_session(&mut settings, change(r#"{"web_seeds":false}"#)).unwrap();
    assert!(!settings.app.engine.proxy.web_seeds);
    assert_eq!(
        settings.app.engine.proxy.password.as_deref(),
        Some("sentinel-pw-7f3a")
    );
    let before = settings.clone();
    let error = update_session(&mut settings, change(r#"{"host":"other.example"}"#)).unwrap_err();
    assert!(error.contains("new password"), "{error}");
    assert!(!error.contains("sentinel"));
    assert_eq!(settings, before);
    update_session(
        &mut settings,
        change(r#"{"host":"other.example","password":"fresh"}"#),
    )
    .unwrap();
    assert_eq!(settings.app.engine.proxy.host, "other.example");
    assert_eq!(settings.app.engine.proxy.password.as_deref(), Some("fresh"));
    // The final interface decides: switching the interface in the same update conflicts.
    let mut conflict = change(r#"{}"#);
    conflict.network_interface = Some(nt_engine::NetworkInterface::Interface("wg0".into()));
    let error = update_session(&mut settings, conflict).unwrap_err();
    assert!(error.contains("cannot be combined"), "{error}");
}

fn offline_engine(dir: &Path) -> Arc<Engine> {
    Arc::new(
        Engine::start(EngineConfig {
            state_dir: dir.join("state"),
            settings: EngineSettings {
                // Force-proxy mode disables engine sockets. The empty test session never dials.
                proxy: ProxySettings {
                    kind: ProxyKind::Http,
                    host: "127.0.0.1".into(),
                    port: 1,
                    force_proxy: true,
                    ..ProxySettings::default()
                },
                enable_trackers: false,
                worker_threads: Some(2),
                ..EngineSettings::default()
            },
        })
        .unwrap(),
    )
}

#[tokio::test]
async fn web_add_defaults_follow_committed_desktop_settings() {
    let dir = tempfile::tempdir().unwrap();
    let engine = offline_engine(dir.path());
    let path = dir.path().join("settings.json");
    let mut initial = SavedSettings::default();
    initial.app.start_paused = false;
    initial.app.preallocation = Preallocation::Sparse;
    let store = Arc::new(SettingsStore::new(path.clone(), Ok(initial)));
    let host = DesktopHost {
        playback: PlaybackService::new(Some(0), |_| {}),
        generation: 0,
        suspicious_notifications: Arc::default(),
        engine: Arc::clone(&engine),
        settings: Arc::clone(&store),
    };

    let before = host.get_session_settings();
    let baseline = store.app();
    let mut draft = baseline.clone();
    draft.start_paused = true;
    draft.preallocation = Preallocation::Full;
    assert_eq!(
        store
            .update_app(|| Some(Arc::clone(&engine)), baseline, draft, None)
            .await
            .unwrap(),
        None
    );
    let after = host.get_session_settings();
    let saved = settings::load(&path).unwrap().app;
    engine.shutdown().await;

    assert_eq!(
        (before.start_paused, before.preallocation),
        (Some(false), Some(Preallocation::Sparse))
    );
    assert_eq!(
        (after.start_paused, after.preallocation),
        (Some(saved.start_paused), Some(saved.preallocation))
    );
    assert!(saved.start_paused);
    assert_eq!(saved.preallocation, Preallocation::Full);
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
        Ok(SavedSettings::default()),
    ));
    let (toasts, _) = broadcast::channel(TOAST_CAPACITY);
    let server = RemoteServer::default();
    let restart = |config: RemoteAccessSettings| {
        let (engine, settings, toasts) =
            (Arc::clone(&engine), Arc::clone(&settings), toasts.clone());
        let server = &server;
        async move {
            server
                .restart(
                    &config,
                    Ok((engine, 0)),
                    settings,
                    toasts,
                    PlaybackService::new(Some(0), |_| {}),
                )
                .await
        }
    };
    restart(config.clone()).await;
    let status = server.status(&config).await;
    assert!(status.running, "{:?}", status.error);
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
    let root = dir.path().join("downloads");
    let mut initial = SavedSettings::default();
    initial.app.download_dir = root.clone();
    let download_dir = root.join("inbox");
    let incomplete_dir = root.join("incomplete");
    let store = Arc::new(SettingsStore::new(path.clone(), Ok(initial)));
    let host = DesktopHost {
        playback: PlaybackService::new(Some(0), |_| {}),
        generation: 0,
        suspicious_notifications: Arc::default(),
        engine: Arc::clone(&engine),
        settings: store,
    };
    assert!(matches!(
        host.check_save_path(dir.path()),
        Err(PathError::OutsideAllowedDirs)
    ));
    assert!(matches!(
        host.check_save_path(Path::new("relative")),
        Err(PathError::NotAbsolute)
    ));
    assert_eq!(
        host.check_save_path(&download_dir).unwrap().path,
        download_dir
    );
    host.set_session_settings(SessionSettings {
        download_dir: Some(download_dir.clone()),
        incomplete_dir: Some(incomplete_dir.clone()),
        incomplete_dir_enabled: Some(true),
        speed_limit_down_enabled: Some(true),
        speed_limit_down: Some(1024),
        idle_seeding_limit_enabled: Some(true),
        idle_seeding_limit: Some(7),
        announce_to_all_tiers: Some(false),
        announce_to_all_trackers: Some(true),
        ..SessionSettings::default()
    })
    .await
    .unwrap();
    assert!(download_dir.is_dir());
    assert!(incomplete_dir.is_dir());
    let saved = settings::load(&path).unwrap();
    assert_eq!(saved.app.download_dir, download_dir);
    assert_eq!(saved.app.incomplete_dir, Some(incomplete_dir.clone()));
    assert!(saved.app.incomplete_dir_enabled);
    assert_eq!(saved.app.limits.download_kib, Some(1000));
    assert_eq!(saved.app.seeding.seed_time_secs, Some(420));
    assert!(!saved.app.engine.announce_to_all_tiers);
    assert!(saved.app.engine.announce_to_all_trackers);
    let tracker_settings = host.get_session_settings();
    assert_eq!(tracker_settings.announce_to_all_tiers, Some(false));
    assert_eq!(tracker_settings.announce_to_all_trackers, Some(true));

    let reloaded_host = DesktopHost {
        playback: PlaybackService::new(Some(0), |_| {}),
        generation: 0,
        suspicious_notifications: Arc::default(),
        engine: Arc::clone(&engine),
        settings: Arc::new(SettingsStore::new(path, Ok(saved))),
    };
    let sibling = root.join("other");
    let canonical_root = root.canonicalize().unwrap();
    for (state, host) in [("live", host), ("reloaded", reloaded_host)] {
        let reported = host.get_session_settings();
        assert_eq!(reported.download_dir, Some(download_dir.clone()), "{state}");
        assert_eq!(
            reported.incomplete_dir,
            Some(incomplete_dir.clone()),
            "{state}"
        );
        assert_eq!(reported.incomplete_dir_enabled, Some(true), "{state}");
        assert_eq!(reported.allowed_dirs, Some(vec![root.clone()]), "{state}");
        assert_eq!(
            host.check_save_path(&sibling).unwrap().scope.allowed_root,
            canonical_root,
            "{state}"
        );
        assert!(host.check_save_path(dir.path()).is_err(), "{state}");
    }
    engine.shutdown().await;
}

#[cfg(unix)]
#[test]
fn remote_incomplete_dir_rejects_an_escaping_symlink() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("downloads");
    let outside = dir.path().join("outside");
    std::fs::create_dir(&root).unwrap();
    std::fs::create_dir(&outside).unwrap();
    let link = root.join("link");
    std::os::unix::fs::symlink(&outside, &link).unwrap();
    let mut settings = SavedSettings::default();
    settings.app.download_dir = root;
    let baseline = settings.clone();
    let error = update_session(
        &mut settings,
        SessionSettings {
            incomplete_dir: Some(link.join("incomplete")),
            incomplete_dir_enabled: Some(true),
            ..SessionSettings::default()
        },
    )
    .unwrap_err();
    assert_eq!(
        error,
        ntweb::paths::PathError::OutsideAllowedDirs.to_string()
    );
    assert_eq!(settings, baseline);
    assert!(!outside.join("incomplete").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn remote_download_dir_link_cannot_extend_the_allowed_root() {
    let dir = tempfile::tempdir().unwrap();
    let engine = offline_engine(dir.path());
    let path = dir.path().join("settings.json");
    let root = dir.path().join("downloads");
    let outside = dir.path().join("outside");
    std::fs::create_dir(&root).unwrap();
    std::fs::create_dir(&outside).unwrap();
    let mut initial = SavedSettings::default();
    initial.app.download_dir = root.clone();
    let store = Arc::new(SettingsStore::new(path.clone(), Ok(initial)));
    let host = DesktopHost {
        playback: PlaybackService::new(Some(0), |_| {}),
        generation: 0,
        suspicious_notifications: Arc::default(),
        engine: Arc::clone(&engine),
        settings: Arc::clone(&store),
    };
    let inbox = root.join("inbox");
    host.set_session_settings(SessionSettings {
        download_dir: Some(inbox.clone()),
        ..SessionSettings::default()
    })
    .await
    .unwrap();
    let saved = std::fs::read(&path).unwrap();
    let snapshot = store.snapshot();

    std::fs::remove_dir(&inbox).unwrap();
    std::os::unix::fs::symlink(&outside, &inbox).unwrap();
    let destination = inbox.join("new");
    let expected_error = ntweb::paths::PathError::OutsideAllowedDirs.to_string();
    assert!(matches!(
        host.check_save_path(&destination),
        Err(PathError::OutsideAllowedDirs)
    ));
    assert_eq!(
        host.set_session_settings(SessionSettings {
            download_dir: Some(destination),
            ..SessionSettings::default()
        })
        .await
        .unwrap_err()
        .to_string(),
        expected_error
    );
    assert!(std::fs::read_dir(&outside).unwrap().next().is_none());
    assert_eq!(std::fs::read(&path).unwrap(), saved);
    assert_eq!(store.snapshot(), snapshot);
    engine.shutdown().await;
}

#[tokio::test]
async fn desktop_settings_save_preserves_web_edits_made_while_the_sheet_was_open() {
    let dir = tempfile::tempdir().unwrap();
    let engine = offline_engine(dir.path());
    let path = dir.path().join("settings.json");
    let root = dir.path().join("downloads");
    let mut initial = SavedSettings::default();
    initial.app.download_dir = root.clone();
    let download_dir = root.join("remote");
    let incomplete_dir = root.join("partial");
    let store = Arc::new(SettingsStore::new(path.clone(), Ok(initial)));
    let host = DesktopHost {
        playback: PlaybackService::new(Some(0), |_| {}),
        generation: 0,
        suspicious_notifications: Arc::default(),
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
        incomplete_dir: Some(incomplete_dir.clone()),
        incomplete_dir_enabled: Some(true),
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
            .update_app(|| Some(Arc::clone(&engine)), baseline, draft, None)
            .await
            .unwrap(),
        None
    );
    let saved = settings::load(&path).unwrap();
    assert_eq!(saved.app.incomplete_dir.as_ref(), Some(&incomplete_dir));
    assert!(saved.app.incomplete_dir_enabled);
    assert_eq!(saved.allowed_dirs(), std::slice::from_ref(&root));
    assert_eq!(host.get_session_settings().allowed_dirs, Some(vec![root]));
    let saved = saved.app;
    assert!(saved.start_paused);
    assert_eq!(saved.download_dir, download_dir);
    assert_eq!(saved.limits.download_kib, Some(1000));
    assert_eq!(saved.limits.upload_kib, Some(123));
    assert_eq!(saved.queue.active_downloads, 8);
    assert_eq!(saved.queue.active_checking, 4);
    assert_eq!(saved.seeding.seed_time_secs, Some(420));
    assert_eq!(saved.seeding.ratio_milli, Some(1900));

    let baseline = store.app();
    let mut draft = baseline.clone();
    let local_root = dir.path().join("local");
    std::fs::create_dir(&local_root).unwrap();
    draft.download_dir = local_root.clone();
    assert_eq!(
        store
            .update_app(|| None, baseline, draft, None)
            .await
            .unwrap(),
        None
    );
    let saved = settings::load(&path).unwrap();
    assert_eq!(saved.app.download_dir, local_root);
    assert_eq!(saved.allowed_dirs(), std::slice::from_ref(&local_root));
    assert_eq!(
        host.check_save_path(&local_root)
            .unwrap()
            .scope
            .allowed_root,
        local_root.canonicalize().unwrap()
    );
    assert!(host.check_save_path(&download_dir).is_err());
    engine.shutdown().await;
}

#[tokio::test]
async fn clearing_explicit_allowed_dirs_restores_the_original_desktop_root() {
    let dir = tempfile::tempdir().unwrap();
    let engine = offline_engine(dir.path());
    let path = dir.path().join("settings.json");
    let root = dir.path().join("desktop");
    let explicit = dir.path().join("shared");
    let mut initial = SavedSettings::default();
    initial.app.download_dir = root.clone();
    initial.remote_access.allowed_dirs = vec![explicit.clone()];
    let store = Arc::new(SettingsStore::new(path.clone(), Ok(initial)));
    let host = DesktopHost {
        playback: PlaybackService::new(Some(0), |_| {}),
        generation: 0,
        suspicious_notifications: Arc::default(),
        engine: Arc::clone(&engine),
        settings: Arc::clone(&store),
    };

    for name in ["first", "second"] {
        let download_dir = explicit.join(name);
        host.set_session_settings(SessionSettings {
            download_dir: Some(download_dir.clone()),
            ..SessionSettings::default()
        })
        .await
        .unwrap();
        let reported = host.get_session_settings();
        assert_eq!(reported.download_dir, Some(download_dir));
        assert_eq!(reported.allowed_dirs, Some(vec![explicit.clone()]));
        assert!(host.check_save_path(&root).is_err());
    }

    let mut local_update = update_json();
    local_update["enabled"] = json!(false);
    store
        .update_live(
            || None,
            None,
            move |next| {
                next.remote_access = update(local_update).apply(&next.remote_access)?;
                Ok(())
            },
        )
        .await
        .unwrap();
    let saved = settings::load(&path).unwrap();
    assert!(saved.remote_access.allowed_dirs.is_empty());
    assert_eq!(saved.allowed_dirs(), std::slice::from_ref(&root));
    let reported = host.get_session_settings();
    assert_eq!(reported.allowed_dirs, Some(vec![root.clone()]));
    assert_eq!(reported.download_dir, Some(explicit.join("second")));
    assert!(host.check_save_path(&root).is_ok());
    assert!(host.check_save_path(&explicit.join("second")).is_err());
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
    draft.engine.listen_port = 51413;
    let binding = nt_engine::NetworkInterface::Interface("wg0".into());
    let remote_folder = dir.path().join("remote");
    update_session(
        &mut current,
        SessionSettings {
            download_dir: Some(remote_folder.clone()),
            network_interface: Some(binding.clone()),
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
    assert_eq!(current.app.engine.listen_port, 51413);
    assert_eq!(current.app.engine.network_interface, binding);
    assert_eq!(current.app.limits.download_kib, Some(1000));
    assert_eq!(current.app.queue.active_downloads, 8);
    assert_eq!(current.app.seeding.seed_time_secs, Some(420));
    assert_eq!(current.app.seeding.ratio_milli, Some(1800));
}

#[test]
fn desktop_remote_settings_ignore_label_definition_edits() {
    let mut current = SavedSettings::default();
    current.app.label_definitions = vec![ntops::LabelDefinition {
        name: "TV".into(),
        download_dir: None,
    }];
    let definitions = current.app.label_definitions.clone();
    assert_eq!(
        session_settings(&current, false).label_definitions_editable,
        Some(false)
    );
    update_session(
        &mut current,
        SessionSettings {
            label_definitions: Some(Vec::new()),
            label_definitions_editable: Some(true),
            speed_limit_down: Some(500),
            speed_limit_down_enabled: Some(true),
            ..SessionSettings::default()
        },
    )
    .unwrap();
    assert_eq!(current.app.label_definitions, definitions);
    assert_eq!(current.app.limits.download_kib, Some(488));
}

#[test]
fn alt_limits_round_trip_across_units() {
    let dir = tempfile::tempdir().unwrap();
    let mut settings = SavedSettings::default();
    settings.app.download_dir = dir.path().to_path_buf();
    let read = session_settings(&settings, false);
    assert_eq!(read.alt_speed_down, Some(50));
    assert_eq!(read.alt_speed_up, Some(50));

    update_session(
        &mut settings,
        SessionSettings {
            alt_speed_down: Some(100),
            alt_speed_up: Some(0),
            alt_speed_time_enabled: Some(true),
            alt_speed_time_begin: Some(1320),
            alt_speed_time_end: Some(360),
            alt_speed_time_day: Some(32),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(settings.app.alternative_limits.download_kib, 98);
    assert_eq!(settings.app.alternative_limits.upload_kib, 0);
    let read = session_settings(&settings, true);
    assert_eq!(read.alt_speed_down, Some(100));
    assert_eq!(read.alt_speed_up, Some(0));
    assert_eq!(read.alt_speed_enabled, Some(true));
    assert_eq!(read.alt_speed_time_day, Some(32));
    let before = settings.clone();
    update_session(&mut settings, read).unwrap();
    assert_eq!(settings, before);
}
