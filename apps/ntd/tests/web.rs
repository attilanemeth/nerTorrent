#![allow(clippy::unwrap_used)]
//! Exercises the mounted web API with a real engine and local metainfo.

use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::header::{
    AUTHORIZATION, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_TYPE, COOKIE, SET_COOKIE,
};
use hyper::http::response::Parts;
use hyper::{Method, Request, StatusCode};
use nt_engine::create::{CancelToken, CreateFormat, CreateOptions, create_torrent};
use nt_engine::{Engine, EngineConfig, EngineSettings, ProxyKind, ProxySettings};
use ntdaemon::config::{Config, RpcConfig, WebConfig};
use ntdaemon::http::HttpState;
use ntdaemon::rpc::{Context, Rpc};
use ntdaemon::state::{self, LiveSettings};
use serde_json::{Value, json};
use url::form_urlencoded;

const LOGIN: &str = "/api/v1/login";
const SNAPSHOT: &str = "/api/v1/cmd/get_snapshot";
const RPC: &str = "/transmission/rpc";
const LOGIN_BODY: &str = r#"{"username":"alice","password":"test-password"}"#;

fn request(method: Method, path: &str) -> hyper::http::request::Builder {
    Request::builder()
        .method(method)
        .uri(path)
        .header("Host", "localhost:9091")
}

fn post(path: &str) -> hyper::http::request::Builder {
    request(Method::POST, path).header("X-NT-Request", "1")
}

async fn send(
    state: &HttpState,
    request: hyper::http::request::Builder,
    body: impl Into<Bytes>,
) -> (Parts, Bytes) {
    let request = request.body(Full::new(body.into())).unwrap();
    let (parts, body) = state
        .handle(Ipv4Addr::LOCALHOST.into(), request)
        .await
        .into_parts();
    (parts, body.collect().await.unwrap().to_bytes())
}

async fn command(state: &HttpState, cookie: &str, name: &str, args: Value) -> (StatusCode, Value) {
    let (parts, body) = send(
        state,
        post(&format!("/api/v1/cmd/{name}")).header(COOKIE, cookie),
        args.to_string(),
    )
    .await;
    (parts.status, serde_json::from_slice(&body).unwrap())
}

fn upload(path: &Path, cookie: &str) -> hyper::http::request::Builder {
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("save_path", path.to_str().unwrap())
        .append_pair("paused", "true")
        .append_pair("labels", "Local,Test")
        .finish();
    post(&format!("/api/v1/torrents?{query}"))
        .header(COOKIE, cookie)
        .header(CONTENT_TYPE, "application/x-bittorrent")
}

fn label_test_host(root: &Path) -> (Config, Arc<Engine>, Arc<HttpState>) {
    let config = Config {
        state_dir: root.join("state"),
        download_dir: root.join("downloads"),
        engine: EngineSettings {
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
        ..Config::default()
    };
    config.validate(None).unwrap();
    config.prepare().unwrap();
    let engine = Arc::new(
        Engine::start(EngineConfig {
            state_dir: config.state_dir.clone(),
            settings: config.engine.clone(),
        })
        .unwrap(),
    );
    let ctx = Context::new(
        Arc::clone(&engine),
        config.engine.clone(),
        config.state_dir.clone(),
        config.download_dir.clone(),
        config.web.allowed_dirs.clone(),
        LiveSettings::default(),
    );
    let web = HttpState::from_config(Rpc::new(ctx), &config);
    (config, engine, web)
}

#[tokio::test]
async fn unauthenticated_host_can_edit_label_definitions_within_allowed_roots() {
    let work = tempfile::tempdir().unwrap();
    let (config, engine, web) = label_test_host(work.path());
    let tv = config.download_dir.join("tv");
    let definitions = json!([{"name": "TV", "download_dir": tv}]);
    let read = || command(&web, "", "get_session_settings", json!({}));
    let edit = |args| command(&web, "", "set_session_settings", args);
    let (status, settings) = read().await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(settings["label_definitions_editable"], true);
    assert_eq!(settings["label_definitions"], json!([]));
    for edit_body in [
        json!({"label_definitions": definitions, "label_definitions_editable": false}),
        json!({"download_dir": config.download_dir.join("new-default")}),
        json!({"label_definitions": null}),
    ] {
        let (status, reply) = edit(edit_body).await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        assert_eq!(read().await.1["label_definitions"], definitions);
    }
    let outside = work.path().join("outside");
    let outside_message = format!(
        "Choose a folder inside one of the allowed download folders. Allowed folders: {}.",
        config.download_dir.display()
    );
    let file = config.download_dir.join("file");
    std::fs::write(&file, "").unwrap();
    let invalid_folders = [
        (
            outside.clone(),
            StatusCode::FORBIDDEN,
            outside_message.as_str(),
        ),
        (
            PathBuf::from("relative/tv"),
            StatusCode::BAD_REQUEST,
            "Enter an absolute folder path.",
        ),
        (
            config.download_dir.join("invalid\0name"),
            StatusCode::BAD_REQUEST,
            "Choose a folder with a valid path.",
        ),
        (
            file,
            StatusCode::UNPROCESSABLE_ENTITY,
            "The server could not access this folder. Check the path and permissions.",
        ),
        #[cfg(unix)]
        {
            let link = config.download_dir.join("escape");
            std::os::unix::fs::symlink(work.path(), &link).unwrap();
            (
                link.join("missing"),
                StatusCode::FORBIDDEN,
                outside_message.as_str(),
            )
        },
    ];
    for (path, status, message) in invalid_folders {
        let (actual, error) = edit(json!({"label_definitions": [
            {"name": "Archive", "download_dir": null},
            {"name": "TV", "download_dir": path}
        ]}))
        .await;
        assert_eq!(actual, status);
        assert_eq!(
            error,
            json!({"error": message, "field": "label_download_dir", "label": "TV"})
        );
    }
    let (status, error) =
        edit(json!({"label_definitions": [{"name": "TV"}, {"name": "tv"}]})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(error.get("field").is_none());
    assert_eq!(read().await.1["label_definitions"], definitions);
    assert!(!tv.exists());
    assert!(!outside.exists());
    assert_eq!(
        edit(json!({"label_definitions": []})).await.0,
        StatusCode::OK
    );
    assert_eq!(read().await.1["label_definitions"], json!([]));
    assert!(
        state::load(&state::path(&config.state_dir))
            .unwrap()
            .unwrap()
            .label_definitions
            .is_empty()
    );
    engine.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn label_paths_rechecked_after_symlink_change() {
    let work = tempfile::tempdir().unwrap();
    let (config, engine, web) = label_test_host(work.path());
    let alias = config.download_dir.join("alias");
    let inside = config.download_dir.join("inside");
    let outside = work.path().join("outside");
    std::fs::create_dir(&inside).unwrap();
    std::fs::create_dir(&outside).unwrap();
    std::os::unix::fs::symlink(&inside, &alias).unwrap();
    let (status, reply) = command(
        &web,
        "",
        "set_session_settings",
        json!({
            "label_definitions": [{"name": "TV", "download_dir": alias.join("tv")}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    std::fs::remove_file(&alias).unwrap();
    std::os::unix::fs::symlink(&outside, &alias).unwrap();

    let (status, _) = command(
        &web,
        "",
        "add_magnet",
        json!({
            "uri": "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567",
            "labels": ["tv"], "paused": true
        }),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(engine.snapshot().torrents.is_empty());
    assert!(std::fs::read_dir(outside).unwrap().next().is_none());
    engine.shutdown().await;
}

#[tokio::test]
async fn web_api_round_trip() {
    let work = tempfile::tempdir().unwrap();
    let mut config = Config {
        state_dir: work.path().join("state"),
        download_dir: work.path().join("downloads with spaces"),
        rpc: RpcConfig {
            username: "alice".into(),
            password: "test-password".into(),
            ..RpcConfig::default()
        },
        engine: EngineSettings {
            // The test calls the HTTP handler directly and needs no engine listeners.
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
        ..Config::parse(
            "[[watch]]\ndir = '~/incoming'\ndownload_dir = '~/local'\nstart_paused = true\n\
             [watch_options]\ninterval_secs = 10",
            Some(work.path()),
        )
        .unwrap()
    };
    config.web.allowed_dirs.push(config.download_dir.clone());
    config.validate(None).unwrap();
    config.prepare().unwrap();
    let engine = Arc::new(
        Engine::start(EngineConfig {
            state_dir: config.state_dir.clone(),
            settings: config.engine.clone(),
        })
        .expect("start offline engine"),
    );
    let live = LiveSettings::initial(&config.engine);
    state::apply_session_settings(&engine, live.session_settings(&config.engine))
        .await
        .unwrap();
    let ctx = Context::new(
        Arc::clone(&engine),
        config.engine.clone(),
        config.state_dir.clone(),
        config.download_dir.clone(),
        config.web.allowed_dirs.clone(),
        live,
    );
    let rpc = Rpc::new(ctx);
    let web = HttpState::from_config(rpc.clone(), &config);

    assert_eq!(send(&web, post(SNAPSHOT), "{}").await.0.status, 401);
    let (login, _) = send(&web, post(LOGIN), LOGIN_BODY).await;
    assert_eq!(login.status, 204);
    let cookie = login.headers[SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap();
    assert_eq!(
        send(
            &web,
            request(Method::POST, SNAPSHOT).header(COOKIE, cookie),
            "{}"
        )
        .await
        .0
        .status,
        403
    );
    assert_eq!(
        send(&web, post(SNAPSHOT).header(COOKIE, cookie), "{")
            .await
            .0
            .status,
        400
    );
    assert_eq!(
        command(&web, cookie, "get_snapshot", json!({"extra": true}))
            .await
            .0,
        400
    );
    for name in [
        "unknown",
        "add_torrent_file",
        "reveal",
        "save_torrent",
        "create_torrent_cmd",
        "restart_engine",
        "get_settings",
        "set_settings",
        "take_pending",
        "get_app_info",
        "GET_SNAPSHOT",
        "get_snapshot%5F",
    ] {
        assert_eq!(
            command(&web, cookie, name, json!({})).await.0,
            404,
            "{name}"
        );
    }

    for path in [
        "/api/v1/cmd/get_snapshot/",
        "/api/v1/cmd/get_snapshot/x",
        "/api/v1/cmd/",
        "/api/v1/cmd//get_snapshot",
        "/api/v1/cmd/%2e%2e/info",
    ] {
        let (parts, _) = send(&web, post(path).header(COOKIE, cookie), "{}").await;
        assert_eq!(parts.status, 404, "{path}");
    }
    // Unauthenticated requests are refused before any body is read or any path is checked.
    assert_eq!(
        send(
            &web,
            upload(&work.path().join("outside"), "").header(CONTENT_LENGTH, 1),
            "x"
        )
        .await
        .0
        .status,
        401
    );
    let dl = config.download_dir.to_str().unwrap().to_owned();
    let enc = |v: &str| form_urlencoded::byte_serialize(v.as_bytes()).collect::<String>();
    for query in [
        format!("save_path={}&paused=maybe", enc(&dl)),
        format!("save_path={0}&save_path={0}", enc(&dl)),
        format!("save_path={}&extra=1", enc(&dl)),
        "save_path=%ff%fe".to_owned(),
    ] {
        let (parts, _) = send(
            &web,
            post(&format!("/api/v1/torrents?{query}"))
                .header(COOKIE, cookie)
                .header(CONTENT_TYPE, "application/x-bittorrent"),
            "",
        )
        .await;
        assert!(
            matches!(parts.status.as_u16(), 400 | 403),
            "{query}: {}",
            parts.status
        );
    }
    let (parts, _) = send(
        &web,
        post(&format!("/api/v1/torrents?save_path={}", enc(&dl))).header(COOKIE, cookie),
        "",
    )
    .await;
    assert_eq!(parts.status, 415);
    let (parts, _) = send(
        &web,
        request(
            Method::POST,
            &format!("/api/v1/torrents?save_path={}", enc(&dl)),
        )
        .header(COOKIE, cookie)
        .header(CONTENT_TYPE, "application/x-bittorrent"),
        "",
    )
    .await;
    assert_eq!(parts.status, 403, "upload without X-NT-Request");
    let (parts, _) = send(
        &web,
        request(Method::GET, "/api/v1/torrents/1/torrent")
            .header(COOKIE, cookie)
            .header("Origin", "http://evil.example"),
        "",
    )
    .await;
    assert_eq!(parts.status, 403, "cross-origin download");
    let outside = work.path().join("outside");
    assert_eq!(send(&web, upload(&outside, cookie), "").await.0.status, 403);
    for (name, args) in [
        (
            "add_magnet",
            json!({"uri": "magnet:?xt=urn:btih:0000000000000000000000000000000000000001", "savePath": outside, "paused": true}),
        ),
        ("move_storage", json!({"id": "1", "savePath": outside})),
        ("set_session_settings", json!({"download_dir": outside})),
    ] {
        let (status, response) = command(&web, cookie, name, args).await;
        assert_eq!(status, 403, "{name}: {response}");
        assert!(response["error"].is_string());
    }
    assert_eq!(
        send(
            &web,
            upload(&config.download_dir, cookie).header(CONTENT_LENGTH, 32 * 1024 * 1024 + 1),
            ""
        )
        .await
        .0
        .status,
        413
    );

    let payload = config.download_dir.join("local.bin");
    std::fs::write(&payload, b"Local W6 payload.").unwrap();
    let torrent_file = work.path().join("local.torrent");
    create_torrent(
        &CreateOptions {
            source: payload.clone(),
            output: torrent_file.clone(),
            format: CreateFormat::V1,
            piece_size: None,
            trackers: Vec::new(),
            web_seeds: Vec::new(),
            comment: None,
            private: false,
            overwrite: false,
        },
        &CancelToken::default(),
        |_| {},
    )
    .unwrap();
    let original = std::fs::read(torrent_file).unwrap();
    let mut torrent = b"d13:announce-listll".to_vec();
    let query = "x".repeat(4_000);
    for i in 0..300 {
        let url = format!("https://tracker.example/announce?i={i}&q={query}");
        torrent.extend_from_slice(format!("{}:{url}", url.len()).as_bytes());
    }
    torrent.extend_from_slice(b"ee");
    torrent.extend_from_slice(&original[1..]);
    let torrent = Bytes::from(torrent);

    let (uploaded, body) = send(&web, upload(&config.download_dir, cookie), torrent.clone()).await;
    assert_eq!(uploaded.status, 200, "{body:?}");
    let added: Value = serde_json::from_slice(&body).unwrap();
    let id = added["id"].as_str().unwrap();
    let (status, snapshot) = command(&web, cookie, "get_snapshot", json!({})).await;
    assert_eq!(status, 200);
    assert_eq!(
        snapshot["snapshot"]["torrents"][id]["row"]["labels"],
        json!(["Local", "Test"])
    );
    for name in ["pause", "resume"] {
        assert_eq!(
            command(&web, cookie, name, json!({"ids": [id]})).await,
            (StatusCode::OK, Value::Null),
            "{name}"
        );
    }
    assert_eq!(
        command(
            &web,
            cookie,
            "set_labels",
            json!({"ids": [id], "labels": ["Alpha", "Beta"]})
        )
        .await,
        (StatusCode::OK, Value::Null)
    );
    let (_, snapshot) = command(&web, cookie, "get_snapshot", json!({})).await;
    assert_eq!(
        snapshot["snapshot"]["torrents"][id]["row"]["labels"],
        json!(["Alpha", "Beta"])
    );
    let (status, bad) = command(
        &web,
        cookie,
        "set_labels",
        json!({"ids": [id], "labels": ["a,b"]}),
    )
    .await;
    assert_eq!(status, 422, "{bad}");
    assert_eq!(
        command(&web, cookie, "set_labels", json!({"ids": [id]}))
            .await
            .0,
        400
    );
    let (status, detail) = command(
        &web,
        cookie,
        "get_detail",
        json!({"id": id, "general": true, "parts": {"files": true}}),
    )
    .await;
    assert_eq!(status, 200, "{detail}");
    assert_eq!(detail["detail"]["name"], "local.bin");

    interleaved_torrent_settings(&rpc, &web, cookie, id).await;

    let download = format!("/api/v1/torrents/{id}/torrent");
    assert_eq!(
        send(&web, request(Method::GET, &download), "")
            .await
            .0
            .status,
        401
    );
    let (downloaded, actual) = send(
        &web,
        request(Method::GET, &download).header(COOKIE, cookie),
        "",
    )
    .await;
    assert_eq!(downloaded.status, 200);
    assert_eq!(downloaded.headers[CONTENT_TYPE], "application/x-bittorrent");
    assert!(
        downloaded.headers[CONTENT_DISPOSITION]
            .to_str()
            .unwrap()
            .starts_with("attachment;")
    );
    assert_eq!(actual, torrent);
    let trackers = &detail["detail"]["trackers"];
    assert!(trackers.to_string().len() > 1024 * 1024);
    let revision = detail["detail"]["tracker_revision"].as_str().unwrap();
    let (status, _) = command(
        &web,
        cookie,
        "replace_trackers",
        json!({"id": id, "tiers": [["https:tracker.example/announce?next=http://example.org"]], "ifCurrent": revision}),
    )
    .await;
    assert_eq!(status, 422);
    assert_eq!(
        command(
            &web,
            cookie,
            "replace_trackers",
            json!({"id": id, "tiers": [], "ifCurrent": revision})
        )
        .await,
        (StatusCode::OK, Value::Null)
    );
    let (status, updated) = command(
        &web,
        cookie,
        "get_detail",
        json!({"id": id, "general": true, "parts": {}}),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(updated["detail"]["trackers"], json!([]));
    assert_ne!(updated["detail"]["tracker_revision"], revision);
    let (status, _) = command(
        &web,
        cookie,
        "replace_trackers",
        json!({"id": id, "tiers": [["https://tracker.example/announce"]], "ifCurrent": revision}),
    )
    .await;
    assert_eq!(status, 422);
    assert_eq!(
        command(
            &web,
            cookie,
            "remove",
            json!({"ids": [id], "deleteFiles": false})
        )
        .await,
        (StatusCode::OK, Value::Null)
    );
    let (status, missing) = command(&web, cookie, "get_torrent_settings", json!({"id": id})).await;
    assert_eq!(status, 422);
    assert!(missing["error"].is_string());
    assert!(payload.exists());

    let new_dir = config.download_dir.join("future");
    let (_, initial_settings) = command(&web, cookie, "get_session_settings", json!({})).await;
    assert_eq!(initial_settings["announce_to_all_tiers"], true);
    assert_eq!(initial_settings["announce_to_all_trackers"], false);
    assert_eq!(initial_settings["network_interface_editable"], false);
    assert_eq!(initial_settings["start_paused"], false);
    assert_eq!(initial_settings.get("preallocation"), Some(&Value::Null));
    let (status, interfaces) = command(&web, cookie, "get_network_interfaces", json!({})).await;
    assert_eq!(status, StatusCode::OK);
    assert!(interfaces.as_array().unwrap().iter().all(|interface| {
        interface["name"].is_string()
            && interface["addresses"].as_array().is_some_and(|addresses| {
                addresses.iter().all(|address| {
                    address
                        .as_str()
                        .is_some_and(|text| text.parse::<std::net::IpAddr>().is_ok())
                })
            })
    }));
    let (status, _) = command(
        &web,
        cookie,
        "set_session_settings",
        json!({"download_dir": new_dir, "speed_limit_up": 83, "speed_limit_up_enabled": true,
            "announce_to_all_tiers": false, "announce_to_all_trackers": true}),
    )
    .await;
    assert_eq!(status, 200);
    let (status, settings) = command(&web, cookie, "get_session_settings", json!({})).await;
    assert_eq!(status, 200);
    assert_eq!(settings["download_dir"], json!(new_dir));
    assert_eq!(settings["speed_limit_up"], 83);
    assert_eq!(settings["allowed_dirs"], json!(config.web.allowed_dirs));
    for (field, value) in [
        ("watch", json!([{"dir": new_dir}])),
        ("watch_options", json!({"interval_secs": 1})),
    ] {
        assert!(settings.get(field).is_none());
        let (status, _) = command(
            &web,
            cookie,
            "set_session_settings",
            json!({(field): value}),
        )
        .await;
        assert_eq!(status, 400, "{field}");
    }
    // Read-only fields are accepted in updates and keep their original values.
    let (status, _) = command(
        &web,
        cookie,
        "set_session_settings",
        json!({"allowed_dirs": ["/etc"], "speed_limit_up": 83, "start_paused": true,
            "preallocation": "full"}),
    )
    .await;
    assert_eq!(status, 200);
    let (_, settings) = command(&web, cookie, "get_session_settings", json!({})).await;
    assert_eq!(settings["allowed_dirs"], json!(config.web.allowed_dirs));
    assert_eq!(settings["start_paused"], false);
    assert_eq!(settings.get("preallocation"), Some(&Value::Null));
    assert_eq!(settings["announce_to_all_tiers"], false);
    assert_eq!(settings["announce_to_all_trackers"], true);
    let saved = state::load(&state::path(&config.state_dir))
        .unwrap()
        .unwrap();
    assert_eq!(saved.download_dir, Some(new_dir));
    assert_eq!(saved.speed_limit_up, 83);
    assert!(saved.speed_limit_up_enabled);
    assert_eq!(saved.announce_to_all_tiers, Some(false));
    assert_eq!(saved.announce_to_all_trackers, Some(true));
    let rpc_values = rpc.handle(json!({"method":"session-get"})).await;
    assert_eq!(rpc_values["arguments"]["speed-limit-up"], 83);
    let watch_update = json!({
        "watch": [{"dir": config.download_dir}],
        "watch_options": {"interval_secs": 1},
        "watch-dir": config.download_dir,
        "watch-dir-enabled": true,
    });
    for field in watch_update.as_object().unwrap().keys() {
        assert!(rpc_values["arguments"].get(field).is_none());
    }
    let reply = rpc
        .handle(json!({"method": "session-set", "arguments": watch_update}))
        .await;
    assert_eq!(
        reply["result"],
        "unsupported arguments: watch, watch-dir, watch-dir-enabled, watch_options"
    );

    // One failure on RPC and nine on web reach the shared throttle limit.
    let bad_rpc = request(Method::GET, RPC).header(AUTHORIZATION, "Basic YWxpY2U6d3Jvbmc=");
    assert_eq!(send(&web, bad_rpc, "").await.0.status, 401);
    for _ in 0..9 {
        assert_eq!(
            send(
                &web,
                post(LOGIN),
                r#"{"username":"alice","password":"wrong"}"#
            )
            .await
            .0
            .status,
            401
        );
    }
    assert_eq!(send(&web, post(LOGIN), LOGIN_BODY).await.0.status, 403);

    config.web = WebConfig {
        enabled: false,
        ..config.web
    };
    let disabled = HttpState::from_config(rpc, &config);
    for path in ["/", "/login", "/api/v1/info", "/api/v1/torrents/1/torrent"] {
        assert_eq!(
            send(&disabled, request(Method::GET, path), "")
                .await
                .0
                .status,
            404
        );
    }
    assert_eq!(send(&disabled, post(SNAPSHOT), "{}").await.0.status, 404);
    assert_eq!(
        send(&disabled, request(Method::GET, RPC), "")
            .await
            .0
            .status,
        401
    );
    engine.shutdown().await;
}

async fn interleaved_torrent_settings(rpc: &Rpc, web: &HttpState, cookie: &str, id: &str) {
    let rpc_id: u64 = id.parse().unwrap();
    let fields = json!(["seedRatioLimit", "seedRatioMode", "seedIdleLimit"]);
    let get = || {
        rpc.handle(json!({
            "method": "torrent-get", "arguments": {"ids": [rpc_id], "fields": fields},
        }))
    };
    assert_eq!(get().await["result"], "success"); // Populate the daemon's RPC entry.
    assert_eq!(
        command(
            web,
            cookie,
            "set_torrent_limits",
            json!({"ids":[id], "setDownload":true, "downloadKib": 7})
        )
        .await
        .0,
        200
    );
    assert_eq!(
        command(
            web,
            cookie,
            "set_seeding_goals",
            json!({"ids":[id], "goals":{"ratio_milli":2500, "seed_time_secs":240}})
        )
        .await
        .0,
        200
    );
    let rpc_view = get().await;
    assert_eq!(rpc_view["arguments"]["torrents"][0]["seedRatioLimit"], 2.5);
    assert_eq!(rpc_view["arguments"]["torrents"][0]["seedRatioMode"], 1);
    let edited = rpc
        .handle(json!({
            "method": "torrent-set", "arguments": {
                "ids": [rpc_id], "uploadLimit": 3, "uploadLimited": true,
                "seedIdleMode": 1, "seedIdleLimit": 11,
            }
        }))
        .await;
    assert_eq!(edited["result"], "success", "{edited}");
    let (status, settings) = command(web, cookie, "get_torrent_settings", json!({"id": id})).await;
    assert_eq!(status, 200);
    assert_eq!(
        settings["limits"],
        json!({"download": 7168, "upload": 3000})
    );
    assert_eq!(settings["seeding_goals"]["ratio_milli"], 2500);
    assert_eq!(settings["seeding_goals"]["seed_time_secs"], 660);
    assert_eq!(get().await["arguments"]["torrents"][0]["seedIdleLimit"], 11);
    assert_eq!(
        command(web, cookie, "clear_seeding_goals", json!({"ids": [id]}))
            .await
            .0,
        200
    );
    assert_eq!(get().await["arguments"]["torrents"][0]["seedRatioMode"], 0);
}

#[tokio::test]
async fn proxy_settings_override_toml_and_never_echo_the_password() {
    let work = tempfile::tempdir().unwrap();
    let config = Config {
        state_dir: work.path().join("state"),
        download_dir: work.path().join("downloads"),
        rpc: RpcConfig {
            username: "alice".into(),
            password: "test-password".into(),
            ..RpcConfig::default()
        },
        engine: EngineSettings {
            // The test calls the HTTP handler directly and needs no engine listeners.
            proxy: ProxySettings {
                kind: ProxyKind::Http,
                host: "127.0.0.1".into(),
                port: 1,
                username: Some("alice".into()),
                password: Some("toml-secret".into()),
                force_proxy: true,
                ..ProxySettings::default()
            },
            enable_trackers: false,
            worker_threads: Some(2),
            ..EngineSettings::default()
        },
        ..Config::default()
    };
    config.validate(None).unwrap();
    config.prepare().unwrap();
    let engine = Arc::new(
        Engine::start(EngineConfig {
            state_dir: config.state_dir.clone(),
            settings: config.engine.clone(),
        })
        .expect("start offline engine"),
    );
    let live = LiveSettings::initial(&config.engine);
    let ctx = Context::new(
        Arc::clone(&engine),
        config.engine.clone(),
        config.state_dir.clone(),
        config.download_dir.clone(),
        config.web.allowed_dirs.clone(),
        live,
    );
    let web = HttpState::from_config(Rpc::new(ctx), &config);
    let (login, _) = send(&web, post(LOGIN), LOGIN_BODY).await;
    let cookie = login.headers[SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned();
    let cookie = cookie.as_str();
    let saved = || state::load(&state::path(&config.state_dir)).unwrap();
    let read = || async {
        let (status, settings) = command(&web, cookie, "get_session_settings", json!({})).await;
        assert_eq!(status, 200);
        assert!(!settings.to_string().contains("toml-secret"), "{settings}");
        assert!(!settings.to_string().contains("new-secret"), "{settings}");
        assert!(settings.get("proxy_update").is_none());
        settings["proxy"].clone()
    };

    let proxy = read().await;
    assert_eq!(proxy["host"], "127.0.0.1");
    assert_eq!(proxy["password_set"], true);
    assert!(proxy.get("password").is_none());

    // Unrelated saves keep inheriting the configuration file, password included. The
    // read-only `proxy` view of a client is ignored.
    let mut echoed = proxy.clone();
    echoed["host"] = json!("ignored.example");
    let (status, _) = command(
        &web,
        cookie,
        "set_session_settings",
        json!({"speed_limit_up": 83, "speed_limit_up_enabled": true,
               "proxy": echoed}),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(saved().unwrap().proxy, None);
    assert_eq!(read().await["host"], "127.0.0.1");

    // The first proxy edit stores a full override, with the inherited password.
    let (status, reply) = command(
        &web,
        cookie,
        "set_session_settings",
        json!({"proxy_update": {"peers": false}}),
    )
    .await;
    assert_eq!((status, reply), (StatusCode::OK, Value::Null));
    let stored = saved().unwrap().proxy.unwrap();
    assert!(!stored.peers && stored.force_proxy);
    assert_eq!(stored.password.as_deref(), Some("toml-secret"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(state::path(&config.state_dir))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    assert_eq!(read().await["peers"], false);

    // A rejected edit leaves memory and file alone and does not echo secrets.
    for update in [
        json!({"host": "elsewhere.example"}),
        json!({"host": "http://bad.example", "password": "new-secret"}),
    ] {
        let (status, reply) = command(
            &web,
            cookie,
            "set_session_settings",
            json!({"proxy_update": update}),
        )
        .await;
        assert_eq!(status, 422, "{update}");
        assert!(!reply.to_string().contains("secret"), "{reply}");
        assert_eq!(saved().unwrap().proxy.as_ref(), Some(&stored));
        assert_eq!(read().await["host"], "127.0.0.1");
    }

    // A failed write publishes nothing: the old proxy stays in effect and in the view.
    let state_file = state::path(&config.state_dir);
    std::fs::remove_file(&state_file).unwrap();
    std::fs::create_dir(&state_file).unwrap();
    let update = json!({"proxy_update": {"host": "new.example", "password": "new-secret"}});
    let (status, reply) = command(&web, cookie, "set_session_settings", update.clone()).await;
    assert_eq!(status, 422);
    assert!(!reply.to_string().contains("secret"), "{reply}");
    assert_eq!(read().await["host"], "127.0.0.1");
    std::fs::remove_dir(&state_file).unwrap();
    let (status, _) = command(&web, cookie, "set_session_settings", update).await;
    assert_eq!(status, 200);
    assert_eq!(saved().unwrap().proxy.unwrap().host, "new.example");

    // Turning the proxy off is an explicit override, not a fall back to the TOML proxy.
    let (status, _) = command(
        &web,
        cookie,
        "set_session_settings",
        json!({"proxy_update": {"kind": "none"}}),
    )
    .await;
    assert_eq!(status, 200);
    let off = saved().unwrap().proxy.unwrap();
    assert_eq!(off.kind, ProxyKind::None);
    assert!(!off.force_proxy);
    let view = read().await;
    assert_eq!(
        (view["kind"].as_str(), view["force_proxy"].as_bool()),
        (Some("none"), Some(false))
    );
    engine.shutdown().await;
}

#[tokio::test]
async fn web_and_rpc_share_alt_mode() {
    let dir = tempfile::tempdir().unwrap();
    let config = Config {
        state_dir: dir.path().join("state"),
        download_dir: dir.path().join("downloads"),
        engine: EngineSettings {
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
        ..Config::default()
    };
    config.prepare().unwrap();
    let engine = Arc::new(
        Engine::start(EngineConfig {
            state_dir: config.state_dir.clone(),
            settings: config.engine.clone(),
        })
        .unwrap(),
    );
    let ctx = Context::new(
        Arc::clone(&engine),
        config.engine.clone(),
        config.state_dir.clone(),
        config.download_dir.clone(),
        Vec::new(),
        LiveSettings::default(),
    );
    ctx.start_speed_scheduler().await;
    let rpc = Rpc::new(Arc::clone(&ctx));
    let web = HttpState::from_config(rpc.clone(), &config);
    let (status, reply) = command(
        &web,
        "",
        "set_session_settings",
        json!({
            "alt_speed_enabled": true,
            "alt_speed_down": 0,
            "alt_speed_up": 67,
        }),
    )
    .await;
    assert_eq!((status, reply), (StatusCode::OK, Value::Null));
    let read = rpc.handle(json!({"method": "session-get"})).await;
    assert_eq!(read["arguments"]["alt-speed-enabled"], true);
    assert_eq!(read["arguments"]["alt-speed-down"], 0);
    assert_eq!(read["arguments"]["alt-speed-up"], 67);

    let response = rpc
        .handle(json!({
            "method": "session-set",
            "arguments": {"alt-speed-enabled": false, "alt-speed-time-day": 32},
        }))
        .await;
    assert_eq!(response["result"], "success", "{response}");
    let (status, read) = command(&web, "", "get_session_settings", json!({})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(read["alt_speed_enabled"], false);
    assert_eq!(read["alt_speed_time_day"], 32);
    assert_eq!(read["alt_speed_up"], 67);

    ctx.stop_speed_scheduler().await;
    ctx.drain_settings_writes().await;
    engine.shutdown().await;
}
