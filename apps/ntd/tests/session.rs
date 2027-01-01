#![allow(clippy::unwrap_used)]
//! Exercises the RPC over loopback for transport tests and in-process for route and path tests.

mod support;

use base64::Engine as _;
use ntdaemon::state;
use serde_json::json;
use tokio::net::TcpStream;

use support::{start, start_in_process};

fn rpc_body(method: &str) -> String {
    json!({"method": method, "arguments": {}, "tag": 1}).to_string()
}

#[tokio::test]
async fn rpc_disabled_returns_404_on_every_alias() {
    let d = start_in_process("enabled = false\npath = \"/custom/rpc\"\npassword = \"test\"").await;
    for path in ["/custom/rpc", "/custom/rpc/", "/rpc", "/transmission/rpc"] {
        for method in ["GET", "POST"] {
            let response = d.request(method, path, &[], &rpc_body("session-get")).await;
            assert_eq!(response.status, 404, "{method} {path}");
        }
    }
    d.shutdown().await;
}

#[tokio::test]
async fn rpc_applies_allowed_dirs_to_every_save_path() {
    let allowed = tempfile::tempdir().unwrap();
    let config = format!(
        "[web]\nallowed_dirs = [{:?}]",
        allowed.path().to_str().unwrap()
    );
    let d = start_in_process(&config).await;
    let path = "/transmission/rpc";
    let challenge = d.request("GET", path, &[], "").await;
    let id = challenge.header("X-Transmission-Session-Id").unwrap();
    let headers = [("X-Transmission-Session-Id", id.to_owned())];
    let outside = d.download_dir.join("outside");
    // A magnet is a valid (small) add source, so the download-dir is still
    // resolved and validated even though no metainfo is present.
    let magnet = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567";
    for (method, args, key) in [
        (
            "torrent-add",
            json!({"download-dir": outside, "filename": magnet}),
            "download-dir",
        ),
        ("torrent-add", json!({"filename": magnet}), "download-dir"),
        (
            "torrent-set-location",
            json!({"location": outside, "move": true}),
            "location",
        ),
        (
            "session-set",
            json!({"download-dir": outside, "speed-limit-up": 42}),
            "download-dir",
        ),
        (
            "session-set",
            json!({"incomplete-dir": outside, "incomplete-dir-enabled": true}),
            "incomplete-dir",
        ),
        ("free-space", json!({"path": d.download_dir}), "path"),
        ("free-space", json!({"path": outside}), "path"),
    ] {
        let body = json!({"method": method, "arguments": args}).to_string();
        let response = d.request("POST", path, &headers, &body).await;
        assert_eq!(response.status, 200, "{method}");
        assert_eq!(
            response.json()["result"],
            format!("{key} is outside [web] allowed_dirs"),
            "{method}"
        );
    }
    assert!(!outside.exists());
    assert!(!state::path(&d.state_dir).exists());

    let response = d
        .request("POST", path, &headers, &rpc_body("session-get"))
        .await;
    assert_eq!(response.json()["arguments"]["download-dir-free-space"], -1);

    let dir = allowed.path().join("missing/../child");
    let body = json!({"method": "session-set", "arguments": {"download-dir": dir}}).to_string();
    let response = d.request("POST", path, &headers, &body).await;
    assert_eq!(response.json()["result"], "success");
    let expected = allowed.path().join("child");
    assert!(expected.is_dir());
    let saved = state::load(&state::path(&d.state_dir)).unwrap().unwrap();
    assert_eq!(saved.download_dir.as_ref(), Some(&expected));

    let response = d
        .request("POST", path, &headers, &rpc_body("session-get"))
        .await;
    let reply = response.json();
    assert_eq!(
        reply["arguments"]["download-dir"],
        expected.to_str().unwrap()
    );
    assert!(
        reply["arguments"]["download-dir-free-space"]
            .as_u64()
            .is_some_and(|n| n > 0)
    );

    let staging = allowed.path().join("staging");
    for (args, dir, enabled) in [
        (
            json!({"incomplete-dir": staging, "incomplete-dir-enabled": true}),
            staging.to_str().unwrap(),
            true,
        ),
        (
            json!({"incomplete-dir-enabled": false}),
            staging.to_str().unwrap(),
            false,
        ),
        (json!({"incomplete-dir": ""}), "", false),
    ] {
        let body = json!({"method": "session-set", "arguments": args}).to_string();
        let response = d.request("POST", path, &headers, &body).await;
        assert_eq!(response.json()["result"], "success");
        let response = d
            .request("POST", path, &headers, &rpc_body("session-get"))
            .await;
        assert_eq!(response.json()["arguments"]["incomplete-dir"], dir);
        assert_eq!(
            response.json()["arguments"]["incomplete-dir-enabled"],
            enabled
        );
        let saved = state::load(&state::path(&d.state_dir)).unwrap().unwrap();
        assert_eq!(
            saved.incomplete_dir.as_deref(),
            Some(std::path::Path::new(dir))
        );
        assert_eq!(saved.incomplete_dir_enabled, Some(enabled));
    }
    assert!(staging.is_dir());

    let state_path = state::path(&d.state_dir);
    // The rename onto a directory fails after the temporary file is complete.
    std::fs::remove_file(&state_path).unwrap();
    std::fs::create_dir(&state_path).unwrap();
    let body =
        json!({"method": "session-set", "arguments": {"incomplete-dir-enabled": true}}).to_string();
    let response = d.request("POST", path, &headers, &body).await;
    assert!(
        response.json()["result"]
            .as_str()
            .unwrap()
            .starts_with("cannot save settings:")
    );
    let response = d
        .request("POST", path, &headers, &rpc_body("session-get"))
        .await;
    assert_eq!(
        response.json()["arguments"]["incomplete-dir-enabled"],
        false
    );

    std::fs::remove_dir(&state_path).unwrap();
    let response = d.request("POST", path, &headers, &body).await;
    assert_eq!(response.json()["result"], "success");
    let saved = state::load(&state_path).unwrap().unwrap();
    assert_eq!(saved.incomplete_dir_enabled, Some(true));
    d.shutdown().await;
}

#[tokio::test]
async fn free_space_reports_capacity_for_existing_and_missing_paths() {
    let allowed = tempfile::tempdir().unwrap();
    let config = format!(
        "[web]\nallowed_dirs = [{:?}]",
        allowed.path().to_str().unwrap()
    );
    let d = start_in_process(&config).await;
    let rpc = "/transmission/rpc";
    let challenge = d.request("GET", rpc, &[], "").await;
    let id = challenge.header("X-Transmission-Session-Id").unwrap();
    let headers = [("X-Transmission-Session-Id", id.to_owned())];
    let existing = allowed.path().join("downloads");
    std::fs::create_dir(&existing).unwrap();
    let missing = existing.join("new").join("child");

    let mut total_size = None;
    for path in [&existing, &missing] {
        let body = json!({"method": "free-space", "arguments": {"path": path}}).to_string();
        let response = d.request("POST", rpc, &headers, &body).await;
        assert_eq!(response.status, 200);
        let reply = response.json();
        assert_eq!(reply["result"], "success", "{reply}");
        let args = &reply["arguments"];
        assert_eq!(args["path"], path.to_str().unwrap());
        let available = args["size-bytes"].as_u64().expect("available bytes");
        let total = args["total_size"].as_u64().expect("total bytes");
        assert!(available > 0 && available <= total, "{args}");
        assert_eq!(*total_size.get_or_insert(total), total);
    }
    assert!(!missing.exists());
    d.shutdown().await;
}

#[tokio::test]
async fn session_get_reports_free_space_for_the_default_download_dir() {
    let d = start_in_process("").await;
    let rpc = "/transmission/rpc";
    let challenge = d.request("GET", rpc, &[], "").await;
    let id = challenge.header("X-Transmission-Session-Id").unwrap();
    let headers = [("X-Transmission-Session-Id", id.to_owned())];
    let body = json!({"method": "session-get", "arguments": {
        "fields": ["download-dir-free-space"]
    }})
    .to_string();
    let response = d.request("POST", rpc, &headers, &body).await;
    assert_eq!(response.status, 200);
    let reply = response.json();
    assert_eq!(reply["result"], "success");
    let args = reply["arguments"].as_object().unwrap();
    assert_eq!(args.len(), 1);
    assert!(
        args["download-dir-free-space"]
            .as_u64()
            .is_some_and(|n| n > 0)
    );
    d.shutdown().await;
}

#[tokio::test]
async fn session_get_projects_fields_without_touching_the_engine() {
    let d = start_in_process("").await;
    let rpc = "/transmission/rpc";
    let challenge = d.request("GET", rpc, &[], "").await;
    let id = challenge.header("X-Transmission-Session-Id").unwrap();
    let headers = [("X-Transmission-Session-Id", id.to_owned())];

    // A non-network projection returns exactly the requested keys.
    let body = json!({"method": "session-get", "arguments": {
        "fields": ["version", "no-such-field"]
    }})
    .to_string();
    let response = d.request("POST", rpc, &headers, &body).await;
    assert_eq!(response.status, 200);
    let reply = response.json();
    assert_eq!(reply["result"], "success");
    let args = reply["arguments"].as_object().unwrap();
    assert_eq!(args.len(), 1);
    assert!(args.contains_key("version"));

    // Empty projection returns an empty object.
    let body = json!({"method": "session-get", "arguments": {"fields": []}}).to_string();
    let response = d.request("POST", rpc, &headers, &body).await;
    assert_eq!(response.status, 200);
    let reply = response.json();
    assert_eq!(reply["result"], "success");
    assert_eq!(reply["arguments"], json!({}));

    // A network-status-backed field is still answered with its live value.
    let body =
        json!({"method": "session-get", "arguments": {"fields": ["dht-enabled"]}}).to_string();
    let response = d.request("POST", rpc, &headers, &body).await;
    assert_eq!(response.status, 200);
    let reply = response.json();
    assert_eq!(reply["result"], "success");
    assert_eq!(reply["arguments"], json!({"dht-enabled": false}));
    d.shutdown().await;
}

#[tokio::test]
async fn handshake_then_session_get() {
    let d = start("").await;
    let path = "/transmission/rpc";

    // First request has no session id: 409 with the id in the header.
    let r = d.request("POST", path, &[], &rpc_body("session-get")).await;
    assert_eq!(r.status, 409);
    let id = r
        .header("X-Transmission-Session-Id")
        .expect("session id header")
        .to_owned();
    assert_eq!(id.len(), 48);

    // Retry with the id (what Sonarr does).
    let with_id = [("X-Transmission-Session-Id", id.clone())];
    let r = d
        .request("POST", path, &with_id, &rpc_body("session-get"))
        .await;
    assert_eq!(r.status, 200);
    assert_eq!(r.header("X-Transmission-Session-Id"), Some(id.as_str()));
    assert!(
        r.header("Content-Type")
            .unwrap()
            .starts_with("application/json")
    );
    let body = r.json();
    assert_eq!(body["result"], "success");
    assert_eq!(body["tag"], 1);
    let args = &body["arguments"];
    assert_eq!(
        args["version"],
        format!("4.0.6 (nertorrent {})", env!("CARGO_PKG_VERSION"))
    );
    assert_eq!(args["rpc-version"], 17);
    assert_eq!(
        args["download-dir"],
        d.download_dir.to_string_lossy().as_ref()
    );

    // session-stats is what Sonarr's "Test" button calls.
    let r = d
        .request("POST", path, &with_id, &rpc_body("session-stats"))
        .await;
    assert_eq!(r.json()["result"], "success");

    // session-set round trip, saved next to the state.
    let set = json!({"method": "session-set", "arguments": {"speed-limit-up": 77, "speed-limit-up-enabled": true}});
    let r = d.request("POST", path, &with_id, &set.to_string()).await;
    assert_eq!(r.json()["result"], "success");
    let r = d
        .request("POST", path, &with_id, &rpc_body("session-get"))
        .await;
    assert_eq!(r.json()["arguments"]["speed-limit-up"], 77);
    let saved = state::load(&state::path(&d.state_dir)).unwrap().unwrap();
    assert_eq!(saved.speed_limit_up, 77);

    // Unknown methods return an RPC error with HTTP 200.
    let r = d
        .request("POST", path, &with_id, &rpc_body("unknown-rpc"))
        .await;
    assert_eq!(r.status, 200);
    assert_eq!(r.json()["result"], "method name not recognized");

    // Other paths, GET on the RPC path, and bad JSON.
    assert_eq!(d.request("POST", "/nope", &with_id, "{}").await.status, 404);
    let r = d.request("GET", path, &[], "").await;
    assert_eq!(r.status, 409);
    assert_eq!(r.header("X-Transmission-Session-Id"), Some(id.as_str()));
    assert_eq!(d.request("POST", path, &with_id, "{oops").await.status, 400);

    d.shutdown().await;
}

#[tokio::test]
async fn basic_auth_is_required_when_a_password_is_set() {
    let d = start("username = \"sonarr\"\npassword = \"s3cret\"").await;
    let path = "/transmission/rpc";
    let creds = |u: &str, p: &str| {
        format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode(format!("{u}:{p}"))
        )
    };

    let r = d.request("POST", path, &[], &rpc_body("session-get")).await;
    assert_eq!(r.status, 401);
    assert_eq!(r.header("WWW-Authenticate"), Some("Basic realm=\"ntd\""));

    let wrong = [("Authorization", creds("sonarr", "nope"))];
    assert_eq!(
        d.request("POST", path, &wrong, &rpc_body("session-get"))
            .await
            .status,
        401
    );

    let right = [("Authorization", creds("sonarr", "s3cret"))];
    let r = d
        .request("POST", path, &right, &rpc_body("session-get"))
        .await;
    assert_eq!(r.status, 409);
    let id = r.header("X-Transmission-Session-Id").unwrap().to_owned();
    let both = [
        ("Authorization", creds("sonarr", "s3cret")),
        ("X-Transmission-Session-Id", id),
    ];
    let r = d
        .request("POST", path, &both, &rpc_body("session-get"))
        .await;
    assert_eq!(r.status, 200);
    assert_eq!(r.json()["result"], "success");

    d.shutdown().await;
}

#[tokio::test]
async fn shutdown_does_not_hang_on_an_idle_keep_alive_connection() {
    let d = start("").await;
    // Open a connection and leave it idle; the server must still stop within the grace time.
    let _idle = TcpStream::connect(d.addr()).await.unwrap();
    d.shutdown().await;
}
