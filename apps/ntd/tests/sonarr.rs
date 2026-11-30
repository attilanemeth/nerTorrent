#![allow(clippy::unwrap_used)]
//! Replays the request bodies from Sonarr's TransmissionProxy against the loopback daemon.
//! The only substitutions are the test torrent's generated metainfo and lowercase info hash.

mod support;

use std::time::Duration;

use base64::Engine as _;
use nt_engine::create::{CancelToken, CreateFormat, CreateOptions, create_torrent};
use ntdaemon::http::SESSION_ID_HEADER;
use serde_json::{Value, json};
use tokio::time::{sleep, timeout};

use support::{Daemon, start, start_in_process};

const AUTH_CONFIG: &str = "username = \"sonarr\"\npassword = \"test-password\"";
const PATH: &str = "/transmission/rpc";
const SESSION: &str = include_str!("fixtures/sonarr/session-get.json");
const ADD: &str = include_str!("fixtures/sonarr/torrent-add.json");
const SET_SEEDING: &str = include_str!("fixtures/sonarr/torrent-set-seeding.json");
const GET: &str = include_str!("fixtures/sonarr/torrent-get.json");
const SET_LABELS: &str = include_str!("fixtures/sonarr/torrent-set-labels.json");
const REMOVE: &str = include_str!("fixtures/sonarr/torrent-remove.json");
const PAYLOAD: &[u8] = b"Complete local data for the Sonarr RPC replay. No peers required.";

async fn rpc(daemon: &Daemon, headers: &[(&str, String)], body: &str) -> Value {
    let response = daemon.request("POST", PATH, headers, body).await;
    assert_eq!(response.status, 200);
    let json = response.json();
    assert_eq!(json["result"], "success", "{json}");
    json["arguments"].clone()
}

#[tokio::test]
async fn sonarr_replays_a_complete_torrent_from_add_through_import_and_removal() {
    let daemon = start(AUTH_CONFIG).await;
    timeout(Duration::from_secs(20), replay(&daemon))
        .await
        .expect("Sonarr replay completes");
    daemon.shutdown().await;
}

#[tokio::test]
async fn sonarr_replays_through_the_http_handler_without_sockets() {
    let daemon = start_in_process(AUTH_CONFIG).await;
    timeout(Duration::from_secs(20), replay(&daemon))
        .await
        .expect("Sonarr replay completes");
    daemon.shutdown().await;
}

async fn replay(daemon: &Daemon) {
    let auth = (
        "Authorization",
        format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("sonarr:test-password")
        ),
    );

    // Sonarr learns the session id with a GET before its first JSON POST.
    let challenge = daemon
        .request("GET", PATH, std::slice::from_ref(&auth), "")
        .await;
    assert_eq!(challenge.status, 409);
    let session_id = challenge.header(SESSION_ID_HEADER).expect("session id");
    assert_eq!(session_id.len(), 48);
    let headers = [auth, (SESSION_ID_HEADER, session_id.to_owned())];
    let session = rpc(daemon, &headers, SESSION).await;
    assert_eq!(
        session["version"],
        format!("4.0.6 (nertorrent {})", env!("CARGO_PKG_VERSION"))
    );
    assert_eq!(session["rpc-version"], 17);
    assert_eq!(
        session["download-dir"],
        daemon.download_dir.to_string_lossy().as_ref()
    );

    let payload = daemon.download_dir.join("sonarr-replay.mkv");
    std::fs::write(&payload, PAYLOAD).unwrap();
    let created = create_torrent(
        &CreateOptions {
            source: payload.clone(),
            output: daemon.state_dir.join("sonarr-replay.torrent"),
            format: CreateFormat::V1,
            piece_size: None,
            trackers: vec![],
            web_seeds: vec![],
            comment: None,
            private: false,
            overwrite: false,
        },
        &CancelToken::default(),
        |_| {},
    )
    .expect("create replay torrent");
    let hash = created
        .magnet
        .strip_prefix("magnet:?xt=urn:btih:")
        .unwrap()
        .split('&')
        .next()
        .unwrap();
    assert_eq!(hash.len(), 40);
    assert_eq!(hash, hash.to_ascii_lowercase());
    let metainfo =
        base64::engine::general_purpose::STANDARD.encode(std::fs::read(&created.output).unwrap());
    let added = rpc(daemon, &headers, &ADD.replace("${METAINFO}", &metainfo)).await;
    // No intervening snapshot poll before Sonarr addresses the add by info hash.
    rpc(daemon, &headers, &SET_SEEDING.replace("${HASH}", hash)).await;
    let added_id = added["torrent-added"]["id"].as_u64().expect("numeric id");
    assert_eq!(
        added["torrent-added"],
        json!({
            "id": added_id, "name": created.name, "hashString": hash
        })
    );

    let torrent = loop {
        let reply = rpc(daemon, &headers, GET).await;
        let torrents = reply["torrents"].as_array().expect("torrent list");
        assert_eq!(torrents.len(), 1);
        assert_eq!(torrents[0]["errorString"], "");
        if torrents[0]["status"] == 6 {
            break torrents[0].clone();
        }
        sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(
        torrent,
        json!({
            "id": added_id,
            "hashString": hash,
            "name": created.name,
            "downloadDir": daemon.download_dir.to_string_lossy(),
            "totalSize": PAYLOAD.len(),
            "leftUntilDone": 0,
            "isFinished": false,
            "eta": -1,
            "status": 6,
            "secondsDownloading": 0,
            "secondsSeeding": 0,
            "errorString": "",
            "uploadedEver": 0,
            "downloadedEver": 0,
            "seedRatioLimit": 1.5,
            "seedRatioMode": 1,
            "seedIdleLimit": 30,
            "seedIdleMode": 1,
            "fileCount": 1,
            "file-count": 1,
            "labels": ["sonarr"]
        })
    );

    rpc(daemon, &headers, &SET_LABELS.replace("${HASH}", hash)).await;
    let updated = rpc(daemon, &headers, GET).await;
    assert_eq!(updated["torrents"][0]["labels"], json!(["sonarr-imported"]));
    assert_eq!(updated["torrents"][0]["seedRatioLimit"], 1.5);

    rpc(daemon, &headers, &REMOVE.replace("${HASH}", hash)).await;
    assert_eq!(rpc(daemon, &headers, GET).await["torrents"], json!([]));
    while payload.exists() {
        sleep(Duration::from_millis(50)).await;
    }
}
