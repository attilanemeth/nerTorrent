#![allow(clippy::unwrap_used)]
//! Replays Sonarr requests and checks Transmission add and removal compatibility.

#[path = "sonarr/file_selection.rs"]
mod file_selection;
#[path = "sonarr/remote_clients.rs"]
mod remote_clients;
mod support;

use std::time::Duration;

use base64::Engine as _;
use nt_engine::Engine;
use nt_engine::create::{CancelToken, CreateFormat, CreateOptions, create_torrent};
use ntdaemon::http::SESSION_ID_HEADER;
use serde_json::{Value, json};
use tokio::time::{sleep, timeout};

use support::{Daemon, start, start_in_process, start_in_process_from, start_with_engine};

const AUTH_CONFIG: &str = "username = \"sonarr\"\npassword = \"test-password\"";
const PATH: &str = "/transmission/rpc";
const SESSION: &str = include_str!("fixtures/sonarr/session-get.json");
const ADD: &str = include_str!("fixtures/sonarr/torrent-add.json");
const SET_SEEDING: &str = include_str!("fixtures/sonarr/torrent-set-seeding.json");
const GET: &str = include_str!("fixtures/sonarr/torrent-get.json");
const GET_RATIO: &str = r#"{"method":"torrent-get","arguments":{"fields":["uploadRatio"]}}"#;
const SET_LABELS: &str = include_str!("fixtures/sonarr/torrent-set-labels.json");
const REMOVE: &str = include_str!("fixtures/sonarr/torrent-remove.json");
const PAYLOAD: &[u8] = b"Complete local data for the Sonarr RPC replay. No peers required.";
const SINGLE_V1: &[u8] =
    include_bytes!("../../../crates/nt-metainfo/tests/fixtures/builder/single-v1.torrent");
const SINGLE_V2: &[u8] =
    include_bytes!("../../../crates/nt-metainfo/tests/fixtures/builder/single-v2.torrent");
const SINGLE_HYBRID: &[u8] =
    include_bytes!("../../../crates/nt-metainfo/tests/fixtures/builder/single-hybrid.torrent");

async fn rpc(daemon: &Daemon, headers: &[(&str, String)], body: &str) -> Value {
    let json = rpc_response(daemon, headers, body).await;
    assert_eq!(json["result"], "success", "{json}");
    json["arguments"].clone()
}

async fn rpc_response(daemon: &Daemon, headers: &[(&str, String)], body: &str) -> Value {
    let response = daemon.request("POST", PATH, headers, body).await;
    assert_eq!(response.status, 200);
    response.json()
}

async fn rpc_headers(daemon: &Daemon) -> [(&'static str, String); 2] {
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
    [auth, (SESSION_ID_HEADER, session_id.to_owned())]
}

async fn native_headers(daemon: &Daemon) -> [(&'static str, String); 2] {
    let login = daemon
        .request(
            "POST",
            "/api/v1/login",
            &[("X-NT-Request", "1".into())],
            r#"{"username":"sonarr","password":"test-password"}"#,
        )
        .await;
    assert_eq!(login.status, 204);
    let cookie = login
        .header("set-cookie")
        .unwrap()
        .split(';')
        .next()
        .unwrap();
    [("X-NT-Request", "1".into()), ("Cookie", cookie.into())]
}

fn paused_add(metainfo: &[u8]) -> String {
    json!({
        "method": "torrent-add",
        "arguments": {
            "metainfo": base64::engine::general_purpose::STANDARD.encode(metainfo),
            "paused": true
        }
    })
    .to_string()
}

async fn rpc_call(
    daemon: &Daemon,
    headers: &[(&str, String)],
    method: &str,
    arguments: Value,
) -> Value {
    rpc(
        daemon,
        headers,
        &json!({"method": method, "arguments": arguments}).to_string(),
    )
    .await
}

async fn configure_sonarr_label_folders(daemon: &Daemon) {
    let response = daemon
        .request(
            "POST",
            "/api/v1/cmd/set_session_settings",
            &native_headers(daemon).await,
            &json!({"label_definitions": [
                {"name": "Sonarr", "download_dir": daemon.download_dir.join("tv")},
                {"name": "sonarr-imported", "download_dir": daemon.download_dir.join("imported")}
            ]})
            .to_string(),
        )
        .await;
    assert_eq!(response.status, 200);
}

#[tokio::test]
async fn label_selects_destination_without_download_dir() {
    let daemon = start_in_process(AUTH_CONFIG).await;
    let headers = rpc_headers(&daemon).await;
    configure_sonarr_label_folders(&daemon).await;
    let (_, hash, metainfo) = create_replay_payload(&daemon);
    rpc(&daemon, &headers, &ADD.replace("${METAINFO}", &metainfo)).await;
    let result = rpc_call(
        &daemon,
        &headers,
        "torrent-get",
        json!({
            "ids": [hash], "fields": ["downloadDir", "labels"]
        }),
    )
    .await;
    assert_eq!(
        result["torrents"][0],
        json!({
            "downloadDir": daemon.download_dir.join("tv"), "labels": ["sonarr"]
        })
    );

    let manual = daemon.download_dir.join("manual");
    let added = rpc_call(
        &daemon,
        &headers,
        "torrent-add",
        json!({
            "filename": "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567",
            "download-dir": manual, "labels": ["sonarr"], "paused": true
        }),
    )
    .await;
    let result = rpc_call(
        &daemon,
        &headers,
        "torrent-get",
        json!({
            "ids": [added["torrent-added"]["id"]], "fields": ["downloadDir", "labels"]
        }),
    )
    .await;
    assert_eq!(
        result["torrents"][0],
        json!({"downloadDir": manual, "labels": ["sonarr"]})
    );
    daemon.shutdown().await;
}

#[tokio::test]
async fn relabel_after_import_keeps_destination() {
    let daemon = start_in_process(AUTH_CONFIG).await;
    let headers = rpc_headers(&daemon).await;
    configure_sonarr_label_folders(&daemon).await;
    let (payload, hash, metainfo) = create_replay_payload(&daemon);
    let tv = daemon.download_dir.join("tv");
    std::fs::create_dir(&tv).unwrap();
    let stored = tv.join(payload.file_name().unwrap());
    std::fs::rename(payload, &stored).unwrap();
    rpc(&daemon, &headers, &ADD.replace("${METAINFO}", &metainfo)).await;
    rpc(&daemon, &headers, &SET_LABELS.replace("${HASH}", &hash)).await;
    let result = rpc_call(
        &daemon,
        &headers,
        "torrent-get",
        json!({
            "ids": [hash], "fields": ["downloadDir", "labels"]
        }),
    )
    .await;
    assert_eq!(
        result["torrents"][0],
        json!({
            "downloadDir": tv, "labels": ["sonarr-imported"]
        })
    );
    assert_eq!(std::fs::read(stored).unwrap(), PAYLOAD);
    assert!(!daemon.download_dir.join("imported").exists());
    daemon.shutdown().await;
}

// HasReachedSeedLimit in Sonarr and Radarr with RemoveCompletedDownloads enabled.
fn can_be_removed(torrent: &Value, session: &Value) -> bool {
    let stopped = torrent["status"] == 0;
    let seeding = torrent["status"] == 6;
    let downloaded = torrent["downloadedEver"].as_u64().unwrap();
    let ratio = if downloaded == 0 {
        0.0
    } else {
        torrent["uploadedEver"].as_u64().unwrap() as f64 / downloaded as f64
    };
    let ratio_reached = stopped
        && match torrent["seedRatioMode"].as_u64().unwrap() {
            0 => {
                session["seedRatioLimited"] == true
                    && ratio >= session["seedRatioLimit"].as_f64().unwrap()
            }
            1 => ratio >= torrent["seedRatioLimit"].as_f64().unwrap(),
            _ => false,
        };
    ratio_reached
        || match torrent["seedIdleMode"].as_u64().unwrap() {
            0 => stopped && session["idle-seeding-limit-enabled"] == true,
            1 => {
                (stopped || seeding)
                    && torrent["secondsSeeding"].as_u64().unwrap()
                        > torrent["seedIdleLimit"].as_u64().unwrap() * 60
            }
            _ => false,
        }
}

async fn wait_for_torrent(
    daemon: &Daemon,
    headers: &[(&str, String)],
    predicate: impl Fn(&Value) -> bool,
) -> Value {
    timeout(Duration::from_secs(10), async {
        loop {
            let reply = rpc(daemon, headers, GET).await;
            let row = &reply["torrents"][0];
            assert_eq!(row["errorString"], "", "{row}");
            if predicate(row) {
                return row.clone();
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("torrent reaches the expected state")
}

#[tokio::test]
async fn sonarr_removes_a_time_goal_torrent_after_restart() {
    let daemon = start_in_process(AUTH_CONFIG).await;
    let headers = rpc_headers(&daemon).await;
    rpc_call(
        &daemon,
        &headers,
        "session-set",
        json!({"seedRatioLimit": 3.0, "seedRatioLimited": true}),
    )
    .await;
    let (_, _, metainfo) = create_replay_payload(&daemon);
    rpc(&daemon, &headers, &ADD.replace("${METAINFO}", &metainfo)).await;
    wait_for_torrent(&daemon, &headers, |row| row["status"] == 6).await;
    rpc_call(
        &daemon,
        &headers,
        "torrent-set",
        json!({"seedIdleMode": 1, "seedIdleLimit": 0}),
    )
    .await;
    rpc_call(
        &daemon,
        &headers,
        "session-set",
        json!({"seedRatioLimit": 4.0}),
    )
    .await;
    let stopped = wait_for_torrent(&daemon, &headers, |row| row["status"] == 0).await;
    let session = rpc(&daemon, &headers, SESSION).await;
    assert_eq!(stopped["isFinished"], true);
    assert_eq!(stopped["leftUntilDone"], 0);
    assert_eq!(stopped["seedRatioMode"], 0);
    assert_eq!(stopped["seedRatioLimit"], 4.0);
    assert_eq!(stopped["seedIdleMode"], 1);
    assert!(can_be_removed(&stopped, &session), "{stopped}");

    let daemon = start_in_process_from(daemon.stop().await, AUTH_CONFIG).await;
    let headers = rpc_headers(&daemon).await;
    let restored = &rpc(&daemon, &headers, GET).await["torrents"][0];
    assert_eq!(restored, &stopped);
    assert!(can_be_removed(
        restored,
        &rpc(&daemon, &headers, SESSION).await
    ));
    rpc_call(&daemon, &headers, "torrent-remove", json!({})).await;
    assert_eq!(rpc(&daemon, &headers, GET).await["torrents"], json!([]));
    daemon.shutdown().await;
}

#[tokio::test]
async fn sonarr_replays_legacy_time_boundary_for_goal_stop_and_manual_pause() {
    for goal_stop in [true, false] {
        let daemon = start_in_process(AUTH_CONFIG).await;
        let headers = rpc_headers(&daemon).await;
        let (_, _, metainfo) = create_replay_payload(&daemon);
        rpc(&daemon, &headers, &ADD.replace("${METAINFO}", &metainfo)).await;
        wait_for_torrent(&daemon, &headers, |row| row["status"] == 6).await;
        if goal_stop {
            rpc_call(
                &daemon,
                &headers,
                "torrent-set",
                json!({"seedIdleMode": 1, "seedIdleLimit": 0}),
            )
            .await;
        } else {
            rpc_call(&daemon, &headers, "torrent-stop", json!({})).await;
        }
        let stopped = wait_for_torrent(&daemon, &headers, |row| row["status"] == 0).await;
        assert_eq!(stopped["isFinished"], goal_stop);
        rpc_call(
            &daemon,
            &headers,
            "torrent-set",
            json!({"seedIdleMode": 1, "seedIdleLimit": 60}),
        )
        .await;

        let mut dir = daemon.stop().await;
        let list = dir.path().join("state/torrents.json");
        let mut saved: Value = serde_json::from_slice(&std::fs::read(&list).unwrap()).unwrap();
        saved.as_object_mut().unwrap().remove("seed_time_migrated");
        saved["torrents"][0]["totals"]["seeding_secs"] = json!(3600);
        saved["torrents"][0]["totals"]["active_secs"] = json!(3600);
        std::fs::write(&list, serde_json::to_vec(&saved).unwrap()).unwrap();

        for _ in 0..2 {
            let daemon = start_in_process_from(dir, AUTH_CONFIG).await;
            let headers = rpc_headers(&daemon).await;
            let session = rpc(&daemon, &headers, SESSION).await;
            let reply = rpc(&daemon, &headers, GET).await;
            let row = &reply["torrents"][0];
            assert_eq!(row["status"], 0);
            assert_eq!(row["isFinished"], goal_stop);
            assert_eq!(row["leftUntilDone"], 0);
            assert_eq!(row["seedIdleMode"], 1);
            assert_eq!(row["seedIdleLimit"], 60);
            assert_eq!(row["secondsSeeding"], 3600 + u64::from(goal_stop));
            assert_eq!(row["secondsDownloading"], 0);
            assert_eq!(can_be_removed(row, &session), goal_stop, "{row}");
            let saved: Value = serde_json::from_slice(&std::fs::read(&list).unwrap()).unwrap();
            assert_eq!(saved["seed_time_migrated"], true);
            dir = daemon.stop().await;
        }

        if goal_stop {
            let daemon = start_in_process_from(dir, AUTH_CONFIG).await;
            let headers = rpc_headers(&daemon).await;
            rpc_call(&daemon, &headers, "torrent-start", json!({})).await;
            let resumed = wait_for_torrent(&daemon, &headers, |row| row["status"] == 6).await;
            assert!(
                resumed["secondsSeeding"].as_u64().unwrap() >= 3601,
                "{resumed}"
            );
            daemon.shutdown().await;
        }
    }
}

#[tokio::test]
async fn sonarr_reads_the_running_seed_clock_between_snapshot_changes() {
    let daemon = start_in_process(AUTH_CONFIG).await;
    let headers = rpc_headers(&daemon).await;
    let (_, _, metainfo) = create_replay_payload(&daemon);
    rpc(&daemon, &headers, &ADD.replace("${METAINFO}", &metainfo)).await;
    let first = wait_for_torrent(&daemon, &headers, |row| row["status"] == 6).await;
    let initial = first["secondsSeeding"].as_u64().unwrap();
    let later = timeout(
        Duration::from_secs(3),
        wait_for_torrent(&daemon, &headers, |row| {
            row["secondsSeeding"].as_u64().unwrap() > initial
        }),
    )
    .await
    .expect("RPC reads the clock without waiting for a quiet seed heartbeat");
    assert_eq!(later["secondsDownloading"], 0);
    daemon.shutdown().await;
}

#[tokio::test]
async fn sonarr_waits_for_credited_seeding_time_after_a_long_stall() {
    let mut runtime = None;
    let daemon = start_with_engine(tempfile::tempdir().unwrap(), AUTH_CONFIG, true, |config| {
        let (engine, handle) = Engine::start_with_test_clock(config).unwrap();
        runtime = Some(handle);
        engine
    })
    .await;
    let runtime = runtime.unwrap();
    let headers = rpc_headers(&daemon).await;
    let (_, _, metainfo) = create_replay_payload(&daemon);
    rpc(&daemon, &headers, &ADD.replace("${METAINFO}", &metainfo)).await;
    wait_for_torrent(&daemon, &headers, |row| row["status"] == 6).await;

    // Keep virtual time from auto-advancing during the RPC calls.
    let daemon = runtime
        .clone()
        .spawn_blocking(move || {
            runtime.block_on(async {
                tokio::time::pause();
                let goal = json!({"seedIdleMode": 1, "seedIdleLimit": 1});
                rpc_call(&daemon, &headers, "torrent-set", goal.clone()).await;
                let session = rpc(&daemon, &headers, SESSION).await;
                let before = rpc(&daemon, &headers, GET).await;
                let before = before["torrents"][0]["secondsSeeding"].as_u64().unwrap();
                tokio::time::advance(Duration::from_secs(65)).await;

                let reply = rpc(&daemon, &headers, GET).await;
                let row = &reply["torrents"][0];
                assert_eq!(row["status"], 6, "{row}");
                assert!(!can_be_removed(row, &session), "{row}");
                let credited = row["secondsSeeding"].as_u64().unwrap();
                assert_eq!(credited, before + 5, "{row}");

                // Wait for the queue to observe the jump before starting the next interval.
                rpc_call(&daemon, &headers, "torrent-set", goal.clone()).await;
                // Let the queue observe ordinary intervals up to the strict minute boundary.
                for _ in credited..60 {
                    tokio::time::advance(Duration::from_secs(1)).await;
                    // The queue task runs on the engine thread, not on this one, so under load
                    // it can lag behind `advance`. Its goal message is answered only after a
                    // queue step, so this round trip makes it observe every virtual second in
                    // order, whatever the machine load.
                    rpc_call(&daemon, &headers, "torrent-set", goal.clone()).await;
                    let reply = rpc(&daemon, &headers, GET).await;
                    assert_eq!(reply["torrents"][0]["status"], 6, "{reply}");
                }
                let reply = rpc(&daemon, &headers, GET).await;
                let row = &reply["torrents"][0];
                assert_eq!(row["secondsSeeding"], 60, "{row}");
                assert!(!can_be_removed(row, &session), "{row}");
                tokio::time::advance(Duration::from_secs(1)).await;
                tokio::time::resume();
                let stopped = wait_for_torrent(&daemon, &headers, |row| row["status"] == 0).await;
                assert_eq!(stopped["isFinished"], true, "{stopped}");
                assert!(can_be_removed(&stopped, &session), "{stopped}");
                daemon
            })
        })
        .await
        .unwrap();
    daemon.shutdown().await;
}

#[tokio::test]
async fn sonarr_replays_ratio_goal_stops_with_downloaded_and_pre_existing_payloads() {
    let daemon = start_in_process(AUTH_CONFIG).await;
    let headers = rpc_headers(&daemon).await;
    let (_, _, metainfo) = create_replay_payload(&daemon);
    rpc(&daemon, &headers, &ADD.replace("${METAINFO}", &metainfo)).await;
    rpc_call(
        &daemon,
        &headers,
        "torrent-set",
        json!({"seedRatioMode": 1, "seedRatioLimit": 0}),
    )
    .await;
    let stopped = wait_for_torrent(&daemon, &headers, |row| row["isFinished"] == true).await;
    assert_eq!(stopped["seedIdleMode"], 0);
    assert_eq!(stopped["downloadedEver"], 0);
    assert!(can_be_removed(
        &stopped,
        &rpc(&daemon, &headers, SESSION).await
    ));
    rpc_call(
        &daemon,
        &headers,
        "torrent-set",
        json!({"seedRatioLimit": 1.5}),
    )
    .await;
    let mut dir = daemon.stop().await;

    // Replay the real pause record with transfer totals for a completed download and
    // for a local seed. Only the counters vary between the two recorded cases.
    let list = dir.path().join("state/torrents.json");
    let mut saved: Value = serde_json::from_slice(&std::fs::read(&list).unwrap()).unwrap();
    let size = PAYLOAD.len() as u64;
    for (downloaded, removable) in [(size, true), (0, false)] {
        saved["torrents"][0]["totals"]["uploaded"] = json!(size * 2);
        saved["torrents"][0]["totals"]["downloaded"] = json!(downloaded);
        std::fs::write(&list, serde_json::to_vec(&saved).unwrap()).unwrap();
        let daemon = start_in_process_from(dir, AUTH_CONFIG).await;
        let headers = rpc_headers(&daemon).await;
        let session = rpc(&daemon, &headers, SESSION).await;
        let reply = rpc(&daemon, &headers, GET).await;
        let row = &reply["torrents"][0];
        assert_eq!(row["status"], 0);
        assert_eq!(row["isFinished"], true);
        assert_eq!(row["seedRatioMode"], 1);
        assert_eq!(row["seedRatioLimit"], 1.5);
        assert_eq!(row["downloadedEver"], downloaded);
        assert_eq!(can_be_removed(row, &session), removable, "{row}");
        let ratio = rpc(&daemon, &headers, GET_RATIO).await;
        assert_eq!(ratio["torrents"][0]["uploadRatio"], 2.0);
        dir = daemon.stop().await;
    }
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
async fn sonarr_waits_for_the_completion_move_before_importing() {
    let daemon = start(AUTH_CONFIG).await;
    let headers = rpc_headers(&daemon).await;
    let staging = daemon.download_dir.join("staging");
    let target = daemon.download_dir.join("complete");
    std::fs::create_dir(&target).unwrap();
    rpc_call(
        &daemon,
        &headers,
        "session-set",
        json!({"incomplete-dir": staging, "incomplete-dir-enabled": true}),
    )
    .await;

    let (payload, _, metainfo) = create_replay_payload(&daemon);
    let staged_file = staging.join(payload.file_name().unwrap());
    let final_file = target.join(payload.file_name().unwrap());
    std::fs::rename(payload, &staged_file).unwrap();
    let added = rpc_call(
        &daemon,
        &headers,
        "torrent-add",
        json!({"metainfo": metainfo, "download-dir": target, "paused": true}),
    )
    .await;
    let id = added["torrent-added"]["id"].as_u64().unwrap();

    // Keep the destination unavailable after add so polling observes a durable download
    // with an outstanding move, regardless of how quickly the engine checks the data.
    std::fs::remove_dir(&target).unwrap();
    std::fs::write(&target, b"blocks the completion move").unwrap();
    rpc_call(&daemon, &headers, "torrent-start", json!({"ids": [id]})).await;
    timeout(Duration::from_secs(10), async {
        loop {
            let reply = rpc(&daemon, &headers, GET).await;
            let row = &reply["torrents"][0];
            assert_eq!(row["downloadDir"], target.to_str().unwrap());
            assert_ne!(row["status"], 6, "{row}");
            assert_eq!(row["isFinished"], false, "{row}");
            if row["errorString"] != "" {
                assert_eq!(row["leftUntilDone"], 0, "{row}");
                assert_eq!(row["status"], 4, "{row}");
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("completion move reports the unavailable target");
    assert!(staged_file.is_file());
    assert!(!final_file.exists());

    std::fs::remove_file(&target).unwrap();
    std::fs::create_dir(&target).unwrap();
    rpc_call(&daemon, &headers, "torrent-start", json!({"ids": [id]})).await;
    timeout(Duration::from_secs(10), async {
        loop {
            let reply = rpc(&daemon, &headers, GET).await;
            let row = &reply["torrents"][0];
            assert_eq!(row["downloadDir"], target.to_str().unwrap());
            if row["status"] == 6 {
                assert_eq!(row["errorString"], "");
                assert_eq!(std::fs::read(&final_file).unwrap(), PAYLOAD);
                assert!(!staged_file.exists());
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the retry moves the payload before reporting seeding");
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

#[tokio::test(start_paused = true)]
async fn native_remove_between_rpc_samples_is_reported_as_recently_removed() {
    // Freeze the Tokio clock before the RPC actor starts so its first periodic
    // sample cannot run while the engine handles the add and remove.
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        runtime.block_on(async {
            let now = tokio::time::Instant::now();
            let daemon = start_in_process(AUTH_CONFIG).await;
            let headers = rpc_headers(&daemon).await;
            let login = daemon
                .request(
                    "POST",
                    "/api/v1/login",
                    &[("X-NT-Request", "1".into())],
                    r#"{"username":"sonarr","password":"test-password"}"#,
                )
                .await;
            assert_eq!(login.status, 204);
            let cookie = login
                .header("set-cookie")
                .unwrap()
                .split(';')
                .next()
                .unwrap();

            let added = rpc(&daemon, &headers, &paused_add(SINGLE_V1)).await;
            let id = added["torrent-added"]["id"].as_u64().unwrap();
            let removed = daemon
                .request(
                    "POST",
                    "/api/v1/cmd/remove",
                    &[("X-NT-Request", "1".into()), ("Cookie", cookie.into())],
                    &json!({"ids": [id.to_string()], "deleteFiles": false}).to_string(),
                )
                .await;
            assert_eq!(removed.status, 200);
            assert_eq!(tokio::time::Instant::now(), now);
            let request = json!({
                "method": "torrent-get",
                "arguments": {"ids": "recently-active", "fields": ["id"]}
            });
            assert_eq!(
                rpc(&daemon, &headers, &request.to_string()).await,
                json!({"torrents": [], "removed": [id]})
            );
            daemon.shutdown().await;
        });
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn torrent_add_applies_files_unwanted_and_priority_lists() {
    let daemon = start_in_process(AUTH_CONFIG).await;
    let headers = rpc_headers(&daemon).await;
    let source = daemon.download_dir.join("selection");
    std::fs::create_dir(&source).unwrap();
    // Give each file its own piece so the wanted data can finish without b.bin.
    std::fs::write(source.join("a.bin"), vec![1; 16 * 1024]).unwrap();
    std::fs::write(source.join("b.bin"), vec![2; 16 * 1024]).unwrap();
    let created = create_torrent(
        &CreateOptions {
            source: source.clone(),
            output: daemon.download_dir.join("selection.torrent"),
            format: CreateFormat::V1,
            piece_size: Some(16 * 1024),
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
    std::fs::remove_file(source.join("b.bin")).unwrap();
    let metainfo =
        base64::engine::general_purpose::STANDARD.encode(std::fs::read(created.output).unwrap());
    let add = json!({
        "method": "torrent-add",
        "arguments": {
            "metainfo": metainfo,
            "paused": true,
            "files-unwanted": [0, 1],
            "files-wanted": [0],
            "priority-low": [0, 1],
            "priority-normal": [0],
            "priority-high": [0, 1],
        }
    });
    let mut invalid = add.clone();
    invalid["arguments"]["files-unwanted"] = json!([2]);
    let response = rpc_response(&daemon, &headers, &invalid.to_string()).await;
    assert_eq!(response["result"], "file index 2 is out of range (2 files)");

    let added = rpc(&daemon, &headers, &add.to_string()).await;
    let id = added["torrent-added"]["id"].as_u64().unwrap();
    let native = native_headers(&daemon).await;
    let detail = daemon
        .request(
            "POST",
            "/api/v1/cmd/get_detail",
            &native,
            &json!({"id": id.to_string(), "general": false, "parts": {"files": true}}).to_string(),
        )
        .await;
    assert_eq!(detail.status, 200);
    let detail = detail.json();
    assert_eq!(detail["parts"]["files"][0]["priority"], "high");
    assert_eq!(detail["parts"]["files"][1]["priority"], "skip");

    let get = json!({
        "method": "torrent-get",
        "arguments": {
            "ids": [id],
            "fields": ["status", "sizeWhenDone", "leftUntilDone", "percentDone"]
        }
    })
    .to_string();
    let paused = &rpc(&daemon, &headers, &get).await["torrents"][0];
    assert_eq!(paused["sizeWhenDone"], 16 * 1024);
    assert_eq!(paused["leftUntilDone"], 16 * 1024);
    assert_eq!(paused["percentDone"], 0.0);

    // Normal start reaches completion using the selection set by torrent-add.
    let start = json!({"method": "torrent-start", "arguments": {"ids": [id]}});
    rpc(&daemon, &headers, &start.to_string()).await;
    let completed = timeout(Duration::from_secs(10), async {
        loop {
            let result = rpc(&daemon, &headers, &get).await;
            if result["torrents"][0]["status"] == 6 {
                break result["torrents"][0].clone();
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(completed["sizeWhenDone"], 16 * 1024);
    assert_eq!(completed["leftUntilDone"], 0);
    assert_eq!(completed["percentDone"], 1.0);
    assert!(!source.join("b.bin").exists());
    daemon.shutdown().await;
}

#[tokio::test]
async fn native_json_upload_applies_file_priorities() {
    let daemon = start_in_process(AUTH_CONFIG).await;
    let native = native_headers(&daemon).await;
    let [csrf, cookie] = native.clone();
    let headers = [csrf, cookie, ("Content-Type", "application/json".into())];
    let mut body = json!({
        "metainfo": base64::engine::general_purpose::STANDARD.encode(SINGLE_V1),
        "savePath": daemon.download_dir,
        "paused": true,
        "filePriorities": [["1", "skip"]],
    });
    let bad = daemon
        .request("POST", "/api/v1/torrents", &headers, &body.to_string())
        .await;
    assert_eq!(bad.status, 422);
    body["filePriorities"] = json!([["0", "skip"]]);
    let added = daemon
        .request("POST", "/api/v1/torrents", &headers, &body.to_string())
        .await;
    assert_eq!(added.status, 200);
    let detail = daemon
        .request(
            "POST",
            "/api/v1/cmd/get_detail",
            &native,
            &json!({"id": added.json()["id"], "general": false, "parts": {"files": true}})
                .to_string(),
        )
        .await;
    assert_eq!(detail.status, 200);
    assert_eq!(detail.json()["parts"]["files"][0]["priority"], "skip");
    daemon.shutdown().await;
}

#[tokio::test]
async fn torrent_add_rejects_different_info_hashes_with_the_same_output_path() {
    let daemon = start_in_process(AUTH_CONFIG).await;
    let headers = rpc_headers(&daemon).await;
    // Both fixtures write solo.bin. One has a v1 info hash and the other a v2 info hash.
    let added = rpc(&daemon, &headers, &paused_add(SINGLE_V1)).await;
    let id = added["torrent-added"]["id"].as_u64().unwrap();
    assert_eq!(added["torrent-added"]["name"], "solo.bin");
    assert_eq!(
        rpc_response(&daemon, &headers, &paused_add(SINGLE_V2)).await,
        json!({"result": format!("output path conflicts with torrent {id}"), "arguments": {}})
    );
    daemon.shutdown().await;
}

#[tokio::test]
async fn duplicate_add_reports_the_existing_identity_for_all_hash_formats() {
    let cases = [
        (
            SINGLE_V1,
            "efbaa2e9c8b70548719bf603ef84d3a4110e14f5",
            "xt=urn%3Abtih%3A565KF2OIW4CUQ4M36YB67BGTUQIQ4FHV",
        ),
        (
            SINGLE_V2,
            "b77cd322d85532b9432353124d8293b6ee465572",
            "xt=urn:btmh:1220b77cd322d85532b9432353124d8293b6ee4655725b4cfb4e97d5b42e2c6baea2",
        ),
        (
            SINGLE_HYBRID,
            "8718c0d5fc4bb8bde0259fe69fa1a88b82a155b4",
            concat!(
                "xt=urn:btmh:1220aee9d2db6b6b29cf70e2df137d3149af04081df405a5dda47cec122284386768",
                "&xt=urn:btih:8718c0d5fc4bb8bde0259fe69fa1a88b82a155b4"
            ),
        ),
    ];
    for (metainfo, hash, topics) in cases {
        let daemon = start_in_process(AUTH_CONFIG).await;
        let headers = rpc_headers(&daemon).await;
        let upload = paused_add(metainfo);
        let added = rpc(&daemon, &headers, &upload).await;
        let existing = &added["torrent-added"];
        assert!(existing["id"].is_u64());
        assert_eq!(existing["name"], "solo.bin");
        assert_eq!(existing["hashString"], hash);
        let magnet = json!({
            "method": "torrent-add",
            "arguments": {"filename": format!("magnet:?{topics}&dn=other-name"), "paused": true}
        });
        for request in [upload, magnet.to_string()] {
            assert_eq!(
                rpc(&daemon, &headers, &request).await,
                json!({"torrent-duplicate": existing}),
                "{hash}"
            );
        }
        daemon.shutdown().await;
    }
}

async fn replay(daemon: &Daemon) {
    let headers = rpc_headers(daemon).await;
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

    let (payload, hash, metainfo) = create_replay_payload(daemon);
    let added = rpc(daemon, &headers, &ADD.replace("${METAINFO}", &metainfo)).await;
    // No intervening snapshot poll before Sonarr addresses the add by info hash.
    rpc(daemon, &headers, &SET_SEEDING.replace("${HASH}", &hash)).await;
    let added_id = added["torrent-added"]["id"].as_u64().expect("numeric id");
    assert_eq!(
        added["torrent-added"],
        json!({
            "id": added_id, "name": payload.file_name().unwrap().to_str().unwrap(), "hashString": hash
        })
    );
    assert_eq!(
        rpc(daemon, &headers, &ADD.replace("${METAINFO}", &metainfo)).await,
        json!({"torrent-duplicate": added["torrent-added"]})
    );

    let torrent = wait_for_torrent(daemon, &headers, |row| row["status"] == 6).await;
    assert_eq!(
        torrent,
        json!({
            "id": added_id,
            "hashString": hash,
            "name": payload.file_name().unwrap().to_str().unwrap(),
            "downloadDir": daemon.download_dir.to_string_lossy(),
            "totalSize": PAYLOAD.len(),
            "leftUntilDone": 0,
            "isFinished": false,
            "eta": -1,
            "status": 6,
            "secondsDownloading": 0,
            "secondsSeeding": torrent["secondsSeeding"],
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

    rpc(daemon, &headers, &SET_LABELS.replace("${HASH}", &hash)).await;
    let updated = rpc(daemon, &headers, GET).await;
    assert_eq!(updated["torrents"][0]["labels"], json!(["sonarr-imported"]));
    assert_eq!(updated["torrents"][0]["seedRatioLimit"], 1.5);

    rpc(daemon, &headers, &REMOVE.replace("${HASH}", &hash)).await;
    assert_eq!(rpc(daemon, &headers, GET).await["torrents"], json!([]));
    let recent =
        r#"{"method":"torrent-get","arguments":{"ids":"recently-active","fields":["id"]}}"#;
    assert_eq!(
        rpc(daemon, &headers, recent).await,
        json!({"torrents": [], "removed": [added_id]})
    );
    while payload.exists() {
        sleep(Duration::from_millis(50)).await;
    }
}

fn create_replay_payload(daemon: &Daemon) -> (std::path::PathBuf, String, String) {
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
    (payload, hash.to_owned(), metainfo)
}
