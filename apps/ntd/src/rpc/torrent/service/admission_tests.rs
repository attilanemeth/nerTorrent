//! Fair RPC admission: a held large import must not block an unrelated small one,
//! and an in-flight duplicate must be answered with a clean retryable Busy.

use std::path::Path;
use std::time::Duration;

use base64::Engine as _;
use serde_json::json;
use tokio::time::timeout;

use nt_engine::create::{CancelToken, CreateFormat, CreateOptions, create_torrent};
use nt_metainfo::Metainfo;

use crate::testutil::TestDaemon;

const WATCHDOG: Duration = Duration::from_secs(10);

/// Builds a V1 torrent from `source` and returns its base64 metainfo.
fn metainfo_of(source: &Path, output: &Path) -> String {
    let created = create_torrent(
        &CreateOptions {
            source: source.to_path_buf(),
            output: output.to_path_buf(),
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
    .unwrap();
    base64::engine::general_purpose::STANDARD.encode(std::fs::read(created.output).unwrap())
}

/// The wire info-hash key of a created `.torrent` file, matching the engine's gate key.
fn hash_of(output: &Path) -> String {
    Metainfo::from_bytes(&std::fs::read(output).unwrap())
        .unwrap()
        .info_hash
        .wire_id()
        .to_hex()
}

/// A single-file payload and its (info hash, base64 metainfo); a paused add leaves it intact.
fn one_file_metainfo(daemon: &TestDaemon, name: &str) -> (String, String) {
    let payload = daemon.download_dir().join(name);
    std::fs::write(&payload, b"payload").unwrap();
    let output = daemon.state_dir().join(format!("{name}.torrent"));
    let metainfo = metainfo_of(&payload, &output);
    let hash = hash_of(&output);
    (hash, metainfo)
}

/// A many-file payload and its (info hash, base64 metainfo), to hold a "large" import.
fn large_payload(daemon: &TestDaemon, name: &str) -> (String, String) {
    let dir = daemon.download_dir().join(name);
    std::fs::create_dir_all(&dir).unwrap();
    for i in 0..1025 {
        std::fs::write(dir.join(format!("{i:05}.bin")), b"x").unwrap();
    }
    let output = daemon.state_dir().join(format!("{name}.torrent"));
    let metainfo = metainfo_of(&dir, &output);
    let hash = hash_of(&output);
    (hash, metainfo)
}

#[tokio::test]
async fn small_file_add_completes_behind_a_held_large_add() {
    let daemon = TestDaemon::start_without_sockets();
    let ctx = daemon.context();
    let rpc = daemon.rpc();

    let (large_hash, large_metainfo) = large_payload(&daemon, "large");
    let (_, small_metainfo) = one_file_metainfo(&daemon, "small.bin");
    let (entered, release) = ctx.engine.gate_add_preparation_for(large_hash);
    let large = rpc.handle(json!({"method": "torrent-add", "arguments": {
        "metainfo": large_metainfo, "paused": true
    }}));
    tokio::pin!(large);
    // Drive the large import until it reaches its held preparation.
    tokio::select! {
        result = &mut large => panic!("large add replied before the gate: {result}"),
        result = timeout(WATCHDOG, entered) => result.expect("large import reached the gate").unwrap(),
    }

    // A small one-file import completes while the large one is held.
    let small = rpc.handle(json!({"method": "torrent-add", "arguments": {
        "metainfo": small_metainfo, "paused": true
    }}));
    let small_result = timeout(WATCHDOG, small).await;

    // Release the large import before asserting, so a failure cannot hang the
    // daemon shutdown.
    release.send(Ok(())).unwrap();
    let large_reply = timeout(WATCHDOG, large).await.unwrap();
    assert_eq!(large_reply["result"], "success", "{large_reply}");

    let small_reply = small_result.expect("the small add was starved behind the held large add");
    assert_eq!(small_reply["result"], "success", "{small_reply}");
    // The paused import left the existing payload intact.
    assert_eq!(
        std::fs::read(daemon.download_dir().join("small.bin")).unwrap(),
        b"payload"
    );
    daemon.stop().await;
}

#[tokio::test]
async fn a_second_large_add_is_rejected_while_a_small_add_still_completes() {
    let daemon = TestDaemon::start_without_sockets();
    let ctx = daemon.context();
    let rpc = daemon.rpc();

    let (large_hash, large_metainfo) = large_payload(&daemon, "large1");
    let (_, second_metainfo) = large_payload(&daemon, "large2");
    let (entered, release) = ctx.engine.gate_add_preparation_for(large_hash);
    let first = rpc.handle(json!({"method": "torrent-add", "arguments": {
        "metainfo": large_metainfo, "paused": true
    }}));
    tokio::pin!(first);
    tokio::select! {
        result = &mut first => panic!("first large add replied before the gate: {result}"),
        result = timeout(WATCHDOG, entered) => result.expect("large import reached the gate").unwrap(),
    }

    // A second, distinct large import is rejected Busy: the single large slot is held.
    let second_reply = rpc
        .handle(json!({"method": "torrent-add", "arguments": {
            "metainfo": second_metainfo, "paused": true
        }}))
        .await;
    assert_eq!(
        second_reply["result"],
        "the daemon is busy with another large import; retry shortly"
    );

    // A small import still completes.
    let (_, small_metainfo) = one_file_metainfo(&daemon, "small.bin");
    let small = rpc.handle(json!({"method": "torrent-add", "arguments": {
        "metainfo": small_metainfo, "paused": true
    }}));
    let small_result = timeout(WATCHDOG, small).await;

    release.send(Ok(())).unwrap();
    let first_reply = timeout(WATCHDOG, first).await.unwrap();
    assert_eq!(first_reply["result"], "success", "{first_reply}");

    let small_reply = small_result.expect("the small add was starved behind the large backlog");
    assert_eq!(small_reply["result"], "success", "{small_reply}");
    daemon.stop().await;
}

#[tokio::test]
async fn inflight_duplicate_is_busy_then_duplicate_after_publish() {
    let daemon = TestDaemon::start_without_sockets();
    let ctx = daemon.context();
    let rpc = daemon.rpc();

    let (hash, metainfo) = one_file_metainfo(&daemon, "dup.bin");
    let (entered, release) = ctx.engine.gate_add_preparation_for(hash);
    let first = rpc.handle(json!({"method": "torrent-add", "arguments": {
        "metainfo": metainfo.clone(), "paused": true
    }}));
    tokio::pin!(first);
    // Drive the first add until it reaches its held (pre-publication) preparation.
    tokio::select! {
        result = &mut first => panic!("first add replied before the gate: {result}"),
        result = timeout(WATCHDOG, entered) => result.expect("first add reached the gate").unwrap(),
    }

    // While the first add is still in flight, a concurrent add of the same hash is
    // answered with a clean retryable Busy, not a permanent duplicate error.
    let second = rpc.handle(json!({"method": "torrent-add", "arguments": {
        "metainfo": metainfo.clone(), "paused": true
    }}));
    let second_reply = timeout(WATCHDOG, second)
        .await
        .expect("the concurrent duplicate add must be answered, not stalled");
    assert_eq!(
        second_reply["result"],
        "the daemon is busy adding this torrent; retry shortly"
    );

    // Release the first add and assert it publishes normally.
    release.send(Ok(())).unwrap();
    let first_reply = timeout(WATCHDOG, first).await.unwrap();
    assert_eq!(first_reply["result"], "success", "{first_reply}");

    // Once published, retrying the same hash reports a proper duplicate with its id.
    let third = rpc.handle(json!({"method": "torrent-add", "arguments": {
        "metainfo": metainfo, "paused": true
    }}));
    let third_reply = timeout(WATCHDOG, third).await.unwrap();
    assert_eq!(third_reply["result"], "success", "{third_reply}");
    assert_eq!(
        third_reply["arguments"]["torrent-duplicate"]["id"],
        first_reply["arguments"]["torrent-added"]["id"]
    );
    assert_eq!(daemon.context().engine.snapshot().torrents.len(), 1);
    daemon.stop().await;
}
