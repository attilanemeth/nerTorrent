//! Fair RPC admission: a held large import must not block an unrelated small one.

use std::path::Path;
use std::time::Duration;

use base64::Engine as _;
use serde_json::json;
use tokio::time::timeout;

use nt_engine::create::{CancelToken, CreateFormat, CreateOptions, create_torrent};
use nt_metainfo::Metainfo;

use crate::testutil::TestDaemon;

const WATCHDOG: Duration = Duration::from_secs(10);
const MAGNET: &str = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567";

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

/// A many-file payload and its info hash, to hold a "large" import.
fn large_payload(daemon: &TestDaemon) -> (String, String) {
    let dir = daemon.download_dir().join("large");
    std::fs::create_dir_all(&dir).unwrap();
    for i in 0..1025 {
        std::fs::write(dir.join(format!("{i:05}.bin")), b"x").unwrap();
    }
    let output = daemon.state_dir().join("large.torrent");
    let metainfo = metainfo_of(&dir, &output);
    let hash = Metainfo::from_bytes(&std::fs::read(&output).unwrap())
        .unwrap()
        .info_hash
        .wire_id()
        .to_hex();
    (hash, metainfo)
}

#[tokio::test]
async fn small_add_completes_behind_a_held_large_add() {
    let daemon = TestDaemon::start_without_sockets();
    let ctx = daemon.context();
    let rpc = daemon.rpc();

    let (large_hash, large_metainfo) = large_payload(&daemon);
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

    // An unrelated small (magnet) import completes while the large one is held.
    let small_reply = timeout(WATCHDOG, rpc.handle(json!({
        "method": "torrent-add", "arguments": {"filename": MAGNET, "paused": true}
    })))
    .await
    .expect("the small add was starved behind the held large add");
    assert_eq!(small_reply["result"], "success", "{small_reply}");

    release.send(Ok(())).unwrap();
    let large_reply = timeout(WATCHDOG, large).await.unwrap();
    assert_eq!(large_reply["result"], "success", "{large_reply}");
    daemon.stop().await;
}

#[tokio::test]
async fn a_second_large_add_is_rejected_while_a_small_add_still_completes() {
    let daemon = TestDaemon::start_without_sockets();
    let ctx = daemon.context();
    let rpc = daemon.rpc();

    let (large_hash, large_metainfo) = large_payload(&daemon);
    let (entered, release) = ctx.engine.gate_add_preparation_for(large_hash);
    let first = rpc.handle(json!({"method": "torrent-add", "arguments": {
        "metainfo": large_metainfo.clone(), "paused": true
    }}));
    tokio::pin!(first);
    tokio::select! {
        result = &mut first => panic!("first large add replied before the gate: {result}"),
        result = timeout(WATCHDOG, entered) => result.expect("large import reached the gate").unwrap(),
    }

    // A second large import is rejected Busy: the single large slot is held.
    let second = rpc
        .handle(json!({"method": "torrent-add", "arguments": {
            "metainfo": large_metainfo, "paused": true
        }}))
        .await;
    assert_eq!(
        second["result"],
        "the daemon is busy with another large import; retry shortly"
    );

    // A small import still completes.
    let small = rpc
        .handle(json!({"method": "torrent-add", "arguments": {
            "filename": MAGNET, "paused": true
        }}))
        .await;
    assert_eq!(small["result"], "success", "{small}");

    release.send(Ok(())).unwrap();
    let first_reply = timeout(WATCHDOG, first).await.unwrap();
    assert_eq!(first_reply["result"], "success", "{first_reply}");
    daemon.stop().await;
}
