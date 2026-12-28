use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde_json::json;
use std::time::Duration;

use crate::testutil::TestDaemon;

pub(super) fn torrent() -> Vec<u8> {
    // A multi-file torrent containing original/x.bin, whose content is "x".
    [
        b"d4:infod5:filesld6:lengthi1e4:pathl5:x.bineee4:name8:original12:piece lengthi16384e6:pieces20:".as_slice(),
        &[0x11, 0xf6, 0xad, 0x8e, 0xc5, 0x2a, 0x29, 0x84, 0xab, 0xaa,
          0xfd, 0x7c, 0x3b, 0x51, 0x65, 0x03, 0x78, 0x5c, 0x20, 0x72],
        b"ee",
    ].concat()
}

#[tokio::test]
async fn path_mappings_rpc_checks_shape_magnets_and_local_file_projection() {
    let daemon = TestDaemon::start();
    let rpc = daemon.rpc();
    let capabilities = rpc
        .handle(json!({
            "method": "session-get", "arguments": {"fields": ["nt-path-mappings-supported"]}
        }))
        .await;
    assert_eq!(
        capabilities["arguments"]["nt-path-mappings-supported"],
        true
    );
    for value in [
        json!(null),
        json!(false),
        json!("x.bin=y.bin"),
        json!([["x.bin"]]),
        json!([["x.bin", 1]]),
    ] {
        let reply = rpc
            .handle(json!({"method": "torrent-add", "arguments": {
                "metainfo": STANDARD.encode(torrent()), "paused": true, "nt-path-mappings": value
            }}))
            .await;
        assert_eq!(
            reply["result"],
            "nt-path-mappings must be an array of [from, to] string pairs"
        );
    }
    for value in [json!([]), json!([["x.bin", "local/y.bin"]])] {
        let reply = rpc
            .handle(json!({"method": "torrent-add", "arguments": {
                "filename": "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567",
                "paused": true, "nt-path-mappings": value
            }}))
            .await;
        assert_eq!(
            reply["result"],
            "nt-path-mappings requires torrent metainfo, not a magnet"
        );
    }
    assert!(daemon.context().engine.snapshot().torrents.is_empty());
    let parent = daemon.download_dir();
    std::fs::create_dir_all(parent.join("original/local")).unwrap();
    std::fs::write(parent.join("original/local/y.bin"), b"x").unwrap();
    let reply = rpc
        .handle(json!({"method": "torrent-add", "arguments": {
            "metainfo": STANDARD.encode(torrent()), "paused": true,
            "nt-path-mappings": [["x.bin", "local/y.bin"]]
        }}))
        .await;
    assert_eq!(reply["result"], "success", "{reply}");
    let id = reply["arguments"]["torrent-added"]["id"].as_u64().unwrap();
    let files = rpc
        .handle(json!({"method": "torrent-get", "arguments": {
            "ids": [id], "fields": ["files"]
        }}))
        .await;
    assert_eq!(
        files["arguments"]["torrents"][0]["files"][0]["name"],
        "original/local/y.bin"
    );
    assert!(!parent.join("original/x.bin").exists());
    daemon.stop().await;
}

#[tokio::test]
async fn renamed_root_rpc_import_preserves_paths_identity_and_paused_state() {
    let daemon = TestDaemon::start();
    let rpc = daemon.rpc();
    let capabilities = rpc
        .handle(json!({"method": "session-get", "arguments": {
            "fields": ["nt-root-name-supported"]
        }}))
        .await;
    assert_eq!(capabilities["arguments"]["nt-root-name-supported"], true);
    let parent = daemon.download_dir();
    std::fs::create_dir(parent.join("Existing folder")).unwrap();
    std::fs::write(parent.join("Existing folder/x.bin"), b"x").unwrap();
    let encoded = STANDARD.encode(torrent());
    let reply = rpc
        .handle(json!({"method": "torrent-add", "arguments": {
            "metainfo": encoded, "paused": true, "download-dir": parent,
            "nt-root-name": "Existing folder"
        }}))
        .await;
    assert_eq!(reply["result"], "success", "{reply}");
    let added = &reply["arguments"]["torrent-added"];
    assert_eq!(added["name"], "Existing folder");
    let id = added["id"].as_u64().unwrap();
    let duplicate = rpc
        .handle(json!({"method": "torrent-add", "arguments": {
            "metainfo": encoded, "paused": true, "download-dir": parent
        }}))
        .await;
    assert_eq!(duplicate["result"], "success", "{duplicate}");
    assert_eq!(duplicate["arguments"]["torrent-duplicate"]["id"], id);
    assert_eq!(
        duplicate["arguments"]["torrent-duplicate"]["hashString"],
        added["hashString"]
    );
    assert!(!parent.join("original").exists());
    let verify = rpc
        .handle(json!({"method": "torrent-verify", "arguments": {"ids": [id]}}))
        .await;
    assert_eq!(verify["result"], "success", "{verify}");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let reply = rpc
                .handle(json!({"method": "torrent-get", "arguments": {
                "ids": [id], "fields": ["files", "name", "status", "downloadDir", "downloadedEver"]
                }}))
                .await;
            assert_eq!(reply["result"], "success", "{reply}");
            let row = &reply["arguments"]["torrents"][0];
            assert!(matches!(row["status"].as_u64(), Some(0..=2)), "{row}");
            assert_eq!(row["downloadedEver"], 0);
            assert_eq!(row["downloadDir"], json!(parent));
            assert_eq!(row["name"], "Existing folder");
            let importer_path = std::path::Path::new(row["downloadDir"].as_str().unwrap())
                .join(row["name"].as_str().unwrap());
            assert!(importer_path.join("x.bin").is_file());
            assert_eq!(row["files"][0]["name"], "Existing folder/x.bin");
            if row["files"][0]["bytesCompleted"] == 1 && row["status"] == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("existing file verifies while paused");
    let path = ntops::file_path_for_open(
        &daemon.context().engine,
        nt_api::TorrentId(id),
        nt_api::FileIndex(0),
        true,
    )
    .await
    .unwrap();
    assert_eq!(path, "Existing folder/x.bin");
    assert!(!parent.join("original").exists());
    assert_eq!(
        std::fs::read(parent.join("Existing folder/x.bin")).unwrap(),
        b"x"
    );
    daemon.stop().await;
}

#[tokio::test]
async fn renamed_root_rpc_rejects_magnets_and_invalid_names() {
    let daemon = TestDaemon::start();
    let rpc = daemon.rpc();
    for root in [
        json!(false),
        json!(""),
        json!("nested/folder"),
        json!("NUL"),
    ] {
        let reply = rpc
            .handle(json!({"method": "torrent-add", "arguments": {
                "metainfo": STANDARD.encode(torrent()), "paused": true, "nt-root-name": root
            }}))
            .await;
        assert_ne!(reply["result"], "success", "{reply}");
    }
    let reply = rpc
        .handle(json!({"method": "torrent-add", "arguments": {
            "filename": "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567",
            "paused": true, "nt-root-name": "Existing folder"
        }}))
        .await;
    assert_eq!(
        reply["result"],
        "nt-root-name requires torrent metainfo, not a magnet"
    );
    assert!(daemon.context().engine.snapshot().torrents.is_empty());
    daemon.stop().await;
}
