use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use nt_api::TorrentId;
use serde_json::json;
use std::time::Duration;

use crate::testutil::TestDaemon;

async fn verify_existing_partial(content: &[u8], seed_only: bool) {
    let daemon = TestDaemon::start_without_sockets();
    let rpc = daemon.rpc();
    let root = daemon.download_dir();
    let directory = root.join("Existing folder/local");
    std::fs::create_dir_all(&directory).unwrap();
    let partial = directory.join("video.mkv.part");
    let complete = directory.join("video.mkv");
    std::fs::write(&partial, content).unwrap();
    let before = std::fs::metadata(&partial).unwrap();
    let added = rpc
        .handle(json!({"method": "torrent-add", "arguments": {
            "metainfo": STANDARD.encode(super::renamed_root_tests::torrent()),
            "paused": true,
            "nt-root-name": "Existing folder",
            "nt-path-mappings": [["x.bin", "local/video.mkv"]],
            "nt-seed-only": seed_only
        }}))
        .await;
    assert_eq!(added["result"], "success", "{added}");
    let id = added["arguments"]["torrent-added"]["id"].as_u64().unwrap();
    assert!(partial.is_file());
    assert!(!complete.exists(), "an unchecked file must stay hidden");

    let verified = rpc
        .handle(json!({"method": "torrent-verify", "arguments": {"ids": [id]}}))
        .await;
    assert_eq!(verified["result"], "success", "{verified}");
    let valid = content == b"x";
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let snapshot = daemon.context().engine.snapshot();
            let row = &snapshot.torrents[&TorrentId(id)].row;
            assert_eq!(row.total_downloaded, 0);
            let detail = daemon
                .context()
                .engine
                .detail_summary(TorrentId(id))
                .await
                .unwrap();
            if detail.stats.is_some_and(|stats| {
                stats.pieces_rechecked == 1
                    && (!valid || (stats.durable && stats.verified_bytes == 1))
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("partial-file inspection reports progress without downloading");

    let details = rpc
        .handle(json!({"method": "torrent-get", "arguments": {
            "ids": [id],
            "fields": ["files", "downloadDir", "downloadedEver", "nt-seed-only"]
        }}))
        .await;
    assert_eq!(details["result"], "success", "{details}");
    let row = &details["arguments"]["torrents"][0];
    assert_eq!(row["downloadDir"], json!(root));
    assert_eq!(row["downloadedEver"], 0);
    assert_eq!(row["nt-seed-only"], seed_only);
    assert_eq!(row["files"][0]["name"], "Existing folder/local/video.mkv");
    assert_eq!(row["files"][0]["bytesCompleted"], u64::from(valid));
    let published = valid && !seed_only;
    assert_eq!(complete.exists(), published);
    assert_eq!(partial.exists(), !published);
    let remaining = if published { &complete } else { &partial };
    assert_eq!(std::fs::read(remaining).unwrap(), content);
    let after = std::fs::metadata(remaining).unwrap();
    assert_eq!(after.len(), before.len());
    assert_eq!(after.modified().unwrap(), before.modified().unwrap());
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        assert_eq!(after.ino(), before.ino());
        assert_eq!(after.nlink(), before.nlink());
    }
    assert!(!root.join("original").exists());
    let open = ntops::file_path_for_open(
        &daemon.context().engine,
        TorrentId(id),
        nt_api::FileIndex(0),
        true,
    )
    .await;
    if valid {
        assert_eq!(
            open.unwrap(),
            if seed_only {
                "Existing folder/local/video.mkv.part"
            } else {
                "Existing folder/local/video.mkv"
            }
        );
        if seed_only {
            std::fs::write(&complete, b"z").unwrap();
            assert!(
                ntops::file_path_for_open(
                    &daemon.context().engine,
                    TorrentId(id),
                    nt_api::FileIndex(0),
                    true,
                )
                .await
                .is_err(),
                "desktop Open must reject an ambiguous pair"
            );
            assert_eq!(std::fs::read(&partial).unwrap(), content);
            assert_eq!(std::fs::read(&complete).unwrap(), b"z");
        }
    } else {
        assert!(open.is_err());
    }
    daemon.stop().await;
}

#[tokio::test]
async fn rpc_verifies_and_publishes_existing_mapped_partial_without_download() {
    verify_existing_partial(b"x", false).await;
}

#[tokio::test]
async fn rpc_preserves_invalid_partial_even_when_its_length_matches() {
    verify_existing_partial(b"y", false).await;
}

#[tokio::test]
async fn rpc_seed_only_verifies_partial_without_publishing_or_modifying_it() {
    verify_existing_partial(b"x", true).await;
}
