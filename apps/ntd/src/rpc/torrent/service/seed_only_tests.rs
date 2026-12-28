use crate::testutil::TestDaemon;
use base64::Engine as _;
use serde_json::{Value, json};

fn metainfo(source: char) -> String {
    let mut bytes = b"d4:infod6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:".to_vec();
    bytes.extend_from_slice(&[
        0x11, 0xf6, 0xad, 0x8e, 0xc5, 0x2a, 0x29, 0x84, 0xab, 0xaa, 0xfd, 0x7c, 0x3b, 0x51, 0x65,
        0x03, 0x78, 0x5c, 0x20, 0x72,
    ]);
    bytes.extend_from_slice(format!("6:source1:{source}ee").as_bytes());
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

#[tokio::test]
async fn seed_only_rpc_converts_existing_owner_and_admits_shared_seed() {
    let daemon = TestDaemon::start();
    std::fs::write(daemon.download_dir().join("x"), b"x").unwrap();
    let rpc = daemon.rpc();
    let capability = rpc
        .handle(json!({"method":"session-get","arguments":{
            "fields":["nt-seed-only-supported"]
        }}))
        .await;
    assert_eq!(capability["arguments"]["nt-seed-only-supported"], true);
    let add = async |source, seed_only| {
        rpc.handle(json!({"method":"torrent-add","arguments":{
            "metainfo":metainfo(source),"paused":true,"nt-seed-only":seed_only
        }}))
        .await
    };
    let first = add('a', false).await;
    assert_eq!(first["result"], "success", "{first}");
    let id = first["arguments"]["torrent-added"]["id"].clone();
    let mixed = rpc
        .handle(json!({"method":"torrent-set","arguments":{
            "ids":[id],"nt-seed-only":true,"files-unwanted":[0]
        }}))
        .await;
    assert_ne!(mixed["result"], "success");
    assert_ne!(add('b', true).await["result"], "success");
    let verification = rpc
        .handle(json!({"method":"torrent-verify","arguments":{"ids":[id]}}))
        .await;
    assert_eq!(verification["result"], "success");
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let rows = rpc
                .handle(json!({"method":"torrent-get","arguments":{
                    "ids":[id],"fields":["percentDone","status"]
                }}))
                .await;
            let row = &rows["arguments"]["torrents"][0];
            if row["percentDone"] == 1.0 && row["status"] == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let converted = rpc
        .handle(json!({"method":"torrent-set","arguments":{
            "ids":[id],"nt-seed-only":true
        }}))
        .await;
    assert_eq!(converted["result"], "success", "{converted}");
    let second = add('b', true).await;
    assert_eq!(second["result"], "success", "{second}");
    let rows = rpc
        .handle(json!({"method":"torrent-get","arguments":{
            "fields":["id","nt-seed-only","status","downloadedEver"]
        }}))
        .await;
    let rows = rows["arguments"]["torrents"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    for row in rows {
        assert_eq!(row["nt-seed-only"], true);
        assert_eq!(row["status"], 0);
        assert_eq!(row["downloadedEver"], 0);
    }
    let downgrade = rpc
        .handle(json!({"method":"torrent-set","arguments":{
            "ids":[id],"nt-seed-only":false
        }}))
        .await;
    assert_ne!(downgrade["result"], "success");
    let deletion = rpc
        .handle(json!({"method":"torrent-remove","arguments":{
            "ids":[id],"delete-local-data":true
        }}))
        .await;
    assert_ne!(deletion["result"], "success");
    assert_eq!(
        std::fs::read(daemon.download_dir().join("x")).unwrap(),
        b"x"
    );
    let state: Value =
        serde_json::from_slice(&std::fs::read(daemon.state_dir().join("torrents.json")).unwrap())
            .unwrap();
    assert_eq!(state["version"], 3);
    assert!(
        state["torrents"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["source"]["type"] == "seed")
    );
    daemon.stop().await;
}

#[tokio::test]
async fn seed_only_rpc_rejects_magnets_and_skipped_files() {
    let daemon = TestDaemon::start();
    let rpc = daemon.rpc();
    for arguments in [
        json!({"filename":"magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567","nt-seed-only":true}),
        json!({"metainfo":metainfo('a'),"nt-seed-only":true,"files-unwanted":[0]}),
        json!({"metainfo":metainfo('a'),"nt-seed-only":"true"}),
    ] {
        let reply = rpc
            .handle(json!({"method":"torrent-add","arguments":arguments}))
            .await;
        assert_ne!(reply["result"], "success", "{reply}");
    }
    assert!(daemon.context().engine.snapshot().torrents.is_empty());
    daemon.stop().await;
}
