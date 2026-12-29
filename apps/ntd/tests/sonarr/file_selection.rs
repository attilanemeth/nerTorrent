use super::*;

#[tokio::test]
async fn transmission_single_file_uses_its_name_and_reports_zero_bytes_before_check() {
    let daemon = start_in_process(AUTH_CONFIG).await;
    let headers = rpc_headers(&daemon).await;
    let metainfo = base64::engine::general_purpose::STANDARD.encode(SINGLE_V1);
    let added = rpc(
        &daemon,
        &headers,
        &json!({"method": "torrent-add", "arguments": {
            "metainfo": metainfo, "paused": true
        }})
        .to_string(),
    )
    .await;
    let reply = rpc(
        &daemon,
        &headers,
        &json!({"method": "torrent-get", "arguments": {
            "ids": [added["torrent-added"]["id"]],
            "fields": ["files", "fileStats", "wanted", "priorities"]
        }})
        .to_string(),
    )
    .await;
    assert_eq!(
        reply,
        json!({"torrents": [{
            "files": [{"name": "solo.bin", "length": 65_649, "bytesCompleted": 0}],
            "fileStats": [{"bytesCompleted": 0, "wanted": true, "priority": 0}],
            "wanted": [1],
            "priorities": [0]
        }]})
    );
    daemon.shutdown().await;
}

#[tokio::test]
async fn transmission_file_selection_replay() {
    let daemon = start_in_process(AUTH_CONFIG).await;
    let headers = rpc_headers(&daemon).await;
    let payload = daemon.download_dir.join("collection");
    std::fs::create_dir_all(payload.join("sub")).unwrap();
    std::fs::write(payload.join("a.bin"), b"one").unwrap();
    std::fs::write(payload.join("sub/b.bin"), b"second").unwrap();
    let created = create_torrent(
        &CreateOptions {
            source: payload,
            output: daemon.state_dir.join("collection.torrent"),
            // The hybrid layout has a metainfo padding entry between the two payload files.
            format: CreateFormat::Hybrid,
            piece_size: Some(16 * 1024),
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
    let metainfo = base64::engine::general_purpose::STANDARD
        .encode(std::fs::read(created.output).expect("read replay torrent"));
    let added = rpc_call(
        &daemon,
        &headers,
        "torrent-add",
        json!({"metainfo": metainfo, "priority-low": [1]}),
    )
    .await;
    let id = added["torrent-added"]["id"].as_u64().expect("torrent id");
    wait_for_torrent(&daemon, &headers, |row| row["status"] == 6).await;

    let get = async |format| {
        rpc(
            &daemon,
            &headers,
            &json!({
                "method": "torrent-get", "arguments": {
                    "ids": [id], "format": format,
                    "fields": ["files", "fileStats", "wanted", "priorities", "files"]
                }
            })
            .to_string(),
        )
        .await
    };
    let files = json!([
        {"name": "collection/a.bin", "length": 3, "bytesCompleted": 3},
        {"name": "collection/.pad/16381", "length": 16_381, "bytesCompleted": 16_381},
        {"name": "collection/sub/b.bin", "length": 6, "bytesCompleted": 6},
        {"name": "collection/.pad/16378", "length": 16_378, "bytesCompleted": 16_378}
    ]);
    let stats = json!([
        {"bytesCompleted": 3, "wanted": true, "priority": 0},
        {"bytesCompleted": 16_381, "wanted": true, "priority": -1},
        {"bytesCompleted": 6, "wanted": true, "priority": 0},
        {"bytesCompleted": 16_378, "wanted": true, "priority": 0}
    ]);
    assert_eq!(
        get("objects").await,
        json!({"torrents": [{
            "files": files, "fileStats": stats, "wanted": [1, 1, 1, 1], "priorities": [0, -1, 0, 0]
        }]})
    );
    assert_eq!(
        get("table").await,
        json!({"torrents": [
            ["files", "fileStats", "wanted", "priorities"], [files, stats, [1, 1, 1, 1], [0, -1, 0, 0]]
        ]})
    );

    let set = async |arguments: Value| {
        let mut request = json!({"method": "torrent-set", "arguments": arguments, "tag": 366});
        request["arguments"]["ids"] = json!([id]);
        let reply = rpc_response(&daemon, &headers, &request.to_string()).await;
        assert_eq!(reply["tag"], 366);
        reply["result"].clone()
    };
    let selection = async || {
        let reply = get("objects").await;
        let torrent = &reply["torrents"][0];
        (torrent["wanted"].clone(), torrent["priorities"].clone())
    };
    assert_eq!(set(json!({"priority-high": [1]})).await, "success");
    assert_eq!(
        selection().await,
        (json!([1, 1, 1, 1]), json!([0, 1, 0, 0]))
    );
    assert_eq!(
        set(json!({"files-unwanted": [2], "priority-high": [2]})).await,
        "success"
    );
    assert_eq!(
        selection().await,
        (json!([1, 1, 0, 1]), json!([0, 1, 0, 0]))
    );
    assert_eq!(
        get("objects").await["torrents"][0]["fileStats"][2],
        json!({"bytesCompleted": 6, "wanted": false, "priority": 0})
    );
    assert_eq!(set(json!({"files-wanted": [2]})).await, "success");
    assert_eq!(
        selection().await,
        (json!([1, 1, 1, 1]), json!([0, 1, 0, 0]))
    );
    assert_eq!(set(json!({"priority-high": []})).await, "success");
    assert_eq!(
        selection().await,
        (json!([1, 1, 1, 1]), json!([1, 1, 1, 1]))
    );
    assert_eq!(
        set(json!({"priority-high": [], "priority-low": [0, 2], "priority-normal": [2]})).await,
        "success"
    );
    assert_eq!(
        selection().await,
        (json!([1, 1, 1, 1]), json!([-1, 1, 0, 1]))
    );
    assert_eq!(
        set(json!({"files-unwanted": [0], "files-wanted": [0]})).await,
        "success"
    );
    assert_eq!(
        selection().await,
        (json!([1, 1, 1, 1]), json!([-1, 1, 0, 1]))
    );
    assert_eq!(
        set(json!({"files-unwanted": [0, 4, 2], "files-wanted": [0]})).await,
        "file index out of range"
    );
    assert_eq!(
        selection().await,
        (json!([0, 1, 0, 1]), json!([0, 1, 0, 1]))
    );
    assert_eq!(
        set(json!({"files-wanted": [-1, 0]})).await,
        "file index out of range"
    );
    assert_eq!(
        selection().await,
        (json!([1, 1, 0, 1]), json!([0, 1, 0, 1]))
    );
    assert_eq!(
        set(json!({"priority-low": [u64::MAX, 1]})).await,
        "file index out of range"
    );
    assert_eq!(
        selection().await,
        (json!([1, 1, 0, 1]), json!([0, -1, 0, 1]))
    );

    let magnet = rpc(
        &daemon,
        &headers,
        &json!({
            "method": "torrent-add", "arguments": {
                "filename": "magnet:?xt=urn:btih:0000000000000000000000000000000000000366",
                "paused": true
            }
        })
        .to_string(),
    )
    .await;
    assert_eq!(
        rpc(
            &daemon,
            &headers,
            &json!({
                "method": "torrent-get", "arguments": {
                    "ids": [magnet["torrent-added"]["id"].clone()],
                    "fields": ["files", "fileStats", "wanted", "priorities"]
                }
            })
            .to_string()
        )
        .await,
        json!({"torrents": [{
            "files": [], "fileStats": [], "wanted": [], "priorities": []
        }]})
    );
    rpc_call(&daemon, &headers, "torrent-stop", json!({"ids": [id]})).await;
    let dir = daemon.stop().await;
    let daemon = start_in_process_from(dir, AUTH_CONFIG).await;
    let headers = rpc_headers(&daemon).await;
    let stopped = rpc_call(
        &daemon,
        &headers,
        "torrent-get",
        json!({"ids": [id], "fields": ["status", "files", "fileStats", "file-count"]}),
    )
    .await;
    let row = &stopped["torrents"][0];
    assert_eq!(row["status"], 0);
    assert_eq!(row["files"], files);
    assert_eq!(row["file-count"], 4);
    assert_eq!(
        row["fileStats"][2],
        json!({"bytesCompleted": 6, "wanted": false, "priority": 0})
    );
    // Starting the paused actor to edit priorities must use its restored selection.
    rpc_call(
        &daemon,
        &headers,
        "torrent-set",
        json!({"ids": [id], "priority-high": [2]}),
    )
    .await;
    let wanted = rpc_call(
        &daemon,
        &headers,
        "torrent-get",
        json!({"ids": [id], "fields": ["wanted"]}),
    )
    .await;
    assert_eq!(wanted["torrents"][0]["wanted"], json!([1, 1, 0, 1]));
    daemon.shutdown().await;
}

#[tokio::test]
async fn transmission_file_arrays_and_selection_work_beyond_the_former_row_limit() {
    use std::fmt::Write as _;

    let daemon = start_in_process(AUTH_CONFIG).await;
    let headers = rpc_headers(&daemon).await;
    let mut metainfo = String::from("d4:infod5:filesl");
    for index in 0..16_385 {
        write!(metainfo, "d6:lengthi1e4:pathl5:{index:05}ee").unwrap();
    }
    metainfo.push_str("e4:name4:many12:piece lengthi32768e6:pieces20:aaaaaaaaaaaaaaaaaaaaee");
    let added = rpc(&daemon, &headers, &paused_add(metainfo.as_bytes())).await;
    let id = &added["torrent-added"]["id"];
    let result = rpc(
        &daemon,
        &headers,
        &json!({"method": "torrent-get", "arguments": {"ids": [id], "fields": ["wanted"]}})
            .to_string(),
    )
    .await;
    let wanted = result["torrents"][0]["wanted"].as_array().unwrap();
    assert_eq!(wanted.len(), 16_385);
    assert!(wanted.iter().all(|value| value == 1));
    for args in [
        json!({"ids": [id], "priority-high": [16_384]}),
        json!({"ids": [id], "files-unwanted": []}),
    ] {
        rpc_call(&daemon, &headers, "torrent-set", args).await;
    }
    let state = rpc_call(
        &daemon,
        &headers,
        "torrent-get",
        json!({"ids": [id], "fields": ["leftUntilDone"]}),
    )
    .await;
    assert_eq!(state["torrents"][0]["leftUntilDone"], 0);
    daemon.shutdown().await;
}
