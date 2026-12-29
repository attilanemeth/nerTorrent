//! Wire-type regression tests for Tremotesf and transmission-remote's read requests.
use super::*;

const FIELD_TYPES: &str = include_str!("../fixtures/remote-clients/torrent-fields.json");

#[tokio::test]
async fn transmission_remote_gtk_refresh_returns_the_whole_large_library() {
    use std::fmt::Write as _;

    // GTK's initial and periodic torrent-get include files, wanted, and priorities
    // for every torrent: src/requests.c::torrent_get in transmission-remote-gtk.
    // Each torrent fits the former 16,384-row limit, but their combined table does not.
    const FILES: usize = 9_000;
    let daemon = start_in_process(AUTH_CONFIG).await;
    let headers = rpc_headers(&daemon).await;
    for root in ["first", "other"] {
        let mut metainfo = String::from("d4:infod5:filesl");
        for index in 0..FILES {
            write!(metainfo, "d6:lengthi1e4:pathl5:{index:05}ee").unwrap();
        }
        write!(
            metainfo,
            "e4:name5:{root}12:piece lengthi32768e6:pieces20:aaaaaaaaaaaaaaaaaaaaee"
        )
        .unwrap();
        rpc(&daemon, &headers, &paused_add(metainfo.as_bytes())).await;
    }

    let mut request: Value = serde_json::from_str(include_str!(
        "../fixtures/remote-clients/transmission-remote-gtk-get.json"
    ))
    .unwrap();
    for format in ["objects", "table"] {
        request["arguments"]["format"] = json!(format);
        let reply = rpc(&daemon, &headers, &request.to_string()).await;
        let rows = reply["torrents"].as_array().unwrap();
        let (data, columns) = if format == "table" {
            (&rows[1..], rows[0].as_array())
        } else {
            (&rows[..], None)
        };
        assert_eq!(data.len(), 2);
        for row in data {
            let field = |name: &str| match columns {
                Some(names) => &row[names.iter().position(|key| key == name).unwrap()],
                None => &row[name],
            };
            let name = field("name").as_str().unwrap();
            let files = field("files").as_array().unwrap();
            assert_eq!(files.len(), FILES);
            assert_eq!(files[0]["name"], format!("{name}/00000"));
            assert_eq!(files[FILES - 1]["name"], format!("{name}/08999"));
            assert!(files.iter().all(|file| file["bytesCompleted"] == 0));
            for (key, expected) in [("wanted", 1), ("priorities", 0)] {
                let values = field(key).as_array().unwrap();
                assert_eq!(values.len(), FILES);
                assert!(values.iter().all(|value| value == expected));
            }
        }
    }
    daemon.shutdown().await;
}

#[tokio::test]
#[ignore = "requires a transmission-remote executable (TRANSMISSION_REMOTE)"]
async fn transmission_remote_smoke() {
    let daemon = start(AUTH_CONFIG).await;
    let executable =
        std::env::var("TRANSMISSION_REMOTE").unwrap_or_else(|_| "transmission-remote".into());
    let remote = async |args: &[&str]| {
        let executable = executable.clone();
        let addr = daemon.addr().to_string();
        let args: Vec<_> = args.iter().map(|arg| (*arg).to_owned()).collect();
        let output = tokio::task::spawn_blocking(move || {
            std::process::Command::new(executable)
                .arg(addr)
                .args(["--auth", "sonarr:test-password"])
                .args(args)
                .output()
                .expect("run transmission-remote")
        })
        .await
        .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{stdout}\n{stderr}");
        println!("{stdout}");
        stdout
    };
    remote(&["--session-info"]).await;
    remote(&["--session-stats"]).await;
    let torrent = daemon.state_dir.join("fixture.torrent");
    std::fs::write(&torrent, SINGLE_V1).unwrap();
    assert!(
        remote(&["--add", torrent.to_str().unwrap(), "--stop"])
            .await
            .contains("success")
    );
    assert!(remote(&["--list"]).await.contains("solo.bin"));
    let info = remote(&["--torrent", "all", "--info"]).await;
    assert!(info.contains("Magnet: magnet:"));
    assert!(info.contains("Piece Size:"));
    assert!(
        remote(&["--torrent", "all", "--info-files"])
            .await
            .contains("solo.bin")
    );
    remote(&["--torrent", "all", "--info-peers"]).await;
    remote(&["--torrent", "all", "--info-trackers"]).await;
    assert!(
        remote(&["--torrent", "all", "--downlimit", "42"])
            .await
            .contains("success")
    );
    assert!(
        remote(&["--torrent", "all", "--remove"])
            .await
            .contains("success")
    );
    daemon.shutdown().await;
}

fn assert_type(value: &Value, kind: &str, name: &str) {
    let matches = match kind {
        "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
        "number" => value.as_f64().is_some(),
        "boolean" => value.is_boolean(),
        "string" => value.is_string(),
        "array" => value.is_array(),
        "object" => value.is_object(),
        _ => panic!("unknown schema type: {kind}"),
    };
    assert!(matches, "{name}: expected {kind}, received {value}");
}

#[tokio::test]
async fn live_peer_and_piece_details_round_trip_over_rpc() {
    let seed = start(AUTH_CONFIG).await;
    let seed_headers = rpc_headers(&seed).await;
    let source = seed.download_dir.join("local-fixture.bin");
    std::fs::write(&source, vec![42; 256 * 1024]).unwrap();
    let created = create_torrent(
        &CreateOptions {
            source,
            output: seed.state_dir.join("local-fixture.torrent"),
            format: CreateFormat::V1,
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
    .unwrap();
    let added = rpc_call(&seed, &seed_headers, "torrent-add", json!({
        "metainfo": base64::engine::general_purpose::STANDARD.encode(std::fs::read(created.output).unwrap()),
        "paused": false
    })).await;
    wait_for_torrent(&seed, &seed_headers, |row| row["status"] == 6).await;
    let result = rpc_call(
        &seed,
        &seed_headers,
        "torrent-get",
        json!({
            "ids": [added["torrent-added"]["id"]],
            "fields": ["magnetLink", "pieceCount", "pieces", "activityDate"]
        }),
    )
    .await;
    let row = &result["torrents"][0];
    assert_eq!(row["pieceCount"], 16);
    assert_eq!(row["pieces"], "//8=");
    assert_eq!(
        row["activityDate"], 0,
        "disk verification is not payload transfer"
    );
    let session = rpc_call(&seed, &seed_headers, "session-get", json!({})).await;
    let mut magnet = url::Url::parse(row["magnetLink"].as_str().unwrap()).unwrap();
    magnet
        .query_pairs_mut()
        .append_pair("x.pe", &format!("127.0.0.1:{}", session["peer-port"]));

    let leech = start(AUTH_CONFIG).await;
    let headers = rpc_headers(&leech).await;
    let added = rpc_call(
        &leech,
        &headers,
        "torrent-add",
        json!({
            "filename": magnet.as_str(), "paused": true
        }),
    )
    .await;
    let id = added["torrent-added"]["id"].clone();
    rpc_call(
        &leech,
        &headers,
        "torrent-set",
        json!({
            "ids": [id], "downloadLimit": 16, "downloadLimited": true
        }),
    )
    .await;
    rpc_call(&leech, &headers, "torrent-start", json!({"ids": [id]})).await;
    let row =
        timeout(Duration::from_secs(15), async {
            loop {
                let result = rpc_call(&leech, &headers, "torrent-get", json!({
                "ids": [id], "fields": ["peers", "peersFrom", "downloadedEver", "activityDate"]
            })).await;
                let row = result["torrents"][0].clone();
                if row["peers"]
                    .as_array()
                    .is_some_and(|peers| !peers.is_empty())
                    && row["downloadedEver"].as_u64().unwrap_or_default() > 0
                    && row["activityDate"].as_i64().unwrap_or_default() > 0
                {
                    break row;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("loopback payload transfer and peer telemetry");
    let peer = &row["peers"][0];
    assert_eq!(peer["address"], "127.0.0.1");
    assert_eq!(peer["port"], session["peer-port"]);
    assert_eq!(peer["progress"], 1.0);
    for (name, kind) in [
        ("clientName", "string"),
        ("flagStr", "string"),
        ("rateToClient", "integer"),
        ("rateToPeer", "integer"),
        ("clientIsChoked", "boolean"),
        ("peerIsChoked", "boolean"),
    ] {
        assert_type(&peer[name], kind, name);
    }
    leech.shutdown().await;
    seed.shutdown().await;
}

#[tokio::test]
async fn remote_client_fields_have_required_wire_types_in_both_formats() {
    let daemon = start_in_process(AUTH_CONFIG).await;
    let headers = rpc_headers(&daemon).await;
    let schema: serde_json::Map<String, Value> = serde_json::from_str(FIELD_TYPES).unwrap();
    let fields: Vec<_> = schema.keys().collect();
    for (index, metainfo) in [SINGLE_V1, SINGLE_V2, SINGLE_HYBRID]
        .into_iter()
        .enumerate()
    {
        let added = rpc_call(
            &daemon,
            &headers,
            "torrent-add",
            json!({
                "metainfo": base64::engine::general_purpose::STANDARD.encode(metainfo),
                "download-dir": daemon.download_dir.join(index.to_string()),
                "paused": true
            }),
        )
        .await;
        let id = &added["torrent-added"]["id"];
        for format in ["objects", "table"] {
            let result = rpc_call(
                &daemon,
                &headers,
                "torrent-get",
                json!({
                    "ids": [id], "fields": fields, "format": format
                }),
            )
            .await;
            let row = if format == "table" {
                assert_eq!(result["torrents"][0], json!(fields));
                let values = result["torrents"][1].as_array().unwrap();
                assert_eq!(values.len(), fields.len());
                Value::Object(
                    fields
                        .iter()
                        .zip(values)
                        .map(|(key, value)| ((*key).clone(), value.clone()))
                        .collect(),
                )
            } else {
                result["torrents"][0].clone()
            };
            for (name, kind) in &schema {
                assert_type(&row[name], kind.as_str().unwrap(), name);
            }
            let magnet = url::Url::parse(row["magnetLink"].as_str().unwrap()).unwrap();
            let topics: Vec<_> = magnet
                .query_pairs()
                .filter(|(key, _)| key == "xt")
                .map(|(_, value)| value.into_owned())
                .collect();
            assert!(topics.iter().any(|xt| xt.starts_with(if index == 1 {
                "urn:btmh:1220"
            } else {
                "urn:btih:"
            })));
            if index == 2 {
                assert!(topics.iter().any(|xt| xt.starts_with("urn:btmh:1220")));
            }
            assert_eq!(row["pieceSize"], 32_768);
            assert_eq!(row["metadataPercentComplete"], 1.0);
            assert_eq!(row["webseedsSendingToUs"], 0);
            assert_eq!(row["recheckProgress"], 0.0);
            assert_eq!(row["activityDate"], 0);
        }
    }

    // A paused magnet has no metadata or tables yet, but required keys still exist.
    for (index, topics) in [
        vec![format!("urn:btih:{}", "a".repeat(40))],
        vec![format!("urn:btmh:1220{}", "b".repeat(64))],
        vec![
            format!("urn:btih:{}", "c".repeat(40)),
            format!("urn:btmh:1220{}", "d".repeat(64)),
        ],
    ]
    .into_iter()
    .enumerate()
    {
        let mut magnet = url::Url::parse("magnet:?dn=Pending%20metadata").unwrap();
        for topic in &topics {
            magnet.query_pairs_mut().append_pair("xt", topic);
        }
        let added = rpc_call(
            &daemon,
            &headers,
            "torrent-add",
            json!({
                "filename": magnet.as_str(), "paused": true,
                "download-dir": daemon.download_dir.join(format!("pending-{index}"))
            }),
        )
        .await;
        for format in ["objects", "table"] {
            let result = rpc_call(
                &daemon,
                &headers,
                "torrent-get",
                json!({
                    "ids": [added["torrent-added"]["id"]], "fields": fields, "format": format
                }),
            )
            .await;
            let row = if format == "table" {
                assert_eq!(result["torrents"][0], json!(fields));
                let values = result["torrents"][1].as_array().unwrap();
                assert_eq!(values.len(), fields.len());
                Value::Object(
                    fields
                        .iter()
                        .zip(values)
                        .map(|(key, value)| ((*key).clone(), value.clone()))
                        .collect(),
                )
            } else {
                result["torrents"][0].clone()
            };
            for (name, kind) in &schema {
                assert_type(&row[name], kind.as_str().unwrap(), name);
            }
            let magnet = url::Url::parse(row["magnetLink"].as_str().unwrap()).unwrap();
            let actual: Vec<_> = magnet
                .query_pairs()
                .filter(|(key, _)| key == "xt")
                .map(|(_, value)| value.into_owned())
                .collect();
            assert_eq!(actual, topics);
            assert_eq!(row["pieceSize"], 0);
            assert_eq!(row["metadataPercentComplete"], 0.0);
            assert_eq!(row["trackerStats"], json!([]));
            assert_eq!(row["peers"], json!([]));
        }
    }
    daemon.shutdown().await;
}

#[tokio::test]
async fn remote_details_use_metainfo_and_stable_tracker_ids() {
    let daemon = start_in_process(AUTH_CONFIG).await;
    let headers = rpc_headers(&daemon).await;
    let payload = daemon.download_dir.join("example & data.bin");
    std::fs::write(&payload, b"local data for RPC compatibility").unwrap();
    let announce = "https://tracker.example/announce";
    let webseed = "https://seed.example/data/";
    let created = create_torrent(
        &CreateOptions {
            source: payload,
            output: daemon.state_dir.join("example.torrent"),
            format: CreateFormat::V1,
            piece_size: Some(16 * 1024),
            trackers: vec![vec![announce.into()]],
            web_seeds: vec![webseed.into()],
            comment: Some("RPC compatibility fixture".into()),
            private: true,
            overwrite: false,
        },
        &CancelToken::default(),
        |_| {},
    )
    .unwrap();
    let added = rpc(
        &daemon,
        &headers,
        &paused_add(&std::fs::read(created.output).unwrap()),
    )
    .await;
    let id = &added["torrent-added"]["id"];
    let fields = [
        "magnetLink",
        "comment",
        "creator",
        "dateCreated",
        "isPrivate",
        "webseeds",
        "trackers",
        "trackerStats",
    ];
    let result = rpc_call(
        &daemon,
        &headers,
        "torrent-get",
        json!({"ids": [id], "fields": fields}),
    )
    .await;
    let row = &result["torrents"][0];
    assert_eq!(row["comment"], "RPC compatibility fixture");
    assert!(!row["creator"].as_str().unwrap().is_empty());
    assert!(row["dateCreated"].as_i64().unwrap() > 0);
    assert_eq!(row["isPrivate"], true);
    assert_eq!(row["webseeds"], json!([webseed]));
    let magnet = url::Url::parse(row["magnetLink"].as_str().unwrap()).unwrap();
    assert!(
        magnet
            .query_pairs()
            .any(|(key, value)| key == "dn" && value == "example & data.bin")
    );
    assert!(
        magnet
            .query_pairs()
            .any(|(key, value)| key == "tr" && value == announce)
    );
    let tracker = &row["trackerStats"][0];
    assert_eq!(tracker["id"], row["trackers"][0]["id"]);
    assert_eq!(tracker["announce"], announce);
    assert_eq!(tracker["scrape"], "https://tracker.example/scrape");
    assert_eq!(tracker["seederCount"], -1);
    assert_eq!(tracker["leecherCount"], -1);
    for name in [
        "hasAnnounced",
        "hasScraped",
        "lastAnnounceSucceeded",
        "lastAnnounceTimedOut",
        "lastScrapeSucceeded",
        "lastScrapeTimedOut",
        "isBackup",
    ] {
        assert_type(&tracker[name], "boolean", name);
    }
    for name in [
        "announceState",
        "lastAnnounceTime",
        "lastAnnounceStartTime",
        "lastAnnouncePeerCount",
        "nextAnnounceTime",
        "tier",
        "scrapeState",
        "lastScrapeTime",
        "lastScrapeStartTime",
        "nextScrapeTime",
        "downloadCount",
    ] {
        assert_type(&tracker[name], "integer", name);
    }
    for name in ["lastAnnounceResult", "lastScrapeResult", "host", "sitename"] {
        assert_type(&tracker[name], "string", name);
    }
    let again = rpc_call(
        &daemon,
        &headers,
        "torrent-get",
        json!({"ids": [id], "fields": ["trackerStats"]}),
    )
    .await;
    assert_eq!(again["torrents"][0]["trackerStats"][0]["id"], tracker["id"]);
    rpc_call(
        &daemon,
        &headers,
        "torrent-set",
        json!({
            "ids": [id], "bandwidthPriority": 0, "group": "", "downloadLimit": 42
        }),
    )
    .await;
    let rejected = rpc_response(
        &daemon,
        &headers,
        &json!({
            "method": "torrent-set", "arguments": {
                "ids": [id], "bandwidthPriority": -1, "group": "example", "downloadLimit": 99
            }
        })
        .to_string(),
    )
    .await;
    assert_eq!(
        rejected["result"],
        "unsupported arguments: bandwidthPriority, group"
    );
    let limits = rpc_call(
        &daemon,
        &headers,
        "torrent-get",
        json!({
            "ids": [id], "fields": ["bandwidthPriority", "group", "downloadLimit"]
        }),
    )
    .await;
    assert_eq!(
        limits["torrents"][0],
        json!({
            "bandwidthPriority": 0, "group": "", "downloadLimit": 42
        })
    );
    daemon.shutdown().await;
}

#[tokio::test]
async fn session_disabled_features_have_typed_values_and_units_start_at_kilo() {
    let daemon = start_in_process(AUTH_CONFIG).await;
    let headers = rpc_headers(&daemon).await;
    let session = rpc_call(&daemon, &headers, "session-get", json!({})).await;
    let mut echo = serde_json::Map::new();
    for name in [
        "blocklist-url",
        "default-trackers",
        "script-torrent-added-filename",
        "script-torrent-done-filename",
        "script-torrent-done-seeding-filename",
    ] {
        assert_eq!(session[name], "");
        echo.insert(name.into(), session[name].clone());
    }
    for name in [
        "trash-original-torrent-files",
        "script-torrent-added-enabled",
        "script-torrent-done-enabled",
        "script-torrent-done-seeding-enabled",
    ] {
        assert_eq!(session[name], false);
        echo.insert(name.into(), session[name].clone());
    }
    assert_eq!(
        session["units"]["speed-units"],
        json!(["kB/s", "MB/s", "GB/s", "TB/s"])
    );
    assert_eq!(
        session["units"]["size-units"],
        json!(["kB", "MB", "GB", "TB"])
    );
    assert_eq!(
        session["units"]["memory-units"],
        json!(["KiB", "MiB", "GiB", "TiB"])
    );
    rpc_call(&daemon, &headers, "session-set", Value::Object(echo)).await;
    let reply = rpc_response(
        &daemon,
        &headers,
        &json!({
            "method": "session-set", "arguments": {"script-torrent-done-enabled": true}
        })
        .to_string(),
    )
    .await;
    assert_eq!(
        reply["result"],
        "unsupported arguments: script-torrent-done-enabled"
    );
    daemon.shutdown().await;
}
