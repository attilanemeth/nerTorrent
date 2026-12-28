//! Refresh shapes from transgui rpc.pas/main.pas at d5710a9d0c6e379c88c6d78566b3b489bd4fb20d.
//! The normal list includes actor-backed trackerStats and metadataPercentComplete;
//! a snapshot-only id/name poll does not represent this client.

use base64::Engine as _;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::timeout;

use crate::rpc::Rpc;
use crate::testutil::TestDaemon;

const WATCHDOG: Duration = Duration::from_secs(5);
const REFRESH_DEADLINE: Duration = Duration::from_secs(2);
const LIST_FIELDS: &[&str] = &[
    "id",
    "name",
    "status",
    "errorString",
    "announceResponse",
    "recheckProgress",
    "sizeWhenDone",
    "leftUntilDone",
    "rateDownload",
    "rateUpload",
    "trackerStats",
    "metadataPercentComplete",
];
const COLUMN_FIELDS: &[&str] = &[
    "totalSize",
    "status",
    "peersSendingToUs",
    "seeders",
    "peersGettingFromUs",
    "leechers",
    "eta",
    "uploadRatio",
    "downloadedEver",
    "uploadedEver",
    "addedDate",
    "doneDate",
    "activityDate",
    "bandwidthPriority",
    "queuePosition",
    "secondsSeeding",
    "leftUntilDone",
    "isPrivate",
    "labels",
];
const GENERAL_FIELDS: &[&str] = &[
    "totalSize",
    "sizeWhenDone",
    "leftUntilDone",
    "pieceCount",
    "pieceSize",
    "haveValid",
    "comment",
    "downloadedEver",
    "uploadedEver",
    "corruptEver",
    "errorString",
    "announceResponse",
    "downloadLimit",
    "downloadLimitMode",
    "uploadLimit",
    "uploadLimitMode",
    "maxConnectedPeers",
    "nextAnnounceTime",
    "eta",
    "peersSendingToUs",
    "seeders",
    "peersGettingFromUs",
    "leechers",
    "uploadRatio",
    "addedDate",
    "doneDate",
    "activityDate",
    "downloadLimited",
    "uploadLimited",
    "downloadDir",
    "id",
    "trackerStats",
    "secondsDownloading",
    "secondsSeeding",
    "isPrivate",
    "labels",
    // First selection requests static fields and pieces; later polls throttle them.
    "magnetLink",
    "metadataPercentComplete",
    "hashString",
    "creator",
    "dateCreated",
    "pieces",
];

fn metainfo(name: &str, digest: u8) -> String {
    let mut bytes = format!(
        "d4:infod6:lengthi1e4:name{}:{name}12:piece lengthi16384e6:pieces20:",
        name.len()
    )
    .into_bytes();
    bytes.extend([digest; 20]);
    bytes.extend(b"ee");
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn table_request(id: Option<u64>, fields: &[&str]) -> Value {
    let mut fields = fields.to_vec();
    fields.sort_unstable();
    fields.dedup();
    let mut arguments = json!({"fields": fields, "format": "table"});
    if let Some(id) = id {
        arguments["ids"] = json!([id]);
    }
    json!({"method": "torrent-get", "arguments": arguments})
}

async fn answered(rpc: &Rpc, request: Value) -> Result<Value, String> {
    let description = request.to_string();
    let reply = timeout(REFRESH_DEADLINE, rpc.handle(request))
        .await
        .map_err(|_| format!("refresh blocked: {description}"))?;
    if reply["result"] != "success" {
        return Err(format!("refresh failed: {description}: {reply}"));
    }
    Ok(reply["arguments"].clone())
}

async fn table(rpc: &Rpc, id: Option<u64>, fields: &[&str]) -> Result<(), String> {
    let request = table_request(id, fields);
    let expected_header = request["arguments"]["fields"].clone();
    let result = answered(rpc, request).await?;
    let rows = result["torrents"]
        .as_array()
        .ok_or("torrent table is missing")?;
    let header = rows
        .first()
        .and_then(Value::as_array)
        .ok_or("torrent table header is missing")?;
    // TransGUI sends legacy fields too (e.g. announceResponse). Transmission
    // permits unknown fields to be omitted; the returned header defines each row.
    let requested = expected_header.as_array().unwrap();
    if rows.len() != 2 || header.is_empty() || header.iter().any(|key| !requested.contains(key)) {
        return Err(format!("unexpected table shape: {result}"));
    }
    for field in [
        "id",
        "trackerStats",
        "metadataPercentComplete",
        "files",
        "peers",
        "pieces",
        "magnetLink",
    ] {
        if fields.contains(&field) && !header.contains(&json!(field)) {
            return Err(format!("actor-backed refresh field is missing: {field}"));
        }
    }
    if rows[1].as_array().map(Vec::len) != Some(header.len()) {
        return Err("table row does not match the header".into());
    }
    Ok(())
}

async fn refresh_sequence(rpc: &Rpc, id: u64) -> Result<(), String> {
    // The session refresh runs on connect and each fifth refresh interval.
    let session = answered(rpc, json!({"method": "session-get"})).await?;
    if session["rpc-version"].as_u64().unwrap_or_default() < 16 {
        return Err("fixture requires TransGUI's table-capable RPC version".into());
    }
    let space = answered(
        rpc,
        json!({"method": "free-space", "arguments": {"path": session["download-dir"]}}),
    )
    .await?;
    if space["size-bytes"].as_u64().is_none() {
        return Err("local fixture capacity was not returned".into());
    }

    // The first list adds downloadDir. Every list keeps the actor-backed fields.
    let first = [LIST_FIELDS, &["downloadDir"]].concat();
    table(rpc, None, &first).await?;
    table(rpc, None, LIST_FIELDS).await?;
    table(rpc, None, &[LIST_FIELDS, COLUMN_FIELDS].concat()).await?;
    for fields in [
        GENERAL_FIELDS,
        &["id", "files", "priorities", "wanted", "downloadDir"][..],
        &["peers"][..],
        &["id", "trackers", "trackerStats", "nextAnnounceTime"][..],
    ] {
        table(rpc, Some(id), fields).await?;
    }
    answered(rpc, json!({"method": "session-stats"})).await?;
    // Control traffic must not queue behind preparation either.
    answered(
        rpc,
        json!({"method": "torrent-set", "arguments": {
            "ids": [id], "labels": ["changed while admission waits"]
        }}),
    )
    .await?;
    let row = answered(
        rpc,
        json!({"method": "torrent-get", "arguments": {"ids": [id], "fields": ["labels"]}}),
    )
    .await?;
    if row["torrents"][0]["labels"] != json!(["changed while admission waits"]) {
        return Err("setter did not become visible during admission".into());
    }
    Ok(())
}

#[tokio::test]
async fn transgui_refresh_and_setter_finish_while_add_preparation_is_held() {
    let daemon = TestDaemon::start_without_sockets();
    let rpc = daemon.rpc();
    let first = rpc
        .handle(json!({"method": "torrent-add", "arguments": {
            "metainfo": metainfo("existing.fixture", 1), "paused": true
        }}))
        .await;
    assert_eq!(first["result"], "success", "{first}");
    let id = first["arguments"]["torrent-added"]["id"].as_u64().unwrap();
    let (entered, release) = daemon.context().engine.gate_add_preparation();
    let add_rpc = daemon.rpc();
    let add = tokio::spawn(async move {
        add_rpc
            .handle(json!({"method": "torrent-add", "arguments": {
                "metainfo": metainfo("pending.fixture", 2), "paused": true
            }}))
            .await
    });
    timeout(WATCHDOG, entered).await.unwrap().unwrap();
    let refreshed = refresh_sequence(&rpc, id).await;
    let still_pending = !add.is_finished();
    let unpublished = daemon.context().engine.snapshot().torrents.len() == 1;
    // Unblock even when a refresh times out, so the baseline fails cleanly.
    let _ = release.send(Ok(()));
    let added = timeout(WATCHDOG, add).await.unwrap().unwrap();
    daemon.stop().await;
    assert_eq!(added["result"], "success", "{added}");
    assert!(
        still_pending && unpublished,
        "the preparation gate was not held"
    );
    refreshed.expect("TransGUI refresh sequence must finish before admission is released");
}

async fn added_fixture(daemon: &TestDaemon) -> nt_api::TorrentId {
    let reply = daemon
        .rpc()
        .handle(json!({"method": "torrent-add", "arguments": {
            "metainfo": metainfo("completion.fixture", 3), "paused": true
        }}))
        .await;
    assert_eq!(reply["result"], "success", "{reply}");
    nt_api::TorrentId(reply["arguments"]["torrent-added"]["id"].as_u64().unwrap())
}

fn completed_add(
    id: nt_api::TorrentId,
    identity: super::Identity,
) -> (
    super::CompletedAdd,
    tokio::sync::oneshot::Receiver<super::Reply>,
    std::sync::Arc<tokio::sync::Semaphore>,
) {
    let slots = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
    let permit = std::sync::Arc::clone(&slots).try_acquire_owned().unwrap();
    let (reply, result) = tokio::sync::oneshot::channel();
    (
        super::CompletedAdd {
            result: Ok(super::PreparedAdd {
                reply: json!({"torrent-added": {"id": id.0}}),
                added: Some((id, identity, Some(1))),
            }),
            reply,
            _permit: permit,
        },
        result,
        slots,
    )
}

#[tokio::test]
async fn completed_add_preserves_a_concurrent_disabled_limit_edit() {
    let daemon = TestDaemon::start_without_sockets();
    let id = added_fixture(&daemon).await;
    let snapshot = daemon.context().engine.snapshot();
    let identity = super::Identity::from_row(&snapshot.torrents[&id].row);
    let (completed, mut reply, slots) = completed_add(id, identity);
    let mut state = super::State::default();

    // The row is visible before add completion. A setter has already remembered
    // disabled rates in the main RPC owner's cache while completion was pending.
    state.cache.insert(id, Some(1));
    let entry = state.cache.get_mut(id).unwrap();
    entry.download = Some(37_000);
    entry.upload = Some(73_000);
    assert_eq!(slots.available_permits(), 0);
    state.finish_add(&snapshot, Ok(completed));
    let entry = state.cache.get(id).unwrap();
    for (remembered, expected) in [(entry.download, 37_000), (entry.upload, 73_000)] {
        let rate = crate::cache::RateLimit::from_engine(None, remembered);
        assert!(!rate.enabled);
        assert_eq!(rate.bytes_per_second, expected);
    }
    assert_eq!(entry.file_count(), 1);
    assert_eq!(
        reply.try_recv().unwrap().unwrap()["torrent-added"]["id"],
        id.0
    );
    assert_eq!(slots.available_permits(), 1);
    daemon.stop().await;
}

#[tokio::test]
async fn completed_add_does_not_restore_a_removed_row_after_history_expires() {
    let daemon = TestDaemon::start_without_sockets();
    let id = added_fixture(&daemon).await;
    let before = daemon.context().engine.snapshot();
    let identity = super::Identity::from_row(&before.torrents[&id].row);
    let (completed, mut reply, slots) = completed_add(id, identity);
    let removed = daemon
        .rpc()
        .handle(json!({"method": "torrent-remove", "arguments": {
            "ids": [id.0], "delete-local-data": false
        }}))
        .await;
    assert_eq!(removed["result"], "success", "{removed}");
    let snapshot = daemon.context().engine.snapshot();
    assert!(!snapshot.torrents.contains_key(&id));

    let mut state = super::State::default();
    let now = std::time::Instant::now();
    state
        .read
        .activity
        .record_removal(id, now - Duration::from_secs(61));
    state.read.activity.observe(&snapshot, now);
    assert_eq!(state.read.activity.removed_ids().count(), 0);
    assert_eq!(slots.available_permits(), 0);
    state.finish_add(&snapshot, Ok(completed));
    assert!(state.cache.get(id).is_none());
    assert!(!state.read.pending.contains_key(&id));
    assert_eq!(
        reply.try_recv().unwrap().unwrap()["torrent-added"]["id"],
        id.0
    );
    assert_eq!(slots.available_permits(), 1);
    daemon.stop().await;
}
