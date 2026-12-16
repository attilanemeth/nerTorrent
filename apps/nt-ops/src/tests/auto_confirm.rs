use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

use nt_api::snapshot::ContentRisk;
use tokio::sync::oneshot;

use super::*;

// Two selectable files: a video and a deceptive double extension.
const MIXED: &[u8] = b"d4:infod5:filesld6:lengthi1e4:pathl9:movie.mkveed6:lengthi1e4:pathl13:movie.mkv.exeeee4:name5:mixed12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrstee";
const ALL_DANGER: &[u8] = b"d4:infod6:lengthi1e4:name13:movie.mkv.exe12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrstee";
const WATCHDOG: Duration = Duration::from_secs(10);

fn magnet_hash(bytes: &[u8]) -> String {
    nt_metainfo::Metainfo::from_bytes(bytes)
        .unwrap()
        .info_hash
        .to_string()
}

fn cache_metadata(config: &EngineConfig, bytes: &[u8]) {
    let resume = config.state_dir.join("resume");
    std::fs::create_dir_all(&resume).unwrap();
    // The test torrent's only top-level key is info.
    std::fs::write(
        resume.join(format!("{}.info", magnet_hash(bytes))),
        &bytes[7..bytes.len() - 1],
    )
    .unwrap();
}

async fn add_held(
    engine: &Engine,
    bytes: &[u8],
    save_path: &Path,
    auto_confirm: bool,
    paused: bool,
) -> TorrentId {
    let args = serde_json::from_value(json!({
        // The confirmation defaults must supersede the magnet's BEP 53 hint.
        "uri": format!("magnet:?xt=urn:btih:{}&so=1", magnet_hash(bytes)),
        "savePath": save_path,
        "paused": paused,
        "labels": ["batch"],
    }))
    .unwrap();
    let mut args: AddMagnetArgs = args;
    assert!(!args.auto_confirm);
    args.auto_confirm = auto_confirm;
    add_magnet_for_selection(engine, args, None)
        .await
        .unwrap()
        .id
}

async fn wait_for_confirmation(engine: &Engine, id: TorrentId) {
    tokio::time::timeout(WATCHDOG, async {
        while engine.snapshot().torrents[&id].row.awaiting_file_selection {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("automatic confirmation");
}

async fn assert_priorities(engine: &Engine, id: TorrentId, expected: &[FilePriority]) {
    // The durable confirmation can be visible before the session installs the layout.
    tokio::time::timeout(WATCHDOG, async {
        loop {
            let (detail, _) = engine
                .detail_tables(
                    id,
                    DetailParts {
                        files: true,
                        ..DetailParts::default()
                    },
                    2,
                )
                .await
                .unwrap();
            if detail
                .files
                .iter()
                .map(|file| file.priority)
                .eq(expected.iter().copied())
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the session applies the confirmed file priorities");
}

fn saved_torrent(config: &EngineConfig) -> serde_json::Value {
    let state: serde_json::Value =
        serde_json::from_slice(&std::fs::read(config.state_dir.join("torrents.json")).unwrap())
            .unwrap();
    state["torrents"][0].clone()
}

#[tokio::test]
async fn auto_confirm_survives_restart_and_holds_payload_until_the_policy_finishes() {
    let dir = ScratchDir::create().unwrap();
    let config = offline_config(dir.path().join("state"));
    let save_path = dir.path().join("new-destination");
    let engine =
        Engine::start_with_magnet_selection(config.clone(), magnet_selection_policy(|| false))
            .unwrap();
    let id = add_held(&engine, MIXED, &save_path, true, true).await;
    assert!(engine.held_magnet_metainfo(id).await.unwrap().is_none());
    assert_eq!(saved_torrent(&config)["auto_confirm"], true);
    assert!(!save_path.exists());
    engine.shutdown().await;

    cache_metadata(&config, MIXED);
    let (entered, waiting) = oneshot::channel();
    let (release, proceed) = oneshot::channel();
    let gate = Mutex::new(Some((entered, proceed)));
    let policy = magnet_selection_policy(move || {
        let gate = gate.lock().unwrap().take();
        if let Some((entered, proceed)) = gate {
            let _ = entered.send(());
            let _ = proceed.blocking_recv();
        }
        true
    });
    let engine = Engine::start_with_magnet_selection(config.clone(), policy).unwrap();
    tokio::time::timeout(WATCHDOG, waiting)
        .await
        .unwrap()
        .unwrap();
    assert!(engine.held_magnet_metainfo(id).await.unwrap().is_some());
    let held = engine.snapshot();
    assert!(held.torrents[&id].row.awaiting_file_selection);
    assert_eq!(held.torrents[&id].row.pieces_total, 0);
    assert!(!save_path.exists());
    assert_eq!(saved_torrent(&config)["auto_confirm"], true);
    release.send(()).unwrap();

    wait_for_confirmation(&engine, id).await;
    let snapshot = engine.snapshot();
    let row = &snapshot.torrents[&id].row;
    assert_eq!(row.state, TorrentState::Paused);
    assert_eq!(row.labels, ["batch"]);
    assert_eq!(row.save_path, save_path);
    let stored = saved_torrent(&config);
    assert_eq!(stored["file_priorities"], json!([["1", "skip"]]));
    assert!(stored.get("auto_confirm").is_none());
    assert_priorities(&engine, id, &[FilePriority::Normal, FilePriority::Skip]).await;
    assert!(!save_path.join("mixed/movie.mkv").exists());
    assert!(!save_path.join("mixed/movie.mkv.exe").exists());
    engine.shutdown().await;
}

#[tokio::test]
async fn auto_confirm_restores_an_already_resolved_magnet_with_its_paused_preference() {
    let dir = ScratchDir::create().unwrap();
    let config = offline_config(dir.path().join("state"));
    let save_path = dir.path().join("data");
    cache_metadata(&config, MIXED);
    let engine = Engine::start(config.clone()).unwrap();
    let id = add_held(&engine, MIXED, &save_path, true, true).await;
    tokio::time::timeout(WATCHDOG, async {
        // The published warning proves the engine entry has adopted the metainfo.
        while engine.snapshot().torrents[&id].row.content_risk != ContentRisk::Danger {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the held magnet publishes its content warning");
    assert!(engine.snapshot().torrents[&id].row.awaiting_file_selection);
    engine.shutdown().await;
    let held = saved_torrent(&config);
    assert_eq!(held["auto_confirm"], true);
    assert_eq!(held["paused"], true);

    let engine =
        Engine::start_with_magnet_selection(config.clone(), magnet_selection_policy(|| true))
            .unwrap();
    wait_for_confirmation(&engine, id).await;
    assert_eq!(
        engine.snapshot().torrents[&id].row.state,
        TorrentState::Paused
    );
    assert_priorities(&engine, id, &[FilePriority::Normal, FilePriority::Skip]).await;
    let confirmed = saved_torrent(&config);
    assert_eq!(confirmed["file_priorities"], json!([["1", "skip"]]));
    assert_eq!(confirmed["paused"], true);
    engine.shutdown().await;
}

#[tokio::test]
async fn auto_confirm_with_skipping_disabled_selects_all_files() {
    let dir = ScratchDir::create().unwrap();
    let config = offline_config(dir.path().join("state"));
    cache_metadata(&config, MIXED);
    let engine =
        Engine::start_with_magnet_selection(config.clone(), magnet_selection_policy(|| false))
            .unwrap();
    let id = add_held(&engine, MIXED, &dir.path().join("data"), true, false).await;
    wait_for_confirmation(&engine, id).await;
    assert_ne!(
        engine.snapshot().torrents[&id].row.state,
        TorrentState::Paused
    );
    assert!(saved_torrent(&config).get("file_priorities").is_none());
    assert_priorities(&engine, id, &[FilePriority::Normal, FilePriority::Normal]).await;
    engine.shutdown().await;
}

#[tokio::test]
async fn all_danger_and_legacy_magnets_keep_waiting_for_manual_selection() {
    let dir = ScratchDir::create().unwrap();
    let config = offline_config(dir.path().join("state"));
    for bytes in [ALL_DANGER, TORRENT, MIXED] {
        cache_metadata(&config, bytes);
    }
    let default_policy = magnet_selection_policy(|| true);
    let (evaluated, mut evaluations) = tokio::sync::mpsc::channel(3);
    let engine = Engine::start_with_magnet_selection(
        config,
        Arc::new(move |meta| {
            let priorities = default_policy(meta);
            evaluated
                .try_send((meta.info_hash.to_string(), priorities.is_some()))
                .unwrap();
            priorities
        }),
    )
    .unwrap();
    let danger_path = dir.path().join("danger");
    let danger = add_held(&engine, ALL_DANGER, &danger_path, true, false).await;
    assert_eq!(
        tokio::time::timeout(WATCHDOG, evaluations.recv())
            .await
            .unwrap(),
        Some((magnet_hash(ALL_DANGER), false))
    );
    let manual_path = dir.path().join("manual");
    let manual = add_held(&engine, TORRENT, &manual_path, false, false).await;
    tokio::time::timeout(WATCHDOG, async {
        while engine.held_magnet_metainfo(manual).await.unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let good = add_held(&engine, MIXED, &dir.path().join("good"), true, true).await;
    wait_for_confirmation(&engine, good).await;
    assert_eq!(evaluations.try_recv().unwrap(), (magnet_hash(MIXED), true));
    assert!(evaluations.try_recv().is_err());
    for (id, path) in [(danger, danger_path), (manual, manual_path)] {
        assert!(engine.snapshot().torrents[&id].row.awaiting_file_selection);
        assert!(!path.exists());
        confirm_file_selection(
            &engine,
            ConfirmFileSelectionArgs {
                id,
                files: Vec::new(),
                paused: true,
                skip_default: None,
                selection_rules: None,
            },
        )
        .await
        .unwrap();
        assert!(!engine.snapshot().torrents[&id].row.awaiting_file_selection);
    }
    engine.shutdown().await;
}
