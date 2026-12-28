use nt_api::FileIndex;
use nt_api::alert::Alert;
use nt_api::command::{CommandErrorCode, FilePriority, LimitScope, QueueMove};
use nt_api::snapshot::{SeedingGoalsSource, TorrentState};
use nt_engine::{EngineConfig, EngineSettings, ProxyKind, ProxySettings};
use serde_json::json;

use super::*;
use crate::export::ScratchDir;

mod auto_confirm;
mod wire;

// One-byte file named tiny.txt, with the SHA-1 piece hash of "a", no trackers or web seeds.
pub(super) const TORRENT: &[u8] = b"d4:infod6:lengthi1e4:name8:tiny.txt12:piece lengthi16384e6:pieces20:\x86\xf7\xe4\x37\xfa\xa5\xa7\xfc\xe1\x5d\x1d\xdc\xb9\xea\xea\xea\x37\x76\x67\xb8ee";
const MISSING: TorrentId = TorrentId(u64::MAX);

fn start(dir: &ScratchDir) -> Engine {
    start_engine(dir.path().join("state"))
}

pub(super) fn start_engine(state_dir: std::path::PathBuf) -> Engine {
    Engine::start(offline_config(state_dir)).expect("start in-process engine")
}

fn offline_config(state_dir: std::path::PathBuf) -> EngineConfig {
    EngineConfig {
        state_dir,
        settings: EngineSettings {
            listen_port: 0,
            enable_portmap: false,
            enable_dht: false,
            enable_lsd: false,
            enable_trackers: false,
            proxy: ProxySettings {
                kind: ProxyKind::Socks5,
                host: "127.0.0.1".into(),
                port: 1,
                force_proxy: true,
                ..ProxySettings::default()
            },
            worker_threads: Some(2),
            ..EngineSettings::default()
        },
    }
}

async fn add_file(engine: &Engine, dir: &ScratchDir) -> TorrentId {
    add_torrent_file(
        engine,
        AddTorrentFileArgs {
            root_name: None,
            path_mappings: Vec::new(),
            seed_only: false,
            incomplete_path: None,
            bytes: TORRENT.to_vec(),
            save_path: dir.path().join("downloads"),
            paused: true,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: vec!["test".to_owned()],
        },
    )
    .await
    .expect("accept a torrent")
    .id
}

fn ids(id: TorrentId) -> TorrentIdsArgs {
    TorrentIdsArgs { ids: vec![id] }
}

#[tokio::test]
async fn file_and_held_magnet_adds_preserve_duplicate_code_and_id() {
    let dir = ScratchDir::create().unwrap();
    let engine = start(&dir);
    let id = add_file(&engine, &dir).await;
    let magnet = nt_metainfo::Metainfo::from_bytes(TORRENT).unwrap();
    let duplicate_file = add_torrent_file(
        &engine,
        AddTorrentFileArgs {
            root_name: None,
            path_mappings: Vec::new(),
            seed_only: false,
            bytes: TORRENT.to_vec(),
            save_path: dir.path().join("another-folder"),
            incomplete_path: None,
            paused: true,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        },
    )
    .await
    .unwrap_err();
    let duplicate_magnet = add_magnet_for_selection(
        &engine,
        AddMagnetArgs {
            uri: format!("magnet:?xt=urn:btih:{}", magnet.info_hash),
            save_path: dir.path().join("another-folder"),
            incomplete_path: None,
            paused: true,
            auto_confirm: true,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        },
        None,
    )
    .await
    .unwrap_err();
    for duplicate in [duplicate_file, duplicate_magnet] {
        assert_eq!(duplicate.code, Some(CommandErrorCode::Duplicate));
        assert_eq!(duplicate.existing_id, Some(id));
        assert_eq!(duplicate.to_string(), "torrent already added");
    }
    engine.shutdown().await;
}

#[test]
fn batches_preserve_first_occurrences_and_cap_raw_ids() {
    let [first, second, third] = [TorrentId(3), TorrentId(1), TorrentId(2)];
    assert_eq!(
        batch_ids(vec![first, second, first, third, second]).expect("valid batch"),
        vec![first, second, third]
    );
    assert_eq!(
        batch_ids(vec![first; 10_000]).expect("at the limit"),
        vec![first]
    );
    assert_eq!(
        batch_ids(vec![first; 10_001])
            .expect_err("too many IDs")
            .message,
        "at most 10000 torrent IDs are allowed"
    );
}

#[tokio::test]
async fn labels_are_replaced_and_validated() {
    let dir = ScratchDir::create().expect("create test directory");
    let engine = start(&dir);
    let id = add_file(&engine, &dir).await;
    let labels = |id: TorrentId| engine.snapshot().torrents[&id].row.labels.clone();

    set_labels(
        &engine,
        SetLabelsArgs {
            ids: vec![id],
            labels: vec!["linux".into(), "ISO".into(), "iso".into()],
        },
    )
    .await
    .expect("set labels");
    assert_eq!(labels(id), ["linux", "ISO"]);

    let err = set_labels(
        &engine,
        SetLabelsArgs {
            ids: vec![id],
            labels: vec!["a,b".into()],
        },
    )
    .await
    .expect_err("comma in a label is rejected");
    assert!(!err.message.is_empty());
    assert_eq!(
        labels(id),
        ["linux", "ISO"],
        "a rejected edit changes nothing"
    );
    let batch_err = set_labels(
        &engine,
        SetLabelsArgs {
            ids: vec![id, MISSING, id],
            labels: vec!["a,b".into()],
        },
    )
    .await
    .expect_err("invalid shared labels");
    assert_eq!(
        batch_err, err,
        "the shared validation fails before dispatch"
    );
    assert_eq!(labels(id), ["linux", "ISO"]);

    let unknown = set_labels(
        &engine,
        SetLabelsArgs {
            ids: vec![MISSING],
            labels: vec![],
        },
    )
    .await
    .expect_err("unknown torrent");
    assert_eq!(unknown.message, format!("no torrent {}", MISSING.0));

    set_labels(
        &engine,
        SetLabelsArgs {
            ids: vec![id],
            labels: vec![],
        },
    )
    .await
    .expect("clear labels");
    assert!(labels(id).is_empty());
}

#[tokio::test]
async fn metainfo_lifecycle_and_detail() {
    let dir = ScratchDir::create().expect("create test directory");
    let downloads = dir.path().join("downloads");
    std::fs::create_dir(&downloads).expect("create download directory");
    std::fs::write(downloads.join("tiny.txt"), b"a").expect("write complete payload");
    let engine = start(&dir);
    let id = add_file(&engine, &dir).await;
    let reply = get_snapshot(&engine, SnapshotArgs {}).await;
    assert_eq!(reply.snapshot.torrents[&id].row.state, TorrentState::Paused);
    assert_eq!(reply.snapshot.torrents[&id].row.labels, ["test"]);

    let wire = serde_json::to_value(reply).expect("serialize snapshot reply");
    assert!(wire["status"].is_object());
    assert_eq!(
        wire["snapshot"]["torrents"][id.0.to_string()]["row"]["id"],
        json!(id)
    );
    let detail = get_detail(
        &engine,
        DetailArgs {
            id,
            general: true,
            parts: DetailParts::default(),
        },
    )
    .await
    .expect("general detail");
    assert!(
        detail
            .detail
            .expect("general data present")
            .files
            .is_empty()
    );
    assert!(
        detail
            .parts
            .expect("settings sample present")
            .files
            .is_empty()
    );

    let link = magnet_uri(&engine, TorrentArgs { id })
        .await
        .expect("magnet link");
    assert!(link.starts_with("magnet:?xt=urn:btih:"));
    assert_eq!(
        save_torrent_bytes(&engine, TorrentArgs { id })
            .await
            .expect("export metainfo"),
        TORRENT,
    );

    resume(&engine, ids(id)).await.expect("resume");
    queue_move(
        &engine,
        QueueMoveArgs {
            ids: vec![id],
            to: QueueMove::Top,
        },
    )
    .await
    .expect("queue move");
    set_auto_managed(
        &engine,
        SetEnabledArgs {
            ids: vec![id],
            enabled: false,
        },
    )
    .await
    .expect("disable automatic queueing");
    set_sequential(
        &engine,
        SetEnabledArgs {
            ids: vec![id],
            enabled: true,
        },
    )
    .await
    .expect("set sequential download");
    recheck(&engine, ids(id)).await.expect("recheck");
    force_reannounce(&engine, ids(id))
        .await
        .expect("reannounce without trackers");
    set_file_priorities(
        &engine,
        SetFilePrioritiesArgs {
            id,
            files: vec![(FileIndex(0), FilePriority::High)],
        },
    )
    .await
    .expect("set file priority");
    let reply = get_detail(
        &engine,
        DetailArgs {
            id,
            general: false,
            parts: DetailParts {
                files: true,
                pieces: true,
                rate_history: true,
                ..DetailParts::default()
            },
        },
    )
    .await
    .expect("file detail");
    assert!(reply.detail.is_none());
    assert_eq!(reply.files_total, Some(1));
    let wire = serde_json::to_value(&reply).expect("serialize detail reply");
    assert_eq!(wire["parts"]["pieces"]["piece_count"], 1);
    assert!(wire["parts"]["pieces"]["packed"].is_string());
    assert_eq!(wire["parts"]["rate_history"]["one_second"], json!([]));
    let session = get_session_rate_history(&engine, SessionRateHistoryArgs {})
        .await
        .expect("session rate history");
    assert_eq!(session, RateHistory::default());
    let files = reply.parts.expect("file sample present").files;
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].priority, FilePriority::High);

    pause(&engine, ids(id)).await.expect("pause");
    let destination = dir.path().join("moved");
    move_storage(
        &engine,
        MoveStorageArgs {
            id,
            save_path: destination.clone(),
        },
    )
    .await
    .expect("move paused torrent");
    assert_eq!(
        engine.detail(id).await.expect("moved torrent").save_path,
        destination.to_string_lossy(),
    );
    let payload = destination.join("tiny.txt");
    assert_eq!(std::fs::read(&payload).expect("moved payload"), b"a");
    assert!(!downloads.join("tiny.txt").exists());
    remove(
        &engine,
        RemoveArgs {
            ids: vec![id],
            delete_files: false,
        },
    )
    .await
    .expect("remove");
    assert!(!engine.snapshot().torrents.contains_key(&id));
    assert!(payload.is_file());
    engine.shutdown().await;
}

#[tokio::test]
async fn magnet_and_partial_batch_updates_keep_desktop_results() {
    let dir = ScratchDir::create().expect("create test directory");
    let engine = start(&dir);
    let id = add_file(&engine, &dir).await;
    add_magnet(
        &engine,
        AddMagnetArgs {
            incomplete_path: None,
            uri: "magnet:?xt=urn:btih:0123456789012345678901234567890123456789&dn=Magnet".into(),
            save_path: dir.path().join("downloads"),
            paused: true,
            auto_confirm: false,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: vec!["Magnet label".into()],
        },
    )
    .await
    .expect("add paused magnet");
    let snapshot = engine.snapshot();
    let (&magnet_id, magnet) = snapshot.torrents.last_key_value().expect("magnet row");
    assert_eq!(magnet.row.name, "Magnet");
    assert_eq!(magnet.row.labels, ["Magnet label"]);
    assert_eq!(
        save_torrent_bytes(&engine, TorrentArgs { id: magnet_id })
            .await
            .expect_err("magnet has no metadata")
            .message,
        "metadata has not been fetched yet",
    );
    assert_eq!(
        force_reannounce(&engine, ids(magnet_id))
            .await
            .expect_err("paused magnet cannot announce")
            .message,
        "the torrent is not running",
    );

    let unknown = format!("no torrent {}", MISSING.0);
    assert_eq!(
        pause(&engine, ids(MISSING))
            .await
            .expect_err("unknown torrent")
            .message,
        unknown
    );
    let err = force_reannounce(
        &engine,
        TorrentIdsArgs {
            ids: vec![id, MISSING],
        },
    )
    .await
    .expect_err("both torrents cannot announce");
    assert_eq!(
        err.message,
        "2 of 2 failed: tiny.txt: the torrent is not running"
    );

    engine
        .command(Command::SetLimits {
            scope: LimitScope::Torrent { id },
            limits: Limits {
                upload: Some(1234),
                download: Some(5678),
            },
        })
        .await
        .expect("seed non-KiB-aligned limits");
    let err = set_torrent_limits(
        &engine,
        SetTorrentLimitsArgs {
            ids: vec![MISSING, id],
            set_download: true,
            download_kib: Some(2),
            set_upload: false,
            upload_kib: None,
        },
    )
    .await
    .expect_err("missing torrent fails independently");
    assert_eq!(
        serde_json::to_value(err).expect("serialize error"),
        json!({"message": format!("1 of 2 failed: {unknown}")})
    );
    let settings = get_torrent_settings(&engine, TorrentArgs { id })
        .await
        .expect("settings");
    assert_eq!(
        settings.limits,
        Limits {
            download: Some(2048),
            upload: Some(1234)
        }
    );

    set_seeding_goals(
        &engine,
        SetSeedingGoalsArgs {
            ids: vec![id],
            goals: SeedingGoalsPatch {
                ratio_milli: Some(Some(1500)),
                ..SeedingGoalsPatch::default()
            },
        },
    )
    .await
    .expect("set custom goals");
    let settings = get_torrent_settings(&engine, TorrentArgs { id })
        .await
        .expect("custom goals");
    assert_eq!(settings.seeding_goals.ratio_milli, Some(1500));
    assert_eq!(
        settings.seeding_goals.source,
        SeedingGoalsSource::TimeInherited
    );
    clear_seeding_goals(&engine, ids(id))
        .await
        .expect("clear custom goals");
    let settings = get_torrent_settings(&engine, TorrentArgs { id })
        .await
        .expect("inherited goals");
    assert_eq!(settings.seeding_goals.source, SeedingGoalsSource::Inherited);

    let detail = get_detail(
        &engine,
        DetailArgs {
            id: MISSING,
            general: true,
            parts: DetailParts::default(),
        },
    )
    .await
    .expect("general samples are best effort");
    assert!(detail.detail.is_none());
    assert!(detail.parts.is_none());
    assert!(
        get_detail(
            &engine,
            DetailArgs {
                id: MISSING,
                general: false,
                parts: DetailParts {
                    files: true,
                    ..DetailParts::default()
                }
            }
        )
        .await
        .is_err()
    );
    engine.shutdown().await;
}

#[tokio::test]
async fn only_errors_of_unlisted_torrents_become_toasts() {
    let dir = ScratchDir::create().expect("create test directory");
    let engine = start(&dir);
    let id = add_file(&engine, &dir).await;
    let mut toasts = RemovalToasts::default();
    let error = Alert::TorrentError {
        id,
        code: CommandErrorCode::Io,
    };
    assert!(
        toasts
            .messages(std::slice::from_ref(&error), &engine.snapshot())
            .is_empty()
    );

    remove(
        &engine,
        RemoveArgs {
            ids: vec![id],
            delete_files: false,
        },
    )
    .await
    .expect("remove");
    let alerts = [
        Alert::TorrentRemoved { id },
        error,
        Alert::TorrentError {
            id: MISSING,
            code: CommandErrorCode::Io,
        },
    ];
    assert_eq!(
        toasts.messages(&alerts, &engine.snapshot()),
        [
            "Removing tiny.txt did not finish cleanly (Io); some files may be left behind",
            "Removing a removed torrent did not finish cleanly (Io); some files may be left behind",
        ],
    );
    engine.shutdown().await;
}

#[tokio::test]
async fn concurrent_limit_patches_preserve_both_directions() {
    let dir = ScratchDir::create().expect("scratch dir");
    let engine = start(&dir);
    let id = add_file(&engine, &dir).await;

    let (web, desktop) = tokio::join!(
        set_torrent_limits(
            &engine,
            SetTorrentLimitsArgs {
                ids: vec![id],
                set_download: true,
                download_kib: Some(3),
                set_upload: false,
                upload_kib: None,
            }
        ),
        set_torrent_limits(
            &engine,
            SetTorrentLimitsArgs {
                ids: vec![id],
                set_download: false,
                download_kib: None,
                set_upload: true,
                upload_kib: Some(5),
            }
        ),
    );
    web.unwrap();
    desktop.unwrap();
    let settings = get_torrent_settings(&engine, TorrentArgs { id })
        .await
        .unwrap();
    assert_eq!(
        settings.limits,
        Limits {
            download: Some(3072),
            upload: Some(5120)
        }
    );
    engine.shutdown().await;
}

#[tokio::test]
async fn partial_seeding_edit_preserves_other_transport_goal_and_can_clear_one_goal() {
    use nt_api::command::SeedingGoals;

    let dir = ScratchDir::create().expect("scratch dir");
    let engine = start(&dir);
    let id = add_file(&engine, &dir).await;
    engine
        .command(Command::SetSeedingGoals {
            id,
            goals: SeedingGoals {
                ratio_milli: Some(1800),
                seed_time_secs: Some(437),
                ..SeedingGoals::default()
            },
        })
        .await
        .unwrap();

    for ratio in [Some(2500), None] {
        set_seeding_goals(
            &engine,
            SetSeedingGoalsArgs {
                ids: vec![id],
                goals: SeedingGoalsPatch {
                    ratio_milli: Some(ratio),
                    ..Default::default()
                },
            },
        )
        .await
        .unwrap();
        let settings = get_torrent_settings(&engine, TorrentArgs { id })
            .await
            .unwrap();
        assert_eq!(settings.seeding_goals.ratio_milli, ratio.map(u64::from));
        assert_eq!(settings.seeding_goals.seed_time_secs, Some(437));
    }
    engine.shutdown().await;
}

#[test]
fn patching_an_inherited_goal_keeps_the_other_threshold_inherited() {
    let defaults = SeedingGoalsView {
        source: SeedingGoalsSource::Inherited,
        ratio_milli: Some(2000),
        seed_time_secs: Some(3600),
        ..Default::default()
    };
    let time_only = apply_seeding_patch(
        SeedingGoalsPatch {
            seed_time_secs: Some(Some(7200)),
            ..Default::default()
        },
        defaults,
    )
    .unwrap();
    assert!(time_only.inherit_ratio);
    assert!(!time_only.inherit_time);
    assert_eq!(time_only.ratio_milli, None);
    assert_eq!(time_only.seed_time_secs, Some(7200));

    let ratio_only = apply_seeding_patch(
        SeedingGoalsPatch {
            ratio_milli: Some(None),
            ..Default::default()
        },
        defaults,
    )
    .unwrap();
    assert!(ratio_only.inherit_time);
    assert!(!ratio_only.inherit_ratio);
    assert_eq!(ratio_only.seed_time_secs, None);
    assert_eq!(ratio_only.ratio_milli, None);
}
