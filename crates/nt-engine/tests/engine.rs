#![allow(clippy::unwrap_used)]
//! In-process test: add a torrent whose payload is already on disk, then pause, resume,
//! restart the engine and remove it.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nt_api::command::{
    Command, CommandErrorCode, CommandOutcome, FilePriority, LimitScope, Limits, MetainfoSource,
};
use nt_api::snapshot::{TorrentRow, TorrentState};
use nt_api::{FileIndex, TorrentId};
use nt_bench::data::{self, Layout};
use nt_engine::{Engine, EngineConfig, EngineSettings, StartError};

fn config(state: &Path) -> EngineConfig {
    EngineConfig {
        state_dir: state.to_path_buf(),
        settings: EngineSettings {
            listen_port: 0,
            enable_portmap: false,
            enable_dht: false,
            enable_trackers: false,
            worker_threads: Some(2),
            ..EngineSettings::default()
        },
    }
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn state_directory_is_exclusive_until_shutdown() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let rt = rt();
    let first = Engine::start(config(&state)).unwrap();

    let error = Engine::start(config(&state)).unwrap_err();
    let StartError::StateDirInUse { path, pid } = error else {
        panic!("expected state directory contention, got {error}");
    };
    assert_eq!(path, state.canonicalize().unwrap());
    if let Some(pid) = pid {
        assert_eq!(pid, std::process::id());
    }

    // The first handle stays alive, as it can during a desktop restart.
    rt.block_on(first.shutdown());
    let next = Engine::start(config(&state)).unwrap();
    rt.block_on(first.shutdown());
    assert!(matches!(
        Engine::start(config(&state)),
        Err(StartError::StateDirInUse { .. })
    ));
    rt.block_on(next.shutdown());
}

#[cfg(feature = "test-util")]
#[test]
fn shutdown_waits_for_a_pending_removal_save_before_unlocking() {
    use nt_engine::{ProxyKind, ProxySettings, RemovalSavePhase};

    const WATCHDOG: Duration = Duration::from_secs(5);
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let runtime = rt();
    let mut setup = config(&state);
    setup.settings.proxy = ProxySettings {
        kind: ProxyKind::Socks5,
        host: "127.0.0.1".into(),
        port: 1,
        force_proxy: true,
        ..ProxySettings::default()
    };
    let engine = Engine::start(setup.clone()).unwrap();
    runtime.block_on(async {
        let CommandOutcome::Added { id } = engine
            .command(Command::AddMagnet {
                uri: format!("magnet:?xt=urn:btih:{:040x}", 1),
                incomplete_path: None,
                save_path: work.path().into(),
                paused: true,
                preallocation: None,
                select_files_before_download: false,
                file_priorities: vec![],
                labels: vec![],
            })
            .await
            .unwrap()
        else {
            panic!("expected Added");
        };
        let (entered, release) = engine.gate_removal_save(id, RemovalSavePhase::Publish);
        let remove = engine.command(Command::Remove {
            id,
            delete_files: false,
        });
        tokio::pin!(remove);
        tokio::select! {
            result = &mut remove => panic!("remove replied before publication: {result:?}"),
            result = tokio::time::timeout(WATCHDOG, entered) => result.unwrap().unwrap(),
        }
        let shutdown = engine.shutdown();
        tokio::pin!(shutdown);
        tokio::select! {
            biased;
            () = &mut shutdown => panic!("shutdown finished while publication was held"),
            () = std::future::ready(()) => {}
        }
        assert!(matches!(
            Engine::start(setup.clone()),
            Err(StartError::StateDirInUse { .. })
        ));
        let detail = tokio::time::timeout(WATCHDOG, engine.detail_summary(id))
            .await
            .expect("detail remains readable with shutdown queued")
            .unwrap();
        assert_eq!(detail.id, id);
        release.send(Ok(())).unwrap();
        let (removed, ()) =
            tokio::time::timeout(WATCHDOG, async { tokio::join!(remove, shutdown) })
                .await
                .unwrap();
        assert_eq!(removed.unwrap(), CommandOutcome::Accepted);
    });

    let reopened = Engine::start(setup).unwrap();
    assert!(reopened.snapshot().torrents.is_empty());
    runtime.block_on(reopened.shutdown());
}

#[test]
fn stale_state_lock_file_does_not_prevent_startup() {
    let state = tempfile::tempdir().unwrap();
    let path = state.path().join(".lock");
    std::fs::write(&path, "4294967295\n").unwrap();

    let engine = Engine::start(config(state.path())).unwrap();
    rt().block_on(engine.shutdown());
    assert_eq!(
        std::fs::read_to_string(path).unwrap(),
        format!("{}\n", std::process::id())
    );
}

#[test]
fn state_directory_lock_precedes_saved_list_load() {
    let dir = tempfile::tempdir().unwrap();
    let list = dir.path().join("torrents.json");
    std::fs::write(&list, b"broken json").unwrap();
    let lock = std::fs::File::create(dir.path().join(".lock")).unwrap();
    lock.try_lock().unwrap();

    let result = Engine::start(config(dir.path()));
    let expected = dir.path().canonicalize().unwrap();
    assert!(
        matches!(&result, Err(StartError::StateDirInUse { path, .. }) if *path == expected),
        "expected the lock to prevent loading the torrent list, got {result:?}"
    );
    assert_eq!(std::fs::read(list).unwrap(), b"broken json");
}

#[test]
fn state_directory_stays_fixed_when_working_directory_changes() {
    const OTHER: &str = "NT_ENGINE_TEST_OTHER_WORKING_DIRECTORY";
    if let Some(other) = std::env::var_os(OTHER) {
        let original = std::env::current_dir().unwrap();
        let state = Path::new("state");
        let save = original.join("downloads");
        let built = data::build(&save, "legacy", &Layout::uniform(1, 100), 16 * 1024, 7).unwrap();
        let ih = nt_metainfo::Metainfo::from_bytes(&built.torrent)
            .unwrap()
            .info_hash
            .wire_id();
        let metadata = state.join("torrents").join(format!("{ih}.torrent"));
        std::fs::create_dir_all(metadata.parent().unwrap()).unwrap();
        std::fs::write(&metadata, &built.torrent).unwrap();
        let other_metadata = Path::new(&other).join(&metadata);
        std::fs::create_dir_all(other_metadata.parent().unwrap()).unwrap();
        std::fs::write(&other_metadata, b"other library's metainfo").unwrap();
        let id = TorrentId(1);
        let list = serde_json::json!({
            "version": 1,
            "next_id": 2,
            "torrents": [{
                "id": id,
                "source": {"type": "file", "path": metadata},
                "save_path": save,
                "paused": true,
            }],
        });
        std::fs::write(state.join("torrents.json"), list.to_string()).unwrap();

        let engine = Engine::start(config(state)).unwrap();
        std::env::set_current_dir(&other).unwrap();
        let rt = rt();
        let export = original.join("export.torrent");
        rt.block_on(engine.save_torrent(id, export.clone()))
            .unwrap();
        assert_eq!(std::fs::read(export).unwrap(), built.torrent);
        rt.block_on(engine.command(Command::Remove {
            id,
            delete_files: false,
        }))
        .unwrap();
        rt.block_on(engine.command(Command::AddMagnet {
            uri: "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567".into(),
            incomplete_path: None,
            save_path: original.join("downloads"),
            paused: true,
            preallocation: None,
            select_files_before_download: false,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        }))
        .unwrap();
        rt.block_on(engine.shutdown());
        assert!(!original.join(&metadata).exists());
        assert_eq!(
            std::fs::read(&metadata).unwrap(),
            b"other library's metainfo"
        );
        let list: serde_json::Value = serde_json::from_slice(
            &std::fs::read(original.join(state).join("torrents.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(list["torrents"][0]["source"]["type"], "magnet");
        assert!(!state.join("torrents.json").exists());
        return;
    }

    let work = tempfile::tempdir().unwrap();
    let original = work.path().join("original");
    let other = work.path().join("other");
    std::fs::create_dir(&original).unwrap();
    std::fs::create_dir_all(other.join("state")).unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "state_directory_stays_fixed_when_working_directory_changes",
            "--nocapture",
        ])
        .env(OTHER, other)
        .current_dir(original)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn save_torrent_rejects_the_active_lock_and_its_aliases() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let src = work.path().join("src");
    std::fs::create_dir(&src).unwrap();
    let built = data::build(&src, "payload", &Layout::uniform(1, 100), 16 * 1024, 7).unwrap();
    let engine = Engine::start(config(&state)).unwrap();
    let rt = rt();
    let CommandOutcome::Added { id } = rt
        .block_on(engine.command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent),
            incomplete_path: None,
            save_path: src,
            paused: true,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        }))
        .unwrap()
    else {
        panic!("expected Added");
    };
    for path in [
        state.join(".lock"),
        state.join("../state/.lock"),
        state.join("missing/../.lock"),
    ] {
        let error = rt.block_on(engine.save_torrent(id, path)).unwrap_err();
        assert_eq!(error.code, CommandErrorCode::InvalidInput);
        assert!(matches!(
            Engine::start(config(&state)),
            Err(StartError::StateDirInUse { .. })
        ));
    }
    let export = state.join("new/payload.torrent");
    rt.block_on(engine.save_torrent(id, export.clone()))
        .unwrap();
    assert!(export.is_file());
    rt.block_on(engine.shutdown());
}

fn row(e: &Engine, id: TorrentId) -> Option<TorrentRow> {
    e.snapshot().torrents.get(&id).map(|t| t.row.clone())
}

fn wait_for(e: &Engine, id: TorrentId, what: &str, ok: impl Fn(&TorrentRow) -> bool) -> TorrentRow {
    let t = Instant::now();
    loop {
        if let Some(r) = row(e, id)
            && ok(&r)
        {
            return r;
        }
        assert!(
            t.elapsed() < Duration::from_secs(20),
            "timed out waiting for {what}: {:?}",
            row(e, id)
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[tokio::test]
async fn tracker_rejection_is_published_in_the_torrent_row() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let tracker = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut chunk = [0; 1024];
        while !request.ends_with(b"\r\n\r\n") {
            let size = socket.read(&mut chunk).await.unwrap();
            assert!(size > 0);
            request.extend_from_slice(&chunk[..size]);
        }
        let body = "d14:failure reason27:Tracker: CLIENT NOT ALLOWEDe";
        let reply = format!(
            "HTTP/1.1 403 Forbidden\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        socket.write_all(reply.as_bytes()).await.unwrap();
    });
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(&dir.path().join("state"));
    cfg.settings.enable_trackers = true;
    cfg.settings.enable_lsd = false;
    let engine = Engine::start(cfg).unwrap();
    let add = Command::AddMagnet {
        uri: format!(
            "magnet:?xt=urn:btih:{:040x}&dn=Debian&tr={origin}/announce",
            1
        ),
        incomplete_path: None,
        save_path: dir.path().join("downloads"),
        paused: false,
        preallocation: None,
        select_files_before_download: false,
        file_priorities: Vec::new(),
        labels: Vec::new(),
    };
    let CommandOutcome::Added { id } = engine.command(add).await.unwrap() else {
        panic!("expected Added");
    };
    let issue = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(issue) =
                row(&engine, id).and_then(|row| row.tracker_issues.into_iter().next())
            {
                break issue;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("engine did not publish the tracker rejection");
    assert_eq!(issue.origin, origin);
    assert_eq!(issue.reason, "client not allowed");
    assert_eq!(
        row(&engine, id).unwrap().state,
        TorrentState::FetchingMetadata
    );
    tracker.await.unwrap();
    engine.shutdown().await;
}

#[test]
fn lifecycle() {
    let work = tempfile::tempdir().unwrap();
    let src = work.path().join("src");
    std::fs::create_dir(&src).unwrap();
    let built = data::build(&src, "payload", &Layout::uniform(2, 100_000), 16 * 1024, 7).unwrap();
    let state = work.path().join("state");
    let rt = rt();

    let engine = Engine::start(config(&state)).unwrap();
    let add = Command::AddTorrent {
        root_name: None,
        path_mappings: Vec::new(),
        source: MetainfoSource::Bytes(built.torrent.clone()),
        incomplete_path: None,
        save_path: src.clone(),
        paused: false,
        preallocation: None,
        file_priorities: Vec::new(),
        labels: Vec::new(),
    };
    let CommandOutcome::Added { id } = rt.block_on(engine.command(add.clone())).unwrap() else {
        panic!("expected Added");
    };
    // The payload already exists, so the check ends in Seeding.
    let r = wait_for(&engine, id, "seeding", |r| r.state == TorrentState::Seeding);
    assert_eq!(r.name, "payload");
    assert_eq!(r.progress.as_ppm(), 1_000_000);

    let dup = rt.block_on(engine.command(add)).unwrap_err();
    assert_eq!(dup.code, CommandErrorCode::Duplicate);
    assert_eq!(dup.existing_id, Some(id));
    // Limits are accepted at the global and torrent scope; per-peer limits are not supported.
    let limits = Limits {
        upload: Some(1 << 20),
        download: None,
    };
    for scope in [LimitScope::Global, LimitScope::Torrent { id }] {
        rt.block_on(engine.command(Command::SetLimits { scope, limits }))
            .unwrap();
    }
    let unsupported = rt
        .block_on(engine.command(Command::SetLimits {
            scope: LimitScope::Peer {
                id,
                peer_id: nt_api::PeerId(1),
            },
            limits,
        }))
        .unwrap_err();
    assert_eq!(unsupported.code, CommandErrorCode::Unsupported);
    let gone = rt
        .block_on(engine.command(Command::SetLimits {
            scope: LimitScope::Torrent { id: TorrentId(999) },
            limits,
        }))
        .unwrap_err();
    assert_eq!(gone.code, CommandErrorCode::NotFound);
    rt.block_on(engine.command(Command::SetLimits {
        scope: LimitScope::Global,
        limits: Limits::default(),
    }))
    .unwrap();
    let missing = rt
        .block_on(engine.command(Command::Pause { id: TorrentId(999) }))
        .unwrap_err();
    assert_eq!(missing.code, CommandErrorCode::NotFound);

    let detail = rt.block_on(engine.detail(id)).unwrap();
    assert_eq!(detail.files.len(), 2);
    assert_eq!(detail.format.as_deref(), Some("v1"));

    rt.block_on(engine.command(Command::Pause { id })).unwrap();
    let r = row(&engine, id).unwrap();
    assert_eq!(r.state, TorrentState::Paused);
    assert_eq!(
        r.progress.as_ppm(),
        1_000_000,
        "progress stays visible while paused"
    );

    rt.block_on(engine.command(Command::Resume { id })).unwrap();
    wait_for(&engine, id, "seeding again", |r| {
        r.state == TorrentState::Seeding
    });

    // Pause, restart the engine: the torrent comes back paused.
    rt.block_on(engine.command(Command::Pause { id })).unwrap();
    rt.block_on(engine.shutdown());
    assert_eq!(
        rt.block_on(engine.command(Command::Pause { id }))
            .unwrap_err()
            .code,
        CommandErrorCode::EngineStopped
    );
    drop(engine);

    let engine = Engine::start(config(&state)).unwrap();
    let r = row(&engine, id).expect("restored");
    assert_eq!(r.state, TorrentState::Paused);
    assert_eq!(r.progress.as_ppm(), 1_000_000);
    rt.block_on(engine.command(Command::Resume { id })).unwrap();
    wait_for(&engine, id, "seeding after restart", |r| {
        r.state == TorrentState::Seeding
    });

    let magnet = rt.block_on(engine.magnet_uri(id)).unwrap();
    assert!(magnet.starts_with("magnet:?xt=urn:btih:"));

    rt.block_on(engine.command(Command::Remove {
        id,
        delete_files: true,
    }))
    .unwrap();
    assert!(row(&engine, id).is_none());
    // The deletion runs in the background; shutting the engine down waits for it.
    rt.block_on(engine.shutdown());
    assert!(!src.join("payload").exists());
    assert!(src.exists());
}

#[test]
fn row_carries_the_info_hash_and_times_that_survive_a_restart_while_paused() {
    let work = tempfile::tempdir().unwrap();
    let src = work.path().join("src");
    std::fs::create_dir(&src).unwrap();
    let built = data::build(&src, "payload", &Layout::uniform(2, 50_000), 16 * 1024, 11).unwrap();
    let hash = nt_metainfo::Metainfo::from_bytes(&built.torrent)
        .unwrap()
        .info_hash
        .wire_id()
        .to_hex();
    let state = work.path().join("state");
    let rt = rt();

    let engine = Engine::start(config(&state)).unwrap();
    let CommandOutcome::Added { id } = rt
        .block_on(engine.command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent.clone()),
            incomplete_path: None,
            save_path: src.clone(),
            paused: false,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        }))
        .unwrap()
    else {
        panic!("expected Added");
    };
    // Wait for the first check to find the completed payload.
    let live = wait_for(&engine, id, "times", |r| {
        r.state == TorrentState::Seeding && r.added_at.is_some() && r.completed_at.is_some()
    });
    assert_eq!(live.info_hash, hash);
    assert_eq!(live.info_hash.len(), 40);
    assert!(live.active_secs >= live.seeding_secs);

    rt.block_on(engine.command(Command::Pause { id })).unwrap();
    rt.block_on(engine.shutdown());
    drop(engine);

    let engine = Engine::start(config(&state)).unwrap();
    let r = row(&engine, id).expect("restored");
    assert_eq!(r.state, TorrentState::Paused);
    assert_eq!(r.info_hash, hash);
    assert_eq!(r.added_at, live.added_at);
    assert_eq!(r.completed_at, live.completed_at);
    assert_eq!(r.total_uploaded, live.total_uploaded);
    assert_eq!(r.total_downloaded, live.total_downloaded);
    assert!(r.seeding_secs >= live.seeding_secs);
    rt.block_on(engine.shutdown());
}

#[test]
fn magnet_add_validates_and_pauses() {
    let work = tempfile::tempdir().unwrap();
    let rt = rt();
    let engine = Engine::start(config(&work.path().join("state"))).unwrap();
    let bad = rt
        .block_on(engine.command(Command::AddMagnet {
            uri: "http://x".into(),
            incomplete_path: None,
            save_path: work.path().into(),
            paused: false,
            preallocation: None,
            select_files_before_download: false,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        }))
        .unwrap_err();
    assert_eq!(bad.code, CommandErrorCode::InvalidInput);
    let uri = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=hello";
    let CommandOutcome::Added { id } = rt
        .block_on(engine.command(Command::AddMagnet {
            uri: uri.into(),
            incomplete_path: None,
            save_path: work.path().into(),
            paused: true,
            preallocation: None,
            select_files_before_download: false,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        }))
        .unwrap()
    else {
        panic!("expected Added");
    };
    let r = row(&engine, id).unwrap();
    assert_eq!((r.name.as_str(), r.state), ("hello", TorrentState::Paused));
    let save = rt
        .block_on(engine.save_torrent(id, work.path().join("x.torrent")))
        .unwrap_err();
    assert_eq!(save.code, CommandErrorCode::InvalidState);
    rt.block_on(engine.shutdown());
}

#[test]
fn labels_are_validated_set_replaced_and_kept_across_restarts() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let rt = rt();
    let engine = Engine::start(config(&state)).unwrap();
    let uri = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=hello";
    let add = |labels: Vec<String>| Command::AddMagnet {
        uri: uri.into(),
        incomplete_path: None,
        save_path: work.path().into(),
        paused: true,
        preallocation: None,
        select_files_before_download: false,
        file_priorities: Vec::new(),
        labels,
    };
    // An invalid label rejects the add and leaves nothing behind.
    let bad = rt
        .block_on(engine.command(add(vec!["a,b".into()])))
        .unwrap_err();
    assert_eq!(bad.code, CommandErrorCode::InvalidInput);
    assert!(engine.snapshot().torrents.is_empty());

    let CommandOutcome::Added { id } = rt
        .block_on(engine.command(add(vec!["TV".into(), "tv".into(), "x".into()])))
        .unwrap()
    else {
        panic!("expected Added");
    };
    assert_eq!(row(&engine, id).unwrap().labels, ["TV", "x"]);

    let set = |labels: Vec<String>| Command::SetLabels { id, labels };
    rt.block_on(engine.command(set(vec!["b".into(), "A".into(), "a".into()])))
        .unwrap();
    assert_eq!(row(&engine, id).unwrap().labels, ["b", "A"]);
    let bad = rt
        .block_on(engine.command(set(vec![String::new()])))
        .unwrap_err();
    assert_eq!(bad.code, CommandErrorCode::InvalidInput);
    assert_eq!(row(&engine, id).unwrap().labels, ["b", "A"], "unchanged");
    let gone = rt
        .block_on(engine.command(Command::SetLabels {
            id: TorrentId(999),
            labels: Vec::new(),
        }))
        .unwrap_err();
    assert_eq!(gone.code, CommandErrorCode::NotFound);
    rt.block_on(engine.shutdown());
    drop(engine);

    let engine = Engine::start(config(&state)).unwrap();
    assert_eq!(row(&engine, id).unwrap().labels, ["b", "A"]);
    rt.block_on(engine.command(set(Vec::new()))).unwrap();
    assert!(row(&engine, id).unwrap().labels.is_empty());
    rt.block_on(engine.shutdown());
}

#[test]
fn pause_keeps_the_torrent_in_the_session_and_recheck_and_reannounce_are_mapped() {
    let work = tempfile::tempdir().unwrap();
    let src = work.path().join("src");
    std::fs::create_dir(&src).unwrap();
    let built = data::build(&src, "payload", &Layout::uniform(2, 100_000), 16 * 1024, 9).unwrap();
    let state = work.path().join("state");
    let rt = rt();
    let engine = Engine::start(config(&state)).unwrap();
    let CommandOutcome::Added { id } = rt
        .block_on(engine.command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent.clone()),
            incomplete_path: None,
            save_path: src.clone(),
            paused: false,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        }))
        .unwrap()
    else {
        panic!("expected Added");
    };
    wait_for(&engine, id, "seeding", |r| r.state == TorrentState::Seeding);

    // Paused, but still running in the session: reannounce and recheck reach it.
    rt.block_on(engine.command(Command::Pause { id })).unwrap();
    assert_eq!(row(&engine, id).unwrap().state, TorrentState::Paused);
    rt.block_on(engine.command(Command::ForceReannounce { id }))
        .unwrap();
    rt.block_on(engine.command(Command::Recheck { id }))
        .unwrap();
    std::thread::sleep(Duration::from_millis(1500));
    let r = row(&engine, id).unwrap();
    assert_eq!(r.state, TorrentState::Paused);
    assert_eq!(r.progress.as_ppm(), 1_000_000, "recheck keeps intact data");

    rt.block_on(engine.command(Command::Resume { id })).unwrap();
    wait_for(&engine, id, "seeding after resume", |r| {
        r.state == TorrentState::Seeding
    });
    rt.block_on(engine.command(Command::Recheck { id }))
        .unwrap();
    wait_for(&engine, id, "seeding after recheck", |r| {
        r.state == TorrentState::Seeding && r.progress.as_ppm() == 1_000_000
    });

    // Paused at shutdown: the next run lists it without starting it. Reannounce has nothing
    // to act on; a recheck starts it in the session, paused, and resume lets it go.
    rt.block_on(engine.command(Command::Pause { id })).unwrap();
    rt.block_on(engine.shutdown());
    drop(engine);
    let engine = Engine::start(config(&state)).unwrap();
    assert_eq!(row(&engine, id).unwrap().state, TorrentState::Paused);
    let err = rt
        .block_on(engine.command(Command::ForceReannounce { id }))
        .unwrap_err();
    assert_eq!(err.code, CommandErrorCode::InvalidState);
    rt.block_on(engine.command(Command::Recheck { id }))
        .unwrap();
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(row(&engine, id).unwrap().state, TorrentState::Paused);
    rt.block_on(engine.command(Command::Resume { id })).unwrap();
    wait_for(&engine, id, "seeding at the end", |r| {
        r.state == TorrentState::Seeding
    });
    rt.block_on(engine.shutdown());
}

#[test]
fn file_priorities_single_and_batch_are_mapped() {
    let work = tempfile::tempdir().unwrap();
    let src = work.path().join("src");
    std::fs::create_dir(&src).unwrap();
    let built = data::build(&src, "payload", &Layout::uniform(3, 100_000), 16 * 1024, 11).unwrap();
    let state = work.path().join("state");
    let rt = rt();
    let engine = Engine::start(config(&state)).unwrap();
    let CommandOutcome::Added { id } = rt
        .block_on(engine.command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent.clone()),
            incomplete_path: None,
            save_path: src.clone(),
            paused: false,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        }))
        .unwrap()
    else {
        panic!("expected Added");
    };
    wait_for(&engine, id, "seeding", |r| r.state == TorrentState::Seeding);

    rt.block_on(engine.command(Command::SetFilePriority {
        id,
        file_index: FileIndex(0),
        priority: FilePriority::Skip,
    }))
    .unwrap();
    rt.block_on(engine.command(Command::SetFilePriorities {
        id,
        files: vec![
            (FileIndex(1), FilePriority::High),
            (FileIndex(2), FilePriority::Skip),
            (FileIndex(0), FilePriority::Normal),
        ],
    }))
    .unwrap();
    // A bad index anywhere in the batch is refused as a whole.
    let err = rt
        .block_on(engine.command(Command::SetFilePriorities {
            id,
            files: vec![
                (FileIndex(1), FilePriority::Skip),
                (FileIndex(9), FilePriority::Skip),
            ],
        }))
        .unwrap_err();
    assert_eq!(err.code, CommandErrorCode::InvalidInput);
    // Wanting a skipped file refreshes its length and durability verdicts before seeding.
    wait_for(&engine, id, "seeding after selection validation", |r| {
        r.state == TorrentState::Seeding
    });
    // Everything is on disk, so validation preserves every piece.
    let r = row(&engine, id).unwrap();
    assert_eq!(r.state, TorrentState::Seeding);
    assert_eq!(r.progress.as_ppm(), 1_000_000);
    rt.block_on(engine.shutdown());
}

#[test]
fn sequential_and_streaming_commands_are_mapped() {
    use nt_api::command::StreamingRange;
    let work = tempfile::tempdir().unwrap();
    let src = work.path().join("src");
    std::fs::create_dir(&src).unwrap();
    let built = data::build(&src, "payload", &Layout::uniform(2, 100_000), 16 * 1024, 11).unwrap();
    let state = work.path().join("state");
    let rt = rt();
    let engine = Engine::start(config(&state)).unwrap();
    let CommandOutcome::Added { id } = rt
        .block_on(engine.command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent.clone()),
            incomplete_path: None,
            save_path: src.clone(),
            paused: false,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        }))
        .unwrap()
    else {
        panic!("expected Added");
    };
    wait_for(&engine, id, "seeding", |r| r.state == TorrentState::Seeding);
    assert!(!row(&engine, id).unwrap().sequential);

    rt.block_on(engine.command(Command::SetSequential { id, enabled: true }))
        .unwrap();
    wait_for(&engine, id, "sequential row", |r| r.sequential);
    rt.block_on(engine.command(Command::SetSequential { id, enabled: false }))
        .unwrap();
    wait_for(&engine, id, "not sequential row", |r| !r.sequential);

    let range = |offset, len| StreamingRange { offset, len };
    rt.block_on(engine.command(Command::SetStreamingRange {
        id,
        file: FileIndex(1),
        range: range(1000, 5000),
        playback_bytes_per_sec: 100_000,
    }))
    .unwrap();
    for (file, r, rate) in [
        (9, range(0, 10), 1),
        (0, range(0, 0), 1),
        (0, range(100_000, 1), 1),
        (0, range(0, 10), 0),
    ] {
        let err = rt
            .block_on(engine.command(Command::SetStreamingRange {
                id,
                file: FileIndex(file),
                range: r,
                playback_bytes_per_sec: rate,
            }))
            .unwrap_err();
        assert_eq!(err.code, CommandErrorCode::InvalidInput, "{file} {r:?}");
    }
    rt.block_on(engine.command(Command::ClearStreaming { id }))
        .unwrap();
    let err = rt
        .block_on(engine.command(Command::SetSequential {
            id: TorrentId(999),
            enabled: true,
        }))
        .unwrap_err();
    assert_eq!(err.code, CommandErrorCode::NotFound);
    rt.block_on(engine.shutdown());
}

fn count_files(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .map(|d| {
            d.map(|e| e.unwrap().path())
                .map(|p| if p.is_dir() { count_files(&p) } else { 1 })
                .sum()
        })
        .unwrap_or(0)
}

#[test]
fn move_storage_moves_the_files_and_the_new_path_survives_a_restart() {
    let work = tempfile::tempdir().unwrap();
    let src = work.path().join("src");
    std::fs::create_dir(&src).unwrap();
    let built = data::build(&src, "payload", &Layout::uniform(2, 100_000), 16 * 1024, 11).unwrap();
    let dst = work.path().join("dst");
    let state = work.path().join("state");
    let rt = rt();
    let engine = Engine::start(config(&state)).unwrap();
    let CommandOutcome::Added { id } = rt
        .block_on(engine.command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent.clone()),
            incomplete_path: None,
            save_path: src.clone(),
            paused: false,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        }))
        .unwrap()
    else {
        panic!("expected Added");
    };
    wait_for(&engine, id, "seeding", |r| r.state == TorrentState::Seeding);
    assert!(count_files(&src) > 0);

    let err = rt
        .block_on(engine.command(Command::MoveStorage {
            id,
            save_path: std::path::PathBuf::new(),
        }))
        .unwrap_err();
    assert_eq!(err.code, CommandErrorCode::InvalidInput);

    rt.block_on(engine.command(Command::MoveStorage {
        id,
        save_path: dst.clone(),
    }))
    .unwrap();
    assert_eq!(count_files(&src), 0, "nothing is left in the old one");
    assert!(count_files(&dst) > 0, "files are in the new place");
    assert_eq!(row(&engine, id).unwrap().save_path, dst);
    wait_for(&engine, id, "seeding after the move", |r| {
        r.state == TorrentState::Seeding
    });

    // A paused torrent moves too, and stays paused.
    rt.block_on(engine.command(Command::Pause { id })).unwrap();
    let dst2 = work.path().join("dst2");
    rt.block_on(engine.command(Command::MoveStorage {
        id,
        save_path: dst2.clone(),
    }))
    .unwrap();
    assert_eq!(row(&engine, id).unwrap().state, TorrentState::Paused);
    assert!(count_files(&dst2) > 0);

    // The path is persisted: after a restart the torrent is found (and checks) there.
    rt.block_on(engine.shutdown());
    drop(engine);
    let engine = Engine::start(config(&state)).unwrap();
    assert_eq!(row(&engine, id).unwrap().save_path, dst2);
    rt.block_on(engine.command(Command::Resume { id })).unwrap();
    let r = wait_for(&engine, id, "seeding from the new path", |r| {
        r.state == TorrentState::Seeding
    });
    assert_eq!(r.progress.as_ppm(), 1_000_000);
    rt.block_on(engine.shutdown());
}

#[test]
fn a_move_runs_detached_and_the_row_says_moving() {
    let work = tempfile::tempdir().unwrap();
    let src = work.path().join("src");
    std::fs::create_dir(&src).unwrap();
    let built = data::build(&src, "payload", &Layout::uniform(2, 100_000), 16 * 1024, 12).unwrap();
    let state = work.path().join("state");
    let rt = rt();
    let engine = Arc::new(Engine::start(config(&state)).unwrap());
    let CommandOutcome::Added { id } = rt
        .block_on(engine.command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent.clone()),
            incomplete_path: None,
            save_path: src.clone(),
            paused: false,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        }))
        .unwrap()
    else {
        panic!("expected Added");
    };
    wait_for(&engine, id, "seeding", |r| r.state == TorrentState::Seeding);

    let dst = work.path().join("dst");
    let watcher = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || {
            let t = Instant::now();
            while t.elapsed() < Duration::from_secs(20) {
                match row(&engine, id) {
                    Some(r) if r.state == TorrentState::Moving => return true,
                    Some(r) if r.save_path != src => return false,
                    _ => {}
                }
                std::thread::sleep(Duration::from_micros(200));
            }
            false
        })
    };
    rt.block_on(engine.command(Command::MoveStorage {
        id,
        save_path: dst.clone(),
    }))
    .unwrap();
    assert!(watcher.join().unwrap(), "the row never said Moving");
    wait_for(&engine, id, "seeding after the move", |r| {
        r.state == TorrentState::Seeding && r.save_path == dst
    });
    rt.block_on(engine.shutdown());
}

/// Removing a torrent, with or without its files, removes the sidecars that hold the boundary
/// bytes of its skipped files: they are part of the torrent's state.
#[test]
fn removing_a_torrent_deletes_the_selection_sidecars() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let rt = rt();
    let engine = Engine::start(config(&state)).unwrap();
    let mut sidecars = Vec::new();
    for (seed, delete_files) in [(21, false), (22, true)] {
        let src = work.path().join(format!("src{seed}"));
        std::fs::create_dir(&src).unwrap();
        let built = data::build(
            &src,
            "payload",
            &Layout::uniform(2, 100_000),
            16 * 1024,
            seed,
        )
        .unwrap();
        let ih = nt_metainfo::Metainfo::from_bytes(&built.torrent)
            .unwrap()
            .info_hash
            .wire_id();
        let CommandOutcome::Added { id } = rt
            .block_on(engine.command(Command::AddTorrent {
                root_name: None,
                path_mappings: Vec::new(),
                source: MetainfoSource::Bytes(built.torrent.clone()),
                incomplete_path: None,
                save_path: src.clone(),
                paused: false,
                preallocation: None,
                file_priorities: Vec::new(),
                labels: Vec::new(),
            }))
            .unwrap()
        else {
            panic!("expected Added");
        };
        wait_for(&engine, id, "seeding", |r| r.state == TorrentState::Seeding);
        let parts = state.join("parts");
        std::fs::create_dir_all(&parts).unwrap();
        let pair = [
            parts.join(format!("{ih}.parts")),
            parts.join(format!("{ih}.idx")),
        ];
        for p in &pair {
            std::fs::write(p, b"sidecar").unwrap();
        }
        rt.block_on(engine.command(Command::Remove { id, delete_files }))
            .unwrap();
        sidecars.push((delete_files, pair));
    }
    // The removals finish in the background; shutting the engine down waits for them.
    rt.block_on(engine.shutdown());
    for (_, pair) in sidecars {
        for p in pair {
            assert!(!p.exists(), "{}", p.display());
        }
    }
}
