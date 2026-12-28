use std::io::Write as _;

use nt_api::command::{CommandOutcome, MetainfoSource};
use nt_engine::{EngineConfig, EngineSettings, ProxyKind, ProxySettings};

use super::*;

mod fixture {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/preview.rs"
    ));
}

fn start_engine(state_dir: std::path::PathBuf) -> Engine {
    Engine::start(EngineConfig {
        state_dir,
        settings: EngineSettings {
            enable_trackers: false,
            proxy: ProxySettings {
                kind: ProxyKind::Socks5,
                host: "127.0.0.1".into(),
                port: 1,
                force_proxy: true,
                ..Default::default()
            },
            ..EngineSettings::default()
        },
    })
    .unwrap()
}

#[test]
fn mapped_browser_folders_and_priorities_use_local_paths_with_original_indices() {
    let bytes = fixture::files_with_directories("root", 3, "", false, |_| Some("original"));
    let mut meta = Metainfo::from_bytes(&bytes).unwrap();
    let first = meta.files[0].path.join("/");
    meta.set_storage_path_mappings(vec![
        ("original".into(), "local/deep".into()),
        (first, "special.bin".into()),
    ])
    .unwrap();
    let reply = page(&meta, None, 0).unwrap();
    assert!(
        matches!(&reply.entries[0], FileBrowserEntry::File { index: FileIndex(0), name, .. } if name == "special.bin")
    );
    assert!(
        matches!(&reply.entries[1], FileBrowserEntry::Folder { name, folder_depth: 1, files: 2, .. } if name == "local")
    );
    let folder = PreviewFolder {
        index: FileIndex(1),
        folder_depth: 2,
    };
    let reply = page(&meta, Some(&folder), 0).unwrap();
    assert_eq!(reply.path, ["local", "deep"]);
    assert_eq!(
        folder_priorities(&meta, &folder, FilePriority::Skip).unwrap(),
        [
            (FileIndex(1), FilePriority::Skip),
            (FileIndex(2), FilePriority::Skip)
        ]
    );
    assert_eq!(meta.files[1].path[0], "original");
}

#[test]
fn pages_all_50000_files_within_budget() {
    let bytes = fixture::files_with_directories("root", 50_000, "", true, |_| None);
    let meta = Metainfo::from_bytes(&bytes).unwrap();
    let expected = meta
        .files
        .iter()
        .enumerate()
        .filter_map(|(i, file)| (!file.pad).then_some(FileIndex(i as u64)));
    let mut seen = Vec::new();
    let mut cursor = 0;
    loop {
        let reply = page(&meta, None, cursor).unwrap();
        assert_eq!(reply.total_files, 50_000);
        assert!(reply.path.is_empty());
        assert!(reply.entries.len() <= 100);
        assert!(serde_json::to_vec(&reply).unwrap().len() <= MAX_PAGE_BYTES);
        for entry in reply.entries {
            let FileBrowserEntry::File { index, .. } = entry else {
                panic!("expected file")
            };
            seen.push(index);
        }
        let Some(next) = reply.next_cursor else { break };
        assert!(next > cursor);
        cursor = next;
    }
    assert!(seen.into_iter().eq(expected));
}

#[test]
fn display_expansion_can_split_a_page_before_the_row_limit() {
    let suffix = "\u{202e}".repeat(76);
    let bytes = fixture::many_files("root", 130, &suffix, false);
    let meta = Metainfo::from_bytes(&bytes).unwrap();
    let first = page(&meta, None, 0).unwrap();
    assert!(first.entries.len() < MAX_ROWS);
    assert!(serde_json::to_vec(&first).unwrap().len() <= MAX_PAGE_BYTES);
    assert_eq!(first.next_cursor, Some(first.entries.len()));
    assert!(
        !page(&meta, None, first.next_cursor.unwrap())
            .unwrap()
            .entries
            .is_empty()
    );
}

fn nested_torrent() -> Vec<u8> {
    let mut bytes = b"d4:infod5:filesl".to_vec();
    // Both special entries are in folder a, but only real files contribute to its totals.
    bytes.extend_from_slice(b"d4:attr1:p6:lengthi1e4:pathl1:a3:padee");
    bytes.extend_from_slice(b"d4:attr1:l6:lengthi0e4:pathl1:a4:linke12:symlink pathl5:firstee");
    bytes.extend_from_slice(b"d6:lengthi1e4:pathl1:a5:firstee");
    bytes.extend_from_slice(b"d6:lengthi1e4:pathl2:ab7:siblingee");
    for i in 0..110 {
        let name = format!("file-{i}");
        write!(&mut bytes, "d6:lengthi1e4:pathl1:a{}:{name}ee", name.len()).unwrap();
    }
    bytes.extend_from_slice(
        b"d6:lengthi1e4:pathl1:a3:sub4:lasteee4:name6:nested12:piece lengthi16384e6:pieces20:",
    );
    bytes.extend_from_slice(&[0; 20]);
    bytes.extend_from_slice(b"ee");
    bytes
}

async fn add_nested(engine: &Engine, root: &std::path::Path) -> (TorrentId, String) {
    let CommandOutcome::Added { id } = engine
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(nested_torrent()),
            save_path: root.join("downloads"),
            incomplete_path: None,
            paused: true,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected torrent ID")
    };
    let hash = engine
        .metainfo(id)
        .await
        .unwrap()
        .unwrap()
        .info_hash
        .to_string();
    (id, hash)
}

#[tokio::test]
async fn folder_priority_includes_hidden_and_nested_files() {
    let work = tempfile::tempdir().unwrap();
    let engine = start_engine(work.path().join("state"));
    let (id, hash) = add_nested(&engine, work.path()).await;
    let root = get_file_children(
        &engine,
        GetFileChildrenArgs {
            id,
            info_hash: None,
            folder: None,
            cursor: None,
        },
    )
    .await
    .unwrap();
    let json = serde_json::to_value(&root).unwrap();
    assert_eq!(json["totalFiles"], 113);
    assert_eq!(json["nextCursor"], serde_json::Value::Null);
    assert_eq!(
        json["entries"][0],
        serde_json::json!({
            "kind": "folder", "name": "a", "index": "2", "folderDepth": 1, "files": 112, "size": 112,
        })
    );
    assert_eq!(json["entries"][1]["name"], "ab");
    let folder = || PreviewFolder {
        index: FileIndex(2),
        folder_depth: 1,
    };
    let first = get_file_children(
        &engine,
        GetFileChildrenArgs {
            id,
            info_hash: Some(hash.clone()),
            folder: Some(folder()),
            cursor: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(first.entries.len(), 100);
    let next = get_file_children(
        &engine,
        GetFileChildrenArgs {
            id,
            info_hash: Some(hash.clone()),
            folder: Some(folder()),
            cursor: first.next_cursor,
        },
    )
    .await
    .unwrap();
    assert_eq!(next.path, ["a"]);
    assert!(matches!(
        next.entries.last(),
        Some(FileBrowserEntry::Folder {
            folder_depth: 2,
            files: 1,
            ..
        })
    ));
    for priority in [FilePriority::Skip, FilePriority::Normal] {
        set_folder_priority(
            &engine,
            SetFolderPriorityArgs {
                id,
                info_hash: hash.clone(),
                folder: folder(),
                priority,
            },
        )
        .await
        .unwrap();
        let indices = (2..115).map(FileIndex).collect();
        let statuses = get_file_status(
            &engine,
            GetFileStatusArgs {
                id,
                info_hash: hash.clone(),
                indices,
            },
        )
        .await
        .unwrap();
        for status in statuses.files {
            let expected = if status.index == FileIndex(3) {
                FilePriority::Normal
            } else {
                priority
            };
            assert_eq!(status.priority, expected, "index {}", status.index.0);
        }
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn rejects_invalid_folder_depth_hash_and_padding() {
    let work = tempfile::tempdir().unwrap();
    let engine = start_engine(work.path().join("state"));
    let (id, hash) = add_nested(&engine, work.path()).await;
    for (info_hash, index, folder_depth) in [
        (hash.as_str(), 2, 2),
        (&hash, 0, 1),
        (&hash, 1, 1),
        ("wrong", 2, 1),
    ] {
        let err = set_folder_priority(
            &engine,
            SetFolderPriorityArgs {
                id,
                info_hash: info_hash.into(),
                folder: PreviewFolder {
                    index: FileIndex(index),
                    folder_depth,
                },
                priority: FilePriority::Skip,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(err.code, CommandErrorCode::InvalidInput);
    }
    let before = get_file_status(
        &engine,
        GetFileStatusArgs {
            id,
            info_hash: hash.clone(),
            indices: vec![FileIndex(2)],
        },
    )
    .await
    .unwrap();
    assert_eq!(before.files[0].priority, FilePriority::Normal);
    for index in [0, 1] {
        let err = get_file_status(
            &engine,
            GetFileStatusArgs {
                id,
                info_hash: hash.clone(),
                indices: vec![FileIndex(index)],
            },
        )
        .await
        .unwrap_err();
        assert_eq!(err.code, CommandErrorCode::InvalidInput);
    }
    let stale = get_file_children(
        &engine,
        GetFileChildrenArgs {
            id,
            info_hash: Some("wrong".into()),
            folder: None,
            cursor: None,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(stale.code, CommandErrorCode::InvalidInput);
    assert!(stale.message.contains("Stale"));
    engine.shutdown().await;
}

#[tokio::test]
async fn playback_candidate_rechecks_index_hash_skip_and_warning() {
    let dir = tempfile::tempdir().unwrap();
    let engine = start_engine(dir.path().join("state"));
    let mut bytes = b"d4:infod5:filesl".to_vec();
    bytes.extend_from_slice(b"d4:attr1:p6:lengthi1e4:pathl7:pad.mp4ee");
    bytes
        .extend_from_slice(b"d4:attr1:l6:lengthi0e4:pathl8:link.mp4e12:symlink pathl9:movie.mkvee");
    bytes.extend_from_slice(b"d6:lengthi0e4:pathl9:empty.mp4ee");
    bytes.extend_from_slice(b"d6:lengthi1e4:pathl13:movie.mkv.exeee");
    for i in 0..2000 {
        let name = format!("other-{i}");
        write!(&mut bytes, "d6:lengthi1e4:pathl{}:{name}ee", name.len()).unwrap();
    }
    let movie = "movie\u{202e}.MKV";
    write!(
        &mut bytes,
        "d6:lengthi1e4:pathl{}:{movie}eee4:name6:movies12:piece lengthi16384e6:pieces20:",
        movie.len()
    )
    .unwrap();
    bytes.extend_from_slice(&[0; 20]);
    bytes.extend_from_slice(b"ee");

    let index = FileIndex(2004);
    let meta = Metainfo::from_bytes(&bytes).unwrap();
    let hash = meta.info_hash.to_string();
    let CommandOutcome::Added { id } = engine
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(bytes),
            save_path: dir.path().join("downloads"),
            incomplete_path: None,
            paused: true,
            preallocation: None,
            file_priorities: vec![(index, FilePriority::Skip)],
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected torrent ID")
    };

    let found = playback_candidate(&engine, id, Some(&hash), None)
        .await
        .unwrap();
    assert_eq!(found.info_hash, hash);
    assert_eq!(found.count, 1);
    let candidate = found.candidate.unwrap();
    assert_eq!(candidate.index, index);
    assert!(candidate.skipped);
    assert_eq!(candidate.length, 1);
    assert_eq!(candidate.media.mime, "video/matroska");
    assert_eq!(candidate.content_reason, Some(ContentReason::SpoofedName));
    assert!(!candidate.visible_file_path.contains('\u{202e}'));
    assert!(
        playback_candidate(&engine, id, Some("stale"), Some(index))
            .await
            .is_err()
    );
    for bad in [0, 1, 2, 3, 2005, u64::MAX] {
        assert!(
            playback_candidate(&engine, id, Some(&hash), Some(FileIndex(bad)))
                .await
                .is_err()
        );
    }
    engine
        .command(Command::SetFilePriorities {
            id,
            files: vec![(index, FilePriority::Normal)],
        })
        .await
        .unwrap();
    let selected = playback_candidate(&engine, id, Some(&hash), Some(index))
        .await
        .unwrap();
    let selected = selected.candidate.unwrap();
    assert!(!selected.skipped);
    assert_eq!(selected.content_reason, Some(ContentReason::SpoofedName));
    engine.shutdown().await;
}
