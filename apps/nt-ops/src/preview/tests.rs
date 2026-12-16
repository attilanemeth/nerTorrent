use super::selection::{expand_rules, expand_skip_default, summarize_rules};
use super::*;
use crate::{PreviewFolder, PreviewSelectionEdit, PreviewSelectionRules, SkipDefaultSelection};

mod fixture {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/preview.rs"
    ));
}

#[test]
fn projects_only_admitted_rows_and_walks_original_indices_across_padding() {
    let root = "r".repeat(255);
    let meta = parse(&fixture::many_files(&root, 10_000, "", true)).unwrap();
    let indices: Vec<_> = (0..meta.files.len())
        .filter(|&i| !meta.files[i].pad)
        .map(|i| FileIndex(i as u64))
        .collect();
    assert_eq!(indices.len(), 10_000);
    assert!(meta.files.last().unwrap().pad);

    let mut args = PreviewPageArgs::default();
    let mut seen = Vec::new();
    loop {
        let mut rows_built = 0;
        let page = TorrentPreviewPage::project_with(
            &meta,
            args,
            MAX_PREVIEW_BYTES,
            |index, path, size| {
                rows_built += 1;
                PreviewFile {
                    index,
                    path: path.to_vec(),
                    size,
                    display_path: None,
                    flag: None,
                    risk: None,
                }
            },
        )
        .unwrap();
        assert_eq!(rows_built, page.files.len());
        assert_eq!(rows_built, (10_000 - seen.len()).min(120));
        assert_eq!(page.files_total, 10_000);
        assert_eq!(page.total_size, 8571);
        let json = serde_json::to_string(&page).unwrap();
        assert_eq!(json.matches(&root).count(), 1);
        assert!(json.len() <= MAX_PREVIEW_BYTES);
        seen.extend(page.files.iter().map(|row| row.index));
        let Some(cursor) = page.next_cursor else {
            break;
        };
        assert_eq!(cursor, indices[seen.len()]);
        args = PreviewPageArgs {
            cursor: Some(cursor.0.to_string()),
            info_hash: Some(page.info_hash),
            filter: None,
        };
    }
    assert_eq!(seen, indices);
    assert_eq!(
        torrent_preview(&meta, None).unwrap_err().message,
        PAGED_REQUIRED
    );
    assert_eq!(legacy_magnet(&meta).unwrap_err().message, PAGED_REQUIRED);
}

#[test]
fn preflights_exact_byte_budget_before_copying_a_path() {
    let meta = parse(&fixture::many_files("root", 3, "", true)).unwrap();
    let (index, file) = selectable(&meta).next().unwrap();
    let exact = envelope(&meta).unwrap() + path_cost(&file.path, ROW_BYTES).unwrap();
    let project = |budget| {
        let mut copied = Vec::new();
        let result = TorrentPreviewPage::project_with(
            &meta,
            PreviewPageArgs::default(),
            budget,
            |index, path, size| {
                copied.push(index);
                PreviewFile {
                    index,
                    path: path.to_vec(),
                    size,
                    display_path: None,
                    flag: None,
                    risk: None,
                }
            },
        );
        (result, copied)
    };
    let (result, copied) = project(exact);
    let page = result.unwrap();
    assert_eq!(copied, [index]);
    assert_eq!(
        page.next_cursor,
        selectable(&meta).nth(1).map(|(index, _)| index)
    );
    assert!(serde_json::to_vec(&page).unwrap().len() <= exact);
    let (result, copied) = project(exact - 1);
    assert!(result.unwrap_err().message.contains("file path exceeds"));
    assert!(copied.is_empty());
}

#[test]
fn preview_distinguishes_single_file_from_one_entry_multi_file() {
    let single = parse(b"d4:infod6:lengthi0e4:name1:x12:piece lengthi16384e6:pieces0:ee").unwrap();
    let page = TorrentPreviewPage::project(&single, PreviewPageArgs::default()).unwrap();
    assert!(page.single_file);
    assert_eq!(page.name, "x");
    assert!(page.files[0].path.is_empty());
    assert_eq!(page.files[0].size, 0);
    let multi = parse(&fixture::many_files("root", 1, "", true)).unwrap();
    let page = TorrentPreviewPage::project(&multi, PreviewPageArgs::default()).unwrap();
    assert!(!page.single_file);
    assert_eq!(page.files[0].path, ["file-0"]);
    assert_eq!(page.files[0].index, FileIndex(1));
    assert_eq!(page.files[0].size, 0);
    assert_eq!(page.next_cursor, None);
}

#[test]
fn legacy_held_magnet_keeps_the_complete_detail_array_for_small_previews() {
    let meta = parse(&fixture::many_files("root", 2, "", true)).unwrap();
    let reply = legacy_magnet(&meta).unwrap();
    let json = serde_json::to_value(reply).unwrap();
    let entries = json.as_array().unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0]["index"], "1");
    assert_eq!(entries[0]["path"], "root/file-0");
    assert_eq!(entries[0]["downloaded"], 0);
    assert_eq!(
        entries[0]["progress"],
        serde_json::to_value(Progress::COMPLETE).unwrap()
    );
    assert_eq!(entries[0]["priority"], "normal");
    assert_eq!(entries[1]["index"], "3");
    assert_eq!(entries[1]["progress"], 0);
}

#[test]
fn filtering_finds_unseen_rows_and_uses_whole_torrent_totals() {
    let meta = parse(&fixture::many_files("root", 300, "", true)).unwrap();
    let page = TorrentPreviewPage::project(
        &meta,
        PreviewPageArgs {
            filter: Some(" FILE-29 ".into()),
            ..PreviewPageArgs::default()
        },
    )
    .unwrap();
    assert_eq!(page.files_total, 300);
    assert_eq!(page.total_size, 257);
    assert_eq!(page.files.len(), 11);
    assert_eq!(page.files.last().unwrap().path, ["file-299"]);
    assert_eq!(page.next_cursor, None);
}

#[test]
fn skip_default_expands_only_at_submission_and_excludes_padding() {
    let meta = parse(&fixture::many_files("root", 121, "", true)).unwrap();
    let page = TorrentPreviewPage::project(&meta, PreviewPageArgs::default()).unwrap();
    let wanted = page.next_cursor.unwrap();
    let expand = |exceptions| {
        expand_skip_default(
            &meta,
            SkipDefaultSelection {
                info_hash: page.info_hash.clone(),
                exceptions,
            },
        )
    };
    let expanded = expand(vec![(wanted, FilePriority::High)]).unwrap();
    assert_eq!(expanded.len(), 121);
    assert_eq!(
        &expanded[..120],
        &selectable(&meta)
            .take(120)
            .map(|(index, _)| (index, FilePriority::Skip))
            .collect::<Vec<_>>()
    );
    assert_eq!(expanded[120], (wanted, FilePriority::High));
    for exceptions in [
        vec![(FileIndex(0), FilePriority::Normal)],
        vec![(wanted, FilePriority::High), (wanted, FilePriority::Normal)],
        vec![(FileIndex(u64::MAX), FilePriority::Low)],
    ] {
        assert!(expand(exceptions).is_err());
    }
}

#[test]
fn folder_summary_counts_unseen_files_and_excludes_padding() {
    let bytes = fixture::files_with_directories("root", 121, "", true, |i| {
        Some(if i == 80 { "pack-other" } else { "pack" })
    });
    let meta = parse(&bytes).unwrap();
    let page = TorrentPreviewPage::project(&meta, PreviewPageArgs::default()).unwrap();
    let first = page.files[0].index;
    let last = page.next_cursor.unwrap();
    let folder = |index, folder_depth| {
        Some(PreviewFolder {
            index,
            folder_depth,
        })
    };
    let rules = |exceptions: &[FileIndex]| PreviewSelectionRules {
        info_hash: page.info_hash.clone(),
        default_wanted: false,
        danger_selection: None,
        include_flagged: false,
        edits: exceptions
            .iter()
            .map(|&index| PreviewSelectionEdit {
                index,
                folder_depth: None,
                wanted: Some(true),
                priority: None,
            })
            .collect(),
    };
    assert_eq!(
        summarize_rules(&meta, rules(&[]), None).unwrap(),
        PreviewSelectionSummary {
            flagged_selected: None,
            selected: 0,
            size: 0,
            folder: None,
        }
    );
    assert!(expand_rules(&meta, rules(&[])).is_err());
    assert_eq!(
        summarize_rules(&meta, rules(&[first, last]), folder(first, 1)).unwrap(),
        PreviewSelectionSummary {
            flagged_selected: None,
            selected: 2,
            size: 1,
            folder: Some(PreviewFolderSummary {
                selected: 2,
                count: 120
            }),
        }
    );
    assert!(summarize_rules(&meta, rules(&[FileIndex(0)]), None).is_err());
    assert!(summarize_rules(&meta, rules(&[]), folder(FileIndex(0), 1)).is_err());
    assert!(summarize_rules(&meta, rules(&[]), folder(first, 2)).is_err());
}

#[test]
fn folder_edits_resolve_membership_and_keep_wanted_and_priority_independent() {
    let bytes = fixture::files_with_directories("root", 4, "", true, |i| {
        Some(if i == 2 { "pack-other" } else { "pack" })
    });
    let meta = parse(&bytes).unwrap();
    let indices: Vec<_> = selectable(&meta).map(|(index, _)| index).collect();
    let [first, second, _, last] = indices.try_into().unwrap();
    let edit = |index, folder_depth, wanted, priority| PreviewSelectionEdit {
        index,
        folder_depth,
        wanted,
        priority,
    };
    let apply = |default_wanted, edits| {
        expand_rules(
            &meta,
            PreviewSelectionRules {
                info_hash: meta.info_hash.to_string(),
                default_wanted,
                danger_selection: None,
                include_flagged: false,
                edits,
            },
        )
    };
    assert_eq!(
        apply(
            true,
            vec![
                edit(first, Some(1), Some(true), Some(FilePriority::High)),
                edit(second, None, None, Some(FilePriority::Low)),
                edit(first, Some(1), Some(false), None),
                edit(second, None, Some(true), None),
            ],
        )
        .unwrap(),
        [
            (first, FilePriority::Skip),
            (second, FilePriority::Low),
            (last, FilePriority::Skip),
        ]
    );
    assert_eq!(
        apply(
            true,
            vec![edit(first, Some(0), None, Some(FilePriority::High))]
        )
        .unwrap(),
        selectable(&meta)
            .map(|(index, _)| (index, FilePriority::High))
            .collect::<Vec<_>>()
    );
    for invalid in [
        edit(FileIndex(0), Some(1), Some(true), None), // Padding.
        edit(first, Some(2), Some(true), None),        // Leaf.
        edit(first, None, None, Some(FilePriority::Skip)),
        edit(first, None, None, None),
    ] {
        assert!(apply(true, vec![invalid]).is_err());
    }
    assert_eq!(
        apply(false, Vec::new()).unwrap_err().message,
        "Select at least one file to download."
    );
}

#[tokio::test]
async fn local_preview_validates_metainfo_and_its_size() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local.torrent");
    let metainfo =
        b"d4:infod6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrstee";
    std::fs::write(&path, metainfo).unwrap();
    let TorrentPreviewReply::Legacy(preview) =
        preview_torrent_path(path.clone(), None).await.unwrap()
    else {
        panic!("expected legacy preview");
    };
    assert_eq!(preview.name, "x");
    assert_eq!(preview.total_size, 1);
    assert_eq!(preview.files[0].index, FileIndex(0));
    assert_eq!(preview.files[0].path, ["x"]);
    assert_eq!(
        prepare_local_torrent(
            path.clone(),
            Some(preview.info_hash),
            Vec::new(),
            None,
            None
        )
        .await
        .unwrap()
        .0,
        metainfo
    );

    std::fs::write(&path, b"invalid").unwrap();
    let error = preview_torrent_path(path.clone(), None).await.unwrap_err();
    assert!(error.message.contains("not a valid torrent"));

    let large = File::create(&path).unwrap();
    large.set_len(MAX_TORRENT_BYTES as u64 + 1).unwrap();
    let error = preview_torrent_path(path, None).await.unwrap_err();
    assert_eq!(error, too_large());
}

#[cfg(unix)]
#[test]
fn rejects_a_fifo_without_waiting_for_a_writer() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pipe.torrent");
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&path)
            .status()
            .unwrap()
            .success()
    );
    let (send, receive) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        // Exercise the nonblocking open used after the path check as well.
        assert!(
            !open_preview(&path, true)
                .unwrap()
                .metadata()
                .unwrap()
                .is_file()
        );
        send.send(read(&path)).unwrap();
    });
    let error = receive
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("preview open blocked")
        .unwrap_err();
    assert_eq!(error.message, "Select a regular .torrent file.");
    worker.join().unwrap();
}

#[test]
fn warning_covers_later_pages_and_filtered_out_files() {
    let spoof = "extra\u{202e}";
    let meta = parse(&fixture::files_with_directories(
        "root",
        125,
        ".txt",
        true,
        |i| (i >= MAX_PREVIEW_ROWS).then_some(spoof),
    ))
    .unwrap();
    let first = TorrentPreviewPage::project(&meta, PreviewPageArgs::default()).unwrap();
    assert!(first.files.iter().all(|file| file.flag.is_none()));
    let json = serde_json::to_value(&first).unwrap();
    let warning = &json["content_warning"];
    assert_eq!(warning["risk"], "danger");
    assert_eq!(warning["flagged_files"], 5);
    assert_eq!(warning["reasons"], serde_json::json!(["spoofed_name"]));
    let cursor = first.next_cursor.unwrap().0;
    assert_eq!(
        warning["flagged_indices"][0],
        serde_json::json!([cursor, "danger"])
    );
    assert!(
        warning["samples"][0]["path"]
            .as_str()
            .unwrap()
            .starts_with("extra⟨U+202E⟩/")
    );
    let later = TorrentPreviewPage::project(
        &meta,
        PreviewPageArgs {
            cursor: Some(cursor.to_string()),
            info_hash: Some(first.info_hash),
            filter: Some("⟨U+202E⟩/file-124".into()),
        },
    )
    .unwrap();
    assert_eq!(later.files.len(), 1);
    let row = &later.files[0];
    assert_eq!(row.flag, Some(ContentReason::SpoofedName));
    assert_eq!(row.path, [spoof, "file-124.txt"]);
    assert_eq!(
        row.display_path.as_deref().unwrap(),
        ["extra⟨U+202E⟩", "file-124.txt"]
    );
    assert_eq!(
        serde_json::to_value(later).unwrap()["content_warning"],
        *warning
    );
}

#[test]
fn preview_budget_includes_warning_indices_samples_and_escaped_row() {
    let spoof = "\u{202e}\u{200b}".repeat(30);
    let meta = parse(&fixture::files_with_directories(
        "root",
        10_001,
        ".lnk",
        false,
        |_| Some(&spoof),
    ))
    .unwrap();
    let content = PreviewContent::new(&meta);
    let (index, file) = selectable(&meta).next().unwrap();
    let fixed = envelope(&meta).unwrap() + content.warning_bytes();
    let minimum =
        fixed + row_cost(&file.path, None, ROW_BYTES, content.flag(index), false).unwrap();
    let project = |budget| {
        TorrentPreviewPage::project_with(
            &meta,
            PreviewPageArgs::default(),
            budget,
            |index, path, size| PreviewFile {
                index,
                path: path.to_vec(),
                size,
                display_path: None,
                flag: None,
                risk: None,
            },
        )
    };
    assert!(
        project(minimum - 1)
            .unwrap_err()
            .message
            .contains("file path exceeds")
    );
    let first = project(minimum).unwrap();
    assert_eq!(first.files.len(), 1);
    assert!(serde_json::to_vec(&first).unwrap().len() <= minimum);
    let page = project(MAX_PREVIEW_BYTES).unwrap();
    let serialized = serde_json::to_vec(&page).unwrap();
    assert!(serialized.len() <= MAX_PREVIEW_BYTES);
    let json: serde_json::Value = serde_json::from_slice(&serialized).unwrap();
    let warning = &json["content_warning"];
    assert_eq!(warning["flagged_files"], 10_001);
    assert_eq!(warning["flagged_indices"].as_array().unwrap().len(), 10_000);
    assert_eq!(warning["indices_truncated"], true);
    assert!(page.next_cursor.is_some());
}

#[test]
fn held_magnet_and_legacy_torrent_include_warning_and_row_flags() {
    let meta = parse(&fixture::many_files("root", 2, ".mkv.exe", true)).unwrap();
    let legacy = serde_json::to_value(magnet_preview(&meta, None).unwrap()).unwrap();
    let paged =
        serde_json::to_value(magnet_preview(&meta, Some(PreviewPageArgs::default())).unwrap())
            .unwrap();
    let torrent = serde_json::to_value(torrent_preview(&meta, None).unwrap()).unwrap();
    for reply in [legacy, paged, torrent] {
        assert_eq!(reply["content_warning"]["flagged_files"], 2);
        assert_eq!(reply["files"][0]["flag"], "double_extension");
        assert_eq!(reply["files"][0]["index"], "1");
    }
}

#[test]
fn danger_selection_precedence_and_exact_counts_use_all_findings() {
    let meta = parse(&fixture::files_with_directories(
        "Movie.1080p",
        10_002,
        ".lnk",
        false,
        |i| (i >= 10_000).then_some("extras"),
    ))
    .unwrap();
    let edit = PreviewSelectionEdit {
        index: FileIndex(10_000),
        folder_depth: Some(1),
        wanted: Some(true),
        priority: None,
    };
    let rules = |after_edits, edits| PreviewSelectionRules {
        info_hash: meta.info_hash.to_string(),
        default_wanted: true,
        edits,
        danger_selection: Some(crate::PreviewDangerSelection {
            after_edits,
            wanted: false,
        }),
        include_flagged: true,
    };
    let summary = summarize_rules(&meta, rules(0, vec![]), None).unwrap();
    assert_eq!(summary.selected, 0);
    assert_eq!(summary.flagged_selected, Some(0));
    // The automatic default may leave zero files selected.
    assert_eq!(expand_rules(&meta, rules(0, vec![])).unwrap().len(), 10_002);
    let summary = summarize_rules(&meta, rules(0, vec![edit]), None).unwrap();
    assert_eq!(summary.selected, 2);
    assert_eq!(summary.flagged_selected, Some(2));
    let edit = PreviewSelectionEdit {
        index: FileIndex(10_000),
        folder_depth: Some(1),
        wanted: Some(true),
        priority: None,
    };
    assert_eq!(
        summarize_rules(&meta, rules(1, vec![edit]), None)
            .unwrap()
            .selected,
        0
    );
}
