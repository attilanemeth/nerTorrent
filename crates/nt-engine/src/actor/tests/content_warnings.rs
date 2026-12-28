use nt_api::command::DetailParts;
use nt_api::snapshot::{ContentReason, ContentRisk, ContentWarning, FlaggedFile};

use super::*;

pub(super) fn media_torrent(extra_files: &[&str]) -> Vec<u8> {
    let mut bytes = b"d4:infod5:filesld6:lengthi1024e4:pathl9:movie.mkvee".to_vec();
    for path in extra_files {
        bytes.extend(format!("d6:lengthi1e4:pathl{}:{path}ee", path.len()).bytes());
    }
    bytes.extend(b"e4:name16:Movie.1080p.x26412:piece lengthi16384e6:pieces20:");
    bytes.extend([42; 20]);
    bytes.extend(b"ee");
    bytes
}

pub(super) async fn detail(actor: &Actor, id: TorrentId) -> nt_api::snapshot::TorrentDetail {
    let include = DetailParts {
        files: true,
        ..Default::default()
    };
    actor
        .torrent_detail(id, include, usize::MAX)
        .await
        .unwrap()
        .0
}

pub(super) fn content_alerts(actor: &mut Actor) -> Vec<Alert> {
    std::iter::from_fn(|| actor.alerts.pop())
        .filter(|alert| matches!(alert, Alert::SuspiciousContent { .. }))
        .collect()
}

async fn add_and_publish(actor: &mut Actor, bytes: &[u8], root: &Path) -> TorrentId {
    let CommandOutcome::Added { id } = add_paused(actor, bytes, root).await.unwrap() else {
        panic!("expected Added");
    };
    actor.publish_command_effects();
    id
}

async fn assert_danger(actor: &Actor, id: TorrentId) {
    assert_eq!(
        actor.shared.snapshot().torrents[&id].row.content_risk,
        ContentRisk::Danger
    );
    let expected = ContentWarning {
        media: true,
        risk: ContentRisk::Danger,
        flagged_files: 1,
        reasons: vec![ContentReason::InstallerNextToMedia],
        samples: vec![FlaggedFile {
            index: FileIndex(1),
            reason: ContentReason::InstallerNextToMedia,
            risk: ContentRisk::Danger,
            path: "setup.exe".into(),
        }],
    };
    let detail = detail(actor, id).await;
    assert_eq!(detail.content_warning, Some(expected.clone()));
    assert_eq!(detail.files.len(), 2);
    assert!(detail.files[0].path.ends_with("/movie.mkv"));
    assert!(detail.files[1].path.ends_with("/setup.exe"));
    assert_eq!(detail.files[0].flag, None);
    assert_eq!(
        detail.files[1].flag,
        Some(ContentReason::InstallerNextToMedia)
    );
    let (summary, _) = actor
        .torrent_detail(id, DetailParts::default(), 0)
        .await
        .unwrap();
    assert!(summary.files.is_empty());
    assert_eq!(summary.content_warning, Some(expected));
}

#[tokio::test]
async fn suspicious_file_add_warns_once() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = start_goals_actor(&work.path().join("state"), None).await;
    let id = add_and_publish(&mut actor, &media_torrent(&["setup.exe"]), work.path()).await;
    assert_danger(&actor, id).await;
    assert_eq!(
        content_alerts(&mut actor),
        [Alert::SuspiciousContent {
            id,
            risk: ContentRisk::Danger,
        }]
    );
    actor.publish_command_effects();
    assert!(content_alerts(&mut actor).is_empty());
    actor.stop().await;
}

#[tokio::test]
async fn benign_file_add_has_no_warning() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = start_goals_actor(&work.path().join("state"), None).await;
    let id = add_and_publish(&mut actor, &media_torrent(&["notes.txt"]), work.path()).await;
    assert_eq!(
        actor.shared.snapshot().torrents[&id].row.content_risk,
        ContentRisk::None
    );
    let detail = detail(&actor, id).await;
    assert_eq!(detail.content_warning, None);
    assert_eq!(detail.files.len(), 2);
    assert!(detail.files.iter().all(|file| file.flag.is_none()));
    assert!(content_alerts(&mut actor).is_empty());
    actor.stop().await;
}

#[tokio::test]
async fn restored_torrent_retains_warning_without_notifying() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let id = add_and_publish(&mut actor, &media_torrent(&["setup.exe"]), work.path()).await;
    actor.stop().await;
    drop(actor);

    let mut restored = start_goals_actor(&state, None).await;
    assert_danger(&restored, id).await;
    assert!(content_alerts(&mut restored).is_empty());
    restored.stop().await;
}

#[tokio::test]
async fn mapped_file_add_and_restore_check_the_local_names_before_caching_warnings() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddTorrent {
            source: MetainfoSource::Bytes(media_torrent(&["notes.txt"])),
            root_name: Some("Existing Movie".into()),
            path_mappings: vec![("notes.txt".into(), "local/setup.exe".into())],
            save_path: work.path().join("downloads"),
            incomplete_path: None,
            paused: true,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    actor.publish_command_effects();
    let warning = detail(&actor, id).await.content_warning.unwrap();
    assert_eq!(warning.risk, ContentRisk::Danger);
    assert_eq!(warning.samples[0].path, "local/setup.exe");
    assert_eq!(warning.samples[0].index, FileIndex(1));
    assert_eq!(content_alerts(&mut actor).len(), 1);
    actor.stop().await;
    drop(actor);
    let mut actor = start_goals_actor(&state, None).await;
    assert_eq!(detail(&actor, id).await.content_warning, Some(warning));
    assert!(content_alerts(&mut actor).is_empty());
    actor.stop().await;
}

#[tokio::test]
async fn warning_totals_cover_findings_outside_the_sample() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = start_goals_actor(&work.path().join("state"), None).await;
    let paths: Vec<_> = (0..20).map(|i| format!("setup-{i}.exe")).collect();
    let mut extra: Vec<_> = paths.iter().map(String::as_str).collect();
    extra.push("exercise.js");
    let id = add_and_publish(&mut actor, &media_torrent(&extra), work.path()).await;
    let detail = detail(&actor, id).await;
    let warning = detail.content_warning.unwrap();
    assert_eq!(warning.flagged_files, 21);
    assert_eq!(warning.samples.len(), 20);
    assert!(warning.reasons.contains(&ContentReason::ScriptInMedia));
    assert_eq!(
        detail
            .files
            .iter()
            .filter(|file| file.flag.is_some())
            .count(),
        20
    );
    actor.stop().await;
}
