use std::fs::File;

use nt_api::snapshot::TorrentState;
use tempfile::TempDir;

use super::*;
use crate::tests::{TORRENT, start_engine};

fn entry(name: impl Into<OsString>, len: u64) -> ScannedEntry {
    ScannedEntry {
        name: name.into(),
        len,
        mtime: SystemTime::UNIX_EPOCH,
    }
}

fn seconds(value: u64) -> Duration {
    Duration::from_secs(value)
}

#[test]
fn growing_file_must_settle_after_its_latest_size_change() {
    let now = Instant::now();
    let mut state = WatchState::default();
    for size in 0..4 {
        let growing = entry("growing.torrent", size);
        assert!(state.on_scan(now + seconds(size), &[growing]).is_empty());
    }
    let final_size = [entry("growing.torrent", 3)];
    assert!(state.on_scan(now + seconds(4), &final_size).is_empty());
    assert_eq!(
        state.on_scan(now + seconds(5), &final_size),
        [Action::Ingest("growing.torrent".into())]
    );
    assert!(state.on_scan(now + seconds(6), &final_size).is_empty());
}

#[test]
fn settle_and_second_observation_are_both_required() {
    let now = Instant::now();
    let mut state = WatchState::default();
    let file = [entry("ready.ToRrEnT", 10)];
    assert!(state.on_scan(now + seconds(10), &file).is_empty());
    assert!(state.on_scan(now + seconds(11), &file).is_empty());
    assert_eq!(
        state.on_scan(now + seconds(12), &file),
        [Action::Ingest("ready.ToRrEnT".into())]
    );
}

#[test]
fn modification_time_change_restarts_settling() {
    let now = Instant::now();
    let mut state = WatchState::default();
    let mut file = [entry("remote.torrent", 10)];
    assert!(state.on_scan(now, &file).is_empty());
    file[0].mtime += seconds(1_000_000);
    assert!(state.on_scan(now + seconds(2), &file).is_empty());
    assert_eq!(
        state.on_scan(now + seconds(4), &file),
        [Action::Ingest("remote.torrent".into())]
    );
}

#[test]
fn filters_hidden_partial_and_non_torrent_names() {
    let now = Instant::now();
    let mut state = WatchState::default();
    let filtered = [
        ".hidden.torrent",
        ".torrent",
        "file.torrent.part",
        "file.torrent.crdownload",
        "file.torrent.tmp",
        "file.torrent~",
        "name.txt",
        "subdir/nested.torrent",
        "../parent.torrent",
    ]
    .map(|name| entry(name, 10));
    assert!(state.on_scan(now, &filtered).is_empty());
    assert!(state.on_scan(now + SETTLE, &filtered).is_empty());
}

#[test]
fn limits_observations_and_visits_overflow_in_name_order() {
    let now = Instant::now();
    let entries: Vec<_> = (0..=MAX_CANDIDATES)
        .rev()
        .map(|index| entry(format!("{index:04}.torrent"), 1))
        .collect();
    let mut state = WatchState::default();
    assert!(state.on_scan(now, &entries).is_empty());
    assert_eq!(state.previous.len(), MAX_CANDIDATES);
    let actions = state.on_scan(now + SETTLE, &entries);
    let expected: Vec<_> = entries
        .iter()
        .rev()
        .take(MAX_CANDIDATES)
        .map(|entry| Action::Ingest(entry.name.clone()))
        .collect();
    assert_eq!(actions, expected);
    assert!(state.on_scan(now + SETTLE * 2, &entries).is_empty());
    assert_eq!(
        state.on_scan(now + SETTLE * 3, &entries),
        [Action::Ingest(entries[0].name.clone())]
    );
}

#[test]
fn a_new_full_window_gets_two_observations_after_an_empty_scan() {
    let now = Instant::now();
    let entries: Vec<_> = (0..=MAX_CANDIDATES)
        .map(|index| entry(format!("{index:04}.torrent"), 1))
        .collect();
    let mut state = WatchState::default();
    assert!(state.on_scan(now, &[]).is_empty());
    assert!(state.on_scan(now + SETTLE, &entries).is_empty());
    assert_eq!(
        state.on_scan(now + SETTLE * 2, &entries).len(),
        MAX_CANDIDATES
    );
}

#[test]
fn disappearance_forgets_observation_and_failure_history() {
    let now = Instant::now();
    let mut state = WatchState::default();
    let file = [entry("vanishing.torrent", 10)];
    state.on_scan(now, &file);
    state.on_scan(now + SETTLE, &file);
    assert!(state.record_retry(&file[0].name));
    assert_eq!(
        state.on_scan(now + SETTLE * 2, &[]),
        [Action::Forget(file[0].name.clone())]
    );
    assert!(state.history.is_empty());
    assert!(state.on_scan(now + SETTLE * 3, &file).is_empty());
    assert_eq!(
        state.on_scan(now + SETTLE * 4, &file),
        [Action::Ingest(file[0].name.clone())]
    );
}

#[test]
fn transient_errors_retry_on_the_tenth_scan_or_on_a_settled_change() {
    let now = Instant::now();
    let mut state = WatchState::default();
    let mut file = [entry("retry.torrent", 10)];
    let ingest = [Action::Ingest(file[0].name.clone())];
    state.on_scan(now, &file);
    assert_eq!(state.on_scan(now + SETTLE, &file), ingest);
    assert!(state.record_retry(&file[0].name));
    for _ in 1..RETRY_SCANS {
        assert!(state.on_scan(now + SETTLE * 2, &file).is_empty());
    }
    assert_eq!(state.on_scan(now + SETTLE * 2, &file), ingest);
    assert!(!state.record_retry(&file[0].name));

    file[0].len += 1;
    assert!(state.on_scan(now + SETTLE * 3, &file).is_empty());
    assert_eq!(state.on_scan(now + SETTLE * 4, &file), ingest);
    assert!(state.record_retry(&file[0].name));
}

struct Fixture {
    temp: TempDir,
    engine: Engine,
    folder: WatchFolder,
    defaults: WatchDefaults,
}

impl Fixture {
    fn new(after_add: AfterAdd) -> Self {
        let temp = tempfile::tempdir().expect("create test directory");
        let dir = temp.path().join("watch");
        fs::create_dir(&dir).expect("create watch folder");
        let defaults = WatchDefaults {
            download_dir: temp.path().join("downloads"),
            incomplete_dir: None,
            start_paused: true,
        };
        let engine = start_engine(temp.path().join("state"));
        Self {
            temp,
            engine,
            defaults,
            folder: WatchFolder {
                dir,
                download_dir: None,
                start_paused: None,
                after_add,
            },
        }
    }

    fn watcher(&self) -> Watcher<'_> {
        Watcher::new(&self.engine, self.folder.clone(), self.defaults.clone())
    }

    fn path(&self, name: &str) -> PathBuf {
        self.folder.dir.join(name)
    }

    fn drop_file(&self, name: &str, bytes: &[u8]) {
        fs::write(self.path(name), bytes).expect("write fixture");
    }

    fn drop_oversized(&self, name: &str) {
        File::create(self.path(name))
            .expect("create oversized file")
            .set_len(MAX_TORRENT_BYTES as u64 + 1)
            .expect("set oversized length");
    }

    async fn settle(&self, watcher: &mut Watcher<'_>, now: Instant) {
        watcher.scan_once(now).await;
        watcher.scan_once(now + SETTLE).await;
    }
}

#[tokio::test]
async fn adds_a_file_paused_and_renames_it() {
    let fixture = Fixture::new(AfterAdd::default());
    fixture.drop_file("fresh.TORRENT", TORRENT);
    fixture.settle(&mut fixture.watcher(), Instant::now()).await;
    let snapshot = fixture.engine.snapshot();
    let row = &snapshot
        .torrents
        .values()
        .next()
        .expect("torrent added")
        .row;
    assert_eq!(row.state, TorrentState::Paused);
    assert_eq!(row.save_path, fixture.defaults.download_dir);
    assert!(!fixture.path("fresh.TORRENT").exists());
    assert_eq!(
        fs::read(fixture.path("fresh.TORRENT.added")).expect("read renamed metainfo"),
        TORRENT
    );
    fixture.engine.shutdown().await;
}

#[tokio::test]
async fn deletes_an_added_file_and_uses_folder_overrides() {
    let mut fixture = Fixture::new(AfterAdd::Delete);
    let downloads = fixture.temp.path().join("override");
    fixture.folder.download_dir = Some(downloads.clone());
    fixture.folder.start_paused = Some(true);
    fixture.defaults.start_paused = false;
    fixture.drop_file("fresh.torrent", TORRENT);
    fixture.settle(&mut fixture.watcher(), Instant::now()).await;
    let snapshot = fixture.engine.snapshot();
    let row = &snapshot
        .torrents
        .values()
        .next()
        .expect("torrent added")
        .row;
    assert_eq!(row.state, TorrentState::Paused);
    assert_eq!(row.save_path, downloads);
    assert_eq!(
        fs::read_dir(&fixture.folder.dir)
            .expect("list directory")
            .count(),
        0
    );
    fixture.engine.shutdown().await;
}

#[tokio::test]
async fn watch_folder_override_is_the_completion_destination() {
    let mut fixture = Fixture::new(AfterAdd::Rename);
    let downloads = fixture.temp.path().join("override");
    let incomplete = fixture.temp.path().join("incomplete");
    fixture.folder.download_dir = Some(downloads.clone());
    fixture.defaults.incomplete_dir = Some(incomplete.clone());
    fixture.drop_file("fresh.torrent", TORRENT);
    fixture.settle(&mut fixture.watcher(), Instant::now()).await;
    let snapshot = fixture.engine.snapshot();
    let row = &snapshot
        .torrents
        .values()
        .next()
        .expect("torrent added")
        .row;
    assert_eq!(row.save_path, incomplete);
    assert_eq!(row.complete_path.as_ref(), Some(&downloads));
    fixture.engine.shutdown().await;
}

#[tokio::test]
async fn a_redropped_infohash_is_archived_as_a_duplicate() {
    let fixture = Fixture::new(AfterAdd::Rename);
    let mut watcher = fixture.watcher();
    let now = Instant::now();
    fixture.drop_file("first.torrent", TORRENT);
    fixture.settle(&mut watcher, now).await;
    fixture.drop_file("copy.torrent", TORRENT);
    fixture.settle(&mut watcher, now + SETTLE * 2).await;
    assert_eq!(fixture.engine.snapshot().torrents.len(), 1);
    assert!(!fixture.path("copy.torrent").exists());
    assert!(fixture.path("copy.torrent.added").is_file());
    fixture.engine.shutdown().await;
}

#[tokio::test]
async fn archives_invalid_and_oversized_metainfo_even_in_delete_mode() {
    let fixture = Fixture::new(AfterAdd::Delete);
    fixture.drop_file("garbage.torrent", b"garbage");
    fixture.drop_oversized("large.torrent");
    fixture.settle(&mut fixture.watcher(), Instant::now()).await;
    assert!(fixture.engine.snapshot().torrents.is_empty());
    assert!(!fixture.path("garbage.torrent").exists());
    assert!(!fixture.path("large.torrent").exists());
    assert_eq!(
        fs::read(fixture.path("garbage.torrent.invalid")).expect("read archived garbage"),
        b"garbage"
    );
    assert_eq!(
        fs::metadata(fixture.path("large.torrent.invalid"))
            .expect("stat archived input")
            .len(),
        MAX_TORRENT_BYTES as u64 + 1
    );
    fixture.engine.shutdown().await;
}

#[tokio::test]
async fn archives_without_overwriting_a_previous_file() {
    let fixture = Fixture::new(AfterAdd::Rename);
    fixture.drop_file("same.torrent.added", b"previous archive");
    fixture.drop_file("same.torrent", TORRENT);
    fixture.settle(&mut fixture.watcher(), Instant::now()).await;
    assert_eq!(
        fs::read(fixture.path("same.torrent.added")).expect("read previous archive"),
        b"previous archive"
    );
    assert_eq!(
        fs::read(fixture.path("same.torrent.added.1")).expect("read numbered archive"),
        TORRENT
    );
    fixture.engine.shutdown().await;
}

#[tokio::test]
async fn leaves_an_output_conflict_in_place_and_retries_after_ten_scans() {
    let fixture = Fixture::new(AfterAdd::Rename);
    fs::create_dir(&fixture.defaults.download_dir).expect("create download directory");
    fs::write(fixture.defaults.download_dir.join("tiny.txt"), b"a").expect("write payload");
    let mut watcher = fixture.watcher();
    let now = Instant::now();
    fixture.drop_file("first.torrent", TORRENT);
    fixture.settle(&mut watcher, now).await;
    let id = *fixture
        .engine
        .snapshot()
        .torrents
        .keys()
        .next()
        .expect("torrent added");

    // Keep the payload path but change the piece hash, which changes the infohash.
    let mut conflict = TORRENT.to_vec();
    let piece_hash_start = conflict.len() - 22;
    conflict[piece_hash_start] ^= 1;
    fixture.drop_file("conflict.torrent", &conflict);
    fixture.settle(&mut watcher, now + SETTLE * 2).await;
    assert!(fixture.path("conflict.torrent").exists());
    assert!(!fixture.path("conflict.torrent.invalid").exists());
    fixture
        .engine
        .command(Command::MoveStorage {
            id,
            save_path: fixture.temp.path().join("moved"),
        })
        .await
        .expect("move first torrent away from the conflicting path");

    for scan in 1..RETRY_SCANS {
        watcher
            .scan_once(now + SETTLE * 3 + seconds(scan * 2))
            .await;
        assert_eq!(fixture.engine.snapshot().torrents.len(), 1);
    }
    watcher
        .scan_once(now + SETTLE * 3 + seconds(RETRY_SCANS * 2))
        .await;
    assert!(fixture.path("conflict.torrent.added").is_file());
    assert_eq!(fixture.engine.snapshot().torrents.len(), 2);
    fixture.engine.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn rename_failure_remembers_the_file_when_the_directory_becomes_writable() {
    use std::os::unix::fs::PermissionsExt;

    struct RestoreMode<'a>(&'a Path, fs::Permissions);
    impl Drop for RestoreMode<'_> {
        fn drop(&mut self) {
            let _ = fs::set_permissions(self.0, self.1.clone());
        }
    }

    let fixture = Fixture::new(AfterAdd::Rename);
    fixture.drop_file("read-only.torrent", TORRENT);
    let dir = &fixture.folder.dir;
    let permissions = fs::metadata(dir)
        .expect("stat watch directory")
        .permissions();
    let restore = RestoreMode(dir, permissions);
    fs::set_permissions(dir, fs::Permissions::from_mode(0o555)).expect("make directory read-only");
    // Root can still write. Exhaust the names in that case to get a real archive failure.
    let can_write = fs::write(fixture.path("probe"), []).is_ok();
    if can_write {
        fixture.drop_file("read-only.torrent.added", b"occupied");
        for index in 1..=99 {
            fixture.drop_file(&format!("read-only.torrent.added.{index}"), b"occupied");
        }
    }
    let mut watcher = fixture.watcher();
    let now = Instant::now();
    fixture.settle(&mut watcher, now).await;
    assert!(fixture.path("read-only.torrent").is_file());
    assert_eq!(fixture.engine.snapshot().torrents.len(), 1);

    drop(restore);
    if can_write {
        fs::remove_file(fixture.path("read-only.torrent.added")).expect("free archive name");
    }
    for scan in 2..=RETRY_SCANS + 2 {
        watcher.scan_once(now + seconds(scan * 2)).await;
    }
    assert_eq!(fixture.engine.snapshot().torrents.len(), 1);
    assert!(fixture.path("read-only.torrent").is_file());
    assert!(!fixture.path("read-only.torrent.added").exists());
    fixture.engine.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn ignores_symlinks_fifos_and_directories() {
    use std::os::unix::fs::symlink;

    let fixture = Fixture::new(AfterAdd::Rename);
    fs::create_dir(fixture.path("dir.torrent")).expect("create nested directory");
    fixture.drop_file("dir.torrent/nested.torrent", TORRENT);
    symlink(
        fixture.path("dir.torrent/nested.torrent"),
        fixture.path("link.torrent"),
    )
    .expect("create symlink");
    assert!(
        std::process::Command::new("mkfifo")
            .arg(fixture.path("pipe.torrent"))
            .status()
            .expect("run mkfifo")
            .success()
    );
    fixture.settle(&mut fixture.watcher(), Instant::now()).await;
    assert!(fixture.engine.snapshot().torrents.is_empty());
    assert_eq!(
        fs::read_dir(&fixture.folder.dir)
            .expect("list directory")
            .count(),
        3
    );
    fixture.engine.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn poll_loop_uses_configured_interval_and_shuts_down() {
    let fixture = Fixture::new(AfterAdd::Rename);
    fixture.drop_oversized("poll.torrent");
    let interval = seconds(8);
    let (stop, shutdown) = oneshot::channel();
    let check = async {
        time::sleep(interval / 2).await;
        assert!(fixture.path("poll.torrent").exists());
        // Drive the second tick with a little virtual time to spare for timer granularity.
        time::advance(interval).await;
        time::sleep(Duration::from_millis(100)).await;
        assert!(fixture.path("poll.torrent.invalid").is_file());
        stop.send(()).expect("signal shutdown");
    };
    let (result, ()) = tokio::join!(
        run(
            &fixture.engine,
            vec![fixture.folder.clone()],
            fixture.defaults.clone(),
            interval,
            shutdown,
        ),
        check
    );
    result.expect("watch loop stopped");
    fixture.engine.shutdown().await;
}
