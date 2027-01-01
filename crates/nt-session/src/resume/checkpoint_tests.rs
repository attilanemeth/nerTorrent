use super::*;
use nt_storage::LayoutFile;

struct Fixture {
    state: tempfile::TempDir,
    _root: tempfile::TempDir,
    layout: StorageLayout,
    check: StorageCheck,
    record: ResumeRecord,
}

impl Fixture {
    fn new() -> Self {
        let state = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let directory = SaveDirectory::open(root.path()).unwrap();
        let volume = save_volume(&directory, root.path()).unwrap();
        let check = StorageCheck::new(&directory, root.path(), None, &volume);
        let layout = StorageLayout::new(
            ["mapped/a.part", "literal.part"]
                .into_iter()
                .map(|path| LayoutFile {
                    path: path.into(),
                    length: 65536,
                    pad: false,
                })
                .collect(),
            32768,
        )
        .unwrap();
        let mut have = Bitfield::new(4);
        have.set(0);
        have.set(2);
        let mut data = ResumeData::new(
            InfoHash::V1(Id20([17; 20])),
            absolute(root.path()),
            have,
            vec![
                FileState {
                    size: 65536,
                    mtime: Some(Timestamp {
                        seconds: 123,
                        nanos: 456,
                    }),
                },
                // An absent observation must never gain trust through a counter update.
                FileState::default(),
            ],
        );
        data.save_volume = Some(volume);
        let mut partial = Bitfield::new(2);
        partial.set(0);
        data.partial_pieces.insert(PieceIndex(1), partial);
        let record = ResumeRecord {
            data,
            ban_metadata: BTreeMap::new(),
        };
        let fixture = Self {
            state,
            _root: root,
            layout,
            check,
            record,
        };
        fixture.save(&fixture.record);
        fixture
    }

    fn save(&self, record: &ResumeRecord) {
        nt_resume::write_atomic(
            self.state.path(),
            self.record.data.info_hash,
            &record.encode().unwrap(),
        )
        .unwrap();
    }

    fn snapshot(&self) -> Snapshot {
        let data = &self.record.data;
        Snapshot {
            info_hash: data.info_hash,
            save_path: data.save_path.clone(),
            save_volume: data.save_volume.clone(),
            have: data.have.clone(),
            hybrid_verified: data.hybrid_verified,
            bans: self
                .record
                .ban_metadata
                .iter()
                .map(|(ip, ban)| (*ip, *ban))
                .collect(),
            stats: Stats {
                uploaded: 12,
                downloaded: 34,
                active_secs: 56,
                seeding_secs: 7,
                added_at: Some(89),
                completed_at: Some(90),
            },
            partial: data.partial_pieces.clone(),
            paused: data.paused,
            file_priorities: data.file_priorities.clone(),
            sequential: data.sequential,
        }
    }

    fn prepare(&self, snapshot: &Snapshot) -> Result<Option<PreparedCheckpoint>, CheckpointError> {
        prepare_stats_checkpoint(self.state.path(), &self.layout, snapshot, Some(&self.check))
    }
}

#[test]
fn counters_retain_original_file_evidence_and_every_other_record_field() {
    let fixture = Fixture::new();
    let mut before = fixture.record.clone();
    before.data.trackers = vec![vec!["https://tracker.invalid/announce".into()]];
    before.data.queue_position = Some(3);
    fixture.save(&before);
    let snapshot = fixture.snapshot();
    let prepared = fixture.prepare(&snapshot).unwrap().unwrap();
    // Preparation alone must not publish the new counters.
    assert_eq!(
        nt_resume::load_record(fixture.state.path(), snapshot.info_hash).unwrap(),
        Some(before.clone())
    );
    prepared
        .write(fixture.state.path(), &AtomicBool::new(false))
        .unwrap();
    let after = nt_resume::load_record(fixture.state.path(), snapshot.info_hash)
        .unwrap()
        .unwrap();
    before.data.stats = snapshot.stats;
    assert_eq!(after, before);

    let mut observed = after.data.files.clone();
    observed[0].mtime.as_mut().unwrap().seconds += 1;
    observed[1] = observed[0];
    let ranges = piece_ranges(&fixture.layout);
    let validated = after
        .data
        .validate_against(&observed, |i| ranges[i].clone());
    assert!(validated.trusted_pieces.none());
    assert_eq!(validated.files_to_recheck, [0, 1]);
}

#[test]
fn missing_corrupt_and_wrong_torrent_records_cannot_supply_evidence() {
    for kind in ["missing", "corrupt", "wrong_torrent", "hybrid"] {
        let fixture = Fixture::new();
        let snapshot = fixture.snapshot();
        match kind {
            "missing" => nt_resume::remove(fixture.state.path(), snapshot.info_hash).unwrap(),
            "corrupt" => {
                nt_resume::write_atomic(fixture.state.path(), snapshot.info_hash, b"broken")
                    .unwrap()
            }
            "wrong_torrent" | "hybrid" => {
                let mut record = fixture.record.clone();
                record.data.info_hash = if kind == "hybrid" {
                    InfoHash::Hybrid {
                        v1: Id20([17; 20]),
                        v2: Id32([18; 32]),
                    }
                } else {
                    InfoHash::V1(Id20([19; 20]))
                };
                fixture.save(&record);
            }
            _ => unreachable!(),
        }
        assert!(fixture.prepare(&snapshot).unwrap().is_none(), "{kind}");
    }
}

#[test]
fn changed_progress_settings_and_binding_require_full_inspection() {
    for change in [
        "loss_marker",
        "invalidated",
        "save_path",
        "save_volume",
        "file_count",
        "piece_count",
        "have",
        "hybrid_verified",
        "partial_removed",
        "partial_changed",
        "paused",
        "priorities",
        "sequential",
        "legacy_ban",
        "ban_metadata",
    ] {
        let fixture = Fixture::new();
        let snapshot = fixture.snapshot();
        let mut saved = fixture.record.clone();
        let data = &mut saved.data;
        match change {
            "loss_marker" => data.needs_revalidation = true,
            "invalidated" => {
                data.have = Bitfield::new(0);
                data.partial_pieces.clear();
            }
            "save_path" => data.save_path.push("other"),
            "save_volume" => data.save_volume = None,
            "file_count" => {
                data.files.pop();
            }
            "piece_count" => data.have = Bitfield::new(5),
            "have" => {
                data.have.clear(0);
            }
            "hybrid_verified" => data.hybrid_verified = true,
            "partial_removed" => data.partial_pieces.clear(),
            "partial_changed" => {
                let bits = data.partial_pieces.get_mut(&PieceIndex(1)).unwrap();
                bits.clear(0);
                bits.set(1);
            }
            "paused" => data.paused = true,
            "priorities" => data.file_priorities = vec![0, 7],
            "sequential" => data.sequential = true,
            "legacy_ban" | "ban_metadata" => {
                let ip: IpAddr = "192.0.2.1".parse().unwrap();
                data.banned_peers.push(ip);
                if change == "ban_metadata" {
                    saved.ban_metadata.insert(
                        ip,
                        BanMetadata {
                            reason: Some(1),
                            timestamp: Some(123),
                        },
                    );
                }
            }
            _ => unreachable!(),
        }
        fixture.save(&saved);
        // Ensure this tests a semantic mismatch, not a malformed fixture.
        assert_eq!(
            nt_resume::load_record(fixture.state.path(), snapshot.info_hash).unwrap(),
            Some(saved.clone()),
            "{change}",
        );
        assert!(fixture.prepare(&snapshot).unwrap().is_none(), "{change}");
        assert_eq!(
            nt_resume::load_record(fixture.state.path(), snapshot.info_hash).unwrap(),
            Some(saved),
            "{change}",
        );
    }
}

#[test]
fn stats_checkpoint_requires_a_bound_root_check() {
    let fixture = Fixture::new();
    assert!(
        prepare_stats_checkpoint(
            fixture.state.path(),
            &fixture.layout,
            &fixture.snapshot(),
            None,
        )
        .unwrap()
        .is_none()
    );
}

#[cfg(any(unix, windows))]
#[test]
fn root_failures_preserve_checkpoint_and_classify_transient_exhaustion() {
    let fixture = Fixture::new();
    #[cfg(unix)]
    let codes = [6, 9, 19, 24]; // Missing device, stale handle, removed device, FD exhaustion.
    #[cfg(windows)]
    let codes = [53, 64, 1167, 4]; // SMB path/handle loss, removed device, FD exhaustion.
    for code in codes {
        fixture.check.fault.store(code, Ordering::Relaxed);
        let result = fixture.prepare(&fixture.snapshot());
        let Err(CheckpointError::Payload(error)) = result else {
            panic!("root failure must not publish counters: {code}");
        };
        assert!(error.checked_root());
        assert_eq!(error.transient, Some(&code) == codes.last());
        assert_eq!(error.unavailable(), !error.transient);
        assert_eq!(
            nt_resume::load_record(fixture.state.path(), fixture.record.data.info_hash).unwrap(),
            Some(fixture.record.clone()),
        );
    }
}
