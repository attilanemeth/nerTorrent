#![allow(clippy::unwrap_used)]

use nt_core::{Id20, Id32};
use proptest::prelude::*;

use super::*;

fn v1() -> InfoHash {
    InfoHash::V1(Id20(*b"01234567890123456789"))
}

fn file(size: u64, seconds: i64, nanos: u32) -> FileState {
    FileState {
        size,
        mtime: Some(Timestamp { seconds, nanos }),
    }
}

#[test]
fn golden_v1_record_without_stats_or_bans() {
    let mut data = ResumeData::new(v1(), "/tmp", Bitfield::full(1), vec![file(1, -1, 7)]);
    data.paused = true;
    data.queue_position = Some(2);

    let golden = b"d5:files20:\x00\x00\x00\x00\x00\x00\x00\x01\
        \xff\xff\xff\xff\xff\xff\xff\xff\x00\x00\x00\x07\
        4:have1:\x807:info_v120:012345678901234567896:pausedi1e11:piece_counti1e\
        14:queue_positioni2e9:save_path4:/tmp7:versioni1ee\
        \x36\xe4\x4e\xe8\xaf\xb9\xec\xef\x38\xf8\xd0\x0b\x3a\x2d\x1c\x64\
        \x10\xe0\xe4\x15\x46\x7a\xa3\xbd\x61\x90\xd2\x34\xe7\x8b\xfd\x73";
    assert_eq!(data.encode(), golden);
    assert_eq!(
        ResumeRecord::decode(golden),
        Ok(ResumeRecord {
            data: data.clone(),
            ban_metadata: BTreeMap::new(),
        })
    );
    assert_eq!(ResumeData::decode(golden), Ok(data));
}

#[test]
fn loss_marker_round_trips_and_disables_piece_trust() {
    let files = vec![file(1, 23, 0)];
    let mut data = ResumeData::new(v1(), "/tmp", Bitfield::full(1), files.clone());
    let old = data.encode();
    assert!(!ResumeData::decode(&old).unwrap().needs_revalidation);
    data.needs_revalidation = true;

    let encoded = data.encode();
    let (body, _) = encoded.split_last_chunk::<32>().unwrap();
    let parsed = nt_bencode::decode(body).unwrap();
    assert_eq!(
        parsed
            .as_dict()
            .unwrap()
            .get(b"needs_revalidation")
            .unwrap()
            .as_int(),
        Some(1)
    );
    let decoded = ResumeData::decode(&encoded).unwrap();
    assert_eq!(decoded, data);
    assert!(
        decoded
            .validate_against(&files, |_| 0..1)
            .trusted_pieces
            .none()
    );
}

#[test]
fn invalid_loss_marker_is_rejected_with_a_valid_checksum() {
    for value in [nt_bencode::OwnedValue::from(2_i64), "true".into()] {
        let mut bytes = nt_bencode::OwnedValue::dict()
            .with("files", Vec::<u8>::new())
            .with("have", vec![0_u8])
            .with("info_v1", v1().wire_id().as_bytes().to_vec())
            .with("needs_revalidation", value)
            .with("piece_count", 1_i64)
            .with("save_path", "/tmp")
            .with("version", FORMAT_VERSION)
            .to_bytes();
        let digest = nt_hash::sha256(&bytes);
        bytes.extend_from_slice(digest.as_bytes());
        assert_eq!(
            ResumeData::decode(&bytes),
            Err(ResumeError::InvalidField("needs_revalidation"))
        );
    }
}

#[test]
fn golden_v1_record_with_stats_and_bare_banned_ips() {
    let mut data = ResumeData::new(v1(), "/tmp", Bitfield::new(0), Vec::new());
    data.banned_peers = vec![
        IpAddr::from([192, 0, 2, 1]),
        IpAddr::from([0x2001u16, 0xdb8, 0, 0, 0, 0, 0, 1]),
    ];
    data.stats = Stats {
        active_secs: u64::MAX,
        downloaded: 2,
        seeding_secs: 3,
        uploaded: u64::MAX,
        ..Stats::default()
    };

    // The v1 layout before ban metadata was introduced, including its SHA-256.
    let golden = b"d6:bannedl4:\xc0\x00\x02\x0116:\x20\x01\x0d\xb8\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x01e5:files0:4:have0:7:info_v120:01234567890123456789\
        11:piece_counti0e9:save_path4:/tmp5:statsd11:active_secs8:\xff\xff\xff\xff\xff\xff\xff\xff\
        10:downloaded8:\x00\x00\x00\x00\x00\x00\x00\x0212:seeding_secs8:\x00\x00\x00\x00\x00\x00\x00\x03\
        8:uploaded8:\xff\xff\xff\xff\xff\xff\xff\xffe7:versioni1ee\
        \x10\x4b\x02\x7f\x6e\x1b\xf1\xbc\x59\xf7\xb0\xb9\xc1\x8f\xe1\x5e\
        \xa3\x16\x97\x11\x33\xe5\xb5\xe4\x88\xcf\x63\xcd\xab\xc7\x5c\x1b";
    let record = ResumeRecord::decode(golden).unwrap();
    assert_eq!(record.data, data);
    assert!(record.ban_metadata.is_empty());
    assert_eq!(record.encode().unwrap(), golden);
}

#[test]
fn checkpoint_counters_saturate_after_loading() {
    let mut data = ResumeData::new(v1(), "/tmp", Bitfield::new(0), Vec::new());
    data.stats = Stats {
        uploaded: u64::MAX - 1,
        downloaded: u64::MAX - 2,
        active_secs: u64::MAX,
        seeding_secs: u64::MAX - 3,
        added_at: Some(10),
        completed_at: Some(20),
    };
    let saved = ResumeData::decode(&data.encode()).unwrap().stats;
    assert_eq!(
        saved.saturating_add_counters(2, 3, 1, 4),
        Stats {
            uploaded: u64::MAX,
            downloaded: u64::MAX,
            active_secs: u64::MAX,
            seeding_secs: u64::MAX,
            added_at: Some(10),
            completed_at: Some(20),
        }
    );
    assert_eq!(saved, data.stats);
}

#[test]
fn unchanged_does_not_consult_mapping() {
    let files = vec![file(1, 12, 34), file(1, 56, 78)];
    let data = ResumeData::new(v1(), "/tmp", Bitfield::full(2), files.clone());
    assert_eq!(
        data.validate_against(&files, |_| panic!("unchanged file queried")),
        Validation {
            trusted_pieces: data.have.clone(),
            files_to_recheck: Vec::new(),
        }
    );
}

#[test]
fn size_or_nanosecond_changes_clear_only_overlapping_pieces() {
    let files = vec![file(20, 0, 0), file(10, 1, 0), file(10, 2, 0)];
    let data = ResumeData::new(v1(), "/tmp", Bitfield::full(4), files.clone());
    for changed in [file(9, 1, 0), file(10, 1, 1), file(10, 2, 0)] {
        let mut disk = files.clone();
        disk[1] = changed;
        let result = data.validate_against(&disk, |index| {
            assert_eq!(index, 1);
            2..3
        });
        assert_eq!(result.files_to_recheck, vec![1]);
        assert_eq!(result.trusted_pieces.as_bytes(), &[0xd0]);
    }
}

#[test]
fn loses_shared_piece_when_either_file_changes() {
    let files = [file(12, 0, 0), file(8, 0, 0), file(10, 0, 0)];
    let ranges = [0..2, 1..2, 2..3]; // Piece length 10, v1 linear geometry.
    let data = ResumeData::new(v1(), "/tmp", Bitfield::full(3), files.to_vec());
    let result = data.validate_against(&[files[0], FileState::default(), files[2]], |i| {
        ranges[i].clone()
    });
    assert_eq!(result.files_to_recheck, vec![1]);
    assert_eq!(result.trusted_pieces.as_bytes(), &[0xa0]);
}

#[test]
fn missing_mtime_and_missing_suffix_require_recheck() {
    let partial_file = FileState {
        size: 9,
        mtime: None,
    };
    let files = [file(10, 0, 0), partial_file, file(10, 0, 0)];
    let data = ResumeData::new(
        InfoHash::V2(Id32([42; 32])),
        "/tmp",
        Bitfield::full(3),
        files.to_vec(),
    );
    let result = data.validate_against(&files[..2], |i| i as u32..i as u32 + 1);
    assert_eq!(result.files_to_recheck, vec![1, 2]);
    assert_eq!(result.trusted_pieces.as_bytes(), &[0x80]);

    // A virtual pad file or empty file contributes no stored pieces.
    let result = data.validate_against(&files, |_| 1..1);
    assert_eq!(result.files_to_recheck, vec![1]);
    assert_eq!(result.trusted_pieces, data.have);
}

prop_compose! {
    fn observations()(
        size in any::<u64>(),
        mtime in proptest::option::of((any::<i64>(), 0..NANOS_PER_SECOND)),
        priority in 0..=MAX_PRIORITY,
    ) -> (FileState, u8) {
        (FileState {
            size,
            mtime: mtime.map(|(seconds, nanos)| Timestamp { seconds, nanos }),
        }, priority)
    }
}

prop_compose! {
    fn ban()(
        ip in prop_oneof![any::<[u8; 4]>().prop_map(IpAddr::from), any::<[u8; 16]>().prop_map(IpAddr::from)],
        details in any::<Option<(Option<u32>, Option<i64>)>>(),
    ) -> (IpAddr, Option<BanMetadata>) {
        (ip, details.map(|(reason, timestamp)| BanMetadata { reason, timestamp }))
    }
}

prop_compose! {
    fn record()(
        kind in 0..3u8,
        v1 in any::<[u8; 20]>(),
        v2 in any::<[u8; 32]>(),
        path in "[a-z/]{1,30}",
        files in proptest::collection::vec(observations(), 0..25),
        pieces in proptest::collection::vec((any::<bool>(), 0..=MAX_PRIORITY, 1..24u32), 0..80),
        flags in any::<[bool; 6]>(),
        (counters, added, completed, queue) in (any::<[u64; 4]>(), any::<Option<i64>>(), any::<Option<i64>>(), any::<Option<u32>>()),
        bans in proptest::collection::vec(ban(), 0..8),
        tiers in proptest::collection::vec(proptest::collection::vec("[a-z]{1,12}", 1..4), 0..4),
        seeds in proptest::collection::vec("[a-z]{1,12}", 0..4),
        layers in proptest::collection::btree_map(any::<[u8; 32]>(), any::<[[u8; 32]; 2]>(), 0..4),
    ) -> ResumeRecord {
        let info_hash = match kind {
            0 => InfoHash::V1(Id20(v1)),
            1 => InfoHash::V2(Id32(v2)),
            _ => InfoHash::Hybrid { v1: Id20(v1), v2: Id32(v2) },
        };
        let (files, file_priorities) = files.into_iter().unzip();
        let mut data = ResumeData::new(info_hash, path, Bitfield::new(pieces.len() as u32), files);
        for (i, &(have, priority, block)) in pieces.iter().enumerate() {
            if have {
                data.have.set(i as u32);
            } else if priority == 0 {
                let mut bitmap = Bitfield::new(block + 1);
                bitmap.set(block);
                data.partial_pieces.insert(PieceIndex(i as u32), bitmap);
            }
        }
        if kind != 0 {
            data.piece_layers = layers.into_iter()
                .take(pieces.len() / 2)
                .map(|(root, hashes)| (Id32(root), hashes.into_iter().map(Id32).collect()))
                .collect();
        }
        let [file_priority, piece_priority, paused, auto_managed, sequential, streaming] = flags;
        if file_priority {
            data.file_priorities = file_priorities;
        }
        if piece_priority {
            data.piece_priorities = pieces.iter().map(|&(_, priority, _)| priority).collect();
        }
        let [uploaded, downloaded, active_secs, seeding_secs] = counters;
        data.stats = Stats {
            uploaded, downloaded, active_secs, seeding_secs, added_at: added, completed_at: completed,
        };
        data.banned_peers = bans.iter().map(|&(ip, _)| ip).collect();
        let ban_metadata = bans.into_iter().filter_map(|(ip, details)| Some((ip, details?))).collect();
        data.trackers = tiers.into_iter()
            .map(|tier| tier.iter().map(|host| format!("udp://{host}.example:6969/announce")).collect())
            .collect();
        data.url_seeds = seeds.iter().map(|host| format!("https://{host}.example/data")).collect();
        data.queue_position = queue;
        data.paused = paused;
        data.auto_managed = auto_managed;
        data.sequential = sequential;
        data.streaming = streaming;
        ResumeRecord { data, ban_metadata }
    }
}

proptest! {
    #[test]
    fn checkpoint_counters_match_wide_addition(base in any::<[u64; 4]>(), delta in any::<[u64; 4]>()) {
        let [uploaded, downloaded, active_secs, seeding_secs] = base;
        let saved = Stats { uploaded, downloaded, active_secs, seeding_secs, ..Stats::default() };
        let [uploaded, downloaded, active_secs, seeding_secs] = delta;
        let next = saved.saturating_add_counters(uploaded, downloaded, active_secs, seeding_secs);
        let expected = std::array::from_fn(|i| {
            (u128::from(base[i]) + u128::from(delta[i])).min(u128::from(u64::MAX)) as u64
        });
        prop_assert_eq!([next.uploaded, next.downloaded, next.active_secs, next.seeding_secs], expected);
    }

    #[test]
    fn arbitrary_records_round_trip(record in record()) {
        let encoded = record.encode().unwrap();
        let (body, _) = encoded.split_last_chunk::<32>().unwrap();
        let parsed = nt_bencode::decode(body).unwrap();
        let dict = parsed.as_dict().unwrap();
        prop_assert!(dict.is_sorted());
        if let Some(bans) = dict.get_list(b"ban_metadata") {
            prop_assert!(bans.items().iter().all(|ban| ban.as_dict().unwrap().is_sorted()));
        }
        prop_assert_eq!(ResumeData::decode(&encoded), Ok(record.data.clone()));
        prop_assert_eq!(ResumeRecord::decode(&encoded), Ok(record));
    }
}

#[cfg(any(unix, windows))]
#[test]
fn native_non_unicode_path_round_trips() {
    use std::ffi::OsString;
    #[cfg(unix)]
    let path = {
        use std::os::unix::ffi::OsStringExt;
        OsString::from_vec(b"downloads/\xff".to_vec())
    };
    #[cfg(windows)]
    let path = {
        use std::os::windows::ffi::OsStringExt;
        OsString::from_wide(&[0x0043, 0x003a, 0x005c, 0xd800])
    };
    let data = ResumeData::new(v1(), path, Bitfield::new(0), Vec::new());
    assert_eq!(ResumeData::decode(&data.encode()), Ok(data));
}

#[test]
fn save_volume_round_trips_with_canonical_tag_and_unsigned_id() {
    let mut data = ResumeData::new(v1(), "/tmp", Bitfield::new(1), Vec::new());
    assert_eq!(
        ResumeData::decode(&data.encode()).unwrap().save_volume,
        None
    );
    for (tag, volume) in [
        (1, SaveVolume::Unix(u64::MAX)),
        (2, SaveVolume::Windows(1 << 63)),
    ] {
        data.save_volume = Some(volume);
        let encoded = data.encode();
        let (body, _) = encoded.split_last_chunk::<32>().unwrap();
        let parsed = nt_bencode::decode(body).unwrap();
        let dict = parsed.as_dict().unwrap();
        let raw = dict.get(b"save_volume").unwrap().as_bytes().unwrap();
        assert_eq!(raw[0], tag);
        let expected = if tag == 1 { u64::MAX } else { 1 << 63 };
        assert_eq!(&raw[1..], &expected.to_be_bytes());
        assert_eq!(ResumeData::decode(&encoded), Ok(data.clone()));
    }
}

#[test]
fn unix_mount_binding_round_trips() {
    let mut data = ResumeData::new(v1(), "/tmp", Bitfield::new(1), Vec::new());
    data.save_volume = Some(SaveVolume::UnixMount("/mnt/data".into()));
    assert_eq!(ResumeData::decode(&data.encode()), Ok(data.clone()));
    #[cfg(unix)]
    {
        use std::{ffi::OsString, os::unix::ffi::OsStringExt};

        data.save_volume = Some(SaveVolume::UnixMount(
            OsString::from_vec(b"/media/\xff".to_vec()).into(),
        ));
        assert_eq!(ResumeData::decode(&data.encode()), Ok(data));
    }
}

#[test]
fn save_volume_rejects_malformed_values_even_with_a_valid_checksum() {
    for value in [
        nt_bencode::OwnedValue::from(1_i64),
        nt_bencode::OwnedValue::from(Vec::<u8>::new()),
        nt_bencode::OwnedValue::from(vec![1; 8]),
        nt_bencode::OwnedValue::from(vec![1; 10]),
        nt_bencode::OwnedValue::from(vec![3; 9]),
    ] {
        let mut bytes = nt_bencode::OwnedValue::dict()
            .with("files", Vec::<u8>::new())
            .with("have", vec![0_u8])
            .with("info_v1", v1().wire_id().as_bytes().to_vec())
            .with("piece_count", 1_i64)
            .with("save_path", "/tmp")
            .with("save_volume", value)
            .with("version", FORMAT_VERSION)
            .to_bytes();
        let digest = nt_hash::sha256(&bytes);
        bytes.extend_from_slice(digest.as_bytes());
        assert_eq!(
            ResumeData::decode(&bytes),
            Err(ResumeError::InvalidField("save_volume"))
        );
    }
}
