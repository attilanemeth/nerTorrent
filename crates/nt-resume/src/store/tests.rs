use std::net::IpAddr;

use nt_core::{Bitfield, Id20, Id32};

use super::*;
use crate::BanMetadata;

fn snapshot(hash: InfoHash) -> ResumeData {
    ResumeData::new(hash, "/downloads", Bitfield::new(0), Vec::new())
}

#[test]
fn restores_bans_and_stats_from_disk() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let hash = InfoHash::V1(Id20([1; 20]));
    let mut data = snapshot(hash);
    let ipv4 = IpAddr::from([192, 0, 2, 1]);
    let ipv6 = IpAddr::from([0x2001u16, 0xdb8, 0, 0, 0, 0, 0, 1]);
    data.banned_peers = vec![ipv6, ipv4];
    data.stats.uploaded = u64::MAX;
    data.stats.downloaded = 500;
    data.stats.active_secs = 120;
    data.stats.seeding_secs = 60;
    let record = ResumeRecord {
        data,
        ban_metadata: [
            (
                ipv4,
                BanMetadata {
                    reason: Some(0),
                    timestamp: None,
                },
            ),
            (
                ipv6,
                BanMetadata {
                    reason: None,
                    timestamp: Some(0),
                },
            ),
        ]
        .into(),
    };
    write_atomic(dir.path(), hash, &record.encode()?)?;
    assert_eq!(load(dir.path(), hash)?, Some(record.data.clone()));
    assert_eq!(load_record(dir.path(), hash)?, Some(record));
    Ok(())
}

#[test]
fn writes_and_replaces_for_all_hash_types() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let v1 = Id20([1; 20]);
    let v2 = Id32([1; 32]); // Shares its wire ID with v1.
    for hash in [
        InfoHash::V1(v1),
        InfoHash::V2(v2),
        InfoHash::Hybrid { v1, v2 },
    ] {
        assert_eq!(load(dir.path(), hash)?, None);
        let mut data = snapshot(hash);
        write_atomic(dir.path(), hash, &data.encode())?;
        assert_eq!(load(dir.path(), hash)?, Some(data.clone()));
        data.paused = true;
        write_atomic(dir.path(), hash, &data.encode())?;
        assert_eq!(load(dir.path(), hash)?, Some(data));
    }
    assert_eq!(fs::read_dir(dir.path())?.count(), 6); // One checkpoint and writer lock per hash.
    Ok(())
}

#[test]
fn recovery_requires_revalidation_until_a_new_checkpoint_and_is_cleaned_up_on_remove()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let v1 = Id20([1; 20]);
    let v2 = Id32([2; 32]);
    let hash = InfoHash::Hybrid { v1, v2 };
    let mut baseline = snapshot(hash);
    baseline.have = Bitfield::full(1);
    let bytes = baseline.encode();
    write_atomic(dir.path(), hash, &bytes)?;

    move_checkpoint_to_recovery(dir.path(), hash)?;
    move_checkpoint_to_recovery(dir.path(), hash)?;
    let name = filename(hash);
    assert!(!dir.path().join(&name).try_exists()?);
    for id in [hash, InfoHash::V1(v1), InfoHash::V2(v2)] {
        assert!(has_record(dir.path(), id)?);
    }
    assert_eq!(
        fs::read(dir.path().join(format!("{name}{RECOVERY_SUFFIX}")))?,
        bytes
    );
    let mut marked = baseline.clone();
    marked.needs_revalidation = true;
    assert_eq!(load(dir.path(), hash)?, Some(marked));

    baseline.have = Bitfield::new(1);
    write_atomic(dir.path(), hash, &baseline.encode())?;
    assert_eq!(load(dir.path(), hash)?, Some(baseline));
    move_checkpoint_to_recovery(dir.path(), hash)?;
    fs::remove_file(dir.path().join(format!("{name}.lock")))?;
    remove(dir.path(), InfoHash::V1(v1))?;
    assert_eq!(load(dir.path(), hash)?, None);
    assert!(!has_record(dir.path(), hash)?);
    assert_eq!(fs::read_dir(dir.path())?.count(), 0);
    Ok(())
}

#[test]
fn consecutive_interrupted_writes_reuse_one_temp() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let hash = InfoHash::V1(Id20([1; 20]));
    let name = filename(hash);
    let temp = dir.path().join(format!("{name}.tmp"));
    let data = snapshot(hash);
    write_atomic(dir.path(), hash, &data.encode())?;

    for partial in [
        b"incomplete first attempt".as_slice(),
        b"incomplete second attempt",
    ] {
        {
            let _lock = lock_writer(dir.path(), &name)?;
            let (mut file, staged) = stage_write(dir.path(), &name)?;
            assert_eq!(staged, temp);
            file.write_all(partial)?;
            file.sync_all()?;
            // Closing the handles without publishing leaves the same files as an interruption.
        }
        assert_eq!(fs::read(&temp)?, partial);
        assert_eq!(fs::read_dir(dir.path())?.count(), 3);
        assert_eq!(load(dir.path(), hash)?, Some(data.clone()));
    }

    let mut updated = data;
    updated.paused = true;
    write_atomic(dir.path(), hash, &updated.encode())?;
    assert_eq!(load(dir.path(), hash)?, Some(updated));
    assert!(!temp.try_exists()?);
    assert_eq!(fs::read_dir(dir.path())?.count(), 2);
    Ok(())
}

#[test]
fn writing_cleans_legacy_temps_for_this_torrent_only() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let hash = InfoHash::V1(Id20([1; 20]));
    let name = filename(hash);
    let fixed = dir.path().join(format!("{name}.tmp"));
    let legacy = dir.path().join(format!("{name}.fallback.tmp"));
    let other = filename(InfoHash::V1(Id20([2; 20])));
    let other_temp = dir.path().join(format!("{other}.fallback.tmp"));
    for path in [&fixed, &legacy, &other_temp] {
        fs::write(path, b"incomplete")?;
    }
    assert_eq!(load(dir.path(), hash)?, None);

    let data = snapshot(hash);
    write_atomic(dir.path(), hash, &data.encode())?;
    assert_eq!(load(dir.path(), hash)?, Some(data));
    assert!(!fixed.try_exists()?);
    assert!(!legacy.try_exists()?);
    assert_eq!(fs::read(other_temp)?, b"incomplete");
    Ok(())
}

#[test]
fn truncated_final_and_wrong_hash_require_recheck() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let hash = InfoHash::V2(Id32([1; 32]));
    let bytes = snapshot(hash).encode();
    let path = dir.path().join(filename(hash));
    // Even a complete newer temp file cannot replace a damaged final checkpoint.
    fs::write(dir.path().join(format!("{}.tmp", filename(hash))), &bytes)?;
    fs::write(&path, &bytes[..bytes.len() - 1])?;
    assert!(matches!(
        load(dir.path(), hash),
        Err(LoadError::Corrupt(ResumeError::Checksum))
    ));

    let other = snapshot(InfoHash::V2(Id32([2; 32])));
    fs::write(path, other.encode())?;
    assert!(matches!(
        load(dir.path(), hash),
        Err(LoadError::WrongTorrent)
    ));
    Ok(())
}

#[test]
fn file_size_and_io_errors() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let hash = InfoHash::V1(Id20([1; 20]));
    let path = dir.path().join(filename(hash));
    File::create(&path)?.set_len(MAX_RECORD_BYTES as u64 + 1)?;
    assert!(matches!(
        load(dir.path(), hash),
        Err(LoadError::Corrupt(ResumeError::TooLarge))
    ));
    let error = write_atomic(dir.path(), hash, &vec![0; MAX_RECORD_BYTES + 1]).err();
    assert_eq!(
        error.map(|error| error.kind()),
        Some(io::ErrorKind::InvalidInput)
    );

    fs::remove_file(&path)?;
    fs::create_dir(&path)?;
    assert!(matches!(load(dir.path(), hash), Err(LoadError::Io(_))));
    assert!(write_atomic(dir.path(), hash, &snapshot(hash).encode()).is_err());
    assert!(
        !dir.path()
            .join(format!("{}.tmp", filename(hash)))
            .try_exists()?
    );
    assert_eq!(fs::read_dir(dir.path())?.count(), 2); // Final path directory and writer lock.
    Ok(())
}

#[test]
fn simultaneous_writes_publish_complete_snapshots() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let hash = InfoHash::V1(Id20([1; 20]));
    let first = snapshot(hash);
    let mut second = first.clone();
    second.paused = true;
    let start = std::sync::Barrier::new(2);
    let (one, two) = std::thread::scope(|scope| {
        let one = scope.spawn(|| {
            start.wait();
            write_atomic(dir.path(), hash, &first.encode())
        });
        start.wait();
        let two = write_atomic(dir.path(), hash, &second.encode());
        (one.join(), two)
    });
    one.map_err(|_| io::Error::other("first writer panicked"))??;
    two?;
    let loaded = load(dir.path(), hash)?;
    assert!(loaded.as_ref() == Some(&first) || loaded.as_ref() == Some(&second));
    assert_eq!(fs::read_dir(dir.path())?.count(), 2);
    Ok(())
}

#[test]
fn remove_deletes_the_record_its_lock_and_staging_files_only()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let hash = InfoHash::V1(Id20([1; 20]));
    let other = InfoHash::V1(Id20([2; 20]));
    for h in [hash, other] {
        write_atomic(dir.path(), h, &snapshot(h).encode())?;
    }
    let name = filename(hash);
    fs::write(dir.path().join(format!("{name}.tmp")), b"staged")?;
    fs::write(dir.path().join(format!("{name}.123.tmp")), b"legacy")?;

    remove(dir.path(), hash)?;
    assert!(load(dir.path(), hash)?.is_none());
    let left: Vec<_> = fs::read_dir(dir.path())?
        .map(|e| e.map(|e| e.file_name().to_string_lossy().into_owned()))
        .collect::<Result<_, _>>()?;
    assert!(
        left.iter().all(|n| n.contains(&filename(other))),
        "{left:?}"
    );
    assert!(load(dir.path(), other)?.is_some());
    // Nothing there any more, and no directory either: both are fine.
    remove(dir.path(), hash)?;
    remove(&dir.path().join("missing"), hash)?;
    Ok(())
}

/// A torrent known by one hash only (a magnet) also removes the hybrid record that has that
/// hash as a half, and nothing of other torrents, even ones that share the other half.
#[test]
fn remove_by_one_hash_deletes_the_hybrid_record_of_that_hash_only()
-> Result<(), Box<dyn std::error::Error>> {
    let v1 = Id20([1; 20]);
    let v2 = Id32([2; 32]);
    let hybrid = InfoHash::Hybrid { v1, v2 };
    for by in [InfoHash::V1(v1), InfoHash::V2(v2)] {
        let dir = tempfile::tempdir()?;
        let sibling_v2 = InfoHash::Hybrid {
            v1: Id20([3; 20]),
            v2,
        };
        let sibling_v1 = InfoHash::Hybrid {
            v1,
            v2: Id32([4; 32]),
        };
        let plain = InfoHash::V1(Id20([5; 20]));
        for h in [hybrid, sibling_v2, sibling_v1, plain] {
            write_atomic(dir.path(), h, &snapshot(h).encode())?;
        }
        fs::write(
            dir.path().join(format!("{}.tmp", filename(hybrid))),
            b"staged",
        )?;
        remove(dir.path(), by)?;
        assert!(load(dir.path(), hybrid)?.is_none());
        let left: Vec<String> = fs::read_dir(dir.path())?
            .map(|e| e.map(|e| e.file_name().to_string_lossy().into_owned()))
            .collect::<Result<_, _>>()?;
        assert!(
            left.iter().all(|n| !n.starts_with(&filename(hybrid))),
            "{left:?}"
        );
        // A V1 hash is also the half of `sibling_v1`; a V2 hash of `sibling_v2`: they go too
        // (same hash, so the same torrent). The other hybrid and the plain one stay.
        let (gone, kept) = match by {
            InfoHash::V1(_) => (sibling_v1, sibling_v2),
            _ => (sibling_v2, sibling_v1),
        };
        assert!(load(dir.path(), gone)?.is_none());
        assert!(load(dir.path(), kept)?.is_some());
        assert!(load(dir.path(), plain)?.is_some());
    }
    Ok(())
}
