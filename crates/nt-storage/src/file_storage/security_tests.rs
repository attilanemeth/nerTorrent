use super::*;
use crate::LayoutFile;
use proptest::prelude::*;

fn lf(name: &str, length: u64, pad: bool) -> LayoutFile {
    LayoutFile {
        path: name.into(),
        length,
        pad,
    }
}

#[test]
fn prepared_and_verified_files_include_empty_payloads_and_exclude_padding() {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(
        vec![
            lf("nested/empty", 0, false),
            lf("payload", 4, false),
            lf("virtual", 0, true),
        ],
        16,
    )
    .unwrap();
    let st = FileStorage::new(dir.path(), layout, Arc::new(FilePool::new(1)));
    assert_eq!(
        st.verify_file_lengths().unwrap_err().kind(),
        io::ErrorKind::NotFound
    );

    st.create_empty_files().unwrap();
    st.create_empty_files().unwrap();
    assert_eq!(
        std::fs::metadata(dir.path().join("nested/empty"))
            .unwrap()
            .len(),
        0
    );
    assert!(!dir.path().join("virtual").exists());
    assert_eq!(
        st.verify_file_lengths().unwrap_err().kind(),
        io::ErrorKind::NotFound
    );

    let path = dir.path().join("payload");
    std::fs::write(&path, b"ab").unwrap();
    assert_eq!(
        st.verify_file_lengths().unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
    st.write(PieceIndex(0), 0, &[Bytes::from_static(b"abcd")])
        .unwrap();
    st.flush().unwrap();
    st.verify_file_lengths().unwrap();

    // Verification inspects the directory entries even while a cached handle exists.
    std::fs::remove_file(&path).unwrap();
    assert!(st.verify_file_lengths().is_err());
}

#[test]
fn overlong_existing_payloads_are_read_but_never_written_or_trusted_for_seeding() {
    let dir = tempfile::tempdir().unwrap();
    let layout =
        StorageLayout::new(vec![lf("payload", 4, false), lf("empty", 0, false)], 4).unwrap();
    let st = FileStorage::new(dir.path(), layout, Arc::new(FilePool::default()));
    let payload = dir.path().join("payload");
    std::fs::write(&payload, b"old data").unwrap();
    // Reads inside the payload range still work so a recheck can trust good pieces.
    assert_eq!(&st.read_piece(PieceIndex(0)).unwrap()[..], b"old ");
    assert_eq!(
        st.write(PieceIndex(0), 0, &[Bytes::from_static(b"abcd")])
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(
        st.verify_file_lengths().unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(std::fs::read(&payload).unwrap(), b"old data");

    let empty = dir.path().join("empty");
    std::fs::write(&empty, b"existing").unwrap();
    assert_eq!(
        st.create_empty_files().unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(std::fs::read(empty).unwrap(), b"existing");
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn verification_accepts_only_exact_file_lengths(declared in 0..64usize, actual in 0..64usize) {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(vec![lf("data", declared as u64, false)], 64).unwrap();
        let st = FileStorage::new(dir.path(), layout, Arc::new(FilePool::new(1)));
        let path = dir.path().join("data");
        std::fs::write(&path, vec![0; declared]).unwrap();
        prop_assert!(st.verify_file_lengths().is_ok());
        std::fs::write(path, vec![0; actual]).unwrap();
        prop_assert_eq!(st.verify_file_lengths().is_ok(), declared == actual);
    }
}

#[cfg(unix)]
#[test]
fn rejects_symlink_components_on_acquire_and_evicted_sync() {
    use std::os::unix::fs::symlink;

    let root = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let outside_payload = outside.path().join("file");
    std::fs::write(&outside_payload, b"keep").unwrap();
    symlink(outside.path(), root.path().join("redirect")).unwrap();
    symlink(&outside_payload, root.path().join("leaf")).unwrap();

    let files = vec![
        lf("redirect/file", 4, false),
        lf("leaf", 4, false),
        lf("other", 4, false),
    ];
    let layout = StorageLayout::new(files, 4).unwrap();
    let st = FileStorage::new(root.path(), layout, Arc::new(FilePool::new(1)));
    let data = [Bytes::from_static(b"data")];
    for p in [PieceIndex(0), PieceIndex(1)] {
        assert!(st.read_piece(p).is_err());
        assert!(st.write(p, 0, &data).is_err());
    }
    assert_eq!(std::fs::read(&outside_payload).unwrap(), b"keep");

    let leaf = root.path().join("leaf");
    std::fs::remove_file(&leaf).unwrap();
    st.write(PieceIndex(1), 0, &data).unwrap();
    st.write(PieceIndex(2), 0, &data).unwrap();
    let moved = root.path().join("moved");
    std::fs::rename(&leaf, &moved).unwrap();
    symlink(&outside_payload, &leaf).unwrap();
    assert!(st.flush().is_err());
    std::fs::remove_file(&leaf).unwrap();
    std::fs::rename(moved, leaf).unwrap();
    st.flush().unwrap();
    assert_eq!(std::fs::read(outside_payload).unwrap(), b"keep");
}

#[cfg(unix)]
#[test]
fn an_open_save_directory_stays_bound_after_its_name_is_replaced() {
    use std::os::unix::fs::symlink;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("save");
    let old_root = dir.path().join("original");
    let outside = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(vec![lf("file", 4, false)], 4).unwrap();
    let mut st = FileStorage::new(&root, layout, Arc::new(FilePool::new(1)));
    st.write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap();
    st.close_files().unwrap();
    std::fs::rename(&root, &old_root).unwrap();
    symlink(outside.path(), &root).unwrap();
    assert_eq!(
        st.read_piece(PieceIndex(0)).unwrap(),
        Bytes::from_static(b"data")
    );
    assert!(!outside.path().join("file").exists());
}

#[cfg(windows)]
#[test]
fn rejects_directory_junctions_in_output_paths() {
    use std::process::Command;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("save");
    let outside = temp.path().join("outside");
    std::fs::create_dir(&root).unwrap();
    std::fs::create_dir(&outside).unwrap();
    let junction = root.join("redirect");
    let result = Command::new("cmd")
        .current_dir(temp.path())
        .args(["/D", "/C", "mklink", "/J", r"save\redirect", "outside"])
        .output()
        .unwrap();
    assert!(result.status.success(), "mklink failed: {:?}", result);

    let outside_payload = outside.join("file");
    std::fs::write(&outside_payload, b"keep").unwrap();
    let layout = StorageLayout::new(
        vec![
            lf("redirect/file", 4, false),
            lf("redirect/new/file", 4, false),
        ],
        4,
    )
    .unwrap();
    let st = FileStorage::new(&root, layout, Arc::new(FilePool::new(1)));
    assert!(st.read_piece(PieceIndex(0)).is_err());
    for p in [PieceIndex(0), PieceIndex(1)] {
        assert!(st.write(p, 0, &[Bytes::from_static(b"data")]).is_err());
    }
    assert_eq!(std::fs::read(outside_payload).unwrap(), b"keep");
    assert!(!outside.join("new").exists());
    let leaf = StorageLayout::new(vec![lf("redirect", 0, false)], 4).unwrap();
    let st = FileStorage::new(&root, leaf, Arc::new(FilePool::new(1)));
    assert!(st.create_empty_files().is_err());
    std::fs::remove_dir(junction).unwrap();
}
