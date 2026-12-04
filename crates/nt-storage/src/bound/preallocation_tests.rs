use std::fs;
use std::path::Path;

use super::*;
use crate::LayoutFile;
use crate::bound::SaveDirectory;

const PAYLOAD_LEN: u64 = 1024 * 1024;
const FIRST: PieceIndex = PieceIndex(0);
const DATA: &[u8] = b"data";

fn storage_at(path: &Path) -> BoundFileStorage {
    let root = SaveDirectory::open(path).unwrap();
    let layout = StorageLayout::new(
        [("payload", PAYLOAD_LEN), ("empty", 0)]
            .into_iter()
            .map(|(path, length)| LayoutFile {
                path: path.into(),
                length,
                pad: false,
            })
            .collect(),
        16 * 1024,
    )
    .unwrap();
    BoundFileStorage::new(layout.output_path_keys_in(&root).unwrap(), Arc::default())
}

fn write_start(storage: &BoundFileStorage) -> io::Result<()> {
    storage.write(FIRST, 0, &[Bytes::from_static(DATA)])
}

#[test]
fn sparse_is_the_default_and_sizes_on_first_write() {
    let temp = tempfile::tempdir().unwrap();
    let storage = storage_at(temp.path());
    storage.create_empty_files().unwrap();
    assert_eq!(fs::metadata(temp.path().join("empty")).unwrap().len(), 0);
    assert_eq!(storage.file_stat(0).unwrap(), None);
    write_start(&storage).unwrap();
    assert_eq!(storage.file_stat(0).unwrap().unwrap().len, PAYLOAD_LEN);
    assert_eq!(storage.preallocation_fallbacks(), 0);
    storage.flush().unwrap();
    storage.verify_file_lengths().unwrap();
}

#[test]
fn none_grows_on_write_and_reports_short_reads_until_data_arrives() {
    let temp = tempfile::tempdir().unwrap();
    let storage = storage_at(temp.path()).with_preallocation(Preallocation::None);
    storage.create_empty_files().unwrap();
    assert_eq!(
        storage.read(FIRST, 0, 4).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );

    write_start(&storage).unwrap();
    assert_eq!(storage.file_stat(0).unwrap().unwrap().len, 4);
    assert_eq!(storage.read(FIRST, 0, 4).unwrap().as_ref(), DATA);
    assert_eq!(
        storage.read(FIRST, 0, 5).unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
    storage.flush().unwrap();
    assert_eq!(
        storage.verify_file_lengths().unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );

    let piece_len = storage.layout().piece_len(FIRST).unwrap();
    let last_piece = PieceIndex(u32::try_from(PAYLOAD_LEN / u64::from(piece_len)).unwrap() - 1);
    storage
        .write(last_piece, piece_len - 4, &[Bytes::from_static(DATA)])
        .unwrap();
    storage.flush().unwrap();
    storage.verify_file_lengths().unwrap();
    assert_eq!(storage.read(FIRST, 4, 4).unwrap().as_ref(), &[0; 4]);
    assert_eq!(
        storage.read(last_piece, piece_len - 4, 4).unwrap().as_ref(),
        DATA
    );
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn full_reserves_blocks_with_native_linux_or_macos_allocation() {
    use std::os::unix::fs::MetadataExt as _;

    let temp = tempfile::tempdir().unwrap();
    let sparse = storage_at(&temp.path().join("sparse"));
    let full = storage_at(&temp.path().join("full")).with_preallocation(Preallocation::Full);
    let sparse_handle = sparse.handle(0, Access::Write).unwrap();
    let full_handle = full.handle(0, Access::Write).unwrap();
    sparse
        .extend_payload(&sparse_handle.file, PAYLOAD_LEN)
        .unwrap();
    full.extend_payload(&full_handle.file, PAYLOAD_LEN).unwrap();
    assert_eq!(full.preallocation_fallbacks(), 0);

    // Measure allocation before payload writes can consume space in the sparse file.
    let sparse = sparse_handle.file.metadata().unwrap();
    let full = full_handle.file.metadata().unwrap();
    assert_eq!(sparse.len(), PAYLOAD_LEN);
    assert_eq!(full.len(), PAYLOAD_LEN);
    assert!(full.blocks() * 512 >= PAYLOAD_LEN);
    assert!(full.blocks() > sparse.blocks());
}

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
#[test]
fn full_extends_an_existing_short_file_and_keeps_its_data() {
    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join("payload"), b"keep").unwrap();
    let storage = storage_at(temp.path()).with_preallocation(Preallocation::Full);
    storage
        .write(FIRST, 4, &[Bytes::from_static(DATA)])
        .unwrap();
    storage.flush().unwrap();
    assert_eq!(storage.file_stat(0).unwrap().unwrap().len, PAYLOAD_LEN);
    assert_eq!(storage.read(FIRST, 0, 8).unwrap().as_ref(), b"keepdata");
}

#[cfg(windows)]
#[test]
fn full_sets_the_end_of_a_regular_windows_file() {
    let temp = tempfile::tempdir().unwrap();
    let storage = storage_at(temp.path()).with_preallocation(Preallocation::Full);
    write_start(&storage).unwrap();
    storage.flush().unwrap();
    assert_eq!(
        fs::metadata(temp.path().join("payload")).unwrap().len(),
        PAYLOAD_LEN
    );
    assert_eq!(storage.read(FIRST, 0, 4).unwrap().as_ref(), DATA);
}

#[test]
fn unsupported_full_allocation_falls_back_once_per_extension() {
    let temp = tempfile::tempdir().unwrap();
    let mut storage = storage_at(temp.path()).with_preallocation(Preallocation::Full);
    storage.allocate_full = |_, _| Err(io::ErrorKind::Unsupported.into());
    storage.create_empty_files().unwrap();
    assert_eq!(storage.preallocation_fallbacks(), 0);
    write_start(&storage).unwrap();
    write_start(&storage).unwrap();
    assert_eq!(storage.preallocation_fallbacks(), 1);
    assert_eq!(storage.read(FIRST, 0, 4).unwrap().as_ref(), DATA);
    storage.flush().unwrap();
    storage.verify_file_lengths().unwrap();
}

#[cfg(unix)]
#[test]
fn unix_allocation_errors_that_indicate_missing_support_fall_back() {
    use rustix::io::Errno;

    let temp = tempfile::tempdir().unwrap();
    let cases: [fn(&File, u64) -> io::Result<()>; 3] = [
        |_, _| Err(Errno::OPNOTSUPP.into()),
        |_, _| Err(Errno::NOSYS.into()),
        |_, _| Err(Errno::INVAL.into()),
    ];
    for (index, allocate) in cases.into_iter().enumerate() {
        let mut storage = storage_at(&temp.path().join(index.to_string()))
            .with_preallocation(Preallocation::Full);
        storage.allocate_full = allocate;
        write_start(&storage).unwrap();
        assert_eq!(storage.preallocation_fallbacks(), 1);
        assert_eq!(storage.file_stat(0).unwrap().unwrap().len, PAYLOAD_LEN);
    }
}

#[cfg(unix)]
#[test]
fn full_allocation_propagates_enospc_without_extending_or_writing() {
    use rustix::io::Errno;

    let temp = tempfile::tempdir().unwrap();
    let mut storage = storage_at(temp.path()).with_preallocation(Preallocation::Full);
    storage.allocate_full = |_, _| Err(Errno::NOSPC.into());
    let error = storage.prepare_files().unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::StorageFull);
    assert!(error.to_string().contains("payload"));
    let context = error
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<PrepareFileError>())
        .unwrap();
    assert_eq!(
        context.io_error().raw_os_error(),
        Some(Errno::NOSPC.raw_os_error())
    );
    let error = write_start(&storage).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::StorageFull);
    assert_eq!(error.raw_os_error(), Some(Errno::NOSPC.raw_os_error()));
    assert_eq!(storage.preallocation_fallbacks(), 0);
    assert_eq!(storage.file_stat(0).unwrap().unwrap().len, 0);

    storage.allocate_full = File::set_len;
    write_start(&storage).unwrap();
    assert_eq!(storage.read(FIRST, 0, 4).unwrap().as_ref(), DATA);
    storage.flush().unwrap();
}

#[test]
fn full_prepare_allocates_wanted_files_and_never_skipped_ones() {
    let temp = tempfile::tempdir().unwrap();
    let storage = storage_at(temp.path()).with_preallocation(Preallocation::Full);
    storage.prepare_files_except(&[true, false]).unwrap();
    assert_eq!(storage.file_stat(0).unwrap(), None);
    assert_eq!(fs::metadata(temp.path().join("empty")).unwrap().len(), 0);
    // Unskipped later, the file is allocated by the next preparation pass.
    storage.prepare_files_except(&[false, false]).unwrap();
    assert_eq!(storage.file_stat(0).unwrap().unwrap().len, PAYLOAD_LEN);
}
