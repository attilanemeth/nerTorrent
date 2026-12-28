#![allow(clippy::unwrap_used)]

use super::*;
use nt_metainfo::builder::{BuildOptions as MetaOptions, PieceSize, TorrentFormat};
use nt_storage::create::{BuildInput, BuildOptions, CancellationToken, build_torrent};

const PAYLOAD: &[u8] = b"shared metadata";

fn metainfo() -> Arc<Metainfo> {
    let info = nt_bencode::OwnedValue::dict()
        .with("length", PAYLOAD.len() as i64)
        .with("name", "shared.bin")
        .with("piece length", 16_384_i64)
        .with("pieces", nt_hash::sha1(PAYLOAD).0.to_vec());
    Arc::new(Metainfo::from_info_bytes(&info.to_bytes()).unwrap())
}

async fn offline_session(state_dir: Option<PathBuf>) -> Session {
    Session::new(SessionConfig {
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        enable_lsd: false,
        enable_portmap: false,
        state_dir,
        ..SessionConfig::default()
    })
    .await
    .unwrap()
}

async fn assert_shared(handle: &TorrentHandle, expected: &Arc<Metainfo>) {
    assert!(Arc::ptr_eq(&handle.metainfo().unwrap(), expected));
    let (tx, rx) = oneshot::channel();
    handle
        .tx
        .send(TorrentMsg::MetadataIdentity(Arc::clone(expected), tx))
        .await
        .unwrap();
    let (same_meta, same_info) = rx.await.unwrap();
    assert!(same_meta, "torrent actor owns a different metainfo");
    assert!(same_info, "peer context owns a different info buffer");
}

#[tokio::test]
async fn file_add_and_move_share_metainfo_and_info_buffer() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("original");
    std::fs::create_dir(&source).unwrap();
    let meta = metainfo();
    std::fs::write(source.join(&meta.name), PAYLOAD).unwrap();

    let session = offline_session(None).await;
    let mut handle = session
        .add_shared_torrent_async_with_options(
            Arc::clone(&meta),
            &source,
            AddTorrentOptions::default(),
        )
        .await
        .unwrap();
    assert_shared(&handle, &meta).await;
    let stats = tokio::time::timeout(Duration::from_secs(20), handle.wait_complete())
        .await
        .unwrap();
    assert!(stats.is_durable_finished(), "{stats:?}");

    let dest = dir.path().join("moved");
    handle.move_storage(&dest).await.unwrap();
    assert_shared(&handle, &meta).await;
    assert_eq!(std::fs::read(dest.join(&meta.name)).unwrap(), PAYLOAD);
    handle.shutdown().await;
}

#[tokio::test]
async fn mapped_single_file_verifies_and_moves_without_original_placeholders() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    std::fs::create_dir_all(source.join("nested")).unwrap();
    let mut meta = (*metainfo()).clone();
    meta.set_storage_path_mappings(vec![("shared.bin".into(), "nested/local.bin".into())])
        .unwrap();
    std::fs::write(source.join("nested/local.bin"), PAYLOAD).unwrap();
    let session = offline_session(None).await;
    let mut handle = session.add_torrent_async(meta, &source).await.unwrap();
    let stats = tokio::time::timeout(Duration::from_secs(20), handle.wait_complete())
        .await
        .unwrap();
    assert!(stats.is_durable_finished(), "{stats:?}");
    assert!(!source.join("shared.bin").exists());
    let dest = dir.path().join("moved");
    handle.move_storage(&dest).await.unwrap();
    assert_eq!(
        std::fs::read(dest.join("nested/local.bin")).unwrap(),
        PAYLOAD
    );
    assert!(!source.join("nested/local.bin").exists());
    assert!(!dest.join("shared.bin").exists());
    handle.shutdown().await;
}

#[tokio::test]
async fn mapped_layout_writes_and_verifies_all_formats() {
    use bytes::Bytes;
    use nt_core::PieceIndex;

    for format in [TorrentFormat::V1, TorrentFormat::V2, TorrentFormat::Hybrid] {
        let dir = tempfile::tempdir().unwrap();
        let original = dir.path().join("wire-root");
        std::fs::create_dir_all(original.join("old/nested")).unwrap();
        let first = vec![0x21; BLOCK_SIZE as usize + 7];
        let second = vec![0x42; BLOCK_SIZE as usize + 11];
        std::fs::write(original.join("old/a"), &first).unwrap();
        std::fs::write(original.join("old/nested/b"), &second).unwrap();
        let built = build_torrent(
            BuildInput::Path(original),
            BuildOptions {
                metainfo: MetaOptions {
                    format,
                    piece_size: PieceSize::Bytes(BLOCK_SIZE),
                    ..MetaOptions::default()
                },
                ..BuildOptions::default()
            },
            &CancellationToken::default(),
            |_| {},
        )
        .unwrap();
        let mut meta = Metainfo::from_bytes(built.torrent.bytes()).unwrap();
        meta.set_storage_path_mappings(vec![
            ("old".into(), "renamed".into()),
            ("old/nested/b".into(), "override.bin".into()),
        ])
        .unwrap();
        meta.set_storage_root_name("local-root".into()).unwrap();
        let output = dir.path().join("output");
        std::fs::create_dir(&output).unwrap();
        let root = SaveDirectory::open(&output).unwrap();
        let prepared = layout_for(&meta, SymlinkPolicy::Skip)
            .unwrap()
            .output_path_keys_in(&root)
            .unwrap();
        let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
        for index in 0..meta.num_pieces() {
            let piece = PieceIndex(index);
            let mut bytes = vec![0; meta.piece_len(piece) as usize];
            for slice in meta.file_slices(piece) {
                let file = &meta.files[slice.file_index];
                if file.pad {
                    continue;
                }
                let contents = if file.path.last().unwrap() == "a" {
                    &first
                } else {
                    &second
                };
                let from = slice.file_offset as usize;
                let start = slice.piece_offset as usize;
                bytes[start..start + slice.len as usize]
                    .copy_from_slice(&contents[from..from + slice.len as usize]);
            }
            storage.write(piece, 0, &[Bytes::from(bytes)]).unwrap();
        }
        storage.flush().unwrap();
        drop(storage);
        assert_eq!(
            std::fs::read(output.join("local-root/renamed/a")).unwrap(),
            first
        );
        assert_eq!(
            std::fs::read(output.join("local-root/override.bin")).unwrap(),
            second
        );
        assert!(!output.join("wire-root").exists());
        assert!(!output.join("local-root/old").exists());
        let session = offline_session(Some(dir.path().join("state"))).await;
        let mut handle = session.add_torrent_async(meta, &output).await.unwrap();
        let stats = tokio::time::timeout(Duration::from_secs(20), handle.wait_complete())
            .await
            .unwrap();
        assert!(stats.is_durable_finished(), "{format:?}: {stats:?}");
        handle.shutdown().await;
    }
}

#[tokio::test]
async fn cached_magnet_publishes_one_metainfo_and_shares_its_info_buffer() {
    assert_cached_magnet_shared(&metainfo(), None).await;
}

#[tokio::test]
async fn cached_v2_magnet_shares_the_rebuilt_metainfo_with_verified_layers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("two-pieces.bin");
    std::fs::write(&path, vec![0x21; 2 * BLOCK_SIZE as usize]).unwrap();
    let built = build_torrent(
        BuildInput::Path(path),
        BuildOptions {
            metainfo: MetaOptions {
                format: TorrentFormat::V2,
                piece_size: PieceSize::Bytes(BLOCK_SIZE),
                ..MetaOptions::default()
            },
            ..BuildOptions::default()
        },
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap();
    let root = nt_bencode::decode(built.torrent.bytes()).unwrap();
    let layers = root.as_dict().unwrap().get_dict(b"piece layers").unwrap();
    assert_eq!(built.torrent.metainfo.piece_layer(0).unwrap().len(), 2);
    assert_cached_magnet_shared(&built.torrent.metainfo, Some(layers.raw())).await;
}

async fn assert_cached_magnet_shared(meta: &Metainfo, layers: Option<&[u8]>) {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let wire_id = meta.info_hash.wire_id();
    let cache = crate::resume::dir(&state);
    crate::resume::save_info(&cache, wire_id, meta.raw_info()).unwrap();
    if let Some(layers) = layers {
        crate::resume::save_layers(&cache, wire_id, layers).unwrap();
    }
    let magnet = Magnet {
        info_hash: meta.info_hash,
        display_name: None,
        trackers: Vec::new(),
        web_seeds: Vec::new(),
        peers: Vec::new(),
        select_only: Vec::new(),
    };

    let session = offline_session(Some(state)).await;
    let mut handle = session.add_magnet(magnet, dir.path().join("data")).unwrap();
    let adopted = tokio::time::timeout(Duration::from_secs(20), handle.wait_metadata())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(adopted.raw_info(), meta.raw_info());
    assert_eq!(adopted.info_hash, meta.info_hash);
    assert_eq!(adopted.piece_layer(0), meta.piece_layer(0));
    assert_shared(&handle, &adopted).await;
    handle.shutdown().await;
}
