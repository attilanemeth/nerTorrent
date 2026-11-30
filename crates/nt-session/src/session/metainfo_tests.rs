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
