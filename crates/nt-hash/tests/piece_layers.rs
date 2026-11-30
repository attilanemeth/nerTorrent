#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::io::Write;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use nt_core::{BLOCK_SIZE, Id32};
use nt_hash::{HasherPool, sha256, v2::VerificationJob};
use nt_metainfo::{
    Metainfo,
    builder::{BuildOptions, BuildPlan, InputFile, PieceSize, TorrentFormat},
};
use nt_wire::{
    Decoder, Message,
    v2hash::{
        FetchConfig, FetchEvent, HashMessage, HashRequest, HashServePeer, HashServer, Hashes,
        PieceLayerFetcher, VerificationResult, decode, encode,
    },
};

const PIECE: u32 = BLOCK_SIZE * 4;

fn fixture() -> Metainfo {
    let plan = BuildPlan::multi(
        "example".into(),
        [1031, 1, 3, 0, 1031]
            .into_iter()
            .enumerate()
            .map(|(file, pieces)| {
                InputFile::new(
                    vec![format!("{file}.bin")],
                    (u64::from(PIECE) * pieces).saturating_sub(37),
                )
            })
            .collect(),
        BuildOptions {
            piece_size: PieceSize::Bytes(PIECE),
            format: TorrentFormat::V2,
            ..BuildOptions::default()
        },
    )
    .unwrap();
    let mut assembler = plan.assembler();
    for (file, (_, entry)) in plan.files().enumerate() {
        for piece in 0..entry.length.div_ceil(u64::from(PIECE)) as u32 {
            let salt = if file == 4 { 0 } else { file as u32 };
            let hash = sha256(&(10_000 * salt + piece).to_be_bytes());
            assembler.set_v2_piece(file, piece, hash).unwrap();
        }
    }
    assembler.finish().unwrap().metainfo
}

fn unpack(frame: impl AsRef<[u8]>) -> (u8, Bytes) {
    let mut buf = BytesMut::from(frame.as_ref());
    let Some(Message::Unknown { id, payload }) = Decoder::default().decode(&mut buf).unwrap()
    else {
        panic!("expected BEP 52 frame");
    };
    assert!(buf.is_empty());
    (id, payload)
}

fn reply(
    server: &HashServer,
    peer: &mut HashServePeer,
    request: HashRequest,
    now: Instant,
) -> Bytes {
    let mut frame = BytesMut::new();
    encode(&HashMessage::Request(request), &mut frame).unwrap();
    let (_, payload) = unpack(frame);
    server.on_request(peer, payload, now).unwrap()
}

fn decode_reply(frame: impl AsRef<[u8]>) -> HashMessage {
    let (id, payload) = unpack(frame);
    decode(id, payload).unwrap()
}

fn hashes(frame: impl AsRef<[u8]>) -> Hashes {
    let HashMessage::Hashes(hashes) = decode_reply(frame) else {
        panic!("expected hashes");
    };
    hashes
}

fn verify_on_pool(
    pool: &HasherPool,
    fetcher: &mut PieceLayerFetcher<u8>,
    peer: u8,
    hashes: Hashes,
    now: Instant,
) -> VerificationResult {
    let job = fetcher.on_hashes(peer, hashes, now).unwrap();
    let (tx, rx) = mpsc::sync_channel(1);
    pool.try_submit_v2(VerificationJob::piece_layer(job, move |result| {
        assert!(
            std::thread::current()
                .name()
                .unwrap()
                .starts_with("nt-hash-")
        );
        tx.send(result).unwrap();
    }))
    .unwrap();
    rx.recv_timeout(Duration::from_secs(5)).unwrap()
}

fn copy_completed(
    events: Vec<FetchEvent<u8>>,
    completed: &mut BTreeMap<usize, Vec<[u8; Id32::LEN]>>,
) {
    for event in events {
        let FetchEvent::LayerComplete { file, piece_layer } = event else {
            panic!("unexpected misconduct");
        };
        assert!(completed.insert(file, piece_layer).is_none());
    }
}

fn rebuild(metadata: &Metainfo, completed: BTreeMap<usize, Vec<[u8; Id32::LEN]>>) -> Metainfo {
    let layers: BTreeMap<_, _> = completed
        .into_iter()
        .map(|(file, layer)| (metadata.files[file].pieces_root.unwrap(), layer))
        .collect();
    let mut out = b"d4:info".to_vec();
    out.extend_from_slice(metadata.raw_info());
    out.extend_from_slice(b"12:piece layersd");
    for (root, hashes) in layers {
        write!(&mut out, "32:").unwrap();
        out.extend_from_slice(root.as_bytes());
        write!(&mut out, "{}:", hashes.len() * Id32::LEN).unwrap();
        out.extend_from_slice(hashes.as_flattened());
    }
    out.extend_from_slice(b"ee");
    Metainfo::from_bytes(&out).unwrap()
}

#[test]
fn layerless_magnet_fetches_multiple_files_over_wire() {
    const LIAR: u8 = 0;
    const REJECTER: u8 = 1;
    const SILENT: u8 = 2;
    const SEED: u8 = 3;
    const NO_V2: u8 = 4;

    let complete = fixture();
    let bare = Metainfo::from_verified_info_bytes(complete.raw_info(), complete.info_hash).unwrap();
    assert!(bare.piece_layer(0).is_none());
    let config = FetchConfig {
        max_outstanding: 2,
        max_per_peer: 1,
        ..FetchConfig::default()
    };
    let mut fetcher = PieceLayerFetcher::from_metainfo(&bare, config).unwrap();
    for peer in LIAR..=SEED {
        fetcher.register_peer(peer, true);
    }
    fetcher.register_peer(NO_V2, false);

    let pool = HasherPool::new(1, 2);
    let mut server = HashServer::default();
    for file in [0, 2] {
        let layer = complete.piece_layer(file).unwrap().to_vec();
        let (tx, rx) = mpsc::sync_channel(1);
        pool.try_submit_v2(VerificationJob::build_hash_tree(2, layer, move |result| {
            tx.send(result).unwrap();
        }))
        .unwrap();
        let tree = rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        assert_eq!(Some(tree.pieces_root()), bare.files[file].pieces_root);
        server.insert_tree(tree);
    }
    let mut seed_quota = HashServePeer::default();
    let now = Instant::now();
    assert!(fetcher.next_request(NO_V2, now).is_none());
    let first = fetcher.next_request(LIAR, now).unwrap();
    assert_eq!(first.pieces_root, bare.files[0].pieces_root.unwrap());
    assert!(fetcher.next_request(LIAR, now).is_none());
    let small = fetcher.next_request(SEED, now).unwrap();
    assert_eq!(small.pieces_root, bare.files[2].pieces_root.unwrap());
    assert!(fetcher.next_request(SILENT, now).is_none());

    let mut forged = reply(&server, &mut HashServePeer::default(), first, now).to_vec();
    forged[53] ^= 1;
    assert!(fetcher.on_hashes(SILENT, hashes(&forged), now).is_none());
    let invalid = verify_on_pool(&pool, &mut fetcher, LIAR, hashes(forged), now);
    assert_eq!(
        fetcher.on_verified(invalid, now),
        [FetchEvent::PeerMisbehaved { peer: LIAR }]
    );
    assert!(fetcher.next_request(LIAR, now).is_none());

    assert_eq!(fetcher.next_request(REJECTER, now), Some(first));
    let rejected = reply(
        &HashServer::default(),
        &mut HashServePeer::default(),
        first,
        now,
    );
    let HashMessage::Reject(header) = decode_reply(rejected) else {
        panic!("expected hash reject");
    };
    assert!(fetcher.on_reject(REJECTER, header, now));
    assert!(fetcher.next_request(REJECTER, now).is_none());
    assert_eq!(fetcher.next_request(SILENT, now), Some(first));

    let mut completed = BTreeMap::new();
    let small_result = verify_on_pool(
        &pool,
        &mut fetcher,
        SEED,
        hashes(reply(&server, &mut seed_quota, small, now)),
        now,
    );
    assert!(fetcher.next_request(SEED, now).is_none());
    copy_completed(fetcher.on_verified(small_result, now), &mut completed);
    // Verify another range of the large file while its first range remains unanswered.
    let second = fetcher.next_request(SEED, now).unwrap();
    assert_eq!(second.index, 512);
    let result = verify_on_pool(
        &pool,
        &mut fetcher,
        SEED,
        hashes(reply(&server, &mut seed_quota, second, now)),
        now,
    );
    assert!(fetcher.on_verified(result, now).is_empty());

    let later = now + config.timeout;
    fetcher.expire(later);
    assert!(fetcher.next_request(SILENT, later).is_none());
    assert_eq!(fetcher.next_request(SEED, later), Some(first));
    let first_reply = reply(&server, &mut seed_quota, first, later);
    assert!(
        fetcher
            .on_hashes(SILENT, hashes(&first_reply), later)
            .is_none()
    );
    let result = verify_on_pool(&pool, &mut fetcher, SEED, hashes(first_reply), later);
    assert!(fetcher.on_verified(result, later).is_empty());

    let tail = fetcher.next_request(SEED, later).unwrap();
    assert_eq!((tail.index, tail.length), (1024, 8));
    let result = verify_on_pool(
        &pool,
        &mut fetcher,
        SEED,
        hashes(reply(&server, &mut seed_quota, tail, later)),
        later,
    );
    copy_completed(fetcher.on_verified(result, later), &mut completed);
    assert!(fetcher.is_complete());
    assert!(fetcher.next_request(SEED, later).is_none());
    assert_eq!(completed.keys().copied().collect::<Vec<_>>(), [0, 2, 4]);

    let installed = rebuild(&bare, completed);
    assert_eq!(installed.info_hash, complete.info_hash);
    assert_eq!(installed.raw_info(), bare.raw_info());
    for file in 0..installed.files.len() {
        assert_eq!(installed.piece_layer(file), complete.piece_layer(file));
    }
    assert!(
        PieceLayerFetcher::<u8>::from_metainfo(&installed, config)
            .unwrap()
            .is_complete()
    );
}
