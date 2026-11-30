#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used)]

use std::hint::black_box;
use std::num::NonZeroU32;
use std::sync::mpsc::sync_channel;
use std::time::Instant;

use bytes::{Bytes, BytesMut};
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nt_core::{BLOCK_SIZE, Id32};
use nt_hash::{
    HashAlgo, HashJob, HasherPool, sha1,
    v2::{FileVerifier, VerificationJob},
};
use nt_metainfo::merkle;
use nt_wire::v2hash::{
    HashMessage, HashRequest, HashServePeer, HashServer, HashTree, decode, encode, verify,
};

fn verification(criterion: &mut Criterion) {
    const BUFFER_BYTES: usize = 256 * 1024 * 1024;
    const PIECE_BYTES: u32 = 1024 * 1024;
    let data = vec![0x5a; BUFFER_BYTES];
    let v1_hashes: Vec<_> = data.chunks(PIECE_BYTES as usize).map(sha1).collect();
    let layer = merkle::piece_layer_from_data(&data, PIECE_BYTES).unwrap();
    let root = merkle::file_root_from_layer(&layer, PIECE_BYTES).unwrap();
    let verifier =
        FileVerifier::new(BUFFER_BYTES as u64, PIECE_BYTES, Some(root), Some(&layer)).unwrap();

    let mut group = criterion.benchmark_group("verify_256mib_1mib_pieces");
    group.sample_size(10);
    group.throughput(Throughput::Bytes(BUFFER_BYTES as u64));
    group.bench_function("v1_sha1", |b| {
        b.iter(|| {
            for (piece, expected) in black_box(data.as_slice())
                .chunks(PIECE_BYTES as usize)
                .zip(black_box(v1_hashes.as_slice()))
            {
                assert_eq!(sha1(piece), *expected);
            }
        });
    });
    group.bench_function("v2_sha256_merkle", |b| {
        b.iter(|| verifier.verify(black_box(data.as_slice())).unwrap());
    });
    group.finish();
}

fn hybrid_verification(criterion: &mut Criterion) {
    const PIECE_BYTES: u32 = 1024 * 1024;
    let data = Bytes::from(vec![0x5a; PIECE_BYTES as usize]);
    let expected = sha1(&data);
    let leaves: Vec<_> = data
        .chunks(BLOCK_SIZE as usize)
        .map(merkle::sha256)
        .collect();
    let root = merkle::piece_hash(&leaves, leaves.len()).unwrap();
    let piece =
        FileVerifier::from_verified_layer(u64::from(PIECE_BYTES), PIECE_BYTES, Some(root), None)
            .unwrap()
            .piece(0)
            .unwrap();
    let pool = HasherPool::new(1, 1);
    let (tx, rx) = sync_channel(1);
    let mut group = criterion.benchmark_group("hybrid_verify_1mib");
    group.throughput(Throughput::Bytes(u64::from(PIECE_BYTES)));
    group.bench_function("sha1_only", |b| {
        b.iter(|| {
            let tx = tx.clone();
            pool.submit(HashJob {
                data: vec![data.clone()],
                algo: HashAlgo::Sha1,
                on_done: Box::new(move |hash| tx.send(hash.sha1() == Some(expected)).unwrap()),
            })
            .unwrap();
            assert!(rx.recv().unwrap());
        });
    });
    group.bench_function("dual_hash", |b| {
        b.iter(|| {
            let tx = tx.clone();
            pool.try_submit_v2(VerificationJob::hybrid_piece(
                piece,
                vec![data.clone()],
                expected,
                move |v1, v2| tx.send(v1 && v2).unwrap(),
            ))
            .unwrap();
            assert!(rx.recv().unwrap());
        });
    });
    group.finish();
}

fn hash_reply(criterion: &mut Criterion) {
    let layer = vec![Id32([0x5a; 32]); 1025];
    let tree = HashTree::from_layer(2, &layer).unwrap();
    let mut server = HashServer::new(NonZeroU32::MAX);
    server.insert_tree(HashTree::from_layer(2, &layer).unwrap());
    let mut peer = HashServePeer::default();
    let request = HashRequest {
        pieces_root: tree.pieces_root(),
        base_layer: 2,
        index: 512,
        length: 512,
        proof_layers: 10,
    };
    let mut frame = BytesMut::new();
    encode(&HashMessage::Request(request), &mut frame).unwrap();
    let id = frame[4];
    let payload = frame.freeze().slice(5..);
    let now = Instant::now();
    let HashMessage::Hashes(hashes) = tree.respond(request) else {
        panic!("expected proof from fixture");
    };
    let mut group = criterion.benchmark_group("v2_hash_reply_512");
    group.bench_function("cached_response_then_encode", |b| {
        b.iter(|| {
            let HashMessage::Request(request) = decode(id, black_box(payload.clone())).unwrap()
            else {
                panic!("expected request");
            };
            let mut frame = BytesMut::new();
            encode(&tree.respond(request), &mut frame).unwrap();
            black_box(frame.freeze());
        });
    });
    group.bench_function("hash_server", |b| {
        b.iter(|| {
            black_box(
                server
                    .on_request(&mut peer, black_box(payload.clone()), now)
                    .unwrap(),
            );
        });
    });
    group.bench_function("proof_verification", |b| {
        b.iter(|| {
            black_box(verify(black_box(&hashes), request.pieces_root, layer.len() as u64).unwrap());
        });
    });
    group.finish();
}

criterion_group!(benches, verification, hybrid_verification, hash_reply);
criterion_main!(benches);
