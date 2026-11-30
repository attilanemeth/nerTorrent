use std::sync::{Arc, mpsc};
use std::time::Duration;

use proptest::prelude::*;

use super::*;
use crate::HasherPool;

const BLOCK: usize = BLOCK_SIZE as usize;
const WAIT: Duration = Duration::from_secs(5);

#[test]
fn empty_file_has_no_piece_or_root() {
    let file = FileVerifier::new(0, BLOCK_SIZE, None, None).unwrap();
    assert_eq!(file.piece_count(), 0);
    assert_eq!(file.verify(b""), Ok(()));
    assert_eq!(file.piece(0).unwrap_err(), VerifyError::PieceIndex(0));
    assert_eq!(
        FileVerifier::new(0, BLOCK_SIZE, Some(Id32::default()), None).unwrap_err(),
        VerifyError::PiecesRoot
    );
}

#[test]
fn single_piece_uses_file_tree_width_even_when_nominal_piece_is_larger() {
    let data = vec![7; 2 * BLOCK + 9];
    let roots = merkle::leaf_hashes(&data);
    let left = merkle::hash_pair(&roots[0], &roots[1]);
    let right = merkle::hash_pair(&sha256(&[7; 9]), &Id32::default());
    let root = merkle::hash_pair(&left, &right);
    let file = FileVerifier::new(data.len() as u64, 16 * BLOCK_SIZE, Some(root), None).unwrap();
    let piece = file.piece(0).unwrap();
    assert_eq!(piece.block_length(2), Some(9));
    assert_eq!(piece.block_length(3), None);
    assert_eq!(file.verify(&data), Ok(()));
    assert_eq!(
        piece.hash_block(2, &[7; 10]),
        Err(VerifyError::DataLength {
            expected: 9,
            actual: 10
        })
    );
    assert_eq!(
        piece.hash_block(u32::MAX, b""),
        Err(VerifyError::BlockIndex(u32::MAX))
    );
}

#[test]
fn piece_layer_is_authenticated_and_final_piece_has_full_width() {
    let piece_length = 4 * BLOCK_SIZE;
    let data = vec![11; piece_length as usize * 2 + 19];
    let layer = merkle::piece_layer_from_data(&data, piece_length).unwrap();
    let root = merkle::file_root(&merkle::leaf_hashes(&data));
    let file =
        FileVerifier::new(data.len() as u64, piece_length, Some(root), Some(&layer)).unwrap();
    assert_eq!(file.piece_count(), 3);
    assert_eq!(file.verify(&data), Ok(()));
    let tail = file.piece(2).unwrap();
    assert_eq!(tail.length(), 19);
    assert_eq!(tail.block_count(), 1);
    assert_eq!(
        tail.verify(&[0; 19], None),
        Err(VerifyError::PieceMismatch {
            piece_in_file: 2,
            blocks: Some(vec![0]),
        })
    );
    let mut bad_layer = layer.clone();
    bad_layer[2] = sha256(&[11; 19]);
    assert_eq!(
        FileVerifier::new(
            data.len() as u64,
            piece_length,
            Some(root),
            Some(&bad_layer)
        )
        .unwrap_err(),
        VerifyError::PieceLayer
    );
    assert_eq!(
        FileVerifier::new(data.len() as u64, piece_length, Some(root), None).unwrap_err(),
        VerifyError::MissingPieceLayer
    );
}

#[test]
fn incremental_pool_jobs_pinpoint_and_retry_corrupt_blocks() {
    let pool = HasherPool::new(2, 8);
    let data = vec![5; 2 * BLOCK + 42];
    let reference: Arc<[Id32]> = merkle::leaf_hashes(&data).into();
    let root = merkle::file_root(&reference);
    let file = FileVerifier::new(data.len() as u64, 4 * BLOCK_SIZE, Some(root), None).unwrap();
    let piece = file.piece(0).unwrap();

    let (tx, rx) = mpsc::sync_channel(3);
    for block in [2, 0, 1] {
        let len = piece.block_length(block).unwrap() as usize;
        let bytes = Bytes::from(vec![if block == 1 { 5 } else { 6 }; len]);
        let tx = tx.clone();
        pool.submit(
            piece
                .block_job(block, bytes, move |index, output| {
                    tx.send((index, output.sha256().unwrap())).unwrap();
                })
                .unwrap(),
        )
        .unwrap();
    }

    let mut verifier = PieceVerifier::new(piece);
    assert_eq!(verifier.finish(None), Err(VerifyError::Incomplete(3)));
    for _ in 0..3 {
        let (block, digest) = rx.recv_timeout(WAIT).unwrap();
        verifier.record(block, digest).unwrap();
    }
    assert!(verifier.is_complete());
    assert_eq!(
        verifier.finish(None),
        Err(VerifyError::PieceMismatch {
            piece_in_file: 0,
            blocks: None,
        })
    );
    assert_eq!(
        verifier.finish(Some(&[Id32::default(); 3])),
        Err(VerifyError::LeafHashes)
    );

    let (tx, rx) = mpsc::sync_channel(1);
    pool.try_submit_v2(VerificationJob::incremental(
        verifier,
        Some(reference.clone()),
        move |state, result| {
            assert!(
                std::thread::current()
                    .name()
                    .unwrap_or("")
                    .starts_with("nt-hash-")
            );
            tx.send((state, result)).unwrap();
        },
    ))
    .unwrap();
    let (mut verifier, result) = rx.recv_timeout(WAIT).unwrap();
    assert_eq!(
        result,
        Err(VerifyError::PieceMismatch {
            piece_in_file: 0,
            blocks: Some(vec![0, 2]),
        })
    );
    verifier.record(2, reference[2]).unwrap();
    verifier.record(0, reference[0]).unwrap();
    assert_eq!(verifier.finish(None), Ok(()));

    let (tx, rx) = mpsc::sync_channel(1);
    pool.try_submit_v2(VerificationJob::piece(
        piece,
        Bytes::from(data),
        None,
        move |result| {
            tx.send(result).unwrap();
        },
    ))
    .unwrap();
    assert_eq!(rx.recv_timeout(WAIT).unwrap(), Ok(()));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn arbitrary_file_sizes_verify_and_corruption_is_localized(
        size in prop_oneof![
            Just(0usize),
            1..BLOCK,
            (1usize..128).prop_map(|blocks| blocks * BLOCK),
            BLOCK..(512 * 1024),
            (2 * 1024 * 1024usize)..(4 * 1024 * 1024),
        ],
        piece_shift in 0..8u32,
        corrupt_at in any::<usize>(),
        fill in any::<u8>(),
    ) {
        let piece_length = BLOCK_SIZE << piece_shift;
        let mut data: Vec<_> = (0..size).map(|index| fill.wrapping_add((index % 251) as u8)).collect();
        let root = (!data.is_empty()).then(|| merkle::file_root(&merkle::leaf_hashes(&data)));
        let layer = (size > piece_length as usize)
            .then(|| merkle::piece_layer_from_data(&data, piece_length).unwrap());
        let file = FileVerifier::new(size as u64, piece_length, root, layer.as_deref()).unwrap();
        prop_assert_eq!(file.verify(&data), Ok(()));
        if size > 0 {
            let corrupt_at = corrupt_at % size;
            let piece_index = corrupt_at / piece_length as usize;
            let start = piece_index * piece_length as usize;
            let end = (start + piece_length as usize).min(size);
            let reference = merkle::leaf_hashes(&data[start..end]);
            data[corrupt_at] ^= 1;
            let piece = file.piece(piece_index as u32).unwrap();
            let result = piece.verify(&data[start..end], Some(&reference));
            let bad_block = ((corrupt_at - start) / BLOCK) as u32;
            let failure = VerifyError::PieceMismatch {
                piece_in_file: piece_index as u32,
                blocks: Some(vec![bad_block]),
            };
            prop_assert_eq!(result, Err(failure));
        }
    }
}
