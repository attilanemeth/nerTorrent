use nt_core::{BLOCK_SIZE, Id20, Id32};
use nt_metainfo::builder::{BuildOptions, BuildPlan, InputFile, PieceSize, TorrentFormat};
use proptest::prelude::*;

use super::*;

fn metadata(lengths: &[u64], piece_length: u32, format: TorrentFormat) -> Metainfo {
    let plan = BuildPlan::multi(
        "root".into(),
        lengths
            .iter()
            .enumerate()
            .map(|(index, &length)| InputFile::new(vec![format!("file-{index:02}")], length))
            .collect(),
        BuildOptions {
            format,
            piece_size: PieceSize::Bytes(piece_length),
            ..BuildOptions::default()
        },
    )
    .unwrap();
    let mut assembler = plan.assembler();
    for piece in plan.pieces() {
        if format.has_v1() {
            assembler
                .set_v1_piece(piece.index, Id20::default())
                .unwrap();
        }
        if let Some(v2) = piece.v2 {
            let hash = Id32([v2.file_index as u8; 32]);
            assembler
                .set_v2_piece(v2.file_index, v2.piece_in_file, hash)
                .unwrap();
        }
    }
    assembler.finish().unwrap().metainfo
}

#[test]
fn hybrid_keeps_file_indices_and_hides_padding_from_v2() {
    let piece_length = 2 * BLOCK_SIZE;
    let lengths = [0, 1, 0, u64::from(piece_length) + 3, 0];
    let v2 = metadata(&lengths, piece_length, TorrentFormat::V2);
    let hybrid = metadata(&lengths, piece_length, TorrentFormat::Hybrid);
    let v1 = metadata(&lengths, piece_length, TorrentFormat::V1);
    assert!(V2Layout::new(&v1).is_none());
    assert!(v2.files.iter().all(|file| !file.pad));
    assert!(hybrid.files.iter().any(|file| file.pad));
    let view = V2Layout::new(&hybrid).unwrap();
    let file = view.piece(PieceIndex(0)).unwrap().file;
    assert_eq!(view.file_piece(file, 0).unwrap().len, 1);
    assert_eq!(hybrid.piece_len(PieceIndex(0)), piece_length);
    assert_eq!(view.slice(PieceIndex(0), 1, 1), None);
    assert_eq!(view.slice(PieceIndex(0), 0, 2), None);
    for (index, file) in hybrid.files.iter().enumerate().filter(|(_, file)| file.pad) {
        assert!(view.pieces(index).is_none());
        assert!(
            view.locate(FileSlice {
                file: index,
                file_offset: 0,
                len: file.length as u32,
                pad: true
            })
            .is_none()
        );
    }
    assert_eq!(view.piece(PieceIndex(2)).unwrap().len, 3);
    assert_eq!(view.piece(PieceIndex(3)), None);
}

#[test]
fn empty_files_and_invalid_ranges_have_no_slices() {
    let m = metadata(&[0, 0, 1], BLOCK_SIZE, TorrentFormat::V2);
    let view = V2Layout::new(&m).unwrap();
    assert_eq!(view.pieces(0).unwrap().len(), 0);
    assert_eq!(view.pieces(1).unwrap().len(), 0);
    assert_eq!(view.piece(PieceIndex(0)).unwrap().file, 2);
    assert_eq!(view.slice(PieceIndex(0), 0, 0), None);
    assert_eq!(view.slice(PieceIndex(0), u32::MAX, 1), None);
    assert!(
        view.locate(FileSlice {
            file: 2,
            file_offset: u64::MAX,
            len: 1,
            pad: false
        })
        .is_none()
    );
    assert!(view.pieces(3).is_none());
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn v2_and_hybrid_round_trip_real_ranges(
        lengths in proptest::collection::vec(
            prop_oneof![
                Just(0),
                1..u64::from(BLOCK_SIZE),
                (1..64u64).prop_map(|n| n * u64::from(BLOCK_SIZE)),
                1..(2 * 1024 * 1024u64),
            ],
            1..10,
        ),
        shift in 0..5u32,
        selector in any::<u32>(),
    ) {
        let piece_length = BLOCK_SIZE << shift;
        let v2 = metadata(&lengths, piece_length, TorrentFormat::V2);
        let hybrid = metadata(&lengths, piece_length, TorrentFormat::Hybrid);
        for m in [&v2, &hybrid] {
            let layout = V2Layout::new(m).unwrap();
            let mut global_index = 0;
            for (file, entry) in m.files.iter().enumerate().filter(|(_, entry)| !entry.pad) {
                let pieces = layout.pieces(file).unwrap();
                prop_assert_eq!(pieces.len() as u64, entry.length.div_ceil(u64::from(piece_length)));
                let mut cursor = 0;
                for piece in pieces {
                    prop_assert_eq!(piece.piece, PieceIndex(global_index));
                    prop_assert_eq!(piece.file_offset, cursor);
                    prop_assert_eq!(layout.piece(piece.piece), Some(piece));
                    prop_assert_eq!(layout.file_piece(file, piece.piece_in_file), Some(piece));
                    let offset = selector % piece.len;
                    let len = 1 + selector % (piece.len - offset);
                    let slice = piece.slice(offset, len).unwrap();
                    prop_assert_eq!(layout.slice(piece.piece, offset, len), Some(slice));
                    prop_assert_eq!(layout.locate(slice), Some((piece, offset)));
                    prop_assert_eq!(layout.slice(piece.piece, piece.len, 1), None);
                    cursor += u64::from(piece.len);
                    global_index += 1;
                }
                prop_assert_eq!(cursor, entry.length);
            }
            prop_assert_eq!(m.num_pieces(), global_index);
        }
    }
}
