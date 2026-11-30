#![allow(clippy::unwrap_used)]

use nt_core::{BLOCK_SIZE, Id20, Id32, PieceIndex};
use nt_metainfo::builder::{
    BuildError, BuildOptions, BuildPlan, BuiltTorrent, DhtNode, InputFile, PieceRange, PieceSize,
    TorrentFormat, automatic_piece_size,
};
use nt_metainfo::{Metainfo, merkle};
use sha1::{Digest, Sha1};

const PIECE: u32 = 32 * 1024;

fn options(format: TorrentFormat) -> BuildOptions {
    BuildOptions {
        format,
        piece_size: PieceSize::Bytes(PIECE),
        ..BuildOptions::default()
    }
}

fn build_single(data: &[u8], options: BuildOptions) -> Result<BuiltTorrent, BuildError> {
    let plan = BuildPlan::single("seed.bin".into(), data.len() as u64, options)?;
    let mut assembler = plan.assembler();
    for piece in plan.pieces() {
        if plan.format().has_v1() {
            let start = piece.index.get() * plan.piece_length() as usize;
            let end = (start + plan.piece_length() as usize).min(data.len());
            assembler.set_v1_piece(piece.index, Id20(Sha1::digest(&data[start..end]).into()))?;
        }
        if let Some(v2) = piece.v2 {
            for (index, range) in v2.leaves() {
                let hash = merkle::sha256(&data[range.start as usize..range.end as usize]);
                assembler.set_v2_leaf(v2.file_index, index, hash)?;
            }
        }
    }
    assembler.finish()
}

#[test]
fn metadata_options_round_trip() {
    let settings = BuildOptions {
        announce: Some("https://primary.test/announce".into()),
        announce_list: vec![
            vec![
                "https://first.test/announce".into(),
                "udp://first.test:1234/announce".into(),
            ],
            vec!["https://second.test/announce".into()],
        ],
        url_list: vec!["https://seed.test/seed.bin".into()],
        private: true,
        comment: Some("release".into()),
        created_by: Some("nertorrent".into()),
        creation_date: Some(1_800_000_000),
        source: Some("tracker-tag".into()),
        nodes: vec![DhtNode {
            host: "2001:db8::1".into(),
            port: 6881,
        }],
        ..options(TorrentFormat::Hybrid)
    };
    let result = build_single(b"seed payload", settings.clone()).unwrap();
    let parsed = Metainfo::from_bytes(result.bytes()).unwrap();
    assert_eq!(parsed.trackers, settings.announce_list);
    assert_eq!(parsed.url_list, settings.url_list);
    assert!(parsed.private);
    assert_eq!(parsed.comment, settings.comment);
    assert_eq!(parsed.created_by, settings.created_by);
    assert_eq!(parsed.creation_date, settings.creation_date);
    let top = nt_bencode::decode(result.bytes()).unwrap();
    let top = top.as_dict().unwrap();
    assert_eq!(top.get_str(b"announce"), settings.announce.as_deref());
    assert_eq!(
        top.get_dict(b"info").unwrap().get_str(b"source"),
        settings.source.as_deref()
    );
    let nodes = top.get_list(b"nodes").unwrap();
    let node = nodes.iter().next().unwrap().as_list().unwrap();
    let mut parts = node.iter();
    assert_eq!(parts.next().unwrap().as_bytes(), Some(&b"2001:db8::1"[..]));
    assert_eq!(parts.next().unwrap().as_int(), Some(6881));

    let tiers_only = BuildOptions {
        announce: None,
        ..settings
    };
    let fallback = build_single(b"seed payload", tiers_only).unwrap();
    let top = nt_bencode::decode(fallback.bytes()).unwrap();
    assert_eq!(
        top.as_dict().unwrap().get_str(b"announce"),
        Some("https://first.test/announce")
    );
    assert_eq!(fallback.info_hash, result.info_hash);
}

#[test]
fn piece_size_policy() {
    let min = u64::from(BLOCK_SIZE);
    assert_eq!(automatic_piece_size(0), BLOCK_SIZE);
    assert_eq!(automatic_piece_size(min * 2048), BLOCK_SIZE);
    assert_eq!(automatic_piece_size(min * 2048 + 1), 2 * BLOCK_SIZE);
    assert_eq!(automatic_piece_size(1024 * 1024 * 1024), 512 * 1024);
    assert_eq!(automatic_piece_size(u64::MAX), 16 * 1024 * 1024);

    assert_eq!(
        build_single(b"payload", BuildOptions::default())
            .unwrap()
            .piece_length,
        BLOCK_SIZE
    );
    for size in [
        0,
        BLOCK_SIZE - 1,
        BLOCK_SIZE * 3,
        nt_metainfo::MAX_PIECE_LENGTH + 1,
    ] {
        let settings = BuildOptions {
            piece_size: PieceSize::Bytes(size),
            ..options(TorrentFormat::Hybrid)
        };
        assert!(
            matches!(BuildPlan::single("small".into(), 7, settings), Err(BuildError::PieceSize(got)) if got == size)
        );
    }
    let settings = BuildOptions {
        piece_size: PieceSize::Bytes(3),
        ..options(TorrentFormat::V1)
    };
    assert_eq!(build_single(b"payload", settings).unwrap().piece_count, 3);
}

#[test]
fn invalid_and_conflicting_paths_are_rejected() {
    let plan = |paths: Vec<Vec<&str>>| {
        BuildPlan::multi(
            "root".into(),
            paths
                .into_iter()
                .map(|path| InputFile::new(path.into_iter().map(str::to_owned).collect(), 7))
                .collect(),
            BuildOptions::default(),
        )
    };
    for path in [
        vec![],
        vec![".."],
        vec!["embedded/slash"],
        vec!["CON"],
        vec!["trailing."],
    ] {
        assert!(matches!(plan(vec![path]), Err(BuildError::InvalidPath(_))));
    }
    for conflict in [
        vec![vec!["a"], vec!["a", "nested"]],
        vec![vec!["a"], vec!["a"]],
    ] {
        assert!(matches!(plan(conflict), Err(BuildError::PathConflict(_))));
    }
}

fn file(name: &str, length: u64) -> InputFile {
    InputFile::new(vec![name.into()], length)
}

#[test]
fn v1_piece_ranges_cross_files_in_layout_order() {
    let plan = BuildPlan::multi(
        "root".into(),
        vec![file("z", 6), file("a", 2), file("empty", 0)],
        BuildOptions {
            format: TorrentFormat::V1,
            piece_size: PieceSize::Bytes(4),
            ..BuildOptions::default()
        },
    )
    .unwrap();
    assert_eq!(
        plan.files().map(|(index, _)| index).collect::<Vec<_>>(),
        [1, 2, 0]
    );
    let pieces: Vec<_> = plan.pieces().collect();
    assert_eq!(
        pieces[0].ranges,
        [
            PieceRange::File {
                file_index: 0,
                range: 0..2
            },
            PieceRange::File {
                file_index: 2,
                range: 0..2
            },
        ]
    );
    assert_eq!(
        pieces[1].ranges,
        [PieceRange::File {
            file_index: 2,
            range: 2..6
        }]
    );
    assert!(pieces.iter().all(|piece| piece.v2.is_none()));
}

#[test]
fn hybrid_piece_plans_distinguish_padding_and_short_leaves() {
    let length = u64::from(PIECE + 7);
    let plan = BuildPlan::multi(
        "root".into(),
        vec![file("a", length), file("b", 11)],
        options(TorrentFormat::Hybrid),
    )
    .unwrap();
    let pieces: Vec<_> = plan.pieces().collect();
    assert_eq!(
        pieces[1].ranges,
        [
            PieceRange::File {
                file_index: 0,
                range: u64::from(PIECE)..length
            },
            PieceRange::Zeroes(PIECE - 7),
        ]
    );
    let tail = pieces[1].v2.unwrap();
    assert_eq!(
        tail.leaves().collect::<Vec<_>>(),
        [(2, u64::from(PIECE)..length)]
    );
    assert_eq!(tail.leaf_width(), 2);
    let small = pieces[2].v2.unwrap();
    assert_eq!(small.file_index, 1);
    assert_eq!(small.leaves().collect::<Vec<_>>(), [(0, 0..11)]);
    assert_eq!(small.leaf_width(), 1);
}

#[test]
fn out_of_order_piece_leaf_and_merkle_results_matches_ordered_hashing() {
    let data = vec![42; PIECE as usize + BLOCK_SIZE as usize + 9];
    let plan = BuildPlan::single(
        "seed.bin".into(),
        data.len() as u64,
        options(TorrentFormat::Hybrid),
    )
    .unwrap();
    let mut assembler = plan.assembler();
    assembler
        .set_v1_piece(
            PieceIndex(1),
            Id20(Sha1::digest(&data[PIECE as usize..]).into()),
        )
        .unwrap();
    let tail = plan.v2_piece(0, 1).unwrap();
    let tail_hashes = merkle::leaf_hashes(&data[PIECE as usize..]);
    let tail_hash = merkle::piece_hash(&tail_hashes, tail.leaf_width()).unwrap();
    assembler.set_v2_piece(0, 1, tail_hash).unwrap();
    assembler
        .set_v2_leaf(
            0,
            1,
            merkle::sha256(&data[BLOCK_SIZE as usize..PIECE as usize]),
        )
        .unwrap();
    assembler
        .set_v1_piece(
            PieceIndex(0),
            Id20(Sha1::digest(&data[..PIECE as usize]).into()),
        )
        .unwrap();
    assembler
        .set_v2_leaf(0, 0, merkle::sha256(&data[..BLOCK_SIZE as usize]))
        .unwrap();
    let result = assembler.finish().unwrap();
    let ordered = build_single(&data, options(TorrentFormat::Hybrid)).unwrap();
    assert_eq!(result.bytes(), ordered.bytes());
    assert_eq!(result.info_hash, ordered.info_hash);
    assert_eq!(
        Metainfo::from_info_bytes(result.info_bytes())
            .unwrap()
            .info_hash,
        result.info_hash
    );
}

#[test]
fn rejects_wrong_and_duplicate_hash_slots_and_requires_complete_results() {
    let plan = BuildPlan::single(
        "seed.bin".into(),
        u64::from(PIECE + 7),
        options(TorrentFormat::Hybrid),
    )
    .unwrap();
    let mut assembler = plan.assembler();
    let sha1 = Id20::default();
    let sha256 = Id32::default();
    assert!(matches!(
        assembler.set_v1_piece(PieceIndex(2), sha1),
        Err(BuildError::UnexpectedHash(_))
    ));
    assert!(matches!(
        assembler.set_v2_leaf(0, 3, sha256),
        Err(BuildError::UnexpectedHash(_))
    ));
    assert!(matches!(
        assembler.set_v2_leaves(0, 0, &[sha256]),
        Err(BuildError::UnexpectedHash(_))
    ));
    assert!(matches!(
        assembler.set_v2_piece(1, 0, sha256),
        Err(BuildError::UnexpectedHash(_))
    ));
    assembler.set_v1_piece(PieceIndex(0), sha1).unwrap();
    assembler.set_v1_piece(PieceIndex(1), sha1).unwrap();
    assert!(matches!(
        assembler.set_v1_piece(PieceIndex(1), sha1),
        Err(BuildError::DuplicateHash(_))
    ));
    assembler.set_v2_leaf(0, 1, sha256).unwrap();
    assert!(matches!(
        assembler.set_v2_leaf(0, 1, sha256),
        Err(BuildError::DuplicateHash(_))
    ));
    assert!(matches!(
        assembler.set_v2_piece(0, 0, sha256),
        Err(BuildError::DuplicateHash(_))
    ));
    assembler.set_v2_leaves(0, 1, &[sha256]).unwrap();
    assert!(matches!(
        assembler.finish(),
        Err(BuildError::MissingHash("v2 piece or leaves"))
    ));
}

proptest::proptest! {
    #[test]
    fn planned_ranges_cover_exactly_the_real_and_padding_bytes(
        lengths in proptest::collection::vec(0u64..(u64::from(PIECE) * 3), 1..12),
        format_index in 0usize..3,
    ) {
        use proptest::prop_assert_eq;

        let format = [TorrentFormat::V1, TorrentFormat::V2, TorrentFormat::Hybrid][format_index];
        let files = lengths.iter().enumerate().map(|(index, &length)| file(&format!("{index:02}"), length)).collect();
        let plan = BuildPlan::multi("root".into(), files, options(format)).unwrap();
        let mut consumed = vec![0; lengths.len()];
        let mut padded = 0;
        for piece in plan.pieces() {
            let mut v2_content = 0;
            for span in piece.ranges {
                match span {
                    PieceRange::File { file_index, range } => {
                        prop_assert_eq!(range.start, consumed[file_index]);
                        consumed[file_index] = range.end;
                        v2_content += range.end - range.start;
                    }
                    PieceRange::Zeroes(length) => padded += u64::from(length),
                }
            }
            if let Some(v2) = piece.v2 {
                prop_assert_eq!(v2.leaves().map(|(_, range)| range.end - range.start).sum::<u64>(), v2_content);
            }
        }
        if format == TorrentFormat::Hybrid && lengths.len() > 1 {
            prop_assert_eq!(lengths.iter().sum::<u64>() + padded, u64::from(plan.piece_count()) * u64::from(PIECE));
        } else {
            prop_assert_eq!(padded, 0);
        }
        prop_assert_eq!(consumed, lengths);
    }
}
