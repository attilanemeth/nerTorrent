use nt_bencode::OwnedValue as B;
use nt_core::BLOCK_SIZE;
use proptest::prelude::*;

use super::*;

fn v1_file(name: &str, len: u32, pad: bool) -> B {
    let value = B::dict()
        .with("path", vec![B::from(name)])
        .with("length", i64::from(len));
    if pad { value.with("attr", "p") } else { value }
}

fn v1_layout(files: &[(u32, bool)], piece_len: u32) -> Metainfo {
    let total: u32 = files.iter().map(|(len, _)| len).sum();
    let entries: Vec<_> = files
        .iter()
        .enumerate()
        .map(|(index, &(len, pad))| v1_file(&format!("f{index}"), len, pad))
        .collect();
    Metainfo::from_info_bytes(
        &B::dict()
            .with("name", "root")
            .with("files", entries)
            .with("piece length", i64::from(piece_len))
            .with("pieces", vec![0; total.div_ceil(piece_len) as usize * 20])
            .to_bytes(),
    )
    .unwrap()
}

fn block(piece: u32, offset: u32, len: u32) -> BlockRef {
    BlockRef {
        piece: PieceIndex(piece),
        offset,
        len,
    }
}

fn ranges(plan: &Plan) -> Vec<(usize, u64, u64)> {
    plan.requests
        .iter()
        .map(|request| {
            (
                request.file_index,
                request.range.start(),
                request.range.end(),
            )
        })
        .collect()
}

#[test]
fn splits_at_file_boundaries_and_fills_the_cap_across_pieces() {
    let meta = v1_layout(&[(21, false), (0, false), (2, true), (5, false)], 8);
    let planner = Planner::new(&meta, NonZeroU32::new(10).unwrap());
    let plan = planner
        .plan_blocks(&[
            block(3, 0, 4),
            block(2, 0, 8),
            block(0, 0, 8),
            block(1, 0, 8),
        ])
        .unwrap();
    assert_eq!(
        ranges(&plan),
        [(0, 0, 9), (0, 10, 19), (0, 20, 20), (3, 0, 4)]
    );
    assert_eq!(plan.requests[0].range().header_value(), "bytes=0-9");
    assert_eq!(
        plan.requests[0].spans(),
        [
            BlockSpan {
                block: block(0, 0, 8),
                offset: 0,
                len: 8
            },
            BlockSpan {
                block: block(1, 0, 8),
                offset: 0,
                len: 2
            },
        ],
    );
    assert_eq!(
        plan.padding,
        [BlockSpan {
            block: block(2, 0, 8),
            offset: 5,
            len: 2
        }]
    );
}

#[test]
fn rejects_bad_blocks_and_keeps_gaps() {
    let meta = v1_layout(&[(14, false), (2, true)], 8);
    let planner = Planner::new(&meta, NonZeroU32::new(10).unwrap());
    for invalid in [
        block(0, 0, 0),
        block(0, 7, 2),
        block(2, 0, 1),
        block(0, u32::MAX, 1),
    ] {
        assert_eq!(
            planner.plan_blocks(&[invalid]),
            Err(PlanError::InvalidBlock(invalid))
        );
    }
    assert_eq!(
        planner.plan_blocks(&[block(0, 0, 4), block(0, 1, 3)]),
        Err(PlanError::OverlappingBlock(block(0, 1, 3))),
    );
    let plan = planner
        .plan_blocks(&[block(0, 2, 1), block(0, 4, 1), block(1, 6, 2)])
        .unwrap();
    assert_eq!(ranges(&plan), [(0, 2, 2), (0, 4, 4)]);
    assert_eq!(
        plan.padding,
        [BlockSpan {
            block: block(1, 6, 2),
            offset: 0,
            len: 2
        }]
    );
}

#[test]
fn v2_and_hybrid_use_piece_aligned_file_offsets() {
    let leaf = |len: i64| {
        B::dict().with(
            "",
            B::dict()
                .with("length", len)
                .with("pieces root", vec![7; 32]),
        )
    };
    let tree = B::dict().with("a", leaf(5)).with("z", leaf(9));
    let v2 = B::dict()
        .with("name", "root")
        .with("piece length", i64::from(BLOCK_SIZE))
        .with("meta version", 2)
        .with("file tree", tree);
    let hybrid = v2.clone().with("pieces", vec![2; 40]).with(
        "files",
        vec![
            v1_file("a", 5, false),
            v1_file("pad", BLOCK_SIZE - 5, true),
            v1_file("z", 9, false),
        ],
    );

    for (info, hybrid) in [(v2, false), (hybrid, true)] {
        let meta = Metainfo::from_info_bytes(&info.to_bytes()).unwrap();
        let planner = Planner::new(&meta, NonZeroU32::new(BLOCK_SIZE).unwrap());
        let first = planner.plan_piece(PieceIndex(0)).unwrap();
        assert_eq!(ranges(&first), [(0, 0, 4)]);
        if hybrid {
            assert_eq!(first.padding[0].offset, 5);
            assert_eq!(first.padding[0].len, BLOCK_SIZE - 5);
        } else {
            assert!(first.padding.is_empty());
            assert_eq!(
                planner.plan_blocks(&[block(0, 5, 1)]),
                Err(PlanError::InvalidBlock(block(0, 5, 1))),
            );
        }
        let second = planner.plan_piece(PieceIndex(1)).unwrap();
        assert_eq!(ranges(&second), [(if hybrid { 2 } else { 1 }, 0, 8)]);
        assert!(second.padding.is_empty());
    }
}

proptest! {
    #[test]
    fn exactly_covers_requested_data_and_pad_bytes(
        files in prop::collection::vec((0u32..24, any::<bool>()), 1..40),
        piece_len in 1u32..64,
        max_request in 1u32..40,
        block_len in 1u32..16,
        selection in any::<u64>(),
    ) {
        let meta = v1_layout(&files, piece_len);
        let planner = Planner::new(&meta, NonZeroU32::new(max_request).unwrap());
        let mut blocks = Vec::new();
        for index in 0..meta.num_pieces() {
            let len = meta.piece_len(PieceIndex(index));
            for offset in (0..len).step_by(block_len as usize) {
                if selection.rotate_right((index + offset) % 64) & 1 != 0 {
                    blocks.push(block(index, offset, (len - offset).min(block_len)));
                }
            }
        }
        let oracle: Vec<_> = files.iter().enumerate().flat_map(|(file, &(len, pad))| {
            (0..u64::from(len)).map(move |offset| (!pad).then_some((file, offset)))
        }).collect();
        let absolute = |block: BlockRef, offset: u32| {
            (u64::from(block.piece.0) * u64::from(piece_len) + u64::from(block.offset + offset)) as usize
        };
        let mut expected = Vec::new();
        for &block in &blocks {
            for offset in 0..block.len {
                let pos = absolute(block, offset);
                expected.push((pos, oracle[pos]));
            }
        }

        blocks.reverse();
        let plan = planner.plan_blocks(&blocks).unwrap();
        let mut actual = Vec::new();
        for request in &plan.requests {
            let file = request.file_index();
            let range = request.range();
            prop_assert!(!files[file].1);
            prop_assert!(range.byte_len() <= max_request);
            prop_assert!(range.end() < u64::from(files[file].0));
            let mut file_offset = range.start();
            for span in request.spans() {
                for offset in span.offset..span.offset + span.len {
                    actual.push((absolute(span.block, offset), Some((file, file_offset))));
                    file_offset += 1;
                }
            }
            prop_assert_eq!(file_offset, range.end() + 1);
        }
        for pair in plan.requests.windows(2) {
            let (left, right) = (&pair[0], &pair[1]);
            if left.file_index() == right.file_index() && left.range().end() + 1 == right.range().start() {
                prop_assert_eq!(left.range().byte_len(), max_request);
            }
        }
        for span in plan.padding {
            for offset in span.offset..span.offset + span.len {
                actual.push((absolute(span.block, offset), None));
            }
        }
        actual.sort_unstable();
        prop_assert_eq!(actual, expected);
    }
}
