use nt_core::{BLOCK_SIZE, Bitfield, PieceIndex};

use crate::{BlockOutcome, PeerKey, Picker, Priority};

// Recorded before adding affinity from the picker at a440665 with RNG seed 7.
// Each digest includes the request count and every (piece, offset, length) per call.
pub(super) const TRANSCRIPTS: [u64; 16] = [
    0x7175_71f6_b563_76f4,
    0xdf3c_c9da_564e_03d9,
    0x92e1_1769_5f34_e21c,
    0xc97b_120f_1878_9b97,
    0x202a_36fe_5647_dabf,
    0x6fe6_dbe1_49e8_c0fc,
    0x4783_2b15_0d1d_d03a,
    0xe37b_b895_86a0_1875,
    0x37ff_f67e_2a9d_286f,
    0x1b1f_fb41_5edf_944c,
    0x85e9_1133_0f7a_b265,
    0x0be3_8fb5_db57_37f6,
    0xd64e_23b2_bbba_823e,
    0x5485_4354_c975_303c,
    0x0dff_4ce9_64d3_66c8,
    0x09d2_96ed_3591_9c63,
];

pub(super) fn legacy_pick_transcript(case: u32) -> u64 {
    const PIECES: u32 = 24;
    const PIECE_LEN: u32 = BLOCK_SIZE * 4;
    let mut picker = Picker::with_seed(PIECES, PIECE_LEN, u64::from(PIECES * PIECE_LEN - 101), 7);
    let bitfields = std::array::from_fn::<_, 3, _>(|peer| {
        let mut bitfield = Bitfield::new(PIECES);
        for piece in 0..PIECES {
            let piece_available = match peer {
                0 => true,
                1 => !(piece + case).is_multiple_of(3),
                _ => (piece + case) % 5 < 2,
            };
            if piece_available {
                bitfield.set(piece);
            }
        }
        bitfield
    });
    let full = &bitfields[0];
    for bitfield in &bitfields {
        picker.add_peer_bitfield(bitfield);
    }
    if case & 1 != 0 {
        for piece in 0..4 {
            picker.set_have(PieceIndex(piece));
        }
    }
    if case & 2 != 0 {
        let priorities: Vec<_> = (0..PIECES)
            .map(|piece| match (piece + case) % 7 {
                0 => Priority::High,
                1 => Priority::Low,
                2 => Priority::Skip,
                _ => Priority::Normal,
            })
            .collect();
        assert!(picker.set_priorities(PieceIndex(0), &priorities));
    }
    picker.set_sequential(case & 4 != 0);

    let mut digest = 0xcbf2_9ce4_8422_2325u64;
    let mut mix = |value| digest = (digest ^ u64::from(value)).wrapping_mul(0x0100_0000_01b3);
    let mut out = Vec::new();
    for round in 0..18 {
        let peer = (round + case) % 3;
        picker.pick(
            PeerKey(peer),
            &bitfields[peer as usize],
            1 + ((round + case) % 5) as usize,
            &mut out,
        );
        mix(out.len() as u32);
        for (index, block) in out.drain(..).enumerate() {
            mix(block.piece.0);
            mix(block.offset);
            mix(block.len);
            match (round + index as u32 + case) % 4 {
                0 => picker.abort_request(PeerKey(peer), block),
                1 | 2 => {
                    if let BlockOutcome::PieceComplete(piece) =
                        picker.on_block_received_from(PeerKey(peer), block).outcome
                    {
                        picker.on_hash_result(piece, true);
                    }
                }
                _ => {}
            }
        }
    }
    for peer in [PeerKey(0), PeerKey(3)] {
        picker.pick(peer, full, (PIECES * 4) as usize, &mut out);
        mix(out.len() as u32);
        for block in out.drain(..) {
            mix(block.piece.0);
            mix(block.offset);
            mix(block.len);
        }
        assert!(picker.is_endgame());
    }
    digest
}
