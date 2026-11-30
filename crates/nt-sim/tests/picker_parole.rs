//! Exercise source attribution over deterministic virtual links.

use std::time::Duration;

use nt_core::{BLOCK_SIZE, Bitfield, BlockRef, PieceIndex};
use nt_picker::{BlockOutcome, HashOutcome, PeerKey, Picker};
use nt_sim::{EventQueue, LinkConfig, NodeId, SimNetwork};

const PIECE: PieceIndex = PieceIndex(0);
const BLOCKS: usize = 4;
const LEECHER: NodeId = NodeId(0);
const HONEST: NodeId = NodeId(1);
const CORRUPT: NodeId = NodeId(2);
const OTHER: NodeId = NodeId(3);

#[derive(Debug)]
struct Swarm {
    picker: Picker,
    full: Bitfield,
    network: SimNetwork,
    arrivals: EventQueue<(NodeId, BlockRef, Vec<u8>)>,
}

impl Swarm {
    fn new() -> Self {
        let piece_len = BLOCKS as u32 * BLOCK_SIZE;
        let mut picker = Picker::new(1, piece_len, u64::from(piece_len));
        for _ in 0..3 {
            picker.peer_has_all();
        }
        let mut network = SimNetwork::new(6, LinkConfig::default());
        network.set_link(
            CORRUPT,
            LEECHER,
            LinkConfig {
                latency: Duration::from_millis(8),
                ..LinkConfig::default()
            },
        );
        Self {
            picker,
            full: Bitfield::full(1),
            network,
            arrivals: EventQueue::new(),
        }
    }

    fn request(&mut self, peer: NodeId, max_blocks: usize) -> usize {
        let mut picked = Vec::new();
        self.picker
            .pick(PeerKey(peer.0), &self.full, max_blocks, &mut picked);
        let count = picked.len();
        for block in picked {
            let mut bytes = vec![block.block_index() as u8; block.len as usize];
            if peer == CORRUPT {
                bytes[0] ^= 1;
            }
            let delivery = self
                .network
                .send(self.arrivals.now(), peer, LEECHER, bytes.len())
                .expect("lossless virtual link");
            self.arrivals.schedule(delivery.at, (peer, block, bytes));
        }
        count
    }

    fn verify(&mut self) -> HashOutcome {
        let mut blocks = std::array::from_fn::<_, BLOCKS, _>(|_| Vec::new());
        let mut complete = false;
        while let Some((_, (peer, block, bytes))) = self.arrivals.pop() {
            let arrival = self.picker.on_block_received_from(PeerKey(peer.0), block);
            assert_eq!(arrival.cancellations().count(), 0);
            match arrival.outcome {
                BlockOutcome::Ignored => continue,
                BlockOutcome::Accepted => {}
                BlockOutcome::PieceComplete(PIECE) => complete = true,
                BlockOutcome::PieceComplete(other) => panic!("unexpected piece {other:?}"),
            }
            blocks[block.block_index() as usize] = bytes;
        }
        assert!(complete);
        let valid = blocks.iter().enumerate().all(|(index, bytes)| {
            bytes.len() == BLOCK_SIZE as usize && bytes.iter().all(|&byte| byte == index as u8)
        });
        let outcome = self.picker.on_hash_result_with_attribution(PIECE, valid);
        assert_eq!(self.picker.check_invariants(), Ok(()));
        outcome
    }
}

#[test]
fn isolates_a_corrupt_peer_after_a_mixed_download() {
    let mut swarm = Swarm::new();
    assert_eq!(swarm.request(HONEST, 2), 2);
    assert_eq!(swarm.request(CORRUPT, 2), 2);
    assert_eq!(swarm.verify(), HashOutcome::ParoleStarted);

    assert_eq!(swarm.request(CORRUPT, 1), 1);
    assert_eq!(swarm.request(HONEST, BLOCKS), 0);
    assert_eq!(swarm.request(CORRUPT, BLOCKS), 3);
    assert_eq!(swarm.request(OTHER, BLOCKS), 0);
    assert_eq!(swarm.verify(), HashOutcome::Guilty(PeerKey(CORRUPT.0)));
    swarm.picker.peer_lost_all();
    assert!(
        swarm
            .picker
            .abort_peer_with_parole(PeerKey(CORRUPT.0))
            .is_empty()
    );

    assert_eq!(swarm.request(OTHER, BLOCKS), BLOCKS);
    assert_eq!(
        swarm.verify(),
        HashOutcome::Suspicious(vec![PeerKey(HONEST.0), PeerKey(CORRUPT.0)])
    );
    assert!(swarm.picker.is_complete());
}
