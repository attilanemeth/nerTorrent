use std::collections::HashSet;

use crate::{Block, PeerKey};

/// Attribution produced by a completed piece hash.
#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub enum HashOutcome {
    /// There was no complete piece awaiting a hash result.
    Ignored,
    /// The piece passed verification.
    Verified,
    /// The piece failed and is pickable again. Attribution was unavailable.
    Retry,
    /// The piece failed with several known contributors. Each retry is isolated to one peer.
    ParoleStarted,
    /// An isolated retry passed. These are the original contributors to the failed piece.
    /// This is circumstantial evidence and cannot identify a guilty peer by itself.
    Suspicious(Vec<PeerKey>),
    /// The piece failed with this peer as its only source. The session can ban it.
    Guilty(PeerKey),
}

#[derive(Clone, Debug)]
pub(crate) enum Sources {
    Single(PeerKey),
    Mixed(MixedSources),
}

/// Keep two contributors inline. Larger sets grow with the number of contributors.
#[derive(Clone, Debug)]
pub(crate) enum MixedSources {
    Pair([PeerKey; 2]),
    Many(HashSet<PeerKey>),
}

impl Sources {
    pub(crate) fn from_blocks(blocks: &[Block]) -> Option<Self> {
        let mut peers = blocks.iter().map(Block::source);
        let first = peers.next()??;
        for peer in peers.by_ref() {
            let peer = peer?;
            if peer != first {
                return MixedSources::from_remaining([first, peer], peers).map(Self::Mixed);
            }
        }
        Some(Self::Single(first))
    }
}

impl MixedSources {
    fn from_remaining(
        pair: [PeerKey; 2],
        mut peers: impl Iterator<Item = Option<PeerKey>>,
    ) -> Option<Self> {
        for peer in peers.by_ref() {
            let peer = peer?;
            if !pair.contains(&peer) {
                let mut sources = HashSet::from([pair[0], pair[1], peer]);
                for peer in peers {
                    sources.insert(peer?);
                }
                return Some(Self::Many(sources));
            }
        }
        Some(Self::Pair(pair))
    }

    /// Materialize the sorted suspect list only when the hash fails.
    pub(crate) fn into_suspects(self) -> Vec<PeerKey> {
        let mut suspects = match self {
            Self::Pair(pair) => pair.to_vec(),
            Self::Many(peers) => peers.into_iter().collect(),
        };
        suspects.sort_unstable();
        suspects
    }
}

/// The original contributors and the state of the isolated retry. The list is bounded by the
/// piece's block count. Guilty peers are reported synchronously, for the caller to ban.
#[derive(Clone, Debug)]
pub(crate) struct Parole {
    pub(crate) suspects: Vec<PeerKey>,
    pub(crate) owner: Option<PeerKey>,
    pub(crate) last_guilty: Option<PeerKey>,
    pub(crate) last_abandoned: Option<PeerKey>,
}

impl Parole {
    pub(crate) fn new(suspects: Vec<PeerKey>) -> Self {
        Self {
            suspects,
            owner: None,
            last_guilty: None,
            last_abandoned: None,
        }
    }

    pub(crate) fn allows(&self, peer: PeerKey, availability: u32) -> bool {
        self.owner.is_none_or(|owner| owner == peer)
            && self.last_guilty != Some(peer)
            && (self.last_abandoned != Some(peer) || availability <= 1)
    }
}
