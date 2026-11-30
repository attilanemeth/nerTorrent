use std::collections::HashMap;
use std::num::NonZeroUsize;

use crate::speculation::Speculation;
use crate::{BlockOutcome, PeerKey};

/// Limits applied to duplicate reservations made by the regular picker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EndgameLimits {
    /// Total concurrent requesters of one block, including its original requester.
    /// Use one to disable duplicates.
    pub max_requesters_per_block: NonZeroUsize,
    /// Outstanding duplicate reservations per peer across the torrent. Zero disables duplicates.
    /// A duplicate still counts if the original request is released first.
    pub max_duplicates_per_peer: usize,
}

impl Default for EndgameLimits {
    fn default() -> Self {
        Self {
            max_requesters_per_block: NonZeroUsize::new(2).expect("nonzero constant"),
            max_duplicates_per_peer: 16,
        }
    }
}

/// A received block's disposition and the peers whose requests should be cancelled.
#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub struct BlockArrival {
    pub outcome: BlockOutcome,
    pub(crate) inline: [Option<PeerKey>; 2],
    pub(crate) extra: Vec<PeerKey>,
}

impl BlockArrival {
    pub(crate) const IGNORED: Self = Self {
        outcome: BlockOutcome::Ignored,
        inline: [None; 2],
        extra: Vec::new(),
    };

    /// Peers to which the caller should send CANCEL for this block.
    pub fn cancellations(&self) -> impl Iterator<Item = PeerKey> + '_ {
        self.inline
            .into_iter()
            .flatten()
            .chain(self.extra.iter().copied())
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Endgame(Mode);

#[derive(Clone, Debug)]
enum Mode {
    Regular(Regular),
    // Keep the opt-in timing data behind the existing endgame state, leaving the regular
    // picker's layout and block allocations intact.
    Speculative(Box<Tracked>),
}

#[derive(Clone, Debug)]
struct Regular {
    limits: EndgameLimits,
    peers: Peers,
}

#[derive(Clone, Debug)]
struct Tracked {
    regular: Regular,
    speculation: Speculation,
}

/// A single peer can fill the duplication budget in a small endgame. Keep that case inline;
/// allocate a table when another peer also has reservations or a snubbed status.
#[derive(Clone, Debug)]
enum Peers {
    Inline(Option<(PeerKey, PeerState)>),
    Multiple(HashMap<PeerKey, PeerState>),
}

#[derive(Clone, Copy, Debug, Default)]
struct PeerState {
    duplicates: usize,
    snubbed: bool,
}

impl Endgame {
    pub(crate) fn new(limits: EndgameLimits) -> Self {
        Self(Mode::Regular(Regular {
            limits,
            peers: Peers::Inline(None),
        }))
    }

    fn regular(&self) -> &Regular {
        match &self.0 {
            Mode::Regular(regular) => regular,
            Mode::Speculative(tracked) => &tracked.regular,
        }
    }

    fn regular_mut(&mut self) -> &mut Regular {
        match &mut self.0 {
            Mode::Regular(regular) => regular,
            Mode::Speculative(tracked) => &mut tracked.regular,
        }
    }

    pub(crate) fn limits(&self) -> EndgameLimits {
        self.regular().limits
    }

    pub(crate) fn available(&self, peer: PeerKey) -> usize {
        let regular = self.regular();
        let state = regular.peers.get(peer);
        if state.snubbed {
            0
        } else {
            regular.limits.max_duplicates_per_peer - state.duplicates
        }
    }

    pub(crate) fn duplicates(&self, peer: PeerKey) -> usize {
        self.regular().peers.get(peer).duplicates
    }

    pub(crate) fn is_snubbed(&self, peer: PeerKey) -> bool {
        self.regular().peers.get(peer).snubbed
    }

    pub(crate) fn speculation(&self) -> Option<&Speculation> {
        match &self.0 {
            Mode::Speculative(tracked) => Some(&tracked.speculation),
            Mode::Regular(_) => None,
        }
    }

    pub(crate) fn speculation_mut(&mut self) -> Option<&mut Speculation> {
        match &mut self.0 {
            Mode::Speculative(tracked) => Some(&mut tracked.speculation),
            Mode::Regular(_) => None,
        }
    }

    pub(crate) fn track_requests(&mut self) -> &mut Speculation {
        if let Mode::Regular(regular) = &mut self.0 {
            let regular = Regular {
                limits: regular.limits,
                peers: std::mem::replace(&mut regular.peers, Peers::Inline(None)),
            };
            self.0 = Mode::Speculative(Box::new(Tracked {
                regular,
                speculation: Speculation::default(),
            }));
        }
        self.speculation_mut().expect("tracking is initialized")
    }

    pub(crate) fn add(&mut self, peer: PeerKey, count: usize) {
        if count != 0 {
            let peers = &mut self.regular_mut().peers;
            let mut state = peers.get(peer);
            state.duplicates += count;
            peers.set(peer, state);
        }
    }

    pub(crate) fn release(&mut self, peer: PeerKey) {
        let peers = &mut self.regular_mut().peers;
        let mut state = peers.get(peer);
        state.duplicates -= 1;
        peers.set(peer, state);
    }

    pub(crate) fn set_snubbed(&mut self, peer: PeerKey, snubbed: bool) {
        let peers = &mut self.regular_mut().peers;
        let mut state = peers.get(peer);
        state.snubbed = snubbed;
        peers.set(peer, state);
    }

    pub(crate) fn remove_peer(&mut self, peer: PeerKey) {
        self.regular_mut().peers.set(peer, PeerState::default());
    }

    pub(crate) fn matches(&self, duplicates: &HashMap<PeerKey, usize>) -> bool {
        let regular = self.regular();
        let matches = |(peer, state): (PeerKey, PeerState)| {
            state.duplicates == duplicates.get(&peer).copied().unwrap_or(0)
                && state.duplicates <= regular.limits.max_duplicates_per_peer
                && (state.snubbed || state.duplicates != 0)
        };
        let stored_counts_match = match &regular.peers {
            Peers::Inline(slot) => slot.is_none_or(matches),
            Peers::Multiple(peers) => peers.iter().all(|(&peer, &state)| matches((peer, state))),
        };
        stored_counts_match
            && duplicates
                .iter()
                .all(|(&peer, &count)| self.duplicates(peer) == count)
    }
}

impl Peers {
    fn get(&self, peer: PeerKey) -> PeerState {
        match self {
            Self::Inline(Some((key, state))) if *key == peer => *state,
            Self::Multiple(peers) => peers.get(&peer).copied().unwrap_or_default(),
            Self::Inline(_) => PeerState::default(),
        }
    }

    fn set(&mut self, peer: PeerKey, state: PeerState) {
        let inactive = !state.snubbed && state.duplicates == 0;
        match self {
            Self::Inline(slot) => {
                if inactive {
                    if slot.is_some_and(|(key, _)| key == peer) {
                        *slot = None;
                    }
                } else if let Some((key, previous)) = *slot
                    && key != peer
                {
                    *self = Self::Multiple(HashMap::from([(key, previous), (peer, state)]));
                } else {
                    *slot = Some((peer, state));
                }
            }
            Self::Multiple(peers) => {
                if inactive {
                    peers.remove(&peer);
                } else {
                    peers.insert(peer, state);
                }
            }
        }
    }
}
