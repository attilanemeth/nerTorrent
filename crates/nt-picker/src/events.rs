use nt_core::{BlockRef, PieceIndex};

use crate::{
    BState, Block, BlockArrival, BlockOutcome, HashOutcome, NO_PEER, PState, Parole, PeerKey,
    Picker, Priority, Sources, block_ref,
};

impl Picker {
    /// Record a block without source attribution. Legacy callers can inspect
    /// [`Self::block_requesters`] first to cancel siblings. Use [`Self::on_block_received_from`]
    /// for pieces in parole.
    pub fn on_block_received(&mut self, block: BlockRef) -> BlockOutcome {
        self.receive(None, block).outcome
    }

    /// Record a block from an identified peer, releasing all reservations for an accepted block.
    ///
    /// Call once storage can accept the data and commit only a non-ignored arrival. For an
    /// accepted block, send CANCEL to the peers in [`BlockArrival::cancellations`] using the same
    /// block reference. A late or unsolicited block outside parole can fill a missing block.
    /// During parole only the current owner can supply data.
    pub fn on_block_received_from(&mut self, peer: PeerKey, block: BlockRef) -> BlockArrival {
        if peer.0 == NO_PEER {
            return BlockArrival::IGNORED;
        }
        self.receive(Some(peer), block)
    }

    fn receive(&mut self, peer: Option<PeerKey>, block: BlockRef) -> BlockArrival {
        let p = block.piece.0;
        let Some(&info) = self.info.get(p as usize) else {
            return BlockArrival::IGNORED;
        };
        if matches!(info.state, PState::Hashing | PState::Have) {
            return BlockArrival::IGNORED;
        }
        let Some(index) = Self::block_index(block, info.len) else {
            return BlockArrival::IGNORED;
        };
        let trial = self.parole.get(&block.piece);
        if trial.is_some_and(|trial| peer.is_none() || trial.owner != peer) {
            return BlockArrival::IGNORED;
        }
        let slot = if info.state == PState::Open {
            self.ensure_partial(p);
            self.info[p as usize].slot
        } else {
            info.slot
        };
        let part = &mut self.partials[info.priority.index()][slot as usize];
        let state = &mut part.blocks[index];
        match state.state {
            BState::Received => return BlockArrival::IGNORED,
            BState::None => part.none_count -= 1,
            BState::Requested => {
                if let Some(speculation) = self.endgame.speculation_mut() {
                    speculation.forget_block(block);
                }
            }
        }
        let previous = std::mem::replace(
            state,
            Block {
                state: BState::Received,
                has_primary: false,
                peers: [peer.map_or(NO_PEER, |peer| peer.0), NO_PEER],
            },
        );
        let mut extra = part.overflow.remove(&index).unwrap_or_default();
        for requester in previous.duplicates().chain(extra.iter().copied()) {
            self.endgame.release(requester);
        }
        let inline = previous
            .requesters()
            .map(|requester| requester.filter(|&p| Some(p) != peer));
        extra.retain(|&p| Some(p) != peer);

        part.received += 1;
        let outcome = if part.received as usize == part.blocks.len() {
            if let Some(sources) = Sources::from_blocks(&part.blocks) {
                self.hash_sources.insert(block.piece, sources);
            }
            self.unlist(p);
            self.remove_partial(p);
            self.info[p as usize].state = PState::Hashing;
            self.hashing += 1;
            BlockOutcome::PieceComplete(block.piece)
        } else {
            if part.none_count == 0 && self.info[p as usize].state == PState::Partial {
                self.info[p as usize].state = PState::Saturated;
                self.unlist(p);
            }
            BlockOutcome::Accepted
        };
        BlockArrival {
            outcome,
            inline,
            extra,
        }
    }

    /// A single request was dropped (timeout, reject, cancel): the block becomes pickable again
    /// once no peer holds a request for it. A parole retry retains its owner while it has data
    /// or pending requests. An empty retry is abandoned and offered to other peers first.
    pub fn abort_request(&mut self, peer: PeerKey, block: BlockRef) {
        if peer.0 == NO_PEER {
            return;
        }
        let Some(info) = self.info.get(block.piece.get()) else {
            return;
        };
        let Some(index) = Self::block_index(block, info.len) else {
            return;
        };
        if let Some(part) = self.partials[info.priority.index()].get_mut(info.slot as usize)
            && let Some(duplicate) = part.remove_request(index, peer)
        {
            if let Some(speculation) = self.endgame.speculation_mut() {
                speculation.forget_request(block, peer, duplicate);
            }
            if duplicate {
                self.endgame.release(peer);
            }
            if part.blocks[index].state == BState::None {
                self.after_free(block.piece.0);
            }
        }
    }

    /// A peer disconnected: free its outstanding requests. Call
    /// [`Self::abort_peer_with_parole`] when using source attribution.
    pub fn abort_peer(&mut self, peer: PeerKey) {
        let _ = self.abort_peer_with_parole(peer);
    }

    /// A peer disconnected: free its outstanding requests and reopen its incomplete trials.
    /// Discard the stored blocks of every returned piece before retrying it. Fully received
    /// pieces still await their hash result and retain their source attribution.
    #[must_use]
    pub fn abort_peer_with_parole(&mut self, peer: PeerKey) -> Vec<PieceIndex> {
        if peer.0 == NO_PEER {
            return Vec::new();
        }
        self.clear_peer_speed(peer);
        self.endgame.remove_peer(peer);
        if let Some(speculation) = self.endgame.speculation_mut() {
            speculation.forget_peer(peer);
        }
        let mut restarted = Vec::new();
        let mut touched = std::mem::take(&mut self.scratch);
        touched.clear();
        for part in self.partials.iter_mut().flatten() {
            let piece = PieceIndex(part.piece);
            if self
                .parole
                .get(&piece)
                .is_some_and(|trial| trial.owner == Some(peer))
            {
                restarted.push(piece);
                continue;
            }
            let none = part.none_count;
            for index in 0..part.blocks.len() {
                part.remove_request(index, peer);
            }
            if none != part.none_count {
                touched.push(part.piece);
            }
        }
        for &p in &touched {
            self.after_free(p);
        }
        for &piece in &restarted {
            self.reopen(piece.0);
        }
        touched.clear();
        self.scratch = touched;
        restarted
    }

    /// Abandon an incomplete parole retry, for example if its owner stalls. Returns the
    /// outstanding blocks to cancel to `peer` and reopens the piece for another trial.
    /// Discard all previously stored blocks of the piece before requesting it again. While
    /// another registered peer has the piece, the abandoned owner must wait for it to take a turn.
    /// Returns `None` when this peer has no incomplete trial for the piece.
    #[must_use]
    pub fn abort_parole_attempt(
        &mut self,
        piece: PieceIndex,
        peer: PeerKey,
    ) -> Option<Vec<BlockRef>> {
        let trial = self.parole.get(&piece)?;
        if trial.owner != Some(peer) {
            return None;
        }
        let part = self.partial(&self.info[piece.get()])?;
        let len = self.piece_len(piece.0);
        let cancel = part
            .blocks
            .iter()
            .enumerate()
            .filter(|(_, block)| block.state == BState::Requested)
            .map(|(index, _)| block_ref(piece, len, index))
            .collect();
        self.reopen(piece.0);
        Some(cancel)
    }

    /// Contributors to the initial mixed-source hash failure, while a piece is in parole.
    #[must_use]
    pub fn parole_suspects(&self, piece: PieceIndex) -> Option<&[PeerKey]> {
        self.parole
            .get(&piece)
            .map(|trial| trial.suspects.as_slice())
    }

    /// Apply the result without attributing failures to peers. A failure resets the piece,
    /// including any active parole investigation. This path also handles storage failures.
    /// Ignored if the piece is not awaiting a hash result.
    pub fn on_hash_result(&mut self, piece: PieceIndex, ok: bool) {
        if self.finish_hash(piece, ok) {
            self.hash_sources.remove(&piece);
            self.parole.remove(&piece);
        }
    }

    /// Apply an actual piece hash result and report the evidence for the session. Only call
    /// this after a complete piece was received. For a proven culprit, the session should
    /// stop scheduling the peer and ban it before the next retry.
    pub fn on_hash_result_with_attribution(&mut self, piece: PieceIndex, ok: bool) -> HashOutcome {
        if !self.finish_hash(piece, ok) {
            return HashOutcome::Ignored;
        }
        let sources = self.hash_sources.remove(&piece);
        if ok {
            return match self.parole.remove(&piece) {
                Some(trial) => HashOutcome::Suspicious(trial.suspects),
                None => HashOutcome::Verified,
            };
        }
        match sources {
            Some(Sources::Mixed(sources)) => {
                self.parole
                    .insert(piece, Parole::new(sources.into_suspects()));
                HashOutcome::ParoleStarted
            }
            Some(Sources::Single(peer)) => {
                if let Some(trial) = self.parole.get_mut(&piece) {
                    trial.last_guilty = Some(peer);
                }
                HashOutcome::Guilty(peer)
            }
            None => HashOutcome::Retry,
        }
    }

    fn finish_hash(&mut self, piece: PieceIndex, ok: bool) -> bool {
        let Some(info) = self.info.get_mut(piece.get()) else {
            return false;
        };
        if info.state != PState::Hashing {
            return false;
        }
        self.hashing -= 1;
        if ok {
            info.state = PState::Have;
            let priority = info.priority;
            self.mark_verified(piece, priority);
        } else {
            let failures = self.hash_failures.entry(piece.0).or_default();
            *failures = failures.saturating_add(1);
            self.reopen(piece.0);
        }
        true
    }

    /// Marks a piece as already verified (resume data / recheck result).
    pub fn set_have(&mut self, piece: PieceIndex) {
        let Some(info) = self.info.get(piece.get()) else {
            return;
        };
        if info.state == PState::Have {
            return;
        }
        let priority = info.priority;
        self.clear_piece_attempt(piece);
        self.info[piece.get()].state = PState::Have;
        self.mark_verified(piece, priority);
    }

    /// Forget verified data and partial blocks for a piece whose backing storage changed.
    /// Call after draining work for the piece. Storage invalidation carries no peer verdict.
    pub fn invalidate_piece(&mut self, piece: PieceIndex) {
        let Some(info) = self.info.get(piece.get()) else {
            return;
        };
        if info.state == PState::Open && !self.parole.contains_key(&piece) {
            return;
        }
        if self.we_have.clear(piece.0) && info.priority != Priority::Skip {
            self.remaining += 1;
            self.remaining_bytes += u64::from(info.len);
            if info.raw != 0 {
                self.offered_bytes += u64::from(info.len);
            }
        }
        self.clear_piece_attempt(piece);
        self.info[piece.get()].state = PState::Open;
        self.relist(piece.0);
    }

    fn clear_piece_attempt(&mut self, piece: PieceIndex) {
        let info = &self.info[piece.get()];
        if info.state == PState::Hashing {
            self.hashing -= 1;
        }
        if let Some(part) = self.partials[info.priority.index()].get(info.slot as usize) {
            if let Some(speculation) = self.endgame.speculation_mut() {
                speculation.forget_piece(piece);
            }
            for peer in part
                .blocks
                .iter()
                .flat_map(Block::duplicates)
                .chain(part.overflow.values().flatten().copied())
            {
                self.endgame.release(peer);
            }
        }
        self.hash_sources.remove(&piece);
        self.parole.remove(&piece);
        self.unlist(piece.0);
        self.remove_partial(piece.0);
    }

    fn mark_verified(&mut self, piece: PieceIndex, priority: Priority) {
        if priority != Priority::Skip {
            self.remaining -= 1;
            let info = &self.info[piece.get()];
            self.remaining_bytes -= u64::from(info.len);
            if info.raw != 0 {
                self.offered_bytes -= u64::from(info.len);
            }
        }
        self.we_have.set(piece.0);
    }
}
