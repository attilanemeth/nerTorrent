use std::collections::VecDeque;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use nt_core::{BLOCK_SIZE, Bitfield, BlockRef, PieceIndex};
use nt_picker::{BlockOutcome, PeerKey, Picker};
use nt_wire::{Decoder, Message, PIECE_HEADER_LEN, encode, encode_piece_header};

use crate::data::{checksum, fill};
use crate::{LinkConfig, NodeId, SimInstant, SimNetwork};

use super::{BLOCK_BYTES, Ban, BanReason, LAST_TICK, PIECES, QueueUsage, TICK, TorrentReport};

const CLIENT: NodeId = NodeId(0);
const HOSTILE: usize = 0;
const FAST_RATE: u64 = 1024 * 1024;
const SLOW_RATE: u64 = 5 * 1024;
const FRAME_BYTES: usize = BLOCK_BYTES + PIECE_HEADER_LEN;
const RECEIVE_LIMIT: usize = 4 * FRAME_BYTES;
const DISK_LIMIT: usize = 2 * FRAME_BYTES;
const UPLOAD_LIMIT: usize = 4 * BLOCK_BYTES;
const FRAME_DEADLINE: Duration = Duration::from_secs(1);

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Seed,
    Leecher,
    Hostile(BanReason),
}

struct Peer {
    pieces: Bitfield,
    role: Role,
    slow: bool,
    connected: bool,
    banned: bool,
    transfer: Option<Transfer>,
}

struct Transfer {
    block: Option<BlockRef>,
    first_at: SimInstant,
    first_len: usize,
    rest_at: SimInstant,
    frame: BytesMut,
}

enum FrameStatus {
    Pending,
    Ready,
    Expired,
}

impl Transfer {
    fn status(&self, decoder: &Decoder, now: SimInstant) -> FrameStatus {
        if now < self.first_at {
            return FrameStatus::Pending;
        }
        let first = &self.frame[..self.first_len];
        // Allow one second from the first fragment, plus time to serialize the
        // announced remainder at the slow link rate. Later fragments cannot extend it.
        let remaining = if first.len() >= 4 {
            decoder.bytes_needed(first).min(BLOCK_BYTES)
        } else {
            0
        };
        let assembly_time = Duration::from_nanos(remaining as u64 * 1_000_000_000 / SLOW_RATE);
        let deadline = self.first_at + (FRAME_DEADLINE + assembly_time);
        let (arrived_at, arrived) = if now >= self.rest_at {
            (self.rest_at, &self.frame[..])
        } else {
            (self.first_at, first)
        };
        if arrived_at <= deadline && decoder.bytes_needed(arrived) == 0 {
            FrameStatus::Ready
        } else if now >= deadline {
            FrameStatus::Expired
        } else {
            FrameStatus::Pending
        }
    }
}

struct DiskJob {
    piece: PieceIndex,
    peer: usize,
    payload: Bytes,
}

struct UploadJob {
    peer: usize,
    request: BlockRef,
}

pub(super) struct Torrent {
    id: usize,
    seed: u64,
    hostile: Option<BanReason>,
    peers: Vec<Peer>,
    next_peer: usize,
    picker: Picker,
    network: SimNetwork,
    decoder: Decoder,
    expected: Vec<u64>,
    picks: Vec<BlockRef>,
    disk: VecDeque<DiskJob>,
    uploads: VecDeque<UploadJob>,
    report: TorrentReport,
}

impl Torrent {
    pub(super) fn new(id: usize, count: usize, hostile: Option<BanReason>, seed: u64) -> Self {
        let mut picker = Picker::with_seed(
            PIECES,
            BLOCK_SIZE,
            u64::from(PIECES) * u64::from(BLOCK_SIZE),
            seed,
        );
        let fast_link = LinkConfig {
            bytes_per_sec: FAST_RATE,
            ..LinkConfig::default()
        };
        let mut network = SimNetwork::new(seed, fast_link);
        let slow_link = LinkConfig {
            bytes_per_sec: SLOW_RATE,
            ..fast_link
        };
        let peers: Vec<_> = (0..count)
            .map(|i| {
                let slow = i % 10 == 1;
                let role = match hostile {
                    Some(reason) if i == HOSTILE => Role::Hostile(reason),
                    _ if i % 2 == 0 || slow => Role::Seed,
                    _ => Role::Leecher,
                };
                let mut pieces = Bitfield::new(PIECES);
                match role {
                    Role::Seed | Role::Hostile(BanReason::CorruptPiece) => {
                        pieces = Bitfield::full(PIECES);
                    }
                    Role::Leecher => {
                        for piece in 0..PIECES {
                            if (piece as usize + i / 2) % 4 < 2 {
                                pieces.set(piece);
                            }
                        }
                    }
                    Role::Hostile(_) => {}
                }
                if slow {
                    network.set_link(node(i), CLIENT, slow_link);
                }
                picker.add_peer_bitfield(&pieces);
                Peer {
                    pieces,
                    role,
                    slow,
                    connected: true,
                    banned: false,
                    transfer: None,
                }
            })
            .collect();
        let peak_peers = picker.peer_count() as usize;
        let slow_peers = peers.iter().filter(|peer| peer.slow).count();
        let mut block = vec![0; BLOCK_BYTES];
        let expected = (0..PIECES)
            .map(|piece| {
                fill(seed, piece, 0, &mut block);
                checksum(&block)
            })
            .collect();
        Self {
            id,
            seed,
            hostile,
            next_peer: 0,
            picker,
            network,
            decoder: Decoder::for_pieces(PIECES).with_max_block_len(BLOCK_BYTES),
            expected,
            peers,
            picks: Vec::with_capacity(1),
            disk: VecDeque::new(),
            uploads: VecDeque::new(),
            report: TorrentReport {
                completed_at: None,
                verified_pieces: Vec::with_capacity(LAST_TICK as usize + 1),
                peak_peers,
                slow_peers,
                slow_blocks: 0,
                leecher_blocks: 0,
                uploads_serviced: 0,
                disconnects: 0,
                reconnects: 0,
                aborted_by_churn: 0,
                disk_backpressure_ticks: 0,
                receive_queue: QueueUsage::new(RECEIVE_LIMIT),
                disk_queue: QueueUsage::new(DISK_LIMIT),
                upload_queue: QueueUsage::new(UPLOAD_LIMIT),
                bans: Vec::new(),
                invariants: Ok(()),
            },
        }
    }

    pub(super) fn poll(&mut self, now: SimInstant, tick: u32) {
        if self.is_complete() {
            return;
        }
        self.churn(tick);
        self.poll_hostile(now, tick);
        self.receive(now);
        if tick.is_multiple_of(10) {
            self.offer_uploads();
        }
        for _ in 0..2 {
            let Some(UploadJob { peer, request }) = self.uploads.pop_front() else {
                break;
            };
            self.report.upload_queue.release(request.len as usize);
            let recipient = &mut self.peers[peer];
            if recipient.connected && recipient.pieces.set(request.piece.0) {
                self.picker.peer_has(request.piece);
                self.report.uploads_serviced += 1;
            }
        }
    }

    fn churn(&mut self, tick: u32) {
        let phase = tick % 10;
        if tick < 10 || !matches!(phase, 0 | 2) {
            return;
        }
        // Rotate one of five groups each second and reconnect it after 200 ms.
        // Mix both peer roles and link speeds within each group.
        let group = (tick as usize / 10 + self.id) % 5;
        for i in 0..self.peers.len() {
            if self.peers[i].banned
                || matches!(self.peers[i].role, Role::Hostile(_))
                || (i / 5 + i) % 5 != group
            {
                continue;
            }
            if phase == 0 {
                self.report.aborted_by_churn += u32::from(self.disconnect(i));
                self.report.disconnects += 1;
            } else {
                self.peers[i].connected = true;
                self.picker.add_peer_bitfield(&self.peers[i].pieces);
                self.report.reconnects += 1;
            }
        }
    }

    fn disconnect(&mut self, i: usize) -> bool {
        let peer = &mut self.peers[i];
        peer.connected = false;
        self.picker.remove_peer_bitfield(&peer.pieces);
        self.picker.abort_peer(key(i));
        let transfer = peer.transfer.take();
        if let Some(transfer) = &transfer {
            self.report.receive_queue.release(transfer.frame.len());
        }
        transfer.is_some()
    }

    fn ban(&mut self, peer: usize, reason: BanReason, now: SimInstant) {
        if self.peers[peer].banned {
            return;
        }
        self.peers[peer].banned = true;
        if self.peers[peer].connected {
            self.disconnect(peer);
        }
        self.report.bans.push(Ban {
            peer,
            reason,
            at: now.duration_since(SimInstant::ZERO),
        });
        let usage = &mut self.report.upload_queue;
        self.uploads.retain(|job| {
            if job.peer == peer {
                usage.release(job.request.len as usize);
                return false;
            }
            true
        });
    }

    fn poll_hostile(&mut self, now: SimInstant, tick: u32) {
        if self.peers[HOSTILE].banned {
            return;
        }
        match self.hostile {
            Some(BanReason::InvalidMessage) if tick == 0 => {
                let mut frame = BytesMut::new();
                encode(&Message::Bitfield(Bytes::new()), &mut frame);
                self.queue_transfer(
                    HOSTILE,
                    Transfer {
                        block: None,
                        first_at: now,
                        first_len: frame.len(),
                        rest_at: now,
                        frame,
                    },
                );
            }
            Some(BanReason::FrameTimeout) if tick == 0 => {
                // The second byte still leaves the length prefix incomplete.
                self.queue_transfer(
                    HOSTILE,
                    Transfer {
                        block: None,
                        first_at: now,
                        first_len: 1,
                        rest_at: now + TICK * 6,
                        frame: BytesMut::from(&[0, 0][..]),
                    },
                );
            }
            Some(BanReason::RequestFlood) => {
                let first_piece = self.picker.we_have().iter_ones().next();
                if let Some(piece) = first_piece
                    && let Some(request) = self.upload_request(piece)
                {
                    // Admit jobs through the same bounded queue as ordinary leecher work.
                    for _ in 0..=UPLOAD_LIMIT / BLOCK_BYTES {
                        if !self.queue_upload(HOSTILE, request) {
                            self.ban(HOSTILE, BanReason::RequestFlood, now);
                            break;
                        }
                    }
                }
            }
            _ => {}
        }
    }

    fn upload_request(&self, piece: u32) -> Option<BlockRef> {
        let mut frame = BytesMut::new();
        encode(&Message::Request(block(piece)), &mut frame);
        match self.decoder.decode(&mut frame) {
            Ok(Some(Message::Request(request)))
                if request == block(piece) && self.picker.have(request.piece) =>
            {
                Some(request)
            }
            _ => None,
        }
    }

    fn offer_uploads(&mut self) {
        for i in 0..self.peers.len() {
            let peer = &self.peers[i];
            if !peer.connected || peer.role != Role::Leecher {
                continue;
            }
            let missing = self
                .picker
                .we_have()
                .iter_ones()
                .find(|&p| !peer.pieces.get(p));
            if let Some(piece) = missing
                && let Some(request) = self.upload_request(piece)
                && !self.queue_upload(i, request)
            {
                break;
            }
        }
    }

    fn queue_upload(&mut self, peer: usize, request: BlockRef) -> bool {
        if self.report.upload_queue.reserve(request.len as usize) {
            self.uploads.push_back(UploadJob { peer, request });
            let live_bytes = self.upload_bytes();
            self.report.upload_queue.observe(live_bytes);
            return true;
        }
        false
    }

    pub(super) fn request(&mut self, now: SimInstant) -> bool {
        if self.is_complete() || !self.report.receive_queue.has_space(FRAME_BYTES) {
            return false;
        }
        for _ in 0..self.peers.len() {
            let i = self.next_peer;
            self.next_peer = (i + 1) % self.peers.len();
            let peer = &self.peers[i];
            if !peer.connected || peer.transfer.is_some() || peer.pieces.none() {
                continue;
            }
            self.picker.pick(key(i), &peer.pieces, 1, &mut self.picks);
            let Some(block) = self.picks.pop() else {
                continue;
            };
            let first = self.network.send(now, node(i), CLIENT, PIECE_HEADER_LEN);
            let rest = self.network.send(now, node(i), CLIENT, BLOCK_BYTES);
            let (Some(first), Some(rest)) = (first, rest) else {
                self.picker.abort_request(key(i), block);
                return false;
            };
            let mut frame = BytesMut::with_capacity(FRAME_BYTES);
            encode_piece_header(block.piece, block.offset, block.len, &mut frame);
            frame.resize(FRAME_BYTES, 0);
            fill(
                self.seed,
                block.piece.0,
                block.offset,
                &mut frame[PIECE_HEADER_LEN..],
            );
            if peer.role == Role::Hostile(BanReason::CorruptPiece) {
                frame[PIECE_HEADER_LEN] ^= 1;
            }
            if self.queue_transfer(
                i,
                Transfer {
                    block: Some(block),
                    first_at: first.at,
                    first_len: PIECE_HEADER_LEN,
                    rest_at: rest.at,
                    frame,
                },
            ) {
                return true;
            }
            self.picker.abort_request(key(i), block);
            return false;
        }
        false
    }

    fn queue_transfer(&mut self, peer: usize, transfer: Transfer) -> bool {
        if self.report.receive_queue.reserve(transfer.frame.len()) {
            self.peers[peer].transfer = Some(transfer);
            let live_bytes = self.receive_bytes();
            self.report.receive_queue.observe(live_bytes);
            return true;
        }
        false
    }

    fn receive(&mut self, now: SimInstant) {
        let mut disk_blocked = false;
        for i in 0..self.peers.len() {
            let Some(transfer) = &self.peers[i].transfer else {
                continue;
            };
            match transfer.status(&self.decoder, now) {
                FrameStatus::Pending => continue,
                FrameStatus::Expired => {
                    self.ban(i, BanReason::FrameTimeout, now);
                    continue;
                }
                FrameStatus::Ready => {}
            }
            // Leave ready blocks in the link queue while continuing to check deadlines.
            if transfer.block.is_some() && !self.report.disk_queue.has_space(FRAME_BYTES) {
                disk_blocked = true;
                continue;
            }
            let Some(Transfer {
                block, mut frame, ..
            }) = self.peers[i].transfer.take()
            else {
                continue;
            };
            self.report.receive_queue.release(frame.len());
            match (self.decoder.decode(&mut frame), block) {
                (Err(_), _) => self.ban(i, BanReason::InvalidMessage, now),
                (Ok(Some(Message::Bitfield(bits))), None)
                    if Bitfield::from_bytes(&bits, PIECES).is_none() =>
                {
                    self.ban(i, BanReason::InvalidMessage, now);
                }
                (
                    Ok(Some(Message::Piece {
                        piece,
                        offset,
                        data,
                    })),
                    Some(block),
                ) if piece == block.piece
                    && offset == block.offset
                    && data.len() == block.len as usize =>
                {
                    let peer = &self.peers[i];
                    self.report.slow_blocks += u32::from(peer.slow);
                    self.report.leecher_blocks += u32::from(peer.role == Role::Leecher);
                    if self.picker.on_block_received(block) == BlockOutcome::PieceComplete(piece) {
                        self.queue_disk(DiskJob {
                            piece,
                            peer: i,
                            payload: data,
                        });
                    }
                }
                (_, Some(block)) => self.picker.abort_request(key(i), block),
                (_, None) => {}
            }
        }
        self.report.disk_backpressure_ticks += u32::from(disk_blocked);
    }

    fn queue_disk(&mut self, job: DiskJob) {
        if self.report.disk_queue.reserve(FRAME_BYTES) {
            self.disk.push_back(job);
            let live_bytes = self.disk_bytes();
            self.report.disk_queue.observe(live_bytes);
        }
    }

    pub(super) fn write(&mut self, now: SimInstant) -> bool {
        let Some(job) = self.disk.pop_front() else {
            return false;
        };
        self.report.disk_queue.release(FRAME_BYTES);
        let ok = checksum(&job.payload) == self.expected[job.piece.get()];
        self.picker.on_hash_result(job.piece, ok);
        if !ok {
            self.ban(job.peer, BanReason::CorruptPiece, now);
        }
        if self.picker.is_complete() {
            self.report.completed_at = Some(now.duration_since(SimInstant::ZERO));
        }
        true
    }

    pub(super) fn sample(&mut self) {
        self.report
            .verified_pieces
            .push(self.picker.we_have().count_ones());
    }

    pub(super) fn is_complete(&self) -> bool {
        self.picker.is_complete()
    }

    pub(super) fn report(mut self) -> TorrentReport {
        self.report.invariants = self.check_invariants();
        self.report
    }

    fn check_invariants(&self) -> Result<(), String> {
        self.picker.check_invariants()?;
        let connected: Vec<_> = self.peers.iter().filter(|p| p.connected).collect();
        if connected.iter().any(|p| p.banned) {
            return Err("a banned peer is still connected".into());
        }
        if self.picker.peer_count() as usize != connected.len() {
            return Err("picker peer count disagrees with connected peers".into());
        }
        for piece in 0..PIECES {
            let advertised = connected.iter().filter(|p| p.pieces.get(piece)).count();
            if self.picker.availability(PieceIndex(piece)) as usize != advertised {
                return Err(format!("picker availability disagrees for piece {piece}"));
            }
        }
        for (name, usage, actual) in [
            ("receive", self.report.receive_queue, self.receive_bytes()),
            ("disk", self.report.disk_queue, self.disk_bytes()),
            ("upload", self.report.upload_queue, self.upload_bytes()),
        ] {
            usage.check_live_bytes(name, actual)?;
        }
        Ok(())
    }

    fn receive_bytes(&self) -> usize {
        self.peers
            .iter()
            .filter_map(|peer| peer.transfer.as_ref().map(|transfer| transfer.frame.len()))
            .sum()
    }

    fn disk_bytes(&self) -> usize {
        self.disk
            .iter()
            .map(|job| job.payload.len() + PIECE_HEADER_LEN)
            .sum()
    }

    fn upload_bytes(&self) -> usize {
        self.uploads
            .iter()
            .map(|job| job.request.len as usize)
            .sum()
    }
}

fn block(piece: u32) -> BlockRef {
    BlockRef {
        piece: PieceIndex(piece),
        offset: 0,
        len: BLOCK_SIZE,
    }
}

fn key(peer: usize) -> PeerKey {
    PeerKey(peer as u32)
}

fn node(peer: usize) -> NodeId {
    NodeId(peer as u32 + 1)
}
