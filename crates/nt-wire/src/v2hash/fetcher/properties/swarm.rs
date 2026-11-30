#![allow(clippy::unwrap_used)]

use bytes::{BufMut, Bytes, BytesMut};
use nt_core::BLOCK_SIZE;
use nt_metainfo::merkle::{file_root_from_layer, verify_piece_layer};

use super::super::*;
use crate::{
    Decoder, Message,
    v2hash::{
        HASH_REQUEST, HASHES, HEADER_LEN, HashMessage, HashServePeer, HashServer, HashTree,
        MAX_FRAME_LEN, MAX_REQUEST_HASHES, decode, encode,
    },
};

pub(super) const TIMEOUT: Duration = Duration::from_secs(1);
const TRANSIT: Duration = Duration::from_millis(1);
const FRAME_HEADER: usize = 5 + HEADER_LEN;
const MAX_HASH_BYTES: usize = MAX_FRAME_LEN - FRAME_HEADER;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Behaviour {
    Honest,
    WrongHashes,
    WrongProof,
    Truncated,
    Oversized,
    Unsolicited,
    Duplicate,
    Reject,
    Silent,
    Disconnect,
}

impl Behaviour {
    pub(super) const ADVERSARIAL: [Self; 9] = [
        Self::WrongHashes,
        Self::WrongProof,
        Self::Truncated,
        Self::Oversized,
        Self::Unsolicited,
        Self::Duplicate,
        Self::Reject,
        Self::Silent,
        Self::Disconnect,
    ];
}

struct Connection {
    behaviour: Behaviour,
    quota: HashServePeer,
    connected: bool,
    banned: bool,
}

struct File {
    root: Id32,
    length: u64,
    layer: Vec<Id32>,
    complete: bool,
}

pub(super) struct Swarm {
    fetcher: PieceLayerFetcher<usize>,
    server: HashServer,
    connections: Vec<Connection>,
    files: Vec<File>,
    piece_length: u32,
    corruption: [u8; Id32::LEN],
    jobs: Vec<(usize, VerificationJob, bool)>,
}

fn wire(message: HashMessage) -> BytesMut {
    let mut frame = BytesMut::new();
    encode(&message, &mut frame).unwrap();
    frame
}

fn unpack(mut frame: BytesMut) -> Option<(u8, Bytes)> {
    let Message::Unknown { id, payload } = Decoder::default().decode(&mut frame).ok()?? else {
        return None;
    };
    assert!(frame.is_empty());
    Some((id, payload))
}

fn read(frame: BytesMut) -> Option<HashMessage> {
    let (id, payload) = unpack(frame)?;
    decode(id, payload).ok()
}

impl Swarm {
    pub(super) fn new(
        widths: &[u32],
        base_layer: u32,
        trim: u32,
        corruption: [u8; Id32::LEN],
        behaviours: &[Behaviour],
        max_outstanding: usize,
        max_per_peer: usize,
    ) -> Self {
        let piece_length = BLOCK_SIZE << base_layer;
        let mut server = HashServer::default();
        let files: Vec<_> = widths
            .iter()
            .enumerate()
            .map(|(file, &width)| {
                let length = (u64::from(width) * u64::from(piece_length))
                    .saturating_sub(u64::from(trim % piece_length));
                let layer: Vec<_> = (0..width)
                    .map(|index| {
                        let mut hash = corruption;
                        let id = (file as u64) << u32::BITS | u64::from(index);
                        for (byte, mask) in hash.iter_mut().zip(id.to_be_bytes()) {
                            *byte ^= mask;
                        }
                        Id32(hash)
                    })
                    .collect();
                let root = file_root_from_layer(&layer, piece_length).unwrap();
                if width >= 2 {
                    let tree = HashTree::from_layer(base_layer, &layer).unwrap();
                    assert_eq!(tree.pieces_root(), root);
                    server.insert_tree(tree);
                }
                File {
                    root,
                    length,
                    layer,
                    complete: false,
                }
            })
            .collect();
        let fetcher = PieceLayerFetcher::new(
            piece_length,
            files
                .iter()
                .enumerate()
                .map(|(index, file)| (index, file.root, file.length)),
            FetchConfig {
                max_outstanding,
                max_per_peer,
                timeout: TIMEOUT,
                max_layer_hashes: widths.iter().copied().filter(|&n| n >= 2).sum(),
            },
        )
        .unwrap();
        let connections = behaviours
            .iter()
            .map(|&behaviour| Connection {
                behaviour,
                quota: HashServePeer::default(),
                connected: false,
                banned: false,
            })
            .collect();
        Self {
            fetcher,
            server,
            connections,
            files,
            piece_length,
            corruption,
            jobs: Vec::new(),
        }
    }

    pub(super) fn connect(&mut self, peer: usize) {
        self.connections[peer].connected = true;
        self.fetcher.register_peer(peer, true);
    }

    pub(super) fn has_completion(&self) -> bool {
        self.fetcher.is_complete() || self.files.iter().any(|file| file.complete)
    }

    pub(super) fn is_banned(&self, peer: usize) -> bool {
        self.connections[peer].banned
    }

    fn disconnect(&mut self, peer: usize) {
        self.connections[peer].connected = false;
        self.fetcher.on_peer_gone(peer);
    }

    fn check_bounds(&self) {
        let config = self.fetcher.config;
        let outstanding = &self.fetcher.outstanding;
        assert!(outstanding.len() <= config.max_outstanding);
        let mut assignments = [0; 16];
        let mut buffered = [0; 16];
        for assignment in outstanding {
            assert!(assignment.request.length <= MAX_REQUEST_HASHES);
            if let Stage::Awaiting { peer, .. } | Stage::Verifying { peer, .. } = assignment.stage {
                assignments[peer] += 1;
            }
        }
        assert!(assignments.iter().all(|&n| n <= config.max_per_peer));
        assert!(self.jobs.len() <= config.max_outstanding);
        for (peer, job, _) in &self.jobs {
            assert!(job.payload_len() <= MAX_HASH_BYTES);
            buffered[*peer] += job.payload_len();
        }
        assert!(buffered.iter().sum::<usize>() <= config.max_outstanding * MAX_HASH_BYTES);
        assert!(
            buffered
                .iter()
                .all(|&n| n <= config.max_per_peer * MAX_HASH_BYTES)
        );

        // Authenticated assembly has a separate metainfo budget from in-flight payloads.
        let assembly: usize = self
            .fetcher
            .layers
            .values()
            .map(|layer| layer.hashes.capacity())
            .sum();
        assert!(assembly <= config.max_layer_hashes as usize);
    }

    fn serve(&mut self, peer: usize, request: HashRequest, now: Instant) -> BytesMut {
        let (id, payload) = unpack(wire(HashMessage::Request(request))).unwrap();
        assert_eq!(id, HASH_REQUEST);
        let reply = self
            .server
            .on_request(&mut self.connections[peer].quota, payload, now)
            .unwrap();
        assert!(reply.len() <= MAX_FRAME_LEN);
        assert_eq!(reply[4], HASHES);
        BytesMut::from(reply.as_ref())
    }

    fn receive(&mut self, peer: usize, frame: BytesMut, now: Instant) -> Option<VerificationJob> {
        let Some(HashMessage::Hashes(hashes)) = read(frame) else {
            return None;
        };
        self.fetcher.on_hashes(peer, hashes, now)
    }

    fn corrupt(&self, frame: &mut BytesMut, offset: usize) {
        let hash = &mut frame[offset..offset + Id32::LEN];
        // Always change the first byte, even for an all-zero generated mask.
        hash[0] ^= self.corruption[0] | 1;
        for (byte, mask) in hash[1..].iter_mut().zip(&self.corruption[1..]) {
            *byte ^= mask;
        }
    }

    fn answer(&mut self, peer: usize, request: HashRequest, now: Instant) {
        let behaviour = self.connections[peer].behaviour;
        match behaviour {
            Behaviour::Silent => return,
            Behaviour::Reject => {
                let Some(HashMessage::Reject(header)) = read(wire(HashMessage::Reject(request)))
                else {
                    panic!("expected a reject");
                };
                assert!(self.fetcher.on_reject(peer, header, now));
                assert!(self.fetcher.next_request(peer, now).is_none());
                return;
            }
            _ => {}
        }

        let mut frame = self.serve(peer, request, now);
        match behaviour {
            Behaviour::Honest => {}
            Behaviour::WrongHashes | Behaviour::Duplicate => self.corrupt(&mut frame, FRAME_HEADER),
            Behaviour::WrongProof if request.uncle_count() > 0 => {
                self.corrupt(
                    &mut frame,
                    FRAME_HEADER + request.length as usize * Id32::LEN,
                );
            }
            Behaviour::WrongProof => {
                // Change the requested proof height and keep the new message structurally valid.
                let mut other = request;
                other.proof_layers += 1;
                frame = wire(HashMessage::Hashes(Hashes {
                    request: other,
                    hashes: Bytes::from(vec![0; other.hashes_len()]),
                }));
                assert!(matches!(read(frame.clone()), Some(HashMessage::Hashes(_))));
                assert!(self.receive(peer, frame, now).is_none());
                return;
            }
            Behaviour::Disconnect => {
                self.disconnect(peer);
                assert!(self.receive(peer, frame, now).is_none());
                return;
            }
            Behaviour::Unsolicited => {
                let index_offset = 5 + Id32::LEN + size_of::<u32>();
                (&mut frame[index_offset..]).put_u32(1 << 30);
                assert!(matches!(read(frame.clone()), Some(HashMessage::Hashes(_))));
                assert!(self.receive(peer, frame, now).is_none());
                return;
            }
            Behaviour::Truncated | Behaviour::Oversized => {
                let length = if behaviour == Behaviour::Truncated {
                    frame.len() - Id32::LEN
                } else if self.corruption[0].is_multiple_of(2) {
                    frame.len() + Id32::LEN
                } else {
                    MAX_FRAME_LEN + Id32::LEN
                };
                frame.resize(length, 0);
                (&mut frame[..4]).put_u32((length - 4) as u32);
                assert!(read(frame).is_none());
                return;
            }
            Behaviour::Silent | Behaviour::Reject => unreachable!(),
        }
        let duplicate = behaviour == Behaviour::Duplicate
            || (behaviour == Behaviour::Honest && request.index == 0);
        let replay = duplicate.then(|| frame.clone());
        let job = self.receive(peer, frame, now).unwrap();
        assert_eq!(job.payload_len(), request.hashes_len());
        self.jobs.push((peer, job, behaviour != Behaviour::Honest));
        if let Some(replay) = replay {
            assert!(self.receive(peer, replay, now).is_none());
        }
    }

    pub(super) fn run_round(&mut self, first: usize, now: Instant) {
        self.fetcher.expire(now);
        let mut requests = Vec::new();
        for i in 0..self.connections.len() {
            let peer = (first + i) % self.connections.len();
            if !self.connections[peer].connected {
                continue;
            }
            while let Some(request) = self.fetcher.next_request(peer, now) {
                assert!(
                    !self.connections[peer].banned,
                    "banned peer {peer} was assigned work"
                );
                requests.push((peer, request));
                self.check_bounds();
            }
        }
        for (peer, request) in requests {
            if self.connections[peer].connected {
                self.answer(peer, request, now + TRANSIT);
                self.check_bounds();
            }
        }
        // Return worker results in reverse order, after a complete batch of responses.
        while let Some((peer, job, forged)) = self.jobs.pop() {
            let events = self.fetcher.on_verified(job.verify(), now + 2 * TRANSIT);
            if forged {
                assert_eq!(events, [FetchEvent::PeerMisbehaved { peer }]);
                self.connections[peer].banned = true;
                assert!(self.fetcher.next_request(peer, now + 2 * TRANSIT).is_none());
            } else {
                for event in events {
                    let FetchEvent::LayerComplete { file, piece_layer } = event else {
                        panic!("honest peer {peer} reported for misconduct");
                    };
                    let file = &mut self.files[file];
                    assert!(!file.complete);
                    let layer: Vec<_> = piece_layer.into_iter().map(Id32).collect();
                    assert_eq!(layer, file.layer);
                    assert!(verify_piece_layer(
                        &layer,
                        self.piece_length,
                        file.length,
                        &file.root
                    ));
                    file.complete = true;
                }
            }
            self.check_bounds();
        }
    }

    pub(super) fn finish(&mut self, start: Instant) {
        let ranges: usize = self
            .files
            .iter()
            .filter(|file| file.layer.len() > 1)
            .map(|file| file.layer.len().div_ceil(MAX_REQUEST_HASHES as usize))
            .sum();
        // At least one range can go to a live honest peer per rotation: its first
        // offer follows expiry of earlier unanswered requests.
        let limit = (ranges * self.connections.len()) as u32;
        for round in 0..limit {
            if self.fetcher.is_complete() {
                break;
            }
            self.run_round(round as usize, start + round * TIMEOUT);
        }
        assert!(
            self.fetcher.is_complete(),
            "incomplete after {limit} rounds"
        );
        assert!(self.fetcher.outstanding.is_empty());
        for file in &self.files {
            assert_eq!(file.complete, file.layer.len() > 1);
        }
    }
}
