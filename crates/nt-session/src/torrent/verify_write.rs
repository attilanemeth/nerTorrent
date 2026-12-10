use std::sync::Arc;

use bytes::Bytes;
use nt_core::{Id20, InfoHash, PieceIndex};
use nt_storage::{DiskJob, Permit, VerifyWriteResult};

use super::{Actor, IoEvent, PieceState, v1_hash_view};
use crate::fdlimit::DiskErr;
use crate::memory::{ByteCharge, Gauge};
use crate::piece_buf::PieceBuf;
use crate::smart_ban::PieceSenders;
use crate::stats::TorrentState;

/// Bound the CPU work on a disk worker and leave larger-piece torrents on the hasher pool.
const MAX_VERIFY_WRITE_PIECE_LEN: u32 = 256 * 1024;

/// Keeps failed payload within the store budget until smart-ban hashing releases it.
#[derive(Debug)]
pub(crate) struct Reservation {
    _buffered: ByteCharge,
    _permit: Option<Permit>,
}

#[derive(Debug)]
pub(crate) enum Outcome {
    Written(Result<(), DiskErr>),
    HashFailed {
        blocks: Vec<Bytes>,
        reservation: Reservation,
    },
}

impl Actor {
    pub(super) fn finish_buffered_piece(&mut self, piece: u32, plen: u32, buf: PieceBuf) {
        let (blocks, permit, senders, buffered) = buf.into_parts();
        if let Some(expected) = self.verify_write_hash(piece) {
            self.verify_write_piece(piece, blocks, permit, senders, buffered, expected);
            return;
        }
        if !self.v2 {
            let view = self.v1_hash_input(piece, &blocks);
            self.hash_piece(piece, plen as usize, view);
        }
        self.pieces.insert(
            piece,
            PieceState::Hashing {
                blocks,
                permit,
                senders,
                buffered,
            },
        );
        if self.v2 {
            // The leaves were hashed as they arrived: fold them once all are in.
            self.fold_leaves(piece);
        }
    }

    fn verify_write_hash(&self, piece: u32) -> Option<Id20> {
        if self.ctx.piece_length > MAX_VERIFY_WRITE_PIECE_LEN
            || self.state != TorrentState::Downloading
            || self.recheck_drain
            || self.smart.tracks(piece)
        {
            return None;
        }
        let meta = self.meta.as_ref()?;
        if !matches!(meta.info_hash, InfoHash::V1(_)) {
            return None;
        }
        meta.piece_hash_v1(PieceIndex(piece)).copied().map(Id20)
    }

    fn verify_write_piece(
        &mut self,
        piece: u32,
        blocks: Vec<Bytes>,
        permit: Permit,
        senders: PieceSenders,
        buffered: ByteCharge,
        expected: Id20,
    ) {
        let attempt = self
            .disk_stall
            .submit_write("verify and write piece", self.storage_generation);
        self.pieces.insert(
            piece,
            PieceState::VerifyWriting {
                attempt,
                senders: Some(senders),
            },
        );
        let pads = self.pad_ranges(piece);
        let charge = self
            .shared
            .memory
            .charge(Gauge::Hash, self.ctx.piece_len(piece) as usize);
        let payload = self.ctx.disk_payload();
        let io = self.ctx.io.clone();
        let len = self.ctx.piece_len(piece);
        self.submit_disk(DiskJob::VerifyWrite {
            storage: Arc::clone(&self.ctx.storage),
            piece: PieceIndex(piece),
            blocks,
            permit: Some(permit),
            verify: Box::new(move |blocks| {
                let valid = nt_hash::sha1_chunks(&v1_hash_view(blocks, &pads)) == expected;
                drop(charge);
                valid
            }),
            on_done: Box::new(move |result, permit| {
                let outcome = match result {
                    VerifyWriteResult::Written(result) => {
                        drop(buffered);
                        Outcome::Written(result.map_err(|e| {
                            payload.range_error(
                                "verify and write piece",
                                PieceIndex(piece),
                                0,
                                len,
                                &e,
                                false,
                            )
                        }))
                    }
                    VerifyWriteResult::HashFailed(blocks) => Outcome::HashFailed {
                        blocks,
                        reservation: Reservation {
                            _buffered: buffered,
                            _permit: permit,
                        },
                    },
                };
                let _ = io.send(IoEvent::VerifyWritten {
                    piece,
                    attempt,
                    outcome,
                });
            }),
        });
    }

    pub(super) fn on_verify_written(&mut self, piece: u32, attempt: u64, outcome: Outcome) {
        let Some(PieceState::VerifyWriting {
            attempt: current,
            senders,
        }) = self.pieces.get_mut(&piece)
        else {
            return;
        };
        if *current != attempt {
            return;
        }
        let senders = senders.take();
        self.pieces.remove(&piece);
        if matches!(&outcome, Outcome::Written(_)) {
            self.write_jobs += 1;
            self.write_bytes += u64::from(self.ctx.piece_len(piece));
        }
        if let Outcome::Written(Err(error)) = &outcome
            && error.unavailable()
        {
            self.apply_storage_decision(error);
            return;
        }
        if self.recheck_drain || self.state == TorrentState::Error {
            return;
        }
        let Some(senders) = senders else {
            self.wake_idle_peers(&[piece]);
            return;
        };
        match outcome {
            Outcome::Written(result) => self.on_piece_written(piece, result),
            Outcome::HashFailed {
                blocks,
                reservation,
            } => {
                self.remember_failed(piece, senders, blocks, Some(reservation));
                self.on_hash_failed(piece, None);
            }
        }
    }
}
