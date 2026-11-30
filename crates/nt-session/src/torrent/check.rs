use std::io;
use std::sync::Arc;

use bytes::Bytes;
use nt_core::{InfoHash, PieceIndex};
use nt_hash::v2::{VerificationJob, VerifyError};
use nt_hash::{PieceCheck, PieceCheckResult};
use nt_storage::{DiskJob, Permit, Storage};
use tokio::sync::mpsc;

use super::{Actor, IoEvent, PieceVerdict, ReadRequest};
use crate::memory::Gauge;

const MAX_CHUNK: usize = 256 * 1024;

#[derive(Debug)]
pub(crate) enum CheckProgress {
    Continue(CheckRead),
    Done(PieceVerdict),
}

#[derive(Debug)]
pub(crate) struct CheckRead {
    pub(super) piece: u32,
    offset: u32,
    chunk: u32,
    hash: PieceCheck,
}

impl CheckRead {
    fn new(piece: u32, limit: usize, hash: PieceCheck) -> Self {
        let total = hash.remaining();
        let chunk = if total as usize <= limit {
            total
        } else {
            limit.min(MAX_CHUNK) as u32
        };
        Self {
            piece,
            offset: 0,
            chunk,
            hash,
        }
    }

    pub(super) fn len(&self) -> u32 {
        self.hash.remaining().min(self.chunk)
    }

    pub(super) fn disk_job(
        self,
        storage: Arc<dyn Storage>,
        permit: Permit,
        io: mpsc::UnboundedSender<IoEvent>,
    ) -> DiskJob {
        DiskJob::VerifyRead {
            storage,
            piece: PieceIndex(self.piece),
            offset: self.offset,
            len: self.len(),
            on_done: Box::new(move |result| {
                let _ = io.send(IoEvent::CheckRead {
                    result,
                    read: self,
                    permit,
                });
            }),
        }
    }
}

impl Actor {
    pub(super) fn check_piece(&mut self, piece: u32) {
        let len = self.ctx.piece_len(piece);
        let hash = if self.v2 {
            self.v2_piece(piece).ok().map(PieceCheck::v2)
        } else {
            let meta = self.meta.as_ref();
            let expected = meta
                .and_then(|m| m.piece_hash_v1(PieceIndex(piece)))
                .copied();
            let hybrid = meta.is_some_and(|m| matches!(m.info_hash, InfoHash::Hybrid { .. }));
            match expected {
                // Hybrid with v2 hashes: SHA-1 and the v2 Merkle root must both pass
                // (audit M7), in one pass over the bounded ranges.
                Some(expected) if hybrid => match self.v2_piece(piece) {
                    Ok(geometry) => Some(PieceCheck::hybrid(len, expected, geometry)),
                    // The v1 hash is all we have for this file.
                    Err(VerifyError::MissingPieceLayer) => Some(PieceCheck::v1(len, expected)),
                    Err(error) => {
                        let _ = self.ctx.io.send(IoEvent::CheckHashed {
                            piece,
                            bytes: 0,
                            result: CheckProgress::Done(PieceVerdict::InvalidGeometry(error)),
                        });
                        return;
                    }
                },
                Some(expected) => Some(PieceCheck::v1(len, expected)),
                None => None,
            }
        };
        let capacity = self.shared.store.capacity();
        let limit = if capacity == 0 {
            // A zero-byte store grants empty permits, i.e. no budget. Still bound
            // each check read to one range.
            MAX_CHUNK
        } else {
            self.shared.partial.read_limit(capacity).min(capacity)
        };
        if let Some(hash) = hash {
            let read = CheckRead::new(piece, limit, hash);
            self.queue_piece_read(ReadRequest::Check(read));
        } else {
            // Match the normal failed-check path when the expected digest is unavailable.
            let _ = self.ctx.io.send(IoEvent::CheckHashed {
                piece,
                bytes: 0,
                result: CheckProgress::Done(PieceVerdict::Checked(false)),
            });
        }
    }

    pub(super) fn on_check_read(
        &mut self,
        read: CheckRead,
        permit: Permit,
        result: io::Result<Bytes>,
    ) {
        let bytes = permit.bytes();
        let data = match result {
            Ok(data) if data.len() == read.len() as usize => data,
            Err(e) if crate::fdlimit::is_fd_exhaustion(&e) => {
                drop(permit);
                self.check_held -= bytes;
                self.fd_backoff();
                self.retry_reads.push(ReadRequest::Check(read));
                self.pump_reads();
                return;
            }
            other => {
                drop(other);
                drop(permit);
                self.on_check_hashed(
                    read.piece,
                    bytes,
                    CheckProgress::Done(PieceVerdict::Checked(false)),
                );
                return;
            }
        };
        let io = self.ctx.io.clone();
        let charge = self.shared.memory.charge(Gauge::Hash, bytes);
        let CheckRead {
            piece,
            offset,
            chunk,
            hash,
        } = read;
        let next_offset = offset + data.len() as u32;
        self.submit_v2(VerificationJob::check_range(hash, data, move |result| {
            drop(charge);
            drop(permit);
            let result = match result {
                PieceCheckResult::More(hash) => CheckProgress::Continue(CheckRead {
                    piece,
                    offset: next_offset,
                    chunk,
                    hash,
                }),
                PieceCheckResult::Done(ok) => CheckProgress::Done(PieceVerdict::Checked(ok)),
                PieceCheckResult::Inconsistent => {
                    CheckProgress::Done(PieceVerdict::InconsistentHybrid)
                }
            };
            let _ = io.send(IoEvent::CheckHashed {
                piece,
                bytes,
                result,
            });
        }));
    }

    pub(super) fn on_check_hashed(&mut self, piece: u32, bytes: usize, result: CheckProgress) {
        self.check_held -= bytes;
        match result {
            CheckProgress::Continue(read) => self.queue_piece_read(ReadRequest::Check(read)),
            CheckProgress::Done(verdict) => {
                self.pump_reads();
                let ok = self.piece_verdict(piece, verdict);
                self.on_checked(piece, ok);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nt_core::Id20;
    use nt_hash::v2::FileVerifier;
    use nt_metainfo::MAX_PIECE_LENGTH;
    use nt_storage::bound::{BoundFilePool, BoundFileStorage, SaveDirectory};
    use nt_storage::{DiskPool, LayoutFile, StorageLayout, StoreBuffer};

    fn assert_allocation(read: CheckRead, real: u64, pad: u64, budget: usize, expected: usize) {
        let dir = tempfile::tempdir().unwrap();
        let root = SaveDirectory::open(dir.path()).unwrap();
        let file = std::fs::File::create(dir.path().join("payload")).unwrap();
        file.set_len(real).unwrap();
        let mut files = vec![LayoutFile {
            path: "payload".into(),
            length: real,
            pad: false,
        }];
        if pad > 0 {
            files.push(LayoutFile {
                path: ".pad/tail".into(),
                length: pad,
                pad: true,
            });
        }
        let layout = StorageLayout::new(files, MAX_PIECE_LENGTH).unwrap();
        let prepared = layout.output_path_keys_in(&root).unwrap();
        let storage = Arc::new(BoundFileStorage::new(
            prepared,
            Arc::new(BoundFilePool::default()),
        ));
        let store = StoreBuffer::new(budget);
        let permit = store.try_reserve(read.len() as usize).unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let pool = DiskPool::new(1, 1);
        assert!(
            pool.submit_blocking(read.disk_job(storage, permit, tx))
                .is_ok()
        );
        let Some(IoEvent::CheckRead { result, permit, .. }) = rx.blocking_recv() else {
            panic!("disk worker did not return the check range");
        };
        let data = result.unwrap().try_into_mut().unwrap();
        assert_eq!(data.len(), expected);
        assert_eq!(data.capacity(), expected);
        assert_eq!(permit.bytes(), data.capacity());
        assert_eq!(store.reserved_bytes(), data.capacity());
        drop(data);
        drop(permit);
        assert_eq!(store.reserved_bytes(), 0);
    }

    #[test]
    fn short_v2_check_allocates_and_reserves_only_real_data() {
        let real = 1037;
        let digest = nt_hash::sha256(&vec![0; real as usize]);
        let geometry = FileVerifier::new(u64::from(real), MAX_PIECE_LENGTH, Some(digest), None)
            .unwrap()
            .piece(0)
            .unwrap();
        let read = CheckRead::new(0, 32 * 1024, PieceCheck::v2(geometry));
        assert_allocation(
            read,
            u64::from(real),
            u64::from(MAX_PIECE_LENGTH - real),
            64 * 1024,
            real as usize,
        );
    }

    #[test]
    fn max_size_v1_check_allocates_exactly_its_range_budget() {
        let real = MAX_PIECE_LENGTH;
        let budget = 64 * 1024;
        let limit = budget / 2;
        let read = CheckRead::new(0, limit, PieceCheck::v1(real, Id20::default()));
        assert_allocation(read, u64::from(real), 0, budget, limit);
    }
}
