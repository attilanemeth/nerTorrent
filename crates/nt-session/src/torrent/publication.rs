//! Validated per-file hash proofs and durable publication of physical `.part` files.

use std::ops::Range;

use nt_core::{Bitfield, PieceIndex};
use nt_picker::Priority;
use nt_storage::StorageLayout;

use super::{Actor, TorrentState, maintenance, resume};

pub(super) struct Publication {
    verified: Bitfield,
    pub(super) ranges: Vec<Range<u32>>,
    remaining: Vec<u32>,
    /// Retry the same files if rename succeeded but the following directory sync failed.
    pub(super) retry_files: Vec<usize>,
}

impl Publication {
    pub(super) fn new(layout: &StorageLayout) -> Self {
        let ranges = resume::piece_ranges(layout);
        Self {
            verified: Bitfield::new(layout.num_pieces()),
            remaining: ranges.iter().map(|range| range.end - range.start).collect(),
            ranges,
            retry_files: Vec::new(),
        }
    }

    /// Update only files touching this piece. Large incomplete files never require
    /// rescanning all their earlier pieces after each successful write.
    pub(super) fn verdict(&mut self, layout: &StorageLayout, piece: u32, ok: bool) -> bool {
        let changed = if ok {
            self.verified.set(piece)
        } else {
            self.verified.clear(piece)
        };
        if !changed {
            return false;
        }
        let piece = PieceIndex(piece);
        let Some(slices) = layout
            .piece_len(piece)
            .and_then(|len| layout.slices(piece, 0, len))
        else {
            return false;
        };
        let mut completed = false;
        for slice in slices.filter(|slice| !slice.pad) {
            let remaining = &mut self.remaining[slice.file];
            if ok {
                *remaining -= 1;
                completed |= *remaining == 0;
            } else {
                *remaining += 1;
            }
        }
        completed
    }
}

impl Actor {
    /// Every covering piece, including shared boundaries, needs a hash proof from
    /// this run or a metadata-validated checkpoint bound to the current storage.
    pub(super) fn verified_partial_files(&self) -> Vec<usize> {
        if self.seed_only() {
            return Vec::new();
        }
        let mut candidates = self.ctx.storage.partial_file_indices();
        for &file in &self.publication.retry_files {
            if !candidates.contains(&file) {
                candidates.push(file);
            }
        }
        candidates.retain(|&file| {
            self.file_prio.get(file) != Some(&Priority::Skip)
                && self.publication.remaining[file] == 0
                && self.publication.ranges[file]
                    .clone()
                    .all(|piece| self.picker.have(PieceIndex(piece)))
        });
        candidates
    }

    /// Shares completion's disk job and drain barrier with per-file publication.
    pub(super) fn flush_verified_files(&mut self) {
        if !self.recheck_drain
            && self.storage_lost.is_none()
            && self.removal.is_none()
            && matches!(
                self.state,
                TorrentState::Downloading | TorrentState::Seeding | TorrentState::Finished
            )
            && self.flush_pending.is_none()
            && !self.fd_starved(maintenance::now())
            && !self.verified_partial_files().is_empty()
        {
            self.submit_complete_flush();
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::io;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use bytes::Bytes;
    use nt_bencode::OwnedValue as V;
    use nt_metainfo::Metainfo;
    use nt_storage::Storage;

    use super::*;
    use crate::Session;

    struct RenameThenFail {
        inner: Arc<dyn Storage>,
        partial: AtomicBool,
        published: Mutex<Vec<Vec<usize>>>,
    }

    impl Storage for RenameThenFail {
        fn layout(&self) -> &StorageLayout {
            self.inner.layout()
        }

        fn write(&self, piece: PieceIndex, offset: u32, blocks: &[Bytes]) -> io::Result<()> {
            self.inner.write(piece, offset, blocks)
        }

        fn read(&self, piece: PieceIndex, offset: u32, len: u32) -> io::Result<Bytes> {
            self.inner.read(piece, offset, len)
        }

        fn flush(&self) -> io::Result<()> {
            self.inner.flush()
        }

        fn partial_file_indices(&self) -> Vec<usize> {
            if self.partial.load(Ordering::Acquire) {
                vec![0]
            } else {
                Vec::new()
            }
        }

        fn publish_verified_files(&self, files: &[usize]) -> io::Result<()> {
            self.published.lock().unwrap().push(files.to_vec());
            if self.partial.swap(false, Ordering::AcqRel) {
                #[cfg(unix)]
                let exhausted = 24;
                #[cfg(windows)]
                let exhausted = 4;
                return Err(io::Error::from_raw_os_error(exhausted));
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn renamed_file_retries_directory_sync_after_recheck_with_fresh_proof() {
        let root = tempfile::tempdir().unwrap();
        let session = Session::new(super::super::tests::session_config())
            .await
            .unwrap();
        let info = V::dict()
            .with("name", "a")
            .with("length", 1)
            .with("piece length", 16384)
            .with("pieces", nt_hash::sha1(b"x").0.to_vec());
        let meta =
            Arc::new(Metainfo::from_bytes(&V::dict().with("info", info).to_bytes()).unwrap());
        let (mut actor, _messages, mut io, _stats) =
            super::super::tests::actor_with_metainfo(&session, root.path(), meta);
        let storage = Arc::new(RenameThenFail {
            inner: Arc::clone(&actor.ctx.storage),
            partial: AtomicBool::new(true),
            published: Mutex::new(Vec::new()),
        });
        Arc::get_mut(&mut actor.ctx).unwrap().storage = storage.clone();
        actor
            .publication
            .verdict(actor.ctx.storage.layout(), 0, true);
        actor.mark_checked_piece(0);
        actor.set_state(TorrentState::Seeding);
        actor.submit_complete_flush();
        actor.on_io(io.recv().await.unwrap());
        assert_eq!(actor.publication.retry_files, [0]);
        assert!(!actor.durable);
        assert!(
            storage.partial_file_indices().is_empty(),
            "rename already succeeded"
        );

        actor.reset_check_state();
        actor.mark_checked_piece(0); // A cached have bit alone cannot authorize publication.
        assert!(actor.verified_partial_files().is_empty());
        actor
            .publication
            .verdict(actor.ctx.storage.layout(), 0, true);
        assert_eq!(actor.verified_partial_files(), [0]);
        actor.fd_backoff_until = None;
        actor.submit_complete_flush();
        actor.on_io(io.recv().await.unwrap());
        assert!(actor.durable);
        assert_eq!(*storage.published.lock().unwrap(), [vec![0], vec![0]]);
        assert!(actor.publication.retry_files.is_empty());
    }
}
