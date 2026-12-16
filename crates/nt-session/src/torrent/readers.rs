//! Verified file reads and their storage admission in the torrent actor.

use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use nt_core::PieceIndex;
use nt_picker::Priority;
use nt_storage::DiskJob;
use tokio::sync::{mpsc, oneshot};

use super::{Actor, IoEvent, StreamError};
use crate::{select, stats::TorrentState};

mod chunks;
mod handle;
#[cfg(test)]
mod read_tests;

pub(super) use chunks::{ChunkDone, ChunkReaders};
pub(crate) use chunks::{ChunkRequest, ReadRequest, ReaderCmd};
pub use handle::{MAX_READ_CHUNK, ReaderError, SessionReader};

#[derive(Debug, Clone, Copy)]
pub(crate) struct FileSpan {
    layout_file: usize,
    start: u64,
    len: u64,
}

/// Largest `read_range` request.
pub const MAX_READ_RANGE: u64 = 8 << 20;
/// `read_range` calls one torrent keeps waiting; further ones are refused.
const MAX_PENDING_READS: usize = 64;

/// A `read_range` waiting for its pieces.
pub(super) struct Reader {
    file: usize,
    /// Torrent byte offset of the range and its length.
    start: u64,
    len: u64,
    pieces: std::ops::RangeInclusive<u32>,
    reply: oneshot::Sender<Result<Bytes, StreamError>>,
}

impl Actor {
    /// Layout index, torrent byte offset and length of metainfo file `file`.
    /// Nonempty files resolve the layout index directly, including virtual v2 alignment.
    pub(super) fn metainfo_span(&self, file: usize) -> Result<FileSpan, StreamError> {
        let meta = self.meta.as_ref().ok_or(StreamError::NoMetadata)?;
        let entry = meta.files.get(file).ok_or(StreamError::BadIndex)?;
        let layout = self.ctx.storage.layout();
        let layout_file = if !crate::v2::is_v2_only(meta) {
            file
        } else if entry.length > 0 {
            let pl = u64::from(self.ctx.piece_length);
            layout
                .slices(
                    PieceIndex((entry.offset / pl) as u32),
                    (entry.offset % pl) as u32,
                    1,
                )
                .and_then(|mut slices| slices.next())
                .ok_or(StreamError::BadRange)?
                .file
        } else {
            // Empty files do not appear in slices. Resolve only at open, never per chunk.
            *select::meta_to_layout(meta, layout)
                .get(file)
                .ok_or(StreamError::BadIndex)?
        };
        Ok(FileSpan {
            layout_file,
            start: entry.offset,
            len: entry.length,
        })
    }

    pub(super) fn pump_readers(&mut self) {
        self.pump_chunks();
        self.pump_ranges();
    }

    /// The exact-range API also uses the file's metainfo offset.
    pub(super) fn file_span(&self, file: usize) -> Result<(usize, u64, u64), StreamError> {
        let span = self.metainfo_span(file)?;
        Ok((span.layout_file, span.start, span.len))
    }

    pub(super) fn fail_queued_reads(&mut self, reason: &str) {
        for reader in self.readers.drain(..) {
            let _ = reader.reply.send(Err(StreamError::Io(reason.into())));
        }
    }

    pub(super) fn queue_read(
        &mut self,
        file: usize,
        offset: u64,
        len: u64,
        reply: oneshot::Sender<Result<Bytes, StreamError>>,
    ) {
        self.readers.retain(|r| !r.reply.is_closed());
        let checked = (|| {
            if self.readers.len() >= MAX_PENDING_READS {
                return Err(StreamError::Busy);
            }
            let (layout_file, start, file_len) = self.file_span(file)?;
            if len > MAX_READ_RANGE {
                return Err(StreamError::TooLarge);
            }
            if len == 0 || offset >= file_len || len > file_len - offset {
                return Err(StreamError::BadRange);
            }
            let first = start + offset;
            let pl = u64::from(self.ctx.piece_length);
            let pieces = (first / pl) as u32..=((first + len - 1) / pl) as u32;
            // A wanted neighbour can keep a skipped file's boundary piece wanted.
            // Explicit padding has no say in piece priority, so it still needs the mask.
            if self.file_prio.get(layout_file) == Some(&Priority::Skip)
                || (self.ctx.storage.layout().files()[layout_file].pad
                    && pieces.clone().any(|p| self.skip_mask.get(p)))
            {
                return Err(StreamError::Skipped);
            }
            Ok((layout_file, first, pieces))
        })();
        match checked {
            Ok((layout_file, start, pieces)) => {
                self.readers.push(Reader {
                    file: layout_file,
                    start,
                    len,
                    pieces,
                    reply,
                });
                self.pump_readers();
            }
            Err(e) => {
                let _ = reply.send(Err(e));
            }
        }
    }

    /// Starts the reads of every waiting range whose pieces are verified and whose bytes the
    /// store buffer admits; drops ranges whose caller went away.
    fn pump_ranges(&mut self) {
        // Wait for storage to settle after a move or prepared removal. While storage is
        // lost, answer with an error without submitting any read. Recheck also drains these
        // reads before replacing the picker or reopening storage.
        let storage_lost = self.storage_lost.is_some();
        if self.readers.is_empty()
            || self.removal.is_some()
            || self.recheck_drain
            || (self.mv.is_some() && !storage_lost)
        {
            return;
        }
        let waiting = std::mem::take(&mut self.readers);
        for r in waiting {
            if r.reply.is_closed() {
                continue;
            }
            if storage_lost {
                let _ = r.reply.send(Err(StreamError::storage_unavailable()));
                continue;
            }
            if self.file_prio.get(r.file) == Some(&Priority::Skip) {
                let _ = r.reply.send(Err(StreamError::Skipped));
                continue;
            }
            if !r.pieces.clone().all(|p| self.picker.have(PieceIndex(p))) {
                // A failed torrent or newly skipped pieces of explicit padding cannot progress.
                if self.state == TorrentState::Error {
                    let _ = r.reply.send(Err(StreamError::Io(
                        "the torrent stopped with an error".into(),
                    )));
                } else if r
                    .pieces
                    .clone()
                    .any(|p| self.skip_mask.get(p) && !self.picker.have(PieceIndex(p)))
                {
                    let _ = r.reply.send(Err(StreamError::Skipped));
                } else {
                    self.readers.push(r);
                }
                continue;
            }
            let Some(permit) = self.shared.store.try_reserve(r.len as usize) else {
                self.readers.push(r);
                continue;
            };
            self.start_read(r, permit);
        }
    }

    fn start_read(&mut self, r: Reader, permit: nt_storage::Permit) {
        let pl = u64::from(self.ctx.piece_length);
        let (tx, rx) = mpsc::unbounded_channel();
        let mut segments = 0usize;
        let file = r.file;
        let generation = self.storage_generation;
        let io = self.ctx.io.clone();
        self.range_reads += 1;
        let mut at = r.start;
        let end = r.start + r.len;
        while at < end {
            let piece = (at / pl) as u32;
            let off = (at - u64::from(piece) * pl) as u32;
            let plen = self.ctx.piece_len(piece);
            let take = u64::from(plen.saturating_sub(off)).min(end - at) as u32;
            if take == 0 {
                break;
            }
            let tx = tx.clone();
            let payload = self.ctx.disk_payload();
            let io = io.clone();
            let index = segments;
            let job = DiskJob::Read {
                storage: Arc::clone(&self.ctx.storage),
                piece: PieceIndex(piece),
                offset: off,
                len: take,
                on_done: Box::new(move |res| {
                    if let Some(error) = res
                        .as_ref()
                        .err()
                        .map(|e| {
                            payload.error(
                                "read range",
                                Some(&payload.storage.layout().files()[file].path),
                                e,
                                true,
                            )
                        })
                        .filter(super::DiskErr::checked_root)
                    {
                        // Queue the storage verdict before assembly can report completion.
                        let _ = io.send(IoEvent::RangeReadFailed { generation, error });
                    }
                    let _ = tx.send((index, res));
                }),
            };
            self.submit_disk(job);
            segments += 1;
            at += u64::from(take);
        }
        drop(tx);
        let reply = r.reply;
        let want = r.len as usize;
        tokio::spawn(async move {
            let mut rx = rx;
            let mut parts: Vec<Option<Bytes>> = vec![None; segments];
            let mut failed = None;
            while let Some((i, res)) = rx.recv().await {
                match res {
                    Ok(b) => parts[i] = Some(b),
                    Err(e) => failed = Some(e.to_string()),
                }
            }
            let out = match (failed, parts) {
                (Some(e), _) => Err(StreamError::Io(e)),
                (None, parts) if parts.iter().any(Option::is_none) => {
                    Err(StreamError::Io("the read was dropped".into()))
                }
                (None, mut parts) if parts.len() == 1 => Ok(parts.remove(0).unwrap_or_default()),
                (None, parts) => {
                    let mut buf = BytesMut::with_capacity(want);
                    for part in parts.into_iter().flatten() {
                        buf.extend_from_slice(&part);
                    }
                    Ok(buf.freeze())
                }
            };
            let out = out.and_then(|b| {
                if b.len() == want {
                    Ok(b)
                } else {
                    Err(StreamError::Io("short read".into()))
                }
            });
            let _ = io.send(IoEvent::RangeReadDone {
                generation,
                file,
                result: out,
                reply,
                permit,
            });
        });
    }
}
