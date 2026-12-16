use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use nt_core::PieceIndex;
use nt_picker::Priority;
use nt_storage::{DiskJob, Permit};
use tokio::sync::oneshot;

use super::super::{Actor, DiskErr, IoEvent, check::ReservationTask, maintenance};
use super::handle::{ChunkCredit, CreditedBytes, PlaybackLease, PlaybackRef};
use super::{FileSpan, MAX_READ_CHUNK, ReaderError};
use crate::stats::TorrentState;

#[derive(Debug)]
pub(crate) enum ReaderCmd {
    Open {
        file: usize,
        playback: Option<PlaybackRef>,
        reply: oneshot::Sender<Result<FileSpan, ReaderError>>,
    },
    Pull(ChunkRequest),
    Refresh,
}

#[derive(Debug)]
pub(crate) struct ChunkRequest {
    pub(super) read: ReadRequest,
    pub(super) credit: ChunkCredit,
}

#[derive(Debug)]
pub(crate) struct ReadRequest {
    pub(super) span: FileSpan,
    pub(super) cursor: u64,
    pub(super) end: u64,
    pub(super) playback: Option<(PlaybackRef, u64)>,
    pub(super) reply: oneshot::Sender<Result<Bytes, ReaderError>>,
}

impl ReadRequest {
    fn playback_order(&self) -> Result<Option<u64>, ReaderError> {
        let Some((playback, order)) = &self.playback else {
            return Ok(None);
        };
        let playback = playback.upgrade().ok_or(ReaderError::Stopped)?;
        let current = *playback.order.borrow();
        if current != *order {
            return Err(ReaderError::Stopped);
        }
        if playback.superseded(*order) {
            return Err(ReaderError::Superseded);
        }
        Ok(Some(*order))
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Extent {
    piece: PieceIndex,
    offset: u32,
    len: u32,
}

impl FileSpan {
    fn extent(
        self,
        cursor: u64,
        end: u64,
        piece_length: u32,
        piece_len: impl FnOnce(u32) -> u32,
        limit: usize,
    ) -> Result<Extent, ReaderError> {
        if cursor >= end || end > self.len {
            return Err(ReaderError::InvalidRange);
        }
        let at = self
            .start
            .checked_add(cursor)
            .ok_or(ReaderError::InvalidRange)?;
        self.start
            .checked_add(end)
            .ok_or(ReaderError::InvalidRange)?;
        let pl = u64::from(piece_length);
        let piece = u32::try_from(at / pl).map_err(|_| ReaderError::InvalidRange)?;
        let offset = (at % pl) as u32;
        let len = u64::from(piece_len(piece).saturating_sub(offset))
            .min(end - cursor)
            .min(limit as u64) as u32;
        if len == 0 {
            return Err(ReaderError::InvalidRange);
        }
        Ok(Extent {
            piece: PieceIndex(piece),
            offset,
            len,
        })
    }
}

struct Pending {
    request: ChunkRequest,
    extent: Extent,
    grant: Option<ReservationTask>,
}

struct Issued {
    request: ReadRequest,
    extent: Extent,
}

#[derive(Debug)]
pub(crate) struct ChunkDone {
    id: u64,
    generation: u64,
    result: Result<Bytes, ReaderError>,
    error: Option<DiskErr>,
    permit: Permit,
    credit: ChunkCredit,
}

struct Delivery {
    request: ReadRequest,
    credit: ChunkCredit,
    generation: u64,
    piece: PieceIndex,
    result: Result<Bytes, ReaderError>,
}

#[derive(Default)]
pub(in super::super) struct ChunkReaders {
    serial: u64,
    waiting: BTreeMap<u64, Pending>,
    issued: BTreeMap<u64, Issued>,
    delivery: Vec<Delivery>,
    playback: Vec<PlaybackLease>,
    // The watermark prevents reviving an older playback owner when a newer one leaves.
    latest: u64,
    window: Option<(u64, usize)>,
    explicit: bool,
}

impl ChunkReaders {
    fn next_id(&mut self) -> u64 {
        let id = self.serial;
        self.serial = id.wrapping_add(1);
        id
    }

    pub(in crate::torrent) fn idle(&self) -> bool {
        self.waiting.is_empty() && self.delivery.is_empty()
    }
}

impl Actor {
    fn open_chunk_file(&self, file: usize) -> Result<FileSpan, ReaderError> {
        if self.removal.is_some() {
            return Err(ReaderError::Stopped);
        }
        if self.held_metadata.is_some() || self.mv.is_some() {
            return Err(ReaderError::Busy);
        }
        if self.storage_lost.is_some() || self.state == TorrentState::Error {
            return Err(ReaderError::StorageUnavailable);
        }
        let meta = self.meta.as_ref().ok_or(ReaderError::NoMetadata)?;
        let entry = meta.files.get(file).ok_or(ReaderError::InvalidFile)?;
        if entry.pad || entry.is_symlink() {
            return Err(ReaderError::InvalidFile);
        }
        let span = self
            .metainfo_span(file)
            .map_err(|_| ReaderError::InvalidFile)?;
        self.check_chunk_file(span)?;
        Ok(span)
    }

    fn check_chunk_file(&self, span: FileSpan) -> Result<(), ReaderError> {
        if self.file_prio.get(span.layout_file) == Some(&Priority::Skip) {
            return Err(ReaderError::Skipped);
        }
        Ok(())
    }

    pub(in crate::torrent) fn on_reader(&mut self, cmd: ReaderCmd) {
        match cmd {
            ReaderCmd::Open {
                file,
                playback,
                reply,
            } => {
                if reply.is_closed() {
                    return;
                }
                let span = self.open_chunk_file(file).and_then(|span| {
                    if playback.is_some() && self.chunks.explicit {
                        Err(ReaderError::Superseded)
                    } else {
                        Ok(span)
                    }
                });
                if span.is_ok()
                    && let Some(playback) = playback.and_then(|p| p.upgrade())
                {
                    self.chunks.playback.push(playback.lease());
                    self.refresh_playback();
                }
                let _ = reply.send(span);
            }
            ReaderCmd::Pull(request) => {
                if !request.read.reply.is_closed() {
                    self.queue_chunk(request);
                }
            }
            ReaderCmd::Refresh => self.pump_chunks(),
        }
    }

    fn queue_chunk(&mut self, request: ChunkRequest) {
        // The engine always configures a positive store. Also keep a positive tiny store's
        // reservation exact. With a disabled store, the independent reader budget still applies.
        let capacity = self.shared.store.capacity();
        let limit = if capacity == 0 {
            MAX_READ_CHUNK
        } else {
            capacity.min(MAX_READ_CHUNK)
        };
        let extent = request.read.span.extent(
            request.read.cursor,
            request.read.end,
            self.ctx.piece_length,
            |piece| self.ctx.piece_len(piece),
            limit,
        );
        match extent {
            Ok(extent) => {
                let id = self.chunks.next_id();
                self.chunks.waiting.insert(
                    id,
                    Pending {
                        request,
                        extent,
                        grant: None,
                    },
                );
                self.pump_chunks();
            }
            Err(error) => {
                let _ = request.read.reply.send(Err(error));
            }
        }
    }

    fn chunk_ready(&mut self, pending: &Pending) -> Result<bool, ReaderError> {
        if self.storage_lost.is_some() {
            return Err(ReaderError::StorageUnavailable);
        }
        let order = pending.request.read.playback_order()?;
        if self.mv.is_some() || self.removal.is_some() || self.recheck_drain || self.selecting() {
            return Ok(false);
        }
        self.check_chunk_file(pending.request.read.span)?;
        if self.state == TorrentState::Error {
            return Err(ReaderError::Io);
        }
        let owns_window = order == Some(self.chunks.latest);
        let have = self.picker.have(pending.extent.piece);
        if !have && self.state == TorrentState::Checking && !self.check_deferred {
            return Ok(false);
        }
        if !have && self.user_paused {
            return Err(ReaderError::Paused);
        }
        if !have && self.queued && !owns_window {
            return Err(ReaderError::Queued);
        }
        if owns_window && !self.paused && self.state != TorrentState::Checking {
            self.advance_playback(pending);
        }
        // A checker can replace the have-set after loading the resume record.
        Ok(have && self.state != TorrentState::Checking)
    }

    pub(in crate::torrent) fn pump_chunks(&mut self) {
        self.refresh_playback();
        if !self.selecting() || self.storage_lost.is_some() {
            for delivery in std::mem::take(&mut self.chunks.delivery) {
                self.deliver_chunk(delivery);
            }
        }
        if self.chunks.waiting.is_empty() {
            return;
        }
        for (id, mut pending) in std::mem::take(&mut self.chunks.waiting) {
            if pending.request.read.reply.is_closed() {
                continue;
            }
            match self.chunk_ready(&pending) {
                Err(error) => {
                    let _ = pending.request.read.reply.send(Err(error));
                }
                Ok(false) => {
                    let id = if pending.grant.take().is_some() {
                        self.chunks.next_id()
                    } else {
                        id
                    };
                    self.chunks.waiting.insert(id, pending);
                }
                Ok(true) if pending.grant.is_some() => {
                    self.chunks.waiting.insert(id, pending);
                }
                Ok(true) => {
                    let len = pending.extent.len as usize;
                    if let Some(permit) = self.shared.store.try_reserve(len) {
                        self.issue_chunk(id, pending, permit);
                    } else {
                        let store = self.shared.store.clone();
                        let io = self.ctx.io.clone();
                        pending.grant = Some(ReservationTask(tokio::spawn(async move {
                            let permit = store.reserve(len).await;
                            let _ = io.send(IoEvent::ReadGranted { id, permit });
                        })));
                        self.chunks.waiting.insert(id, pending);
                    }
                }
            }
        }
    }

    pub(in crate::torrent) fn on_chunk_granted(&mut self, id: u64, permit: Permit) {
        // If a waiting reservation was cancelled, its grant may already be in the mailbox.
        if self
            .chunks
            .waiting
            .get(&id)
            .is_none_or(|pending| pending.grant.is_none())
        {
            return;
        }
        let Some(mut pending) = self.chunks.waiting.remove(&id) else {
            return;
        };
        pending.grant = None;
        if pending.request.read.reply.is_closed() {
            return;
        }
        self.refresh_playback();
        match self.chunk_ready(&pending) {
            Ok(true) => self.issue_chunk(id, pending, permit),
            Ok(false) => {
                // A later attempt has a fresh id, so an old grant can never admit it.
                let id = self.chunks.next_id();
                self.chunks.waiting.insert(id, pending);
            }
            Err(error) => {
                let _ = pending.request.read.reply.send(Err(error));
            }
        }
    }

    fn issue_chunk(&mut self, id: u64, pending: Pending, permit: Permit) {
        let Extent { piece, offset, len } = pending.extent;
        let generation = self.storage_generation;
        let io = self.ctx.io.clone();
        let payload = self.ctx.disk_payload();
        let file = pending.request.read.span.layout_file;
        let ChunkRequest { read, credit } = pending.request;
        self.range_reads += 1;
        self.chunks.issued.insert(
            id,
            Issued {
                request: read,
                extent: pending.extent,
            },
        );
        self.submit_disk(DiskJob::Read {
            storage: Arc::clone(&self.ctx.storage),
            piece,
            offset,
            len,
            on_done: Box::new(move |result| {
                let error = result
                    .as_ref()
                    .err()
                    .map(|error| {
                        payload.error(
                            "read verified chunk",
                            Some(&payload.storage.layout().files()[file].path),
                            error,
                            true,
                        )
                    })
                    .filter(DiskErr::checked_root);
                let result = result.map_err(|_| ReaderError::Io);
                let _ = io.send(IoEvent::ChunkDone(ChunkDone {
                    id,
                    generation,
                    result,
                    error,
                    permit,
                    credit,
                }));
            }),
        });
    }

    pub(in crate::torrent) fn on_chunk_done(&mut self, done: ChunkDone) {
        let ChunkDone {
            id,
            generation,
            result,
            error,
            permit,
            credit,
        } = done;
        let Some(issued) = self.chunks.issued.remove(&id) else {
            return;
        };
        self.refresh_playback();
        debug_assert!(self.range_reads > 0);
        self.range_reads = self.range_reads.saturating_sub(1);
        if let Some(error) = error {
            self.on_payload_read_error(generation, &error);
        }
        drop(permit);
        let result = result.and_then(|bytes| {
            (bytes.len() == issued.extent.len as usize)
                .then_some(bytes)
                .ok_or(ReaderError::Io)
        });
        let delivery = Delivery {
            request: issued.request,
            credit,
            generation,
            piece: issued.extent.piece,
            result,
        };
        if self.selecting() && self.storage_lost.is_none() && !delivery.request.reply.is_closed() {
            self.chunks.delivery.push(delivery);
        } else {
            self.deliver_chunk(delivery);
        }
    }

    fn deliver_chunk(&self, delivery: Delivery) {
        if delivery.request.reply.is_closed() {
            return;
        }
        let checked = (|| {
            if delivery.generation != self.storage_generation || self.storage_lost.is_some() {
                return Err(ReaderError::StorageUnavailable);
            }
            self.check_chunk_file(delivery.request.span)?;
            delivery.request.playback_order()?;
            if self.state == TorrentState::Error {
                return Err(ReaderError::Io);
            }
            if !self.picker.have(delivery.piece) {
                return Err(ReaderError::StorageUnavailable);
            }
            Ok(())
        })();
        let result = checked.and(delivery.result).map(|bytes| {
            Bytes::from_owner(CreditedBytes {
                bytes,
                _credit: delivery.credit,
            })
        });
        let _ = delivery.request.reply.send(result);
    }

    fn refresh_playback(&mut self) {
        let mut owner_live = false;
        self.chunks.playback.retain(|playback| {
            let order = playback.order();
            if order >= self.chunks.latest {
                self.chunks.latest = order;
                if self.chunks.explicit {
                    playback.revoke(order);
                }
                owner_live = playback.active(order);
            }
            !playback.closed()
        });
        if let Some((order, file)) = self.chunks.window
            && (!owner_live
                || order != self.chunks.latest
                || self.file_prio.get(file) == Some(&Priority::Skip)
                || self.paused
                || self.state == TorrentState::Checking
                || self.state == TorrentState::Error
                || self.mv.is_some())
        {
            self.chunks.window = None;
            self.clear_streaming();
        }
    }

    /// Explicit commands displace the current owner. Previously demoted readers stay passive.
    pub(in crate::torrent) fn explicit_playback(&mut self, active: bool) {
        for playback in &self.chunks.playback {
            let order = playback.order();
            if order == self.chunks.latest {
                playback.revoke(order);
            }
        }
        self.chunks.window = None;
        self.chunks.explicit = active;
        self.pump_chunks();
    }

    pub(in crate::torrent) fn forget_streaming_window(&mut self) {
        self.chunks.window = None;
        self.chunks.explicit = self.deferred_window.is_some();
    }

    fn advance_playback(&mut self, pending: &Pending) {
        let Some((playback, order)) = &pending.request.read.playback else {
            return;
        };
        let Some(playback) = playback.upgrade() else {
            return;
        };
        let start = pending.request.read.span.start + pending.request.read.cursor;
        let len = pending.request.read.end - pending.request.read.cursor;
        let window = (*order, pending.request.read.span.layout_file);
        let fresh = self.chunks.window != Some(window);
        if self.set_playback_window(
            start,
            len,
            playback.rate.get(),
            pending.extent.piece,
            fresh,
            maintenance::now(),
        ) {
            self.chunks.window = Some(window);
        }
    }
}

#[cfg(test)]
mod tests;
