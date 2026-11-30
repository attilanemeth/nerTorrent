//! Batched upload reads for blocks within one piece.
//!
//! Build a [`ReadBatch`] from the peer's requests and submit a [`ReadBlocksJob`] with
//! [`crate::DiskPool::try_submit_read_blocks`]. The completion runs on a disk worker and
//! returns one [`Bytes`] per request, in the original order. Adjacent and overlapping
//! ranges share one allocation. A range crossing file boundaries reads once per real
//! file segment (subject to short reads), including padding as zeros in the same buffer.
//! Admission charges the total requested bytes to the disk pool's read queue budget.
//!
//! [`crate::FilePool`] shares a byte-bounded LRU across its storages. With the default
//! configuration, a cold batch can read ahead by up to 256 KiB within its piece, and
//! later misses grow the window with the bytes already served from the piece, up to
//! the whole piece if it fits. Concurrent misses can share that read. Configure the pool with
//! [`crate::FilePool::with_read_cache`]. Disable read-ahead to cache just the requested
//! extents, or set [`ReadCacheConfig::max_bytes`]
//! to zero to disable caching. For sparse batches, the cache retains one contiguous
//! extent per piece. Use [`Storage::invalidate_piece`] on hash failure. Writes invalidate
//! automatically, and [`crate::FileStorage::close_files`] discards the storage's cached
//! data. Evicting a file handle invalidates data read through that handle.

use std::io;
use std::sync::Arc;

use bytes::Bytes;
use nt_core::{BlockRef, MAX_REQUEST_LEN, PieceIndex};

use crate::{Storage, StorageLayout};
use cache::Demand;

pub(crate) mod cache;

/// Maximum number of blocks in one disk job. Together with [`MAX_REQUEST_LEN`],
/// this bounds the job's queued metadata and the bytes of requested data.
pub const MAX_BATCH_BLOCKS: usize = 64;

/// Default byte budget for buffered upload data in a [`crate::FilePool`].
pub const DEFAULT_READ_CACHE_BYTES: usize = 8 * 1024 * 1024;

const MAX_READ_AHEAD_BYTES: usize = 256 * 1024;
const MAX_READ_AHEAD_FACTOR: usize = 16;
const READ_AHEAD_CREDIT: u64 = 4;
const READ_AHEAD_CACHE_SHARE: usize = 4;

/// Upload read cache settings for all storages sharing a [`crate::FilePool`].
#[derive(Clone, Copy, Debug)]
pub struct ReadCacheConfig {
    /// Maximum payload bytes retained by the cache. Returned slices may keep evicted
    /// buffers alive until the caller drops them. Zero disables the cache.
    pub max_bytes: usize,
    /// Attempt bounded read-ahead on a miss when a window covering the batch fits.
    pub read_ahead: bool,
}

impl Default for ReadCacheConfig {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_READ_CACHE_BYTES,
            read_ahead: true,
        }
    }
}

/// Validated requests for one piece. Unaligned, overlapping and out-of-order requests
/// are supported. Gaps are skipped when reading the requested extents.
#[derive(Clone, Debug)]
pub struct ReadBatch {
    piece: PieceIndex,
    blocks: Box<[BlockRef]>,
    span: ReadSpan,
}

impl ReadBatch {
    /// Copies at most [`MAX_BATCH_BLOCKS`] requests. The storage checks their bounds
    /// against the actual piece length before reading.
    ///
    /// # Errors
    /// `InvalidInput` for an empty or oversized batch, mixed pieces, invalid block
    /// lengths, or a range whose end overflows.
    pub fn new(piece: PieceIndex, blocks: &[BlockRef]) -> io::Result<Self> {
        if blocks.is_empty() || blocks.len() > MAX_BATCH_BLOCKS {
            return Err(invalid_batch("invalid block count"));
        }
        let mut span = ReadSpan {
            start: u32::MAX,
            end: 0,
        };
        for block in blocks {
            if block.piece != piece || block.len == 0 || block.len > MAX_REQUEST_LEN {
                return Err(invalid_batch("invalid block in batch"));
            }
            let end = block
                .offset
                .checked_add(block.len)
                .ok_or_else(|| invalid_batch("block range overflows"))?;
            span.start = span.start.min(block.offset);
            span.end = span.end.max(end);
        }
        Ok(Self {
            piece,
            blocks: blocks.into(),
            span,
        })
    }

    /// Piece shared by every request in the batch.
    #[must_use]
    pub const fn piece(&self) -> PieceIndex {
        self.piece
    }

    /// Requests in submission order, also the order of the returned data.
    #[must_use]
    pub fn blocks(&self) -> &[BlockRef] {
        &self.blocks
    }

    /// Sum of requested lengths in the batch, including overlapping requests.
    #[must_use]
    pub fn requested_bytes(&self) -> usize {
        self.blocks.iter().map(|block| block.len as usize).sum()
    }

    pub(crate) fn piece_len(&self, layout: &StorageLayout) -> io::Result<u32> {
        layout
            .piece_len(self.piece)
            .filter(|&len| self.span.end <= len)
            .ok_or_else(|| invalid_batch("block range outside piece"))
    }

    pub(crate) const fn span(&self) -> ReadSpan {
        self.span
    }

    /// Chooses the read-ahead window for a miss, given the demand history of the piece's
    /// cached windows.
    ///
    /// A cold miss reads at most [`MAX_READ_AHEAD_BYTES`] and 16 times the requested
    /// bytes, aligned so that nearby requests share it. Once peers have been served
    /// from the piece, the window grows by the piece's unused demand credit: four
    /// times the bytes served minus the bytes already read. Sequential streaming and
    /// several peers on one piece therefore reach whole-piece reads within a few
    /// misses, while the bytes read for a piece stay within four times the bytes
    /// served plus the bounded cold windows.
    pub(crate) fn read_ahead(
        &self,
        piece_len: u32,
        config: ReadCacheConfig,
        demand: Option<&Demand>,
    ) -> Option<ReadSpan> {
        if !config.read_ahead {
            return None;
        }
        let cap = config.max_bytes.min(piece_len as usize);
        // Leave room for the windows of other pieces streamed at the same time.
        let grown_cap = (config.max_bytes / READ_AHEAD_CACHE_SHARE).min(cap);
        // Small requests and sparse batches must not turn into large reads of gaps.
        let cold = MAX_READ_AHEAD_BYTES.min(self.requested_bytes() * MAX_READ_AHEAD_FACTOR);
        let credit = demand.map_or(0, |demand| {
            let earned = demand.served().saturating_mul(READ_AHEAD_CREDIT);
            usize::try_from(earned.saturating_sub(demand.read())).unwrap_or(usize::MAX)
        });
        let len = cold.min(cap).max(credit.min(grown_cap)) as u32;
        if self.span.len() > len {
            return None;
        }
        if len as usize > cold {
            // Demand-driven windows look forward from the request, without reading
            // back into bytes that earlier windows already covered.
            return Some(ReadSpan {
                start: self.span.start,
                end: self.span.start.saturating_add(len).min(piece_len),
            });
        }
        // Prefer window boundaries so nearby requests reuse the same bytes. Slide the
        // window if an unaligned request crosses a boundary or ends near the piece tail.
        let start = (self.span.start / len * len)
            .max(self.span.end.saturating_sub(len))
            .min(piece_len - len);
        Some(ReadSpan {
            start,
            end: start + len,
        })
    }

    pub(crate) fn slice(&self, data: &Bytes, start: u32) -> Vec<Bytes> {
        self.blocks
            .iter()
            .map(|block| slice_block(data, start, block))
            .collect()
    }

    pub(crate) fn read_with(
        &self,
        mut read: impl FnMut(ReadSpan) -> io::Result<Bytes>,
    ) -> io::Result<Vec<Bytes>> {
        let mut indices = [0; MAX_BATCH_BLOCKS];
        let indices = &mut indices[..self.blocks.len()];
        for (index, slot) in indices.iter_mut().enumerate() {
            *slot = index;
        }
        indices.sort_unstable_by_key(|&index| self.blocks[index].offset);

        let mut result = vec![Bytes::new(); self.blocks.len()];
        let mut order: &[usize] = indices;
        while let Some((&first, rest)) = order.split_first() {
            let first = self.blocks[first];
            let mut span = ReadSpan {
                start: first.offset,
                end: first.offset + first.len,
            };
            let mut count = 1;
            for &index in rest {
                let block = self.blocks[index];
                if block.offset > span.end {
                    break;
                }
                count += 1;
                span.end = span.end.max(block.offset + block.len);
            }
            let data = read(span)?;
            if data.len() != span.len() as usize {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            let (merged, remaining) = order.split_at(count);
            for &index in merged {
                result[index] = slice_block(&data, span.start, &self.blocks[index]);
            }
            order = remaining;
        }
        Ok(result)
    }
}

fn invalid_batch(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn slice_block(data: &Bytes, start: u32, block: &BlockRef) -> Bytes {
    let offset = (block.offset - start) as usize;
    data.slice(offset..offset + block.len as usize)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReadSpan {
    pub(crate) start: u32,
    pub(crate) end: u32,
}

impl ReadSpan {
    pub(crate) const fn len(self) -> u32 {
        self.end - self.start
    }

    pub(crate) const fn covers(self, other: Self) -> bool {
        self.start <= other.start && self.end >= other.end
    }
}

/// Completion callback for a batch. It runs on a disk worker and should return promptly.
pub type ReadBlocksCallback = Box<dyn FnOnce(io::Result<Vec<Bytes>>) + Send + 'static>;

/// A batched read to run on the existing disk pool.
pub struct ReadBlocksJob {
    /// Source storage.
    pub storage: Arc<dyn Storage>,
    /// Requested blocks.
    pub batch: ReadBatch,
    /// Completion in request order.
    pub on_done: ReadBlocksCallback,
}

impl std::fmt::Debug for ReadBlocksJob {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadBlocksJob")
            .field("batch", &self.batch)
            .finish_non_exhaustive()
    }
}

/// The disk queue could not accept this batch. The job is returned for retry or splitting.
#[derive(Debug, thiserror::Error)]
#[error("disk queue is full")]
pub struct ReadBlocksQueueFull(pub ReadBlocksJob);
