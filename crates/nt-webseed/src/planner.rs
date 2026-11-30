//! Map piece-space blocks to bounded, file-relative HTTP ranges.

use std::borrow::Cow;
use std::num::NonZeroU32;

use nt_core::{BlockRef, PieceIndex};
use nt_metainfo::Metainfo;
use thiserror::Error;

/// An inclusive HTTP byte range with a known file length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileRange {
    start: u64,
    len: NonZeroU32,
    file_len: u64,
}

impl FileRange {
    /// Constructs a non-empty range wholly within a file.
    #[must_use]
    pub fn new(start: u64, len: u32, file_len: u64) -> Option<Self> {
        let len = NonZeroU32::new(len)?;
        (start.checked_add(u64::from(len.get()))? <= file_len).then_some(Self {
            start,
            len,
            file_len,
        })
    }

    /// Inclusive file-relative start.
    #[must_use]
    pub const fn start(self) -> u64 {
        self.start
    }

    /// Inclusive file-relative end.
    #[must_use]
    pub const fn end(self) -> u64 {
        self.start + (self.len.get() - 1) as u64
    }

    /// Number of requested bytes.
    #[must_use]
    pub const fn byte_len(self) -> u32 {
        self.len.get()
    }

    /// Total file length.
    #[must_use]
    pub const fn file_len(self) -> u64 {
        self.file_len
    }

    /// Whether this range covers the whole file.
    #[must_use]
    pub fn is_whole_file(self) -> bool {
        self.start == 0 && u64::from(self.len.get()) == self.file_len
    }

    /// Value for the HTTP Range header.
    #[must_use]
    pub fn header_value(self) -> String {
        format!("bytes={}-{}", self.start(), self.end())
    }
}

/// Contiguous bytes within one original block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockSpan {
    /// Original caller request.
    pub block: BlockRef,
    /// Byte offset relative to the start of the block.
    pub offset: u32,
    /// Number of bytes in this span.
    pub len: u32,
}

/// One HTTP GET and its mapping back to the original blocks.
#[derive(Debug, PartialEq, Eq)]
pub struct RangeRequest {
    file_index: usize,
    range: FileRange,
    spans: Vec<BlockSpan>,
}

impl RangeRequest {
    /// Index into the torrent's metainfo file list.
    #[must_use]
    pub const fn file_index(&self) -> usize {
        self.file_index
    }

    /// The file-relative HTTP range.
    #[must_use]
    pub const fn range(&self) -> FileRange {
        self.range
    }

    /// Successive destinations of the response bytes, in HTTP body order.
    #[must_use]
    pub fn spans(&self) -> &[BlockSpan] {
        &self.spans
    }
}

/// A batch ready to schedule. File requests and local zero fills are in piece-space order
/// within their respective lists.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Plan {
    /// One entry per HTTP request.
    pub requests: Vec<RangeRequest>,
    /// Local zero fills for requested BEP 47 pad bytes, including pad-only blocks.
    pub padding: Vec<BlockSpan>,
}

/// The requested blocks cannot be mapped to the parsed layout.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum PlanError {
    #[error("block is empty or extends beyond its piece: {0:?}")]
    InvalidBlock(BlockRef),
    #[error("requested blocks overlap: {0:?}")]
    OverlappingBlock(BlockRef),
    #[error("torrent layout does not cover {0:?}")]
    InvalidLayout(BlockRef),
}

/// A reusable planner borrowing a parsed torrent. The caller supplies a bounded batch.
#[derive(Debug)]
pub struct Planner<'a> {
    metainfo: &'a Metainfo,
    max_request_bytes: NonZeroU32,
}

impl<'a> Planner<'a> {
    /// Creates a planner with the maximum payload size of each HTTP request.
    #[must_use]
    pub const fn new(metainfo: &'a Metainfo, max_request_bytes: NonZeroU32) -> Self {
        Self {
            metainfo,
            max_request_bytes,
        }
    }

    /// Plans all bytes in one piece as a single logical block. Use [`Self::plan_blocks`]
    /// to retain the boundaries of individual peer-sized block requests.
    pub fn plan_piece(&self, piece: PieceIndex) -> Result<Plan, PlanError> {
        self.plan_blocks(&[BlockRef {
            piece,
            offset: 0,
            len: self.metainfo.piece_len(piece),
        }])
    }

    /// Plans disjoint blocks, which may be supplied in any order. Adjacent bytes within a
    /// file are coalesced across block and piece boundaries, up to the request size limit.
    pub fn plan_blocks(&self, blocks: &[BlockRef]) -> Result<Plan, PlanError> {
        let mut blocks = Cow::Borrowed(blocks);
        if !blocks.is_sorted() {
            blocks.to_mut().sort_unstable();
        }
        let mut plan = Plan::default();
        let mut previous_end = 0;
        let mut piece = None;
        let mut piece_len = 0;
        for &block in blocks.as_ref() {
            if piece != Some(block.piece) {
                piece = Some(block.piece);
                piece_len = self.metainfo.piece_len(block.piece);
            }
            if block.len == 0 || block.offset > piece_len || block.len > piece_len - block.offset {
                return Err(PlanError::InvalidBlock(block));
            }
            let start = self.metainfo.piece_offset(block.piece) + u64::from(block.offset);
            if start < previous_end {
                return Err(PlanError::OverlappingBlock(block));
            }
            previous_end = start + u64::from(block.len);
            self.map_block(&mut plan, block, start, previous_end)?;
        }
        Ok(plan)
    }

    fn map_block(
        &self,
        plan: &mut Plan,
        block: BlockRef,
        start: u64,
        end: u64,
    ) -> Result<(), PlanError> {
        let files = &self.metainfo.files;
        let first = files.partition_point(|file| file.end() <= start);
        let mut pos = start;
        for (index, file) in files.iter().enumerate().skip(first) {
            if file.length == 0 {
                continue;
            }
            if file.offset > pos {
                break;
            }
            let slice_end = file.end().min(end);
            // Both differences are inside the validated u32-length block.
            let span = BlockSpan {
                block,
                offset: (pos - start) as u32,
                len: (slice_end - pos) as u32,
            };
            if file.pad {
                plan.padding.push(span);
            } else {
                self.add_span(plan, index, file.length, pos - file.offset, span)?;
            }
            pos = slice_end;
            if pos == end {
                return Ok(());
            }
        }
        Err(PlanError::InvalidLayout(block))
    }

    fn add_span(
        &self,
        plan: &mut Plan,
        file_index: usize,
        file_len: u64,
        mut start: u64,
        mut span: BlockSpan,
    ) -> Result<(), PlanError> {
        let max = self.max_request_bytes.get();
        while span.len > 0 {
            let take = if let Some(previous) = plan.requests.last_mut()
                && previous.file_index == file_index
                && previous.range.end() + 1 == start
                && previous.range.byte_len() < max
            {
                let take = span.len.min(max - previous.range.byte_len());
                previous.range.len = previous
                    .range
                    .len
                    .checked_add(take)
                    .ok_or(PlanError::InvalidLayout(span.block))?;
                previous.spans.push(BlockSpan { len: take, ..span });
                take
            } else {
                let take = span.len.min(max);
                let range = FileRange::new(start, take, file_len)
                    .ok_or(PlanError::InvalidLayout(span.block))?;
                plan.requests.push(RangeRequest {
                    file_index,
                    range,
                    spans: vec![BlockSpan { len: take, ..span }],
                });
                take
            };
            span.len -= take;
            span.offset += take;
            start += u64::from(take);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
