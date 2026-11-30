use std::fmt;
use std::ops::Range;
use std::time::Instant;

use nt_core::PieceIndex;

use super::{DeadlineScheduler, playback_delay};

/// A byte range could not be mapped to playback deadlines.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeadlineRangeError {
    /// The byte range exceeds the torrent's piece space or its end overflows.
    OutOfRange,
    /// Playback must consume at least one byte per second.
    ZeroRate,
    /// A deadline lies outside the representable range of [`Instant`].
    DeadlineOverflow,
}

impl fmt::Display for DeadlineRangeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::OutOfRange => "byte range lies outside the torrent",
            Self::ZeroRate => "playback rate is zero",
            Self::DeadlineOverflow => "piece deadline is outside the clock range",
        })
    }
}

impl std::error::Error for DeadlineRangeError {}

/// A half-open range of pieces with playback deadlines computed on demand.
#[derive(Clone, Debug)]
pub struct ByteRangeDeadlines {
    pieces: Range<u32>,
    piece_length: u64,
    offset: u64,
    start: Instant,
    bytes_per_sec: u64,
}

impl ByteRangeDeadlines {
    /// The half-open range of piece indices with bytes in the requested range.
    #[must_use]
    pub fn pieces(&self) -> Range<u32> {
        self.pieces.clone()
    }

    /// Pairs ready to pass to [`DeadlineScheduler::set_deadline`], in piece order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (PieceIndex, Instant)> + use<> {
        let Self {
            ref pieces,
            piece_length,
            offset,
            start,
            bytes_per_sec,
        } = *self;
        let first = pieces.start;
        pieces.clone().map(move |piece| {
            let deadline = if piece == first {
                start
            } else {
                let bytes = u64::from(piece) * piece_length - offset;
                // Construction checks the latest deadline, bounding every earlier one.
                start + playback_delay(u128::from(bytes), bytes_per_sec)
            };
            (PieceIndex(piece), deadline)
        })
    }
}

impl DeadlineScheduler {
    /// Plan deadlines for `len` bytes starting at `offset` without changing the scheduler.
    /// Use torrent piece space (`piece_index * nominal_piece_length`), including padding.
    /// For a file range, add its file-relative offset to the file's offset in that space.
    /// Ranges may cross file boundaries. Implicit padding after a short piece counts toward
    /// the byte distance between deadlines but contributes no pieces on its own.
    ///
    /// The first covering piece is due at `start`. Later pieces are due after the byte
    /// distance from `offset` to their starts, divided by `bytes_per_sec` and rounded down
    /// to nanoseconds. Empty ranges, including at EOF, produce no deadlines.
    ///
    /// Planning takes `O(log s)` time for `s` short pieces (`O(1)` for a linear layout).
    /// The plan uses constant space and yields each deadline in constant time.
    ///
    /// # Errors
    /// Returns an error for a zero rate, an invalid byte range, or an unrepresentable deadline.
    pub fn byte_range_deadlines(
        &self,
        offset: u64,
        len: u64,
        start: Instant,
        bytes_per_sec: u64,
    ) -> Result<ByteRangeDeadlines, DeadlineRangeError> {
        if bytes_per_sec == 0 {
            return Err(DeadlineRangeError::ZeroRate);
        }
        let pieces = self
            .layout
            .covering_pieces(offset, len)
            .ok_or(DeadlineRangeError::OutOfRange)?;
        if pieces.end - pieces.start > 1 {
            let bytes = self.layout.piece_offset(pieces.end - 1) - offset;
            start
                .checked_add(playback_delay(u128::from(bytes), bytes_per_sec))
                .ok_or(DeadlineRangeError::DeadlineOverflow)?;
        }
        Ok(ByteRangeDeadlines {
            pieces,
            piece_length: u64::from(self.layout.nominal_piece_length()),
            offset,
            start,
            bytes_per_sec,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;

    #[test]
    fn linear_range_uses_exact_offsets_and_exclusive_end() {
        let start = Instant::now();
        let scheduler = DeadlineScheduler::new(4, 100, 350);
        // The first file ends at byte 190, followed by a 10-byte explicit pad file.
        let plan = scheduler
            .byte_range_deadlines(175, 125, start, 100)
            .expect("valid file-spanning range");
        assert_eq!(plan.pieces(), 1..3);
        assert_eq!(
            plan.iter().collect::<Vec<_>>(),
            [
                (PieceIndex(1), start),
                (PieceIndex(2), start + Duration::from_millis(250)),
            ]
        );

        let plan = scheduler
            .byte_range_deadlines(299, 51, start, 3)
            .expect("range ends at EOF");
        assert_eq!(plan.pieces(), 2..4);
        assert_eq!(
            plan.iter().last(),
            Some((PieceIndex(3), start + Duration::from_nanos(333_333_333)))
        );
    }

    #[test]
    fn file_aligned_ranges_use_padded_offsets_and_real_piece_ends() {
        let start = Instant::now();
        let scheduler =
            DeadlineScheduler::new(3, 100, 300).with_short_pieces(Arc::from([(0, 70), (2, 12)]));
        let plan = scheduler
            .byte_range_deadlines(65, 147, start, 100)
            .expect("a range across two file boundaries");
        assert_eq!(plan.pieces(), 0..3);
        assert_eq!(
            plan.iter().collect::<Vec<_>>(),
            [
                (PieceIndex(0), start),
                (PieceIndex(1), start + Duration::from_millis(350)),
                (PieceIndex(2), start + Duration::from_millis(1350)),
            ]
        );
        let padding = scheduler
            .byte_range_deadlines(70, 30, start, 100)
            .expect("implicit padding is inside piece space");
        assert_eq!(padding.pieces(), 1..1);
        assert_eq!(padding.iter().len(), 0);

        let plan = scheduler
            .byte_range_deadlines(70, 31, start, 100)
            .expect("range starts in padding");
        assert_eq!(plan.pieces(), 1..2);
        assert_eq!(plan.iter().next(), Some((PieceIndex(1), start)));
        assert_eq!(
            scheduler.byte_range_deadlines(212, 1, start, 100).err(),
            Some(DeadlineRangeError::OutOfRange)
        );
    }

    #[test]
    fn empty_and_invalid_ranges_are_checked() {
        let start = Instant::now();
        let scheduler = DeadlineScheduler::new(2, 100, 150);
        for (offset, pieces) in [(0, 0..0), (110, 1..1), (150, 2..2)] {
            let plan = scheduler
                .byte_range_deadlines(offset, 0, start, 100)
                .expect("empty range within torrent");
            assert_eq!(plan.pieces(), pieces);
            assert_eq!(plan.iter().len(), 0);
        }
        for (offset, len) in [(151, 0), (149, 2), (u64::MAX, 2)] {
            assert_eq!(
                scheduler
                    .byte_range_deadlines(offset, len, start, 100)
                    .err(),
                Some(DeadlineRangeError::OutOfRange)
            );
        }
        assert_eq!(
            scheduler.byte_range_deadlines(0, 1, start, 0).err(),
            Some(DeadlineRangeError::ZeroRate)
        );
        let empty = DeadlineScheduler::new(0, 0, 0);
        assert_eq!(
            empty
                .byte_range_deadlines(0, 0, start, 100)
                .expect("empty torrent")
                .pieces(),
            0..0
        );
    }

    #[test]
    fn unrepresentable_deadlines_return_an_error() {
        let mut start = Instant::now();
        for bit in (0..64).rev() {
            if let Some(next) = start.checked_add(Duration::from_secs(1 << bit)) {
                start = next;
            }
        }
        let scheduler = DeadlineScheduler::new(2, 100, 200);
        assert_eq!(
            scheduler.byte_range_deadlines(99, 2, start, 1).err(),
            Some(DeadlineRangeError::DeadlineOverflow)
        );
    }
}
