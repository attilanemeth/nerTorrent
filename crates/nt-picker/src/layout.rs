use std::ops::Range;
use std::sync::Arc;

/// Piece lengths shared by the regular picker and the streaming scheduler.
#[derive(Clone, Debug)]
pub(super) struct PieceLayout {
    num_pieces: u32,
    piece_length: u32,
    linear_length: u64,
    total_length: u64,
    short: Option<Arc<[(u32, u32)]>>,
}

impl PieceLayout {
    pub(super) const fn new(num_pieces: u32, piece_length: u32, total_length: u64) -> Self {
        Self {
            num_pieces,
            piece_length,
            linear_length: total_length,
            total_length,
            short: None,
        }
    }

    /// Returns true if callers must update their cached piece lengths.
    pub(super) fn set_short_pieces(&mut self, short: Arc<[(u32, u32)]>) -> bool {
        let Some(last) = self.num_pieces.checked_sub(1) else {
            return false;
        };
        if short.is_empty() && self.short.is_none() {
            return false;
        }
        let mut previous = None;
        let mut omitted = 0;
        let mut last_len = self.linear_piece_len(last);
        for &(piece, len) in short.iter() {
            if piece > last
                || len == 0
                || len > self.piece_length
                || previous.is_some_and(|prev| piece <= prev)
            {
                return false;
            }
            previous = Some(piece);
            if piece == last {
                last_len = len;
            } else {
                omitted += u64::from(self.piece_length - len);
            }
        }
        self.short = (!short.is_empty()).then_some(short);
        self.total_length = if self.short.is_some() {
            u64::from(last) * u64::from(self.piece_length) - omitted + u64::from(last_len)
        } else {
            self.linear_length
        };
        true
    }

    pub(super) const fn total_length(&self) -> u64 {
        self.total_length
    }

    pub(super) const fn nominal_piece_length(&self) -> u32 {
        self.piece_length
    }

    pub(super) const fn piece_offset(&self, piece: u32) -> u64 {
        piece as u64 * self.piece_length as u64
    }

    /// End of the last piece in piece space, which retains gaps after short pieces.
    fn piece_space_end(&self) -> u64 {
        if self.short.is_none() {
            return self.linear_length.min(self.piece_offset(self.num_pieces));
        }
        self.num_pieces.checked_sub(1).map_or(0, |last| {
            self.piece_offset(last) + u64::from(self.piece_len(last))
        })
    }

    /// Cover a byte range in piece space, trimming any leading implicit padding.
    pub(super) fn covering_pieces(&self, offset: u64, len: u64) -> Option<Range<u32>> {
        let end = offset.checked_add(len)?;
        if end > self.piece_space_end() {
            return None;
        }
        let length = u64::from(self.piece_length);
        let Some(slot) = offset.checked_div(length).map(|slot| slot as u32) else {
            return Some(0..0);
        };
        let first = slot
            + u32::from(
                slot < self.num_pieces
                    && offset - self.piece_offset(slot) >= u64::from(self.piece_len(slot)),
            );
        let past_last = if len == 0 {
            first
        } else {
            first.max(((end - 1) / length) as u32 + 1)
        };
        Some(first..past_last)
    }

    pub(super) fn piece_len(&self, piece: u32) -> u32 {
        if let Some(short) = &self.short
            && let Ok(index) = short.binary_search_by_key(&piece, |&(index, _)| index)
        {
            return short[index].1;
        }
        self.default_piece_len(piece)
    }

    pub(super) fn piece_lengths(&self) -> impl Iterator<Item = u32> + '_ {
        let mut short = self
            .short
            .as_deref()
            .unwrap_or_default()
            .iter()
            .copied()
            .peekable();
        (0..self.num_pieces).map(move |piece| match short.peek() {
            Some(&(index, len)) if index == piece => {
                short.next();
                len
            }
            _ => self.default_piece_len(piece),
        })
    }

    fn default_piece_len(&self, piece: u32) -> u32 {
        if self.short.is_some() && piece < self.num_pieces - 1 {
            self.piece_length
        } else {
            self.linear_piece_len(piece)
        }
    }

    fn linear_piece_len(&self, piece: u32) -> u32 {
        let length = u64::from(self.piece_length);
        let start = self.piece_offset(piece);
        self.linear_length.saturating_sub(start).min(length) as u32
    }
}
