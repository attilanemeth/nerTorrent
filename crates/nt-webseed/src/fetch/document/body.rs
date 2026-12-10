use bytes::Bytes;

use crate::response::ResponseError;

/// Collects a document without allocating from the peer's declared length.
pub(super) struct CappedBody {
    max: usize,
    bytes: Vec<u8>,
}

impl CappedBody {
    pub(super) fn new(max: usize, declared: Option<u64>) -> Result<Self, ResponseError> {
        if declared.is_some_and(|len| len > max as u64) {
            return Err(ResponseError::BodyTooLarge);
        }
        Ok(Self {
            max,
            bytes: Vec::new(),
        })
    }

    pub(super) fn push(&mut self, chunk: &[u8]) -> Result<(), ResponseError> {
        let len = self.bytes.len();
        if chunk.len() > self.max - len {
            return Err(ResponseError::BodyTooLarge);
        }
        let needed = len + chunk.len();
        let capacity = self.bytes.capacity();
        if needed > capacity {
            let next = needed.max(capacity.saturating_mul(2)).min(self.max);
            self.bytes.reserve_exact(next - len);
        }
        self.bytes.extend_from_slice(chunk);
        Ok(())
    }

    pub(super) fn finish(self) -> Bytes {
        Bytes::from(self.bytes)
    }
}
