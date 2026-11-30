use bytes::{Bytes, BytesMut};

use crate::response::{BodyValidator, ResponseError};

/// Collects an exact-length response in a single allocation independent of HTTP framing.
pub(super) struct BodyBuffer {
    validator: BodyValidator,
    bytes: BytesMut,
}

impl BodyBuffer {
    /// `expected_len` is the request length used to create the validator.
    pub(super) fn new(expected_len: u32, validator: BodyValidator) -> Self {
        Self {
            validator,
            bytes: BytesMut::with_capacity(expected_len as usize),
        }
    }

    pub(super) fn push(&mut self, chunk: &[u8]) -> Result<(), ResponseError> {
        self.validator.push(chunk.len() as u64)?;
        self.bytes.extend_from_slice(chunk);
        Ok(())
    }

    pub(super) fn finish(self) -> Result<Bytes, ResponseError> {
        self.validator.finish()?;
        Ok(self.bytes.freeze())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_byte_fragments_keep_one_fixed_buffer() {
        let payload = [b'x'; 16 * 1024];
        let len = payload.len();
        let validator = BodyValidator::new(len as u64, None, len as u64).unwrap();
        let mut body = BodyBuffer::new(len as u32, validator);
        let allocation = body.bytes.as_ptr();

        assert_eq!(body.bytes.capacity(), len);
        for fragment in payload.chunks(1) {
            body.push(fragment).unwrap();
        }
        assert_eq!(body.bytes.capacity(), len);
        assert_eq!(body.bytes.as_ptr(), allocation);

        assert_eq!(body.push(b"y"), Err(ResponseError::BodyTooLarge));
        let bytes = body.finish().unwrap();
        assert_eq!(bytes.as_ptr(), allocation);
        assert_eq!(&bytes[..], &payload);
    }
}
