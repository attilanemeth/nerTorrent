/// Errors from the wire codec. After any of these on a stream the framing is lost, so the
/// caller should drop the connection.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WireError {
    /// The handshake is not a BitTorrent handshake.
    #[error("invalid handshake")]
    BadHandshake,
    /// The announced message length exceeds the configured limit.
    #[error("message length {len} exceeds limit {max}")]
    MessageTooLong {
        /// Announced length (without the 4 byte prefix).
        len: usize,
        /// Configured maximum.
        max: usize,
    },
    /// The frame or requested block length is invalid for this message id.
    #[error("message id {id} has invalid length {len}")]
    BadLength {
        /// Message id.
        id: u8,
        /// Announced frame length (without the prefix), or requested block length.
        len: usize,
    },
    /// The extended handshake is not valid bencode or has wrong field types.
    #[error("invalid extended handshake: {0}")]
    BadExtendedHandshake(&'static str),
}
