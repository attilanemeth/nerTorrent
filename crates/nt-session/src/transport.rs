//! The byte stream under a peer connection: TCP or uTP, statically dispatched.

use std::io;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::utp::UtpStream;

/// Which transport a connection uses (and, in config and memory, which one worked).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TransportKind {
    Tcp,
    Utp,
}

/// A connected stream. An enum, not a trait object: the peer loop's reads and writes cost one
/// predictable branch.
#[derive(Debug)]
pub(crate) enum Transport {
    Tcp(TcpStream),
    Utp(UtpStream),
}

impl Transport {
    pub(crate) const fn kind(&self) -> TransportKind {
        match self {
            Self::Tcp(_) => TransportKind::Tcp,
            Self::Utp(_) => TransportKind::Utp,
        }
    }

    /// Appends what arrives to `buf`; `Ok(0)` means the peer closed. Cancel-safe.
    pub(crate) async fn read_buf(&mut self, buf: &mut BytesMut) -> io::Result<usize> {
        match self {
            Self::Tcp(s) => s.read_buf(buf).await,
            Self::Utp(s) => s.read_buf(buf).await,
        }
    }

    /// Writes all of `data` (copied for uTP; use [`Self::write_bytes`] for large writes).
    pub(crate) async fn write_all(&mut self, data: &[u8]) -> io::Result<()> {
        match self {
            Self::Tcp(s) => s.write_all(data).await,
            Self::Utp(s) => s.write_bytes(Bytes::copy_from_slice(data)).await,
        }
    }

    /// Writes all of `data`; uTP takes the buffer without copying it.
    pub(crate) async fn write_bytes(&mut self, data: Bytes) -> io::Result<()> {
        match self {
            Self::Tcp(s) => s.write_all(&data).await,
            Self::Utp(s) => s.write_bytes(data).await,
        }
    }

    pub(crate) fn set_nodelay(&self) -> io::Result<()> {
        match self {
            Self::Tcp(s) => s.set_nodelay(true),
            Self::Utp(_) => Ok(()),
        }
    }
}
