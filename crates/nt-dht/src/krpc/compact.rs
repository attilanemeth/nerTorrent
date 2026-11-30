use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};

use crate::NodeId;

use super::DecodeError;

/// A DHT node ID with its UDP endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeContact {
    /// Remote node ID.
    pub id: NodeId,
    /// Remote UDP address.
    pub addr: SocketAddr,
}

impl NodeContact {
    /// Appends a 26-byte IPv4 or 38-byte IPv6 compact node record.
    pub fn encode(self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.id.0);
        encode_peer(self.addr, out);
    }

    /// Decodes one compact node record.
    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        let (id, peer) = bytes.split_first_chunk().ok_or(DecodeError::CompactNode)?;
        let addr = decode_peer(peer).map_err(|_| DecodeError::CompactNode)?;
        Ok(Self {
            id: NodeId(*id),
            addr,
        })
    }
}

/// Appends a 6-byte IPv4 or 18-byte IPv6 compact endpoint.
pub fn encode_peer(addr: SocketAddr, out: &mut Vec<u8>) {
    let (data, len) = peer_bytes(addr);
    out.extend_from_slice(&data[..len]);
}

/// Decodes a compact endpoint in either address family.
pub fn decode_peer(bytes: &[u8]) -> Result<SocketAddr, DecodeError> {
    match bytes {
        [a, b, c, d, hi, lo] => Ok((
            Ipv4Addr::new(*a, *b, *c, *d),
            u16::from_be_bytes([*hi, *lo]),
        )
            .into()),
        [ip @ .., hi, lo] if ip.len() == 16 => {
            let octets = <[u8; 16]>::try_from(ip).map_err(|_| DecodeError::CompactPeer)?;
            Ok((Ipv6Addr::from(octets), u16::from_be_bytes([*hi, *lo])).into())
        }
        _ => Err(DecodeError::CompactPeer),
    }
}

pub(super) fn peer_bytes(addr: SocketAddr) -> ([u8; 18], usize) {
    let mut bytes = [0; 18];
    let len = match addr {
        SocketAddr::V4(addr) => {
            bytes[..4].copy_from_slice(&addr.ip().octets());
            4
        }
        SocketAddr::V6(addr) => {
            bytes[..16].copy_from_slice(&addr.ip().octets());
            16
        }
    };
    bytes[len..len + 2].copy_from_slice(&addr.port().to_be_bytes());
    (bytes, len + 2)
}
