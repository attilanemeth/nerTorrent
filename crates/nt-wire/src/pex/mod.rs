//! BEP 11 peer exchange for one connection.
//!
//! Use [`PexState`] with established, announceable peers from the same torrent. Route
//! payloads using the negotiated BEP 10 ids. The caller applies torrent privacy rules
//! and schedules connections to the untrusted candidates returned by PEX.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::{Duration, Instant};

use nt_bencode::{DecodeLimits, Decoder, Dict, encode_bytes};

#[cfg(test)]
mod tests;

/// Maximum additions and, separately, maximum drops in a message, across both families.
pub const MAX_CONTACTS: usize = 50;

/// Maximum bencoded payload bytes, including unknown fields.
pub const MAX_PAYLOAD_LEN: usize = 4 * 1024;

/// Minimum interval between outgoing messages on a connection.
pub const MIN_SEND_INTERVAL: Duration = Duration::from_secs(60);

/// The one-byte flags associated with an added peer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PeerFlags(u8);

impl PeerFlags {
    /// The peer prefers encryption.
    pub const PREFERS_ENCRYPTION: Self = Self(0x01);
    /// The peer is a seed or upload-only.
    pub const SEED: Self = Self(0x02);
    /// The peer supports uTP.
    pub const UTP: Self = Self(0x04);
    /// The peer advertised holepunch support.
    pub const HOLEPUNCH: Self = Self(0x08);
    /// The peer is reachable via an outgoing connection.
    pub const REACHABLE: Self = Self(0x10);

    /// Constructs flags from their wire representation, retaining reserved bits.
    #[must_use]
    pub const fn from_bits(bits: u8) -> Self {
        Self(bits)
    }

    /// The wire representation.
    #[must_use]
    pub const fn bits(self) -> u8 {
        self.0
    }

    /// Returns whether all the given bits are set.
    #[must_use]
    pub const fn contains(self, flags: Self) -> bool {
        self.0 & flags.0 == flags.0
    }
}

/// A peer address and the flags that accompanied its announcement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PexPeer {
    /// The advertised endpoint.
    pub addr: SocketAddr,
    /// Flags associated with the endpoint.
    pub flags: PeerFlags,
}

/// A BEP 11 payload, without the BEP 10 extended id.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PexMessage {
    /// Newly connected peers.
    pub added: Vec<PexPeer>,
    /// Disconnected peers.
    pub dropped: Vec<SocketAddr>,
}

/// A malformed peer exchange payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PexError {
    /// The payload is malformed bencode.
    #[error(transparent)]
    Bencode(#[from] nt_bencode::Error),
    /// The payload is not a dictionary.
    #[error("PEX payload is not a dictionary")]
    NotDictionary,
    /// The dictionary contains no contact fields.
    #[error("PEX dictionary has no contact fields")]
    MissingContacts,
    /// A compact list or flags field has the wrong type or length.
    #[error("invalid PEX field {0}")]
    InvalidField(&'static str),
}

impl PexMessage {
    /// Decodes a payload, ignoring unknown keys and retaining at most [`MAX_CONTACTS`]
    /// additions and drops. IPv4 entries precede IPv6 entries in each result.
    pub fn decode(payload: &[u8]) -> Result<Self, PexError> {
        let value = Decoder::default().decode_with_limits(
            payload,
            DecodeLimits {
                max_input_len: MAX_PAYLOAD_LEN,
                ..DecodeLimits::default()
            },
        )?;
        let dict = value.as_dict().ok_or(PexError::NotDictionary)?;
        if !["added", "added6", "dropped", "dropped6"]
            .iter()
            .any(|key| dict.get(key.as_bytes()).is_some())
        {
            return Err(PexError::MissingContacts);
        }

        let added4 = decode_added(dict, "added", "added.f", decode_ipv4)?;
        let added6 = decode_added(dict, "added6", "added6.f", decode_ipv6)?;
        let dropped4 = compact_list(dict, "dropped")?.iter().map(decode_ipv4);
        let dropped6 = compact_list(dict, "dropped6")?.iter().map(decode_ipv6);
        Ok(Self {
            added: added4.chain(added6).take(MAX_CONTACTS).collect(),
            dropped: dropped4.chain(dropped6).take(MAX_CONTACTS).collect(),
        })
    }

    /// Encodes a canonical dictionary. Excess and duplicate entries are skipped, and a
    /// contact included as an addition is never emitted as a drop in the same message.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut added = CompactContacts::default();
        let mut flags4 = Vec::new();
        let mut flags6 = Vec::new();
        let mut added_addrs = HashSet::new();
        for peer in &self.added {
            let addr = wire_addr(peer.addr);
            if added_addrs.insert(addr) {
                added.push(addr);
                if addr.is_ipv4() {
                    flags4.push(peer.flags.bits());
                } else {
                    flags6.push(peer.flags.bits());
                }
                if added_addrs.len() == MAX_CONTACTS {
                    break;
                }
            }
        }

        let mut dropped = CompactContacts::default();
        let mut dropped_addrs = HashSet::new();
        for addr in self.dropped.iter().copied().map(wire_addr) {
            if !added_addrs.contains(&addr) && dropped_addrs.insert(addr) {
                dropped.push(addr);
                if dropped_addrs.len() == MAX_CONTACTS {
                    break;
                }
            }
        }

        let mut out = vec![b'd'];
        for (key, value) in [
            (b"added".as_slice(), added.v4.as_slice()),
            (b"added.f", &flags4),
            (b"added6", &added.v6),
            (b"added6.f", &flags6),
            (b"dropped", &dropped.v4),
            (b"dropped6", &dropped.v6),
        ] {
            if !value.is_empty() {
                encode_bytes(&mut out, key);
                encode_bytes(&mut out, value);
            }
        }
        if out.len() == 1 {
            out.extend_from_slice(b"5:added0:");
        }
        out.push(b'e');
        out
    }
}

fn byte_field<'a>(dict: &Dict<'a>, key: &'static str) -> Result<Option<&'a [u8]>, PexError> {
    dict.get(key.as_bytes())
        .map(|value| value.as_bytes().ok_or(PexError::InvalidField(key)))
        .transpose()
}

fn compact_list<'a, const N: usize>(
    dict: &Dict<'a>,
    key: &'static str,
) -> Result<&'a [[u8; N]], PexError> {
    let (entries, tail) = byte_field(dict, key)?.unwrap_or_default().as_chunks::<N>();
    if !tail.is_empty() {
        return Err(PexError::InvalidField(key));
    }
    Ok(entries)
}

fn decode_added<'a, const N: usize>(
    dict: &Dict<'a>,
    contacts_key: &'static str,
    flags_key: &'static str,
    decode_addr: fn(&[u8; N]) -> SocketAddr,
) -> Result<impl Iterator<Item = PexPeer> + use<'a, N>, PexError> {
    let contacts = compact_list(dict, contacts_key)?;
    let flags = byte_field(dict, flags_key)?;
    if flags.is_some_and(|flags| flags.len() != contacts.len()) {
        return Err(PexError::InvalidField(flags_key));
    }
    let flags = flags
        .unwrap_or_default()
        .iter()
        .copied()
        .chain(std::iter::repeat(0));
    Ok(contacts
        .iter()
        .zip(flags)
        .map(move |(entry, bits)| PexPeer {
            addr: decode_addr(entry),
            flags: PeerFlags::from_bits(bits),
        }))
}

fn decode_ipv4([a, b, c, d, hi, lo]: &[u8; 6]) -> SocketAddr {
    SocketAddr::from((
        Ipv4Addr::new(*a, *b, *c, *d),
        u16::from_be_bytes([*hi, *lo]),
    ))
}

fn decode_ipv6([ip @ .., hi, lo]: &[u8; 18]) -> SocketAddr {
    SocketAddr::from((Ipv6Addr::from(*ip), u16::from_be_bytes([*hi, *lo])))
}

fn wire_addr(addr: SocketAddr) -> SocketAddr {
    SocketAddr::new(addr.ip(), addr.port())
}

#[derive(Default)]
struct CompactContacts {
    v4: Vec<u8>,
    v6: Vec<u8>,
}

impl CompactContacts {
    fn push(&mut self, addr: SocketAddr) {
        let output = match addr.ip() {
            IpAddr::V4(ip) => {
                self.v4.extend_from_slice(&ip.octets());
                &mut self.v4
            }
            IpAddr::V6(ip) => {
                self.v6.extend_from_slice(&ip.octets());
                &mut self.v6
            }
        };
        output.extend_from_slice(&addr.port().to_be_bytes());
    }
}

/// The outgoing announcement history for a single peer connection.
#[derive(Debug)]
pub struct PexState {
    remote: SocketAddr,
    sent: HashSet<SocketAddr>,
    last_sent_at: Option<Instant>,
}

impl PexState {
    /// Starts with an empty announcement history for the given remote endpoint.
    #[must_use]
    pub fn new(remote: SocketAddr) -> Self {
        Self {
            remote: wire_addr(remote),
            sent: HashSet::new(),
            last_sent_at: None,
        }
    }

    /// Produces an update from the current connected peers, at most once per minute.
    /// Call when an outgoing message can be sent. Only emitted changes advance the
    /// history, so additions and drops beyond the cap can be sent on later calls.
    /// The caller's connection limit bounds the snapshot and the announcement history.
    #[must_use]
    pub fn next_message(
        &mut self,
        connected: impl IntoIterator<Item = PexPeer>,
        now: Instant,
    ) -> Option<PexMessage> {
        if self
            .last_sent_at
            .is_some_and(|last| now.saturating_duration_since(last) < MIN_SEND_INTERVAL)
        {
            return None;
        }

        let current: HashMap<_, _> = connected
            .into_iter()
            .map(|peer| (wire_addr(peer.addr), peer.flags))
            .filter(|(addr, _)| *addr != self.remote)
            .collect();
        let added: Vec<_> = current
            .iter()
            .filter(|(addr, _)| !self.sent.contains(addr))
            .take(MAX_CONTACTS)
            .map(|(&addr, &flags)| PexPeer { addr, flags })
            .collect();
        let dropped: Vec<_> = self
            .sent
            .iter()
            .copied()
            .filter(|addr| !current.contains_key(addr))
            .take(MAX_CONTACTS)
            .collect();
        if added.is_empty() && dropped.is_empty() {
            return None;
        }

        for addr in &dropped {
            self.sent.remove(addr);
        }
        self.sent.extend(added.iter().map(|peer| peer.addr));
        // Iteration over the history takes time proportional to the table's capacity.
        if self.sent.len() < self.sent.capacity() / 4 {
            self.sent.shrink_to_fit();
        }
        self.last_sent_at = Some(now);
        Some(PexMessage { added, dropped })
    }

    /// Returns at most [`MAX_CONTACTS`] candidate peers for the caller's connect
    /// scheduler, skipping the sender's own endpoint and repeated IP addresses.
    pub fn on_message(&self, payload: &[u8]) -> Result<Vec<PexPeer>, PexError> {
        let mut message = PexMessage::decode(payload)?;
        let mut ips = HashSet::new();
        message
            .added
            .retain(|peer| peer.addr != self.remote && ips.insert(peer.addr.ip()));
        Ok(message.added)
    }
}
