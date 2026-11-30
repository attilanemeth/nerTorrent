use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use bytes::Bytes;
use nt_bencode::{DecodeLimits, Decoder, OwnedValue, Value};

use crate::{Message, WireError, holepunch::UT_HOLEPUNCH};

/// Extended message id of the extended handshake.
pub const EXT_HANDSHAKE_ID: u8 = 0;
/// Extension name of BEP 9 (metadata exchange).
pub const UT_METADATA: &str = "ut_metadata";
/// Extension name of BEP 11 (peer exchange).
pub const UT_PEX: &str = "ut_pex";
/// Extension name of BEP 54 (`lt_donthave`: a piece we announced is gone; payload is the
/// 4-byte big-endian piece index).
pub const LT_DONTHAVE: &str = "lt_donthave";
/// Extension name of the libtorrent `upload_only` message (BEP 21 update; payload is one
/// byte, non-zero when the sender only uploads).
pub const UPLOAD_ONLY: &str = "upload_only";

/// Maximum bencoded payload bytes in an extended handshake.
pub const MAX_EXT_HANDSHAKE_PAYLOAD_LEN: usize = 16 * 1024;
/// Maximum entries per extended handshake dictionary (including the extension map) or list.
pub const MAX_EXT_HANDSHAKE_ENTRIES: usize = 128;
/// Maximum values across all containers in an extended handshake.
pub const MAX_EXT_HANDSHAKE_VALUES: usize = 512;

/// The BEP 10 extended handshake. Unknown keys are ignored when parsing.
#[derive(Clone, PartialEq, Eq, Default, Debug)]
pub struct ExtendedHandshake {
    /// `m`: extension name -> id the sender wants to receive it under (0 = disabled).
    pub m: Vec<(String, u8)>,
    /// `v`: client name and version.
    pub client: Option<String>,
    /// `p`: sender's TCP listen port.
    pub listen_port: Option<u16>,
    /// `reqq`: max outstanding requests the sender supports.
    pub reqq: Option<u32>,
    /// `yourip`: our address as seen by the sender.
    pub yourip: Option<IpAddr>,
    /// `metadata_size` (BEP 9).
    pub metadata_size: Option<u32>,
    /// `ipv4`: sender's IPv4 address.
    pub ipv4: Option<Ipv4Addr>,
    /// `ipv6`: sender's IPv6 address.
    pub ipv6: Option<Ipv6Addr>,
    /// `upload_only` (BEP 21): the sender is a partial seed and will not download.
    pub upload_only: Option<bool>,
}

impl ExtendedHandshake {
    /// Parses the payload of an `Extended { id: 0, .. }` message. Malformed optional fields
    /// are dropped; a non-dict payload is an error.
    pub fn decode(payload: &[u8]) -> Result<Self, WireError> {
        let limits = DecodeLimits {
            max_input_len: MAX_EXT_HANDSHAKE_PAYLOAD_LEN,
            max_dict_entries: MAX_EXT_HANDSHAKE_ENTRIES,
            max_list_items: MAX_EXT_HANDSHAKE_ENTRIES,
            max_values: MAX_EXT_HANDSHAKE_VALUES,
            ..DecodeLimits::default()
        };
        let value = Decoder::default()
            .decode_with_limits(payload, limits)
            .map_err(|_| WireError::BadExtendedHandshake("not valid bencode"))?;
        let Value::Dict(d) = &value else {
            return Err(WireError::BadExtendedHandshake("not a dictionary"));
        };
        let mut out = Self::default();
        if let Some(m) = d.get_dict(b"m") {
            for (k, v) in m.iter() {
                if let (Ok(name), Some(id)) = (
                    std::str::from_utf8(k),
                    v.as_int().and_then(|i| u8::try_from(i).ok()),
                ) {
                    out.m.push((name.to_owned(), id));
                }
            }
        }
        out.client = d
            .get_bytes(b"v")
            .map(|b| String::from_utf8_lossy(b).into_owned());
        out.listen_port = d.get_int(b"p").and_then(|i| u16::try_from(i).ok());
        out.reqq = d.get_int(b"reqq").and_then(|i| u32::try_from(i).ok());
        out.metadata_size = d
            .get_int(b"metadata_size")
            .and_then(|i| u32::try_from(i).ok());
        out.yourip = d.get_bytes(b"yourip").and_then(|b| match b.len() {
            4 => <[u8; 4]>::try_from(b).ok().map(|a| IpAddr::V4(a.into())),
            16 => <[u8; 16]>::try_from(b).ok().map(|a| IpAddr::V6(a.into())),
            _ => None,
        });
        out.ipv4 = d
            .get_bytes(b"ipv4")
            .and_then(|b| <[u8; 4]>::try_from(b).ok())
            .map(Ipv4Addr::from);
        out.ipv6 = d
            .get_bytes(b"ipv6")
            .and_then(|b| <[u8; 16]>::try_from(b).ok())
            .map(Ipv6Addr::from);
        out.upload_only = d.get_int(b"upload_only").map(|i| i != 0);
        Ok(out)
    }

    /// Bencodes the handshake (canonical, sorted keys).
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut m = OwnedValue::dict();
        for (name, id) in &self.m {
            m = m.with(name.as_str(), i64::from(*id));
        }
        let mut d = OwnedValue::dict().with("m", m);
        if let Some(v) = &self.client {
            d = d.with("v", v.as_str());
        }
        if let Some(p) = self.listen_port {
            d = d.with("p", i64::from(p));
        }
        if let Some(r) = self.reqq {
            d = d.with("reqq", i64::from(r));
        }
        if let Some(ip) = self.yourip {
            d = match ip {
                IpAddr::V4(a) => d.with("yourip", a.octets().as_slice()),
                IpAddr::V6(a) => d.with("yourip", a.octets().as_slice()),
            };
        }
        if let Some(s) = self.metadata_size {
            d = d.with("metadata_size", i64::from(s));
        }
        if let Some(a) = self.ipv4 {
            d = d.with("ipv4", a.octets().as_slice());
        }
        if let Some(a) = self.ipv6 {
            d = d.with("ipv6", a.octets().as_slice());
        }
        if let Some(u) = self.upload_only {
            d = d.with("upload_only", i64::from(u));
        }
        d.to_bytes()
    }

    /// The handshake as a ready-to-send message.
    #[must_use]
    pub fn to_message(&self) -> Message {
        Message::Extended {
            id: EXT_HANDSHAKE_ID,
            payload: Bytes::from(self.encode()),
        }
    }

    /// Id the sender wants `name` under, if it supports it (non-zero).
    #[must_use]
    pub fn id_of(&self, name: &str) -> Option<u8> {
        self.m
            .iter()
            .find(|(n, id)| n == name && *id != 0)
            .map(|(_, id)| *id)
    }
}

/// A recognized incoming BEP 10 message other than the extended handshake.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum IncomingExtension {
    /// Route the original payload to the BEP 9 decoder.
    Metadata,
    /// Route the original payload to the BEP 11 handler.
    Pex,
    /// The peer no longer has this piece (BEP 54).
    DontHave(u32),
    /// The peer only uploads (`true`) or has resumed downloading (`false`).
    UploadOnly(bool),
    /// Route the original payload to the BEP 55 handler.
    Holepunch,
}

/// Registry of extension names <-> ids for one connection.
///
/// *Local* ids are what we advertise in our `m` (we receive under them); *remote* ids are what
/// the peer advertised (we must send under them).
#[derive(Clone, PartialEq, Eq, Default, Debug)]
pub struct ExtensionIds {
    local: Vec<(String, u8)>,
    remote: Vec<(String, u8)>,
}

impl ExtensionIds {
    /// Empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registry with `ut_metadata = 1`, `ut_pex = 2`, `lt_donthave = 3` and `upload_only = 4`
    /// as local ids.
    #[must_use]
    pub fn with_defaults() -> Self {
        let mut s = Self::new();
        s.register_local(UT_METADATA, 1);
        s.register_local(UT_PEX, 2);
        s.register_local(LT_DONTHAVE, 3);
        s.register_local(UPLOAD_ONLY, 4);
        s
    }

    /// Registers (or replaces) a local id. Id 0 is reserved for the handshake and ignored.
    pub fn register_local(&mut self, name: &str, id: u8) {
        if id == EXT_HANDSHAKE_ID {
            return;
        }
        self.local.retain(|(n, i)| n != name && *i != id);
        self.local.push((name.to_owned(), id));
    }

    /// Applies the peer's BEP 10 `m` updates by name. Unlisted extensions keep their ids;
    /// an id of 0 removes the named extension.
    ///
    /// Callers should limit accepted handshakes per connection to bound retained entries.
    pub fn set_remote(&mut self, hs: &ExtendedHandshake) {
        for (name, id) in &hs.m {
            let existing = self.remote.iter().position(|(n, _)| n == name);
            match (existing, *id) {
                (Some(index), EXT_HANDSHAKE_ID) => {
                    self.remote.remove(index);
                }
                (Some(index), id) => self.remote[index].1 = id,
                (None, EXT_HANDSHAKE_ID) => {}
                (None, id) => self.remote.push((name.clone(), id)),
            }
        }
    }

    /// Local id for `name`.
    #[must_use]
    pub fn local_id(&self, name: &str) -> Option<u8> {
        self.local.iter().find(|(n, _)| n == name).map(|(_, i)| *i)
    }

    /// Id to send `name` messages under, from the peer's handshake.
    #[must_use]
    pub fn remote_id(&self, name: &str) -> Option<u8> {
        self.remote.iter().find(|(n, _)| n == name).map(|(_, i)| *i)
    }

    /// Name of the extension an incoming message with local id `id` belongs to.
    #[must_use]
    pub fn local_name(&self, id: u8) -> Option<&str> {
        self.local
            .iter()
            .find(|(_, i)| *i == id)
            .map(|(n, _)| n.as_str())
    }

    /// Resolves an incoming local id and decodes the partial-seed messages. Use `None` for
    /// `num_pieces` before torrent metadata is available. Unknown ids, id 0, and malformed
    /// or out-of-range partial-seed messages are ignored.
    #[must_use]
    pub fn decode_incoming(
        &self,
        id: u8,
        payload: &[u8],
        num_pieces: Option<u32>,
    ) -> Option<IncomingExtension> {
        match self.local_name(id)? {
            UT_METADATA => Some(IncomingExtension::Metadata),
            UT_PEX => Some(IncomingExtension::Pex),
            LT_DONTHAVE => {
                let piece = u32::from_be_bytes(payload.try_into().ok()?);
                num_pieces
                    .is_none_or(|count| piece < count)
                    .then_some(IncomingExtension::DontHave(piece))
            }
            UPLOAD_ONLY => Some(IncomingExtension::UploadOnly(*payload.first()? != 0)),
            UT_HOLEPUNCH => Some(IncomingExtension::Holepunch),
            _ => None,
        }
    }

    /// Our `m` entries, for building our [`ExtendedHandshake`].
    #[must_use]
    pub fn local_map(&self) -> Vec<(String, u8)> {
        self.local.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn parse_real_world_handshake() {
        let raw = b"d1:md11:lt_donthavei7e11:ut_metadatai3e6:ut_pexi1ee13:metadata_sizei31235e1:pi51413e4:reqqi250e1:v11:qBittorrent6:yourip4:\x7f\x00\x00\x01e";
        let hs = ExtendedHandshake::decode(raw).unwrap();
        assert_eq!(hs.id_of("ut_metadata"), Some(3));
        assert_eq!(hs.id_of("ut_pex"), Some(1));
        assert_eq!(hs.metadata_size, Some(31235));
        assert_eq!(hs.listen_port, Some(51413));
        assert_eq!(hs.reqq, Some(250));
        assert_eq!(hs.client.as_deref(), Some("qBittorrent"));
        assert_eq!(hs.yourip, Some(IpAddr::V4(Ipv4Addr::LOCALHOST)));
    }

    #[test]
    fn roundtrip_and_exact_bytes() {
        let hs = ExtendedHandshake {
            m: vec![(UT_METADATA.into(), 1), (UT_PEX.into(), 2)],
            client: Some("nt".into()),
            listen_port: Some(6881),
            reqq: Some(500),
            yourip: Some(IpAddr::V6(Ipv6Addr::LOCALHOST)),
            metadata_size: Some(1000),
            ipv4: Some(Ipv4Addr::new(1, 2, 3, 4)),
            ipv6: Some(Ipv6Addr::LOCALHOST),
            upload_only: Some(true),
        };
        assert_eq!(
            ExtendedHandshake::decode(&hs.encode()).unwrap().encode(),
            hs.encode()
        );
        let min = ExtendedHandshake {
            m: vec![(UT_PEX.into(), 2)],
            ..Default::default()
        };
        assert_eq!(min.encode(), b"d1:md6:ut_pexi2eee");
        assert_eq!(ExtendedHandshake::decode(&min.encode()).unwrap(), min);
    }

    #[test]
    fn upload_only_flag() {
        let on = ExtendedHandshake {
            upload_only: Some(true),
            ..Default::default()
        };
        assert_eq!(on.encode(), b"d1:mde11:upload_onlyi1ee");
        assert_eq!(ExtendedHandshake::decode(&on.encode()).unwrap(), on);
        let off = ExtendedHandshake::decode(b"d1:mde11:upload_onlyi0ee").unwrap();
        assert_eq!(off.upload_only, Some(false));
        assert_eq!(
            ExtendedHandshake::decode(b"d1:mdee").unwrap().upload_only,
            None
        );
        // A non-integer value is dropped, like any malformed optional field.
        assert_eq!(
            ExtendedHandshake::decode(b"d1:mde11:upload_only1:1e")
                .unwrap()
                .upload_only,
            None
        );
    }

    #[test]
    fn default_local_ids_are_unique() {
        let ids = ExtensionIds::with_defaults();
        let all: Vec<u8> = (1..=u8::MAX)
            .filter(|i| ids.local_name(*i).is_some())
            .collect();
        assert_eq!(all, [1, 2, 3, 4]);
    }

    #[test]
    fn default_ids_include_partial_seed_extensions() {
        let ids = ExtensionIds::with_defaults();
        assert_eq!(ids.local_id(LT_DONTHAVE), Some(3));
        assert_eq!(ids.local_id(UPLOAD_ONLY), Some(4));
        assert_eq!(ids.local_name(3), Some(LT_DONTHAVE));
    }

    #[test]
    fn incoming_extensions_use_the_local_map() {
        let mut ids = ExtensionIds::with_defaults();
        ids.register_local(LT_DONTHAVE, 10);
        ids.set_remote(&ExtendedHandshake {
            m: vec![(LT_DONTHAVE.into(), 3)],
            ..Default::default()
        });
        let piece = 1u32.to_be_bytes();
        assert_eq!(ids.decode_incoming(0, &piece, Some(2)), None);
        assert_eq!(ids.decode_incoming(3, &piece, Some(2)), None);
        assert_eq!(
            ids.decode_incoming(10, &piece, Some(2)),
            Some(IncomingExtension::DontHave(1))
        );
        assert_eq!(
            ids.decode_incoming(1, b"", None),
            Some(IncomingExtension::Metadata)
        );
        assert_eq!(
            ids.decode_incoming(2, b"", None),
            Some(IncomingExtension::Pex)
        );
        assert_eq!(ids.decode_incoming(5, b"", None), None);
        ids.register_local(UT_HOLEPUNCH, 5);
        assert_eq!(
            ids.decode_incoming(5, b"", None),
            Some(IncomingExtension::Holepunch)
        );
    }

    #[test]
    fn dont_have_checks_exact_length_and_known_piece_count() {
        let ids = ExtensionIds::with_defaults();
        let piece = 2u32.to_be_bytes();
        assert_eq!(ids.decode_incoming(3, &piece, Some(2)), None);
        assert_eq!(
            ids.decode_incoming(3, &piece, None),
            Some(IncomingExtension::DontHave(2))
        );
        assert_eq!(ids.decode_incoming(3, &piece[..3], None), None);
        assert_eq!(ids.decode_incoming(3, &[0, 0, 0, 2, 0], None), None);
    }

    #[test]
    fn upload_only_uses_the_first_byte_and_ignores_trailing_bytes() {
        let ids = ExtensionIds::with_defaults();
        assert_eq!(ids.decode_incoming(4, b"", None), None);
        assert_eq!(
            ids.decode_incoming(4, &[0, 1], None),
            Some(IncomingExtension::UploadOnly(false))
        );
        assert_eq!(
            ids.decode_incoming(4, &[2], None),
            Some(IncomingExtension::UploadOnly(true))
        );
    }

    #[test]
    fn ignores_unknown_and_bad_fields() {
        let raw = b"d1:md6:ut_pexi999ee1:pi99999e3:fooi1e6:yourip3:abce";
        let hs = ExtendedHandshake::decode(raw).unwrap();
        assert!(hs.m.is_empty());
        assert_eq!(hs.listen_port, None);
        assert_eq!(hs.yourip, None);
        assert!(ExtendedHandshake::decode(b"li1ee").is_err());
        assert!(ExtendedHandshake::decode(b"garbage").is_err());
    }

    #[test]
    fn extended_handshake_budgets() {
        for n in [
            MAX_EXT_HANDSHAKE_PAYLOAD_LEN - 1,
            MAX_EXT_HANDSHAKE_PAYLOAD_LEN,
            MAX_EXT_HANDSHAKE_PAYLOAD_LEN + 1,
        ] {
            // "d1:vNNNNN:" and the final "e" take 11 bytes.
            let payload = OwnedValue::dict().with("v", vec![b'x'; n - 11]).to_bytes();
            assert_eq!(payload.len(), n);
            assert_eq!(
                ExtendedHandshake::decode(&payload).is_ok(),
                n <= MAX_EXT_HANDSHAKE_PAYLOAD_LEN
            );
        }
        for n in [
            MAX_EXT_HANDSHAKE_ENTRIES - 1,
            MAX_EXT_HANDSHAKE_ENTRIES,
            MAX_EXT_HANDSHAKE_ENTRIES + 1,
        ] {
            let dict = (0..n).fold(OwnedValue::dict(), |dict, i| {
                dict.with(i.to_string().as_str(), 1)
            });
            for payload in [
                dict.to_bytes(),
                OwnedValue::dict().with("m", dict).to_bytes(),
            ] {
                assert_eq!(
                    ExtendedHandshake::decode(&payload).is_ok(),
                    n <= MAX_EXT_HANDSHAKE_ENTRIES
                );
            }
            let payload = OwnedValue::dict()
                .with("other", OwnedValue::List(vec![OwnedValue::Int(1); n]))
                .to_bytes();
            assert_eq!(
                ExtendedHandshake::decode(&payload).is_ok(),
                n <= MAX_EXT_HANDSHAKE_ENTRIES
            );
        }
        for n in [
            MAX_EXT_HANDSHAKE_VALUES - 1,
            MAX_EXT_HANDSHAKE_VALUES,
            MAX_EXT_HANDSHAKE_VALUES + 1,
        ] {
            let dict = (0..4).fold(OwnedValue::dict(), |dict, i| {
                let count = if i == 0 { n - 5 - 3 * 128 } else { 128 };
                dict.with(
                    i.to_string().as_str(),
                    OwnedValue::List(vec![OwnedValue::Int(1); count]),
                )
            });
            assert_eq!(
                ExtendedHandshake::decode(&dict.to_bytes()).is_ok(),
                n <= MAX_EXT_HANDSHAKE_VALUES
            );
        }
    }

    #[test]
    fn registry() {
        let mut ids = ExtensionIds::with_defaults();
        assert_eq!(ids.local_id(UT_METADATA), Some(1));
        assert_eq!(ids.local_name(2), Some(UT_PEX));
        assert_eq!(ids.remote_id(UT_METADATA), None);
        ids.set_remote(&ExtendedHandshake {
            m: vec![(UT_METADATA.into(), 9), (UT_PEX.into(), 0)],
            ..Default::default()
        });
        assert_eq!(ids.remote_id(UT_METADATA), Some(9));
        assert_eq!(ids.remote_id(UT_PEX), None);
        ids.register_local("x", 1);
        assert_eq!(ids.local_id(UT_METADATA), None);
        assert_eq!(ids.local_name(1), Some("x"));
    }

    #[test]
    fn remote_handshakes_only_change_listed_extensions() {
        let mut ids = ExtensionIds::with_defaults();
        let initial = b"d1:md11:ut_metadatai3e6:ut_pexi4eee";
        let reqq_only = b"d4:reqqi250ee";
        for payload in [initial.as_slice(), reqq_only] {
            ids.set_remote(&ExtendedHandshake::decode(payload).unwrap());
            assert_eq!(ids.remote_id(UT_METADATA), Some(3));
            assert_eq!(ids.remote_id(UT_PEX), Some(4));
        }

        ids.set_remote(&ExtendedHandshake::decode(b"d1:md11:ut_metadatai0e6:ut_pexi3eee").unwrap());
        assert_eq!(ids.remote_id(UT_METADATA), None);
        assert_eq!(ids.remote_id(UT_PEX), Some(3));
        ids.set_remote(&ExtendedHandshake::decode(b"d1:md11:ut_metadatai3eee").unwrap());
        assert_eq!(ids.remote_id(UT_METADATA), Some(3));
        assert_eq!(ids.remote_id(UT_PEX), Some(3));
        assert_eq!(ids.local_id(UT_METADATA), Some(1));
        assert_eq!(ids.local_id(UT_PEX), Some(2));
    }

    proptest! {
        #[test]
        fn remote_id_follows_the_latest_update_for_each_name(
            handshakes in prop::collection::vec(
                prop::collection::btree_map(0..8usize, 0..5u8, 0..=8), 0..16
            ),
        ) {
            let names: Vec<_> = (0..8).map(|i| format!("extension_{i}")).collect();
            let mut ids = ExtensionIds::with_defaults();
            for (i, updates) in handshakes.iter().enumerate() {
                ids.set_remote(&ExtendedHandshake {
                    m: updates.iter().map(|(&key, &id)| (names[key].clone(), id)).collect(),
                    ..Default::default()
                });
                for (key, name) in names.iter().enumerate() {
                    let expected = handshakes[..=i]
                        .iter()
                        .rev()
                        .find_map(|map| map.get(&key).copied())
                        .filter(|&id| id != 0);
                    prop_assert_eq!(ids.remote_id(name), expected);
                }
            }
        }
    }
}
