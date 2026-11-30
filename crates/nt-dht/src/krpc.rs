//! Typed KRPC messages and compact node/peer records.

mod compact;
mod envelope;
mod extensions;

use std::{
    borrow::Cow,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
};

use nt_bencode::{Decoder, Dict, encode_bytes, encode_int};

use crate::{InfoHash, NodeId};

pub use compact::{NodeContact, decode_peer, encode_peer};
pub(crate) use envelope::reply_transaction;
use extensions::*;

/// Maximum input size accepted by the decoder.
pub const MAX_INPUT_SIZE: usize = 4096;
/// Maximum number of info hashes accepted in a BEP 51 reply (4000 payload bytes).
pub const MAX_SAMPLE_HASHES: usize = 200;
/// Wire size of each BEP 33 Bloom filter.
pub const BLOOM_BYTES: usize = 256;

/// A malformed KRPC datagram.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    /// Input exceeds the parser's datagram budget.
    #[error("KRPC datagram too large")]
    Oversized,
    /// Invalid bencode.
    #[error(transparent)]
    Bencode(#[from] nt_bencode::Error),
    /// The top-level value is not a dictionary.
    #[error("KRPC message must be a dictionary")]
    Envelope,
    /// A required field is missing or a field has the wrong type or value.
    #[error("missing or invalid KRPC field {0}")]
    Field(&'static str),
    /// Invalid compact node record length.
    #[error("invalid compact node record")]
    CompactNode,
    /// Invalid compact endpoint length.
    #[error("invalid compact peer record")]
    CompactPeer,
    /// BEP 44 put signature is not 64 bytes.
    #[error("invalid Ed25519 signature length")]
    SignatureLength,
}

/// Transaction envelope. Byte strings borrow the caller's datagram on decode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message<'a> {
    /// Opaque transaction ID, echoed verbatim by the responder.
    pub transaction: &'a [u8],
    /// Optional client version field.
    pub version: Option<&'a [u8]>,
    /// Optional BEP 43 read-only flag.
    pub read_only: Option<bool>,
    /// Optional BEP 42 observation of the requester's endpoint (port zero for IP-only reports).
    pub observed_addr: Option<SocketAddr>,
    /// Message payload.
    pub body: Body<'a>,
}

impl<'a> Message<'a> {
    /// Constructs an envelope without optional metadata.
    pub fn new(transaction: &'a [u8], body: Body<'a>) -> Self {
        Self {
            transaction,
            version: None,
            read_only: None,
            observed_addr: None,
            body,
        }
    }
}

/// KRPC payload variants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Body<'a> {
    /// A request with its sender ID and method arguments.
    Query {
        /// Sender ID.
        id: NodeId,
        /// Requested operation.
        method: Query<'a>,
    },
    /// A successful reply.
    Response(Response<'a>),
    /// A remote protocol or server error.
    Error(ErrorResponse<'a>),
}

/// Arguments of a KRPC request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Query<'a> {
    /// Check node liveness.
    Ping,
    /// Find the nodes nearest to a target ID.
    FindNode {
        /// Search target.
        target: NodeId,
        /// Requested address families, if supplied.
        want: Option<Want>,
    },
    /// Find peers and obtain an announce token.
    GetPeers {
        /// Torrent key.
        info_hash: InfoHash,
        /// Requested address families, if supplied.
        want: Option<Want>,
    },
    /// Find peers with at least one BEP 33 option present.
    GetPeersWithFlags {
        /// Torrent key.
        info_hash: InfoHash,
        /// Requested address families, if supplied.
        want: Option<Want>,
        /// Request Bloom filters for seeds and non-seeds.
        scrape: Option<bool>,
        /// Request only non-seeds in the returned peer values.
        noseed: Option<bool>,
    },
    /// Publish a peer endpoint under a torrent key.
    AnnouncePeer {
        /// Torrent key.
        info_hash: InfoHash,
        /// Explicit TCP/uTP port (may be absent or ignored with implied_port).
        port: Option<u16>,
        /// Use the source UDP port.
        implied_port: Option<bool>,
        /// Opaque token obtained from the recipient.
        token: &'a [u8],
    },
    /// Publish a seed endpoint under a torrent key with BEP 33 `seed=1`.
    AnnounceSeed {
        /// Torrent key.
        info_hash: InfoHash,
        /// Explicit TCP/uTP port (may be absent or ignored with implied_port).
        port: Option<u16>,
        /// Use the source UDP port.
        implied_port: Option<bool>,
        /// Opaque token obtained from the recipient.
        token: &'a [u8],
    },
    /// Retrieve a BEP 44 item and obtain a write token.
    Get {
        /// Item key.
        target: NodeId,
        /// Request mutable values newer than this sequence.
        seq: Option<i64>,
    },
    /// Store an immutable or mutable BEP 44 item.
    Put {
        /// Complete bencoded value.
        value: Cow<'a, [u8]>,
        /// Opaque get token issued by the destination.
        token: &'a [u8],
        /// Mutable item arguments.
        mutable: Option<MutablePut<'a>>,
    },
    /// Sample BEP 51 infohashes and discover nearby nodes.
    SampleInfohashes {
        /// Target for node referrals.
        target: NodeId,
    },
    /// Unimplemented method, with its original bencoded arguments for future extensions.
    Unknown {
        /// Method name.
        name: &'a [u8],
        /// Complete bencoded argument dictionary.
        arguments: &'a [u8],
    },
}

/// BEP 32 request for compact node fields. The dual-stack driver also accepts
/// both flags together as an explicit opt-in to mixed peer values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Want {
    /// Request the nodes field.
    pub ipv4: bool,
    /// Request the nodes6 field.
    pub ipv6: bool,
}

/// Authentication fields of a BEP 44 mutable value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MutableFields<'a> {
    /// Ed25519 public key.
    pub key: &'a [u8; 32],
    /// Sequence number.
    pub seq: i64,
    /// Ed25519 signature.
    pub signature: &'a [u8; 64],
}

/// Additional arguments to a mutable put.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MutablePut<'a> {
    /// Authentication fields.
    pub signed: MutableFields<'a>,
    /// Optional binary salt.
    pub salt: Option<&'a [u8]>,
    /// Expected sequence number at the destination.
    pub cas: Option<i64>,
}

/// Optional item fields in a get response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ItemResponse<'a> {
    /// A complete bencoded immutable value.
    Immutable(Cow<'a, [u8]>),
    /// A mutable value and its authentication fields.
    Mutable {
        /// Complete bencoded value.
        value: Cow<'a, [u8]>,
        /// Authentication fields.
        signed: MutableFields<'a>,
    },
    /// The responder has a mutable value at or below the requested sequence.
    Sequence(i64),
}

/// BEP 51 sample results from one node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sample {
    /// Seconds before recomputing the subset (0 through 21600).
    pub interval: u32,
    /// Number of infohashes held by the responding node.
    pub num: usize,
    /// Infohashes sampled, possibly empty.
    pub samples: Vec<InfoHash>,
}

/// Successful reply fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response<'a> {
    /// Responder ID.
    pub id: NodeId,
    /// IPv4 contacts, including an explicitly empty list if sent.
    pub nodes: Option<Vec<NodeContact>>,
    /// IPv6 contacts, including an explicitly empty list if sent.
    pub nodes6: Option<Vec<NodeContact>>,
    /// Peers in compact form, decoded by each record's length.
    pub values: Option<Vec<SocketAddr>>,
    /// Opaque write token.
    pub token: Option<&'a [u8]>,
    /// BEP 44 get result fields.
    pub item: Option<ItemResponse<'a>>,
    /// BEP 51 sample, present even when the sample is empty.
    pub sample: Option<Sample>,
    /// BEP 33 seed filter (`BFsd`).
    pub bf_seeds: Option<&'a [u8; BLOOM_BYTES]>,
    /// BEP 33 non-seed filter (`BFpe`).
    pub bf_peers: Option<&'a [u8; BLOOM_BYTES]>,
}

impl Response<'_> {
    /// Creates an ID-only response, as used by ping and announce_peer.
    pub fn new(id: NodeId) -> Self {
        Self {
            id,
            nodes: None,
            nodes6: None,
            values: None,
            token: None,
            item: None,
            sample: None,
            bf_seeds: None,
            bf_peers: None,
        }
    }

    /// Iterates over both families of referrals.
    pub fn contacts(&self) -> impl Iterator<Item = NodeContact> + '_ {
        self.nodes.iter().chain(&self.nodes6).flatten().copied()
    }
}

/// KRPC error code and opaque error message bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrorResponse<'a> {
    /// Standard or extension error code.
    pub code: i64,
    /// Human-readable error text as transmitted.
    pub message: &'a [u8],
}

/// Decodes one complete datagram, accepting unsorted dictionaries for interoperability.
pub fn decode(bytes: &[u8]) -> Result<Message<'_>, DecodeError> {
    decode_root(&decode_envelope(bytes)?)
}

pub(crate) fn decode_envelope(bytes: &[u8]) -> Result<Dict<'_>, DecodeError> {
    if bytes.len() > MAX_INPUT_SIZE {
        return Err(DecodeError::Oversized);
    }
    match (Decoder {
        max_depth: crate::item::KRPC_DEPTH,
    })
    .decode(bytes)?
    {
        nt_bencode::Value::Dict(root) => Ok(root),
        _ => Err(DecodeError::Envelope),
    }
}

pub(crate) fn decode_root<'a>(root: &Dict<'a>) -> Result<Message<'a>, DecodeError> {
    decode_root_with_sample_limit(root, MAX_SAMPLE_HASHES)
}

pub(crate) fn decode_root_with_sample_limit<'a>(
    root: &Dict<'a>,
    max_samples: usize,
) -> Result<Message<'a>, DecodeError> {
    let transaction = required(root.get_bytes(b"t"), "t")?;
    let version = root.get_bytes(b"v");
    let read_only = flag(root, b"ro");
    let observed_addr = root.get_bytes(b"ip").and_then(decode_observed_addr);
    let body = match required(root.get_bytes(b"y"), "y")? {
        b"q" => {
            let name = required(root.get_bytes(b"q"), "q")?;
            let args = required(root.get_dict(b"a"), "a")?;
            let id = read_id(args, b"id", "id")?;
            let method = match name {
                b"ping" => Query::Ping,
                b"find_node" => Query::FindNode {
                    target: read_id(args, b"target", "target")?,
                    want: read_want(args)?,
                },
                b"get_peers" => {
                    let info_hash = read_id(args, b"info_hash", "info_hash")?;
                    let want = read_want(args)?;
                    let scrape = args.get_int(b"scrape").map(|value| value == 1);
                    let noseed = args.get_int(b"noseed").map(|value| value == 1);
                    if scrape.is_some() || noseed.is_some() {
                        Query::GetPeersWithFlags {
                            info_hash,
                            want,
                            scrape,
                            noseed,
                        }
                    } else {
                        Query::GetPeers { info_hash, want }
                    }
                }
                b"get" => Query::Get {
                    target: read_id(args, b"target", "target")?,
                    seq: optional_int(args, b"seq", "seq")?,
                },
                b"put" => read_put(args)?,
                b"sample_infohashes" => Query::SampleInfohashes {
                    target: read_id(args, b"target", "target")?,
                },
                b"announce_peer" => {
                    let implied_port = flag(args, b"implied_port");
                    let port = read_port(args, implied_port == Some(true))?;
                    let info_hash = read_id(args, b"info_hash", "info_hash")?;
                    let token = required(args.get_bytes(b"token"), "token")?;
                    if args.get_int(b"seed") == Some(1) {
                        Query::AnnounceSeed {
                            info_hash,
                            port,
                            implied_port,
                            token,
                        }
                    } else {
                        Query::AnnouncePeer {
                            info_hash,
                            port,
                            implied_port,
                            token,
                        }
                    }
                }
                _ => Query::Unknown {
                    name,
                    arguments: args.raw(),
                },
            };
            Body::Query { id, method }
        }
        b"r" => {
            let reply = required(root.get_dict(b"r"), "r")?;
            let values = reply
                .get(b"values")
                .map(|v| {
                    required(v.as_list(), "values")?
                        .iter()
                        .map(|v| decode_peer(required(v.as_bytes(), "values")?))
                        .collect::<Result<Vec<_>, _>>()
                })
                .transpose()?;
            Body::Response(Response {
                id: read_id(reply, b"id", "id")?,
                nodes: read_nodes(reply, b"nodes", "nodes", 26)?,
                nodes6: read_nodes(reply, b"nodes6", "nodes6", 38)?,
                values,
                token: optional_bytes(reply, b"token", "token")?,
                item: read_item(reply)?,
                sample: read_sample(reply, max_samples.min(MAX_SAMPLE_HASHES))?,
                bf_seeds: array(reply, b"BFsd", "BFsd")?,
                bf_peers: array(reply, b"BFpe", "BFpe")?,
            })
        }
        b"e" => {
            let error = required(root.get_list(b"e"), "e")?;
            let [code, message] = error.items() else {
                return Err(DecodeError::Field("e"));
            };
            Body::Error(ErrorResponse {
                code: required(code.as_int(), "e.code")?,
                message: required(message.as_bytes(), "e.message")?,
            })
        }
        _ => return Err(DecodeError::Field("y")),
    };
    Ok(Message {
        transaction,
        version,
        read_only,
        observed_addr,
        body,
    })
}

fn read_port(args: &Dict<'_>, implied: bool) -> Result<Option<u16>, DecodeError> {
    let port = args
        .get_int(b"port")
        .and_then(|port| u16::try_from(port).ok());
    if !implied && port.is_none_or(|port| port == 0) {
        return Err(DecodeError::Field("port"));
    }
    Ok(port)
}

fn required<T>(value: Option<T>, field: &'static str) -> Result<T, DecodeError> {
    value.ok_or(DecodeError::Field(field))
}

fn optional_bytes<'a>(
    dict: &Dict<'a>,
    key: &[u8],
    field: &'static str,
) -> Result<Option<&'a [u8]>, DecodeError> {
    dict.get(key)
        .map(|v| required(v.as_bytes(), field))
        .transpose()
}

fn read_id(dict: &Dict<'_>, key: &[u8], field: &'static str) -> Result<NodeId, DecodeError> {
    required(
        dict.get_bytes(key).and_then(|bytes| bytes.try_into().ok()),
        field,
    )
    .map(NodeId)
}

fn flag(dict: &Dict<'_>, key: &[u8]) -> Option<bool> {
    dict.get_int(key).map(|n| n != 0)
}

fn read_want(args: &Dict<'_>) -> Result<Option<Want>, DecodeError> {
    let Some(list) = args.get(b"want") else {
        return Ok(None);
    };
    let mut want = Want::default();
    for item in required(list.as_list(), "want")?.iter() {
        match required(item.as_bytes(), "want")? {
            b"n4" => want.ipv4 = true,
            b"n6" => want.ipv6 = true,
            _ => {}
        }
    }
    Ok(Some(want))
}

fn decode_observed_addr(bytes: &[u8]) -> Option<SocketAddr> {
    match bytes.len() {
        4 => Some((Ipv4Addr::from(*bytes.first_chunk::<4>()?), 0).into()),
        16 => Some((Ipv6Addr::from(*bytes.first_chunk::<16>()?), 0).into()),
        _ => decode_peer(bytes).ok(),
    }
}

fn read_nodes(
    dict: &Dict<'_>,
    key: &[u8],
    field: &'static str,
    width: usize,
) -> Result<Option<Vec<NodeContact>>, DecodeError> {
    optional_bytes(dict, key, field)?
        .map(|data| {
            if !data.len().is_multiple_of(width) {
                return Err(DecodeError::CompactNode);
            }
            data.chunks_exact(width).map(NodeContact::decode).collect()
        })
        .transpose()
}

/// Encodes a message. Standard dictionaries are emitted in canonical order.
/// Unknown methods preserve their supplied argument dictionary verbatim.
pub fn encode(message: &Message<'_>) -> Vec<u8> {
    let mut out = Vec::with_capacity(128);
    out.push(b'd');
    if let Body::Query { id, method } = &message.body {
        out.extend_from_slice(b"1:a");
        encode_query(&mut out, *id, method);
    }
    if let Body::Error(error) = &message.body {
        out.extend_from_slice(b"1:el");
        encode_int(&mut out, error.code);
        encode_bytes(&mut out, error.message);
        out.push(b'e');
    }
    if let Some(addr) = message.observed_addr {
        out.extend_from_slice(b"2:ip");
        encode_address(&mut out, addr);
    }
    let kind = match &message.body {
        Body::Query { method, .. } => {
            out.extend_from_slice(b"1:q");
            encode_bytes(&mut out, method_name(method));
            b'q'
        }
        Body::Response(response) => {
            encode_response(&mut out, response);
            b'r'
        }
        Body::Error(_) => b'e',
    };
    if let Some(read_only) = message.read_only {
        out.extend_from_slice(b"2:ro");
        encode_int(&mut out, i64::from(read_only));
    }
    out.extend_from_slice(b"1:t");
    encode_bytes(&mut out, message.transaction);
    if let Some(version) = message.version {
        out.extend_from_slice(b"1:v");
        encode_bytes(&mut out, version);
    }
    out.extend_from_slice(b"1:y1:");
    out.extend_from_slice(&[kind, b'e']);
    out
}

/// Changes only the sender ID in a locally encoded query or response.
pub(crate) fn replace_encoded_id(bytes: &mut [u8], replacement: NodeId) {
    let Ok(root) = decode_envelope(bytes) else {
        return;
    };
    let Some(id) = root
        .get_dict(b"a")
        .or_else(|| root.get_dict(b"r"))
        .and_then(|body| body.get_bytes(b"id"))
        .filter(|id| id.len() == replacement.0.len())
    else {
        return;
    };
    // The decoder borrows byte strings from the datagram.
    let offset = id.as_ptr().addr() - bytes.as_ptr().addr();
    bytes[offset..offset + replacement.0.len()].copy_from_slice(&replacement.0);
}

fn method_name<'a>(method: &Query<'a>) -> &'a [u8] {
    match method {
        Query::Ping => b"ping",
        Query::FindNode { .. } => b"find_node",
        Query::GetPeers { .. } | Query::GetPeersWithFlags { .. } => b"get_peers",
        Query::AnnouncePeer { .. } | Query::AnnounceSeed { .. } => b"announce_peer",
        Query::Get { .. } => b"get",
        Query::Put { .. } => b"put",
        Query::SampleInfohashes { .. } => b"sample_infohashes",
        Query::Unknown { name, .. } => name,
    }
}

fn encode_query(out: &mut Vec<u8>, id: NodeId, method: &Query<'_>) {
    if let Query::Unknown { arguments, .. } = method {
        out.extend_from_slice(arguments);
        return;
    }
    if let Query::Put {
        value,
        token,
        mutable,
    } = method
    {
        encode_put(out, id, value, token, *mutable);
        return;
    }
    out.extend_from_slice(b"d2:id20:");
    out.extend_from_slice(&id.0);
    match method {
        Query::Ping | Query::Unknown { .. } | Query::Put { .. } => {}
        Query::FindNode { target, want } => {
            out.extend_from_slice(b"6:target20:");
            out.extend_from_slice(&target.0);
            encode_want(out, *want);
        }
        Query::GetPeers { info_hash, want }
        | Query::GetPeersWithFlags {
            info_hash, want, ..
        } => {
            out.extend_from_slice(b"9:info_hash20:");
            out.extend_from_slice(&info_hash.0);
            if let Query::GetPeersWithFlags { scrape, noseed, .. } = method {
                encode_optional_int(out, b"6:noseed", noseed.map(i64::from));
                encode_optional_int(out, b"6:scrape", scrape.map(i64::from));
            }
            encode_want(out, *want);
        }
        Query::Get { target, seq } => {
            encode_optional_int(out, b"3:seq", *seq);
            out.extend_from_slice(b"6:target20:");
            out.extend_from_slice(&target.0);
        }
        Query::SampleInfohashes { target } => {
            out.extend_from_slice(b"6:target20:");
            out.extend_from_slice(&target.0);
        }
        Query::AnnouncePeer {
            info_hash,
            port,
            implied_port,
            token,
        }
        | Query::AnnounceSeed {
            info_hash,
            port,
            implied_port,
            token,
        } => {
            if let Some(implied_port) = implied_port {
                out.extend_from_slice(b"12:implied_port");
                encode_int(out, i64::from(*implied_port));
            }
            out.extend_from_slice(b"9:info_hash20:");
            out.extend_from_slice(&info_hash.0);
            if let Some(port) = port {
                out.extend_from_slice(b"4:port");
                encode_int(out, i64::from(*port));
            }
            if matches!(method, Query::AnnounceSeed { .. }) {
                out.extend_from_slice(b"4:seedi1e");
            }
            out.extend_from_slice(b"5:token");
            encode_bytes(out, token);
        }
    }
    out.push(b'e');
}

fn encode_want(out: &mut Vec<u8>, want: Option<Want>) {
    if let Some(want) = want {
        out.extend_from_slice(b"4:wantl");
        if want.ipv4 {
            out.extend_from_slice(b"2:n4");
        }
        if want.ipv6 {
            out.extend_from_slice(b"2:n6");
        }
        out.push(b'e');
    }
}

fn encode_address(out: &mut Vec<u8>, addr: SocketAddr) {
    let (bytes, len) = compact::peer_bytes(addr);
    encode_bytes(out, &bytes[..len]);
}

fn encode_response(out: &mut Vec<u8>, response: &Response<'_>) {
    out.extend_from_slice(b"1:rd");
    if let Some(filter) = response.bf_peers {
        out.extend_from_slice(b"4:BFpe");
        encode_bytes(out, filter);
    }
    if let Some(filter) = response.bf_seeds {
        out.extend_from_slice(b"4:BFsd");
        encode_bytes(out, filter);
    }
    out.extend_from_slice(b"2:id20:");
    out.extend_from_slice(&response.id.0);
    if let Some(sample) = &response.sample {
        out.extend_from_slice(b"8:interval");
        encode_int(out, i64::from(sample.interval));
    }
    if let Some(ItemResponse::Mutable { signed, .. }) = response.item {
        encode_key(out, signed.key);
    }
    if let Some(nodes) = &response.nodes {
        encode_nodes(out, b"5:nodes", nodes, true, 26);
    }
    if let Some(nodes) = &response.nodes6 {
        encode_nodes(out, b"6:nodes6", nodes, false, 38);
    }
    if let Some(sample) = &response.sample {
        encode_sample(out, sample);
    }
    match response.item {
        Some(ItemResponse::Mutable { signed, .. }) => encode_signed_tail(out, signed),
        Some(ItemResponse::Sequence(seq)) => encode_optional_int(out, b"3:seq", Some(seq)),
        _ => {}
    }
    if let Some(token) = response.token {
        out.extend_from_slice(b"5:token");
        encode_bytes(out, token);
    }
    if let Some(ItemResponse::Immutable(value) | ItemResponse::Mutable { value, .. }) =
        &response.item
    {
        out.extend_from_slice(b"1:v");
        out.extend_from_slice(value);
    }
    if let Some(peers) = &response.values {
        out.extend_from_slice(b"6:valuesl");
        for &peer in peers {
            encode_address(out, peer);
        }
        out.push(b'e');
    }
    out.push(b'e');
}

fn encode_nodes(out: &mut Vec<u8>, key: &[u8], nodes: &[NodeContact], ipv4: bool, width: usize) {
    let matching = || nodes.iter().filter(|n| n.addr.is_ipv4() == ipv4);
    out.extend_from_slice(key);
    out.extend_from_slice((matching().count() * width).to_string().as_bytes());
    out.push(b':');
    for node in matching() {
        node.encode(out);
    }
}

#[cfg(test)]
mod tests;
