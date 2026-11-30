use std::{borrow::Cow, net::SocketAddr, time::Instant};

use nt_core::net::can_share_contact;

use crate::{
    Item, ItemError, MutableItem, NodeId,
    item::{self, validate_seq},
    krpc::{self, Body, ErrorResponse, Message, MutablePut, Query, Response, Want},
    routing::K,
    token::TokenManager,
};

use super::{
    Dht, IncomingError, Outgoing,
    items::{StoreError, wire_item},
    peers::{Peer, scrape_filters},
};

const MAX_REPLY_PEERS: usize = 24;
pub(super) const MAX_DATAGRAM: usize = 1024;
// The IPv6 minimum MTU minus the IPv6 and UDP headers.
pub(super) const MAX_ITEM_REPLY_DATAGRAM: usize = 1280 - 40 - 8;
// Large BEP 44 puts can still exceed the minimum MTU with salt, CAS or long
// remote tokens. Allow up to a 1500-byte MTU with IPv6 and UDP headers.
pub(super) const MAX_PUT_DATAGRAM: usize = 1500 - 40 - 8;
pub(super) const MAX_REPLY_BYTES: usize = 64 * MAX_DATAGRAM;
// Fits the IPv6 observed address, version, token and both empty compact lists.
pub(super) const MAX_REPLY_OVERHEAD: usize = 128;

impl Dht {
    pub(super) fn reserve_reply(
        &self,
        limit: usize,
        sibling: Option<&Self>,
    ) -> Result<(), IncomingError> {
        let queued = self.reply_bytes + sibling.map_or(0, |node| node.reply_bytes);
        if queued + limit > MAX_REPLY_BYTES {
            return Err(IncomingError::Backpressure);
        }
        Ok(())
    }

    pub(super) fn answer(
        &mut self,
        src: SocketAddr,
        tx: &[u8],
        method: Query<'_>,
        now: Instant,
        limit: usize,
        sibling: Option<&Self>,
    ) -> Result<(), IncomingError> {
        let mut reply = Response::new(self.id);
        let shared_tokens = sibling.filter(|_| !self.ipv4).map(|node| &node.tokens);
        let write_tokens = shared_tokens.unwrap_or(&self.tokens);
        let token;
        let filters;
        match method {
            Query::Ping => {}
            Query::FindNode { target, want } => {
                self.fill_nodes(&mut reply, target, want, src, now, sibling);
            }
            Query::GetPeers { info_hash, want }
            | Query::GetPeersWithFlags {
                info_hash, want, ..
            } => {
                self.fill_nodes(&mut reply, info_hash, want, src, now, sibling);
                let visible = |peer: &&Peer| can_share_contact(peer.addr.ip(), src.ip());
                let local = || self.peers.records(info_hash, now).filter(visible);
                let other = || {
                    sibling
                        .filter(|_| want.is_some_and(|want| want.ipv4 && want.ipv6))
                        .into_iter()
                        .flat_map(|node| node.peers.records(info_hash, now))
                        .filter(visible)
                };
                if matches!(
                    method,
                    Query::GetPeersWithFlags {
                        scrape: Some(true),
                        ..
                    }
                ) {
                    filters = scrape_filters(local().chain(other()));
                    if let Some((seeds, peers)) = &filters {
                        reply.bf_seeds = Some(seeds.bytes());
                        reply.bf_peers = Some(peers.bytes());
                    }
                }
                let noseed = matches!(
                    method,
                    Query::GetPeersWithFlags {
                        noseed: Some(true),
                        ..
                    }
                );
                let mut local = local().filter(|peer| !noseed || !peer.seed);
                let mut other = other().filter(|peer| !noseed || !peer.seed);
                let peers: Vec<_> = std::iter::from_fn(|| {
                    let pair = [local.next(), other.next()];
                    pair.iter().any(Option::is_some).then_some(pair)
                })
                .flatten()
                .flatten()
                .take(MAX_REPLY_PEERS)
                .map(|peer| peer.addr)
                .collect();
                reply.values = (!peers.is_empty()).then_some(peers);
                token = write_tokens.issue(src.ip());
                reply.token = Some(&token);
            }
            Query::AnnouncePeer {
                info_hash,
                implied_port,
                port,
                token,
            }
            | Query::AnnounceSeed {
                info_hash,
                implied_port,
                port,
                token,
            } => {
                if !write_tokens.verify(src.ip(), token) {
                    return self.reply_error(src, tx, 203, b"Invalid token");
                }
                let mut peer = src;
                if implied_port != Some(true)
                    && let Some(port) = port
                {
                    peer.set_port(port);
                }
                let seed = matches!(method, Query::AnnounceSeed { .. });
                if !self.peers.insert(info_hash, peer, seed, now) {
                    return self.reply_error(src, tx, 202, b"Peer store full");
                }
            }
            Query::Get { target, seq } => {
                if let Some(seq) = seq
                    && validate_seq(seq).is_err()
                {
                    return self.reply_error(src, tx, 203, b"Invalid sequence");
                }
                self.fill_nodes(&mut reply, target, None, src, now, None);
                token = write_tokens.issue_item(src.ip(), target);
                reply.token = Some(&token);
                reply.item = self.items.get(target, now).map(|item| wire_item(item, seq));
            }
            Query::Put {
                value,
                token,
                mutable,
            } => {
                if let Err((code, message)) =
                    self.accept_put(src, value, token, mutable, now, shared_tokens)
                {
                    return self.reply_error(src, tx, code, message);
                }
            }
            Query::SampleInfohashes { target } => {
                self.fill_nodes(&mut reply, target, None, src, now, None);
                let entropy = if self.limits.reply_samples == 0 {
                    [0; 32]
                } else {
                    let nonce = self.next_nonce();
                    self.tokens.derive(b"sample-infohashes", nonce)
                };
                reply.sample = Some(self.peers.sample(now, entropy, self.limits.reply_samples));
            }
            Query::Unknown { .. } => {
                return self.reply_error(src, tx, 204, b"Method unknown");
            }
        }
        let mut packet = self.make_reply(src, tx, Body::Response(reply));
        let mut bytes = krpc::encode(&packet);
        if bytes.len() > limit
            && let Body::Response(reply) = &mut packet.body
            && reply.bf_seeds.is_some()
            && reply.nodes.is_some()
            && reply.nodes6.is_some()
        {
            // Preserve referrals in the requester's family when space is tight.
            if src.is_ipv4() {
                reply.nodes6 = None;
            } else {
                reply.nodes = None;
            }
            bytes = krpc::encode(&packet);
        }
        if bytes.len() > limit
            && let Body::Response(reply) = &mut packet.body
            && reply.values.is_some()
        {
            trim_peers(reply, bytes.len() - limit);
            bytes = krpc::encode(&packet);
        }
        if bytes.len() > limit
            && let Body::Response(reply) = &mut packet.body
        {
            if reply.item.is_some() || reply.token.is_some() {
                trim_nodes(reply, bytes.len() - limit);
            } else {
                reply
                    .nodes
                    .iter_mut()
                    .chain(&mut reply.nodes6)
                    .for_each(Vec::clear);
                reply.values = None;
            }
            bytes = krpc::encode(&packet);
        }
        if bytes.len() > limit
            && let Body::Response(reply) = &mut packet.body
            && let Some(sample) = &mut reply.sample
        {
            let excess = (bytes.len() - limit).div_ceil(20);
            sample
                .samples
                .truncate(sample.samples.len().saturating_sub(excess));
            bytes = krpc::encode(&packet);
        }
        if bytes.len() > limit
            && matches!(&packet.body, Body::Response(reply) if reply.item.is_some())
        {
            // Keep the item and write token when a full value leaves no
            // space for optional envelope metadata.
            packet.observed_addr = None;
            bytes = krpc::encode(&packet);
            if bytes.len() > limit && packet.version.is_some() {
                packet.version = None;
                bytes = krpc::encode(&packet);
            }
            if bytes.len() > limit
                && let Body::Response(reply) = &mut packet.body
            {
                for nodes in [&mut reply.nodes, &mut reply.nodes6] {
                    if nodes.as_ref().is_some_and(Vec::is_empty) {
                        *nodes = None;
                    }
                }
                bytes = krpc::encode(&packet);
            }
        }
        if bytes.len() > limit {
            return self.reply_error(
                src,
                tx,
                203,
                b"Transaction ID leaves insufficient reply space",
            );
        }
        self.queue_reply(src, bytes)
    }

    fn accept_put(
        &mut self,
        src: SocketAddr,
        value: Cow<'_, [u8]>,
        token: &[u8],
        mutable: Option<MutablePut<'_>>,
        now: Instant,
        shared_tokens: Option<&TokenManager>,
    ) -> Result<(), (i64, &'static [u8])> {
        if value.len() > item::MAX_VALUE_BYTES {
            return Err(item_error(ItemError::ValueTooLarge));
        }
        if let Some(salt) = mutable.and_then(|put| put.salt) {
            item::validate_salt(salt).map_err(item_error)?;
        }
        // BEP 44 target SHA-1 stays on the DHT task: the value is at most 1000
        // bytes, and mutable targets hash only a 32-byte key and bounded salt.
        let target = match mutable {
            Some(mutable) => {
                item::mutable_target(mutable.signed.key, mutable.salt.unwrap_or_default())
            }
            None => item::immutable_target(&value),
        };
        if !shared_tokens
            .unwrap_or(&self.tokens)
            .verify_item(src.ip(), target, token)
        {
            return Err((203, b"Invalid token"));
        }
        let (item, cas) = match mutable {
            Some(mutable) => {
                if mutable.cas.is_some_and(|cas| cas < 0) {
                    return Err((203, b"Invalid CAS sequence"));
                }
                (
                    Item::Mutable(MutableItem {
                        key: *mutable.signed.key,
                        signature: *mutable.signed.signature,
                        seq: mutable.signed.seq,
                        salt: mutable.salt.unwrap_or_default().to_vec(),
                        value: value.into_owned(),
                    }),
                    mutable.cas,
                )
            }
            None => (Item::Immutable(value.into_owned()), None),
        };
        item.validate().map_err(item_error)?;
        self.items
            .put(target, item, cas, now)
            .map_err(|error| -> (i64, &'static [u8]) {
                match error {
                    StoreError::Full => (202, b"Item store full"),
                    StoreError::CasMismatch => (301, b"CAS mismatch"),
                    StoreError::StaleSequence => (302, b"Sequence number is not newer"),
                    StoreError::Conflict => (203, b"Conflicting item"),
                }
            })
    }

    fn fill_nodes(
        &self,
        reply: &mut Response<'_>,
        target: NodeId,
        want: Option<Want>,
        src: SocketAddr,
        now: Instant,
        sibling: Option<&Self>,
    ) {
        let for_family = |ipv4| {
            let node = if self.ipv4 == ipv4 {
                Some(self)
            } else {
                sibling
            };
            node.into_iter()
                .flat_map(|node| {
                    node.routing.closest_good_where(target, K, now, |contact| {
                        contact.addr != src && can_share_contact(contact.addr.ip(), src.ip())
                    })
                })
                .collect()
        };
        if want.map_or(self.ipv4, |want| want.ipv4) {
            reply.nodes = Some(for_family(true));
        }
        if want.map_or(!self.ipv4, |want| want.ipv6) {
            reply.nodes6 = Some(for_family(false));
        }
    }

    fn make_reply<'a>(&'a self, src: SocketAddr, tx: &'a [u8], body: Body<'a>) -> Message<'a> {
        let mut message = Message::new(tx, body);
        message.version = self.config.version.as_ref().map(<[u8; 4]>::as_slice);
        message.observed_addr = Some(src);
        message
    }

    pub(super) fn reply_error(
        &mut self,
        src: SocketAddr,
        tx: &[u8],
        code: i64,
        message: &[u8],
    ) -> Result<(), IncomingError> {
        let bytes =
            krpc::encode(&self.make_reply(src, tx, Body::Error(ErrorResponse { code, message })));
        self.queue_reply(src, bytes)
    }

    fn queue_reply(&mut self, to: SocketAddr, bytes: Vec<u8>) -> Result<(), IncomingError> {
        if bytes.len() > MAX_ITEM_REPLY_DATAGRAM {
            return Err(IncomingError::ReplyTooLarge);
        }
        self.reply_bytes += bytes.len();
        self.replies.push_back(Outgoing { to, bytes });
        Ok(())
    }
}

fn trim_peers(reply: &mut Response<'_>, mut excess: usize) {
    if let Some(peers) = &mut reply.values {
        while excess != 0 {
            let Some(peer) = peers.pop() else { break };
            let wire_size = if peer.is_ipv4() { 8 } else { 21 };
            excess = excess.saturating_sub(wire_size);
        }
        if peers.is_empty() {
            reply.values = None;
        }
    }
}

fn trim_nodes(reply: &mut Response<'_>, mut excess: usize) {
    for (nodes, width) in [(&mut reply.nodes6, 38), (&mut reply.nodes, 26)] {
        if let Some(nodes) = nodes {
            let remove = nodes.len().min(excess.div_ceil(width));
            nodes.truncate(nodes.len() - remove);
            excess = excess.saturating_sub(remove * width);
        }
    }
}

fn item_error(error: ItemError) -> (i64, &'static [u8]) {
    match error {
        ItemError::ValueTooLarge => (205, b"Value too large"),
        ItemError::InvalidSignature => (206, b"Invalid signature"),
        ItemError::SaltTooLarge => (207, b"Salt too large"),
        ItemError::InvalidValue => (203, b"Invalid bencoded value"),
        ItemError::InvalidSequence => (203, b"Invalid sequence"),
        ItemError::InvalidCas => (203, b"Invalid CAS sequence"),
    }
}
