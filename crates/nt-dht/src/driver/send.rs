use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

use crate::{
    InfoHash, NodeId, Outgoing,
    krpc::{self, Body, Message, Query},
    lookup::TransactionId,
};

use super::Out;

const WINDOW: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy)]
pub(super) enum QueryTag {
    Lookup(InfoHash),
    Announce(InfoHash),
    Other,
}

#[derive(Debug, Clone, Copy)]
enum Kind {
    Reply,
    Ping,
    Lookup(QueryTag),
}

#[derive(Debug)]
pub(super) struct Packet {
    kind: Kind,
    datagram: Outgoing,
    dequeued_at: Instant,
}

impl Packet {
    pub(super) fn new(mut datagram: Outgoing, now: Instant, implied_port: bool) -> Self {
        let kind = Self::classify(&mut datagram.bytes, implied_port);
        Self {
            kind,
            datagram,
            dequeued_at: now,
        }
    }

    fn classify(bytes: &mut Vec<u8>, implied_port: bool) -> Kind {
        // These are packets produced by our encoder, not bytes received from the wire.
        // Match the fixed layout of common queries and the message type of replies.
        if let Some(args) = bytes
            .strip_prefix(b"d1:ad2:id20:")
            .and_then(|body| body.get(20..))
        {
            if args.starts_with(b"e1:q4:ping") {
                return Kind::Ping;
            }
            if args.starts_with(b"6:target20:") {
                return Kind::Lookup(QueryTag::Other);
            }
            if let Some((hash, rest)) = args
                .strip_prefix(b"9:info_hash20:")
                .and_then(|args| args.split_first_chunk::<20>())
                && rest.starts_with(b"e1:q9:get_peers")
            {
                return Kind::Lookup(QueryTag::Lookup(NodeId(*hash)));
            }
        }
        if bytes.ends_with(b"1:y1:re") || bytes.ends_with(b"1:y1:ee") {
            return Kind::Reply;
        }
        let Ok(mut message) = krpc::decode(bytes) else {
            return Kind::Reply;
        };
        let Body::Query { method, .. } = &mut message.body else {
            return Kind::Reply;
        };
        match method {
            Query::Ping => Kind::Ping,
            Query::GetPeers { info_hash, .. } | Query::GetPeersWithFlags { info_hash, .. } => {
                Kind::Lookup(QueryTag::Lookup(*info_hash))
            }
            Query::AnnouncePeer {
                info_hash,
                implied_port: implied,
                ..
            }
            | Query::AnnounceSeed {
                info_hash,
                implied_port: implied,
                ..
            } => {
                let hash = *info_hash;
                if implied_port && *implied != Some(true) {
                    *implied = Some(true);
                    *bytes = krpc::encode(&message);
                }
                Kind::Lookup(QueryTag::Announce(hash))
            }
            _ => Kind::Lookup(QueryTag::Other),
        }
    }

    fn len(&self) -> usize {
        self.datagram.bytes.len()
    }

    fn into_out(self) -> Out {
        let Outgoing { to, bytes } = self.datagram;
        Out::Send { to, bytes }
    }
}

#[derive(Debug)]
struct Debit {
    at: Instant,
    bytes: usize,
    delay: Duration,
}

/// Bytes replenish one second after sending. An indivisible control datagram
/// larger than the budget spends the entire bucket for the time it costs.
#[derive(Debug)]
pub(super) struct Budget {
    rate: usize,
    available: usize,
    debits: VecDeque<Debit>,
}

impl Budget {
    pub(super) fn new(rate: usize) -> Self {
        Self {
            rate,
            available: rate,
            debits: VecDeque::new(),
        }
    }

    pub(super) fn refill(&mut self, now: Instant) {
        while let Some(debit) = self.debits.front() {
            if now.saturating_duration_since(debit.at) < debit.delay {
                break;
            }
            self.available += debit.bytes;
            self.debits.pop_front();
        }
    }

    fn spend(&mut self, now: Instant, bytes: usize) {
        let debit = bytes.min(self.rate);
        self.available -= debit;
        if let Some(previous) = self.debits.back_mut()
            && previous.at == now
        {
            previous.bytes += debit;
        } else {
            self.debits.push_back(Debit {
                at: now,
                bytes: debit,
                delay: if bytes <= self.rate {
                    WINDOW
                } else {
                    Duration::from_secs(bytes.div_ceil(self.rate) as u64)
                },
            });
        }
    }

    fn next_refill(&self) -> Option<Instant> {
        let front = self.debits.front()?;
        front.at.checked_add(front.delay)
    }
}

/// Local lookup backlog with FIFO expiry. A blocked reply leaves subsequent
/// replies in the node, where the inbound path already applies backpressure.
#[derive(Debug)]
pub(super) struct Outbox {
    probe_reserve: usize,
    node_blocked: bool,
    reply: Option<Packet>,
    queue: VecDeque<Packet>,
    max_queued_bytes: usize,
    queued_bytes: usize,
}

impl Outbox {
    pub(super) fn new(max_queued_bytes: usize) -> Self {
        // The node provides no peek API and starts probe timers on dequeue.
        // Reserve enough credit for a Ping including all optional request metadata.
        let tx = TransactionId::default();
        let mut probe = Message::new(
            &tx,
            Body::Query {
                id: NodeId::default(),
                method: Query::Ping,
            },
        );
        probe.version = Some(&[0; 4]);
        probe.read_only = Some(true);
        Self {
            probe_reserve: krpc::encode(&probe).len(),
            node_blocked: false,
            reply: None,
            queue: VecDeque::new(),
            max_queued_bytes,
            queued_bytes: 0,
        }
    }

    pub(super) fn rekey(&mut self, id: NodeId) {
        for packet in self.reply.iter_mut().chain(&mut self.queue) {
            krpc::replace_encoded_id(&mut packet.datagram.bytes, id);
        }
    }

    pub(super) fn next_deadline(
        &self,
        now: Instant,
        max_delay: Duration,
        budget: &Budget,
    ) -> Option<Instant> {
        let front = self.queue.front();
        let expiry = front.and_then(|packet| packet.dequeued_at.checked_add(max_delay));
        let budget = if self.node_blocked || self.reply.is_some() {
            budget.next_refill()
        } else {
            front.and_then(|packet| {
                if packet.len() <= budget.available {
                    Some(now)
                } else {
                    budget.next_refill()
                }
            })
        };
        super::earliest(budget, expiry)
    }

    pub(super) fn ready_for_node(
        &mut self,
        now: Instant,
        budget: &mut Budget,
        out: &mut Vec<Out>,
    ) -> bool {
        if self
            .reply
            .as_ref()
            .is_some_and(|reply| reply.len().min(budget.rate) <= budget.available)
            && let Some(reply) = self.reply.take()
        {
            Self::send(reply, now, budget, out);
        }
        let ready = budget.rate != 0
            && self.reply.is_none()
            && budget.available >= self.probe_reserve.min(budget.rate);
        self.node_blocked = !ready;
        ready
    }

    pub(super) fn flush(
        &mut self,
        now: Instant,
        max_delay: Duration,
        permitted: impl Fn(QueryTag) -> bool,
        budget: &mut Budget,
        out: &mut Vec<Out>,
    ) {
        while let Some(front) = self.queue.front() {
            let expired = now.saturating_duration_since(front.dequeued_at) >= max_delay;
            let discard = expired || matches!(front.kind, Kind::Lookup(tag) if !permitted(tag));
            if !discard && (self.reply.is_some() || front.len() > budget.available) {
                break;
            }
            let Some(packet) = self.queue.pop_front() else {
                break;
            };
            self.queued_bytes -= packet.len();
            if !discard {
                Self::send(packet, now, budget, out);
            }
        }
    }

    pub(super) fn offer(
        &mut self,
        packet: Packet,
        now: Instant,
        permitted: impl Fn(QueryTag) -> bool,
        budget: &mut Budget,
        out: &mut Vec<Out>,
    ) {
        let bytes = packet.len();
        match packet.kind {
            Kind::Ping => Self::send(packet, now, budget, out),
            Kind::Reply if bytes.min(budget.rate) <= budget.available => {
                Self::send(packet, now, budget, out);
            }
            Kind::Reply => self.reply = Some(packet),
            Kind::Lookup(tag) if bytes <= budget.rate && permitted(tag) => {
                if self.queue.is_empty() && bytes <= budget.available {
                    Self::send(packet, now, budget, out);
                } else if bytes <= self.max_queued_bytes - self.queued_bytes {
                    self.queued_bytes += bytes;
                    self.queue.push_back(packet);
                }
            }
            // The node owns the timeout for a request we cannot send.
            Kind::Lookup(_) => {}
        }
    }

    fn send(packet: Packet, now: Instant, budget: &mut Budget, out: &mut Vec<Out>) {
        budget.spend(now, packet.len());
        out.push(packet.into_out());
    }
}

#[cfg(test)]
mod tests;
