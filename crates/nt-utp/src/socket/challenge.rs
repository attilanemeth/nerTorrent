use std::collections::{BTreeSet, HashMap, VecDeque};
use std::hash::{BuildHasher, RandomState};
use std::net::{IpAddr, SocketAddr};
use std::time::{Duration, Instant};

use crate::Time;
use crate::packet::{Header, PacketType};

use super::ConnectionKey;

const MAX_PENDING_REPLIES: usize = 64;
const MAX_CHALLENGED_SOURCES: usize = 64;

/// Overflow challenges carry a keyed, short-lived tag in the responder's
/// initial sequence. The 16-bit wire field is a reachability check, not authentication.
#[derive(Debug)]
pub(super) struct Challenges {
    key: RandomState,
    origin: Option<Instant>,
    lifetime: Duration,
    pending: VecDeque<(ConnectionKey, Header, Instant)>,
    issued: HashMap<IpAddr, Instant>,
    issued_by_time: BTreeSet<(Instant, IpAddr)>,
}

impl Challenges {
    pub(super) fn new(lifetime: Duration) -> Self {
        Self {
            key: RandomState::new(),
            origin: None,
            lifetime,
            pending: VecDeque::new(),
            issued: HashMap::new(),
            issued_by_time: BTreeSet::new(),
        }
    }

    pub(super) fn enqueue(&mut self, key: ConnectionKey, syn: Header, now: Instant) {
        if self.pending.len() == MAX_PENDING_REPLIES {
            self.pending.pop_front();
        }
        self.pending.push_back((key, syn, now));
    }

    pub(super) fn active(&self, ip: IpAddr, now: Instant) -> bool {
        self.issued.get(&ip).is_some_and(|&at| self.recent(at, now))
            || self
                .pending
                .iter()
                .rev()
                .any(|&(key, _, at)| self.recent(at, now) && key.remote.ip().to_canonical() == ip)
    }

    pub(super) fn cancel(&mut self, key: ConnectionKey) {
        self.pending.retain(|&(pending, _, _)| pending != key);
    }

    pub(super) fn cancel_remote(&mut self, remote: SocketAddr) {
        self.pending.retain(|&(key, _, _)| key.remote != remote);
    }

    pub(super) fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    pub(super) fn poll(&mut self, time: Time, window: u32) -> Option<(ConnectionKey, Header)> {
        while let Some((key, syn, received_at)) = self.pending.pop_front() {
            if !self.recent(received_at, time.now) {
                continue;
            }
            if !self.record_reply(key.remote.ip().to_canonical(), time.now) {
                continue;
            }
            let origin = *self.origin.get_or_insert(time.now);
            let epoch = self.epoch(origin, time.now);
            let header = Header {
                packet_type: PacketType::State,
                connection_id: syn.connection_id,
                timestamp_microseconds: time.timestamp_microseconds,
                timestamp_difference_microseconds: time
                    .timestamp_microseconds
                    .wrapping_sub(syn.timestamp_microseconds),
                wnd_size: window,
                seq_nr: self.tag(key, syn.seq_nr, epoch),
                ack_nr: syn.seq_nr,
            };
            return Some((key, header));
        }
        None
    }

    pub(super) fn confirm(&self, key: ConnectionKey, header: Header, now: Instant) -> Option<u16> {
        let &last_reply = self.issued.get(&key.remote.ip().to_canonical())?;
        if !self.recent(last_reply, now)
            || !matches!(
                header.packet_type,
                PacketType::State | PacketType::Data | PacketType::Fin
            )
        {
            return None;
        }
        // The initiator consumes SYN and echoes our first sequence minus one.
        let syn_seq = header.seq_nr.wrapping_sub(1);
        let challenge = header.ack_nr.wrapping_add(1);
        let epoch = self.epoch(self.origin?, now);
        (challenge == self.tag(key, syn_seq, epoch)
            || (epoch > 0 && challenge == self.tag(key, syn_seq, epoch - 1)))
        .then_some(challenge)
    }

    fn record_reply(&mut self, ip: IpAddr, now: Instant) -> bool {
        while let Some(&(at, source)) = self.issued_by_time.first() {
            if self.recent(at, now) {
                break;
            }
            self.issued_by_time.pop_first();
            self.issued.remove(&source);
        }
        // Keep every live source so a duplicate SYN cannot change handshake
        // mode while a previously sent challenge can still be confirmed.
        if self.issued.len() == MAX_CHALLENGED_SOURCES && !self.issued.contains_key(&ip) {
            return false;
        }
        if let Some(previous) = self.issued.insert(ip, now) {
            self.issued_by_time.remove(&(previous, ip));
        }
        self.issued_by_time.insert((now, ip));
        true
    }

    fn recent(&self, earlier: Instant, now: Instant) -> bool {
        now.saturating_duration_since(earlier) < self.lifetime
    }

    fn epoch(&self, origin: Instant, now: Instant) -> u128 {
        now.saturating_duration_since(origin).as_nanos() / self.lifetime.as_nanos()
    }

    fn tag(&self, key: ConnectionKey, syn_seq: u16, epoch: u128) -> u16 {
        self.key.hash_one((key, syn_seq, epoch)) as u16
    }
}
