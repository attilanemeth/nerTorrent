use std::{
    collections::VecDeque,
    net::SocketAddr,
    time::{Duration, Instant},
};

use crate::{
    InfoHash, Item, NodeId,
    bep46::{MutableUpdate, ResolveResult, TorrentInfoHash, decode_ih},
    krpc::{NodeContact, Query, Response},
    lookup::{
        Lookup, LookupConfig, LookupKind, Request as LookupRequest, TransactionId, WriteTarget,
    },
    routing::K,
};

use super::{Event, OperationEvent, items};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RequestKind {
    Seed,
    Lookup,
    Sample,
    Write,
}

#[derive(Debug)]
pub(super) struct Request<'a> {
    pub(super) addr: SocketAddr,
    pub(super) expected_id: Option<NodeId>,
    pub(super) kind: RequestKind,
    pub(super) query: Query<'a>,
    pub(super) timeout: Duration,
}

#[derive(Debug, Clone, Copy)]
pub(super) enum ResolveOwner {
    Node,
    DualStack,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct MutableLookup {
    pub(super) public_key: [u8; 32],
    pub(super) owner: ResolveOwner,
}

impl MutableLookup {
    pub(super) fn decode(self, item: &Item) -> Option<TorrentInfoHash> {
        let Item::Mutable(item) = item else {
            return None;
        };
        if item.key != self.public_key {
            return None;
        }
        decode_ih(&item.value).ok()
    }
}

#[derive(Debug)]
pub(super) enum Goal {
    FindNode(NodeId),
    Bootstrap {
        automatic: bool,
    },
    GetPeers(InfoHash),
    Announce(InfoHash, u16, bool),
    Scrape,
    GetItem {
        seq: Option<i64>,
        salt: Vec<u8>,
        best: Option<Item>,
        responses: usize,
        mutable: Option<MutableLookup>,
    },
    PutItem {
        item: Item,
        cas: Option<i64>,
        max_token: usize,
    },
    SampleInfohashes,
    Refresh,
}

impl Goal {
    pub(super) fn lookup_kind(&self) -> LookupKind {
        match self {
            Self::FindNode(_) | Self::Bootstrap { .. } | Self::Refresh => LookupKind::FindNode,
            Self::GetPeers(_) | Self::Announce(..) => LookupKind::GetPeers,
            Self::Scrape => LookupKind::Scrape,
            Self::GetItem { seq, .. } => LookupKind::GetItem { seq: *seq },
            Self::PutItem { .. } => LookupKind::PutItem,
            Self::SampleInfohashes => LookupKind::SampleInfohashes,
        }
    }

    pub(super) fn completion_slots(&self) -> usize {
        match self {
            Self::GetPeers(_) | Self::Announce(..) => 2,
            Self::Refresh => 0,
            _ => 1,
        }
    }

    pub(super) fn finds_peers(&self) -> bool {
        matches!(self, Self::GetPeers(_) | Self::Announce(..))
    }

    pub(super) fn queries_peers(&self) -> bool {
        self.finds_peers() || matches!(self, Self::Scrape)
    }

    pub(super) fn is_bootstrap(&self) -> bool {
        matches!(self, Self::Bootstrap { .. })
    }
}

#[derive(Debug)]
pub(super) struct Operation {
    pub(super) id: u64,
    pub(super) target: NodeId,
    goal: Goal,
    phase: Phase,
    early_peers: Option<Vec<SocketAddr>>,
    cold_lookup: bool,
}

#[derive(Debug)]
enum Phase {
    Lookup {
        lookup: Lookup,
        seeds: Vec<SocketAddr>,
        next_seed: usize,
        seed_requests: usize,
    },
    Write {
        queued: VecDeque<WriteTarget>,
        pending: usize,
        acknowledged: usize,
        attempted: usize,
    },
}

impl Operation {
    pub(super) fn new(
        id: u64,
        target: NodeId,
        goal: Goal,
        lookup: Lookup,
        seeds: VecDeque<SocketAddr>,
        cold_lookup: bool,
    ) -> Self {
        let early_peers = cold_lookup && goal.finds_peers();
        Self {
            id,
            target,
            goal,
            phase: Phase::Lookup {
                lookup,
                seeds: seeds.into(),
                next_seed: 0,
                seed_requests: 0,
            },
            early_peers: early_peers.then(Vec::new),
            cold_lookup,
        }
    }

    pub(super) fn is_refresh(&self) -> bool {
        matches!(self.goal, Goal::Refresh)
    }

    pub(super) fn is_bootstrap(&self) -> bool {
        self.goal.is_bootstrap()
    }

    pub(super) fn bootstrap_seeds(&self) -> &[SocketAddr] {
        match &self.phase {
            Phase::Lookup { seeds, .. } if self.is_bootstrap() => seeds,
            _ => &[],
        }
    }

    pub(super) fn poll<T>(
        &mut self,
        transaction: TransactionId,
        now: Instant,
        steady: LookupConfig,
        transmit: impl FnOnce(Request<'_>) -> T,
    ) -> Option<T> {
        match &mut self.phase {
            Phase::Lookup {
                lookup,
                seeds,
                next_seed,
                seed_requests,
            } => {
                let config = lookup.config();
                let seed = seeds.get(*next_seed).copied();
                let can_traverse = if matches!(self.goal, Goal::Bootstrap { automatic: false }) {
                    seed.is_none() && *seed_requests == 0
                } else {
                    // Ask a router first when there is one, then prefer newly
                    // learned candidates while other router requests are pending.
                    seeds.is_empty() || *next_seed != 0
                };
                if can_traverse
                    && let Some(request) =
                        lookup.poll_with_external_pending(transaction, now, *seed_requests)
                {
                    return Some(transmit(Self::lookup_request(request, config.timeout)));
                }
                if let Some(addr) = seed
                    && lookup.pending_count() + *seed_requests < config.alpha.clamp(1, K)
                {
                    *next_seed += 1;
                    *seed_requests += 1;
                    return Some(transmit(Request {
                        addr,
                        expected_id: None,
                        kind: RequestKind::Seed,
                        query: if self.goal.queries_peers() {
                            self.goal.lookup_kind().query(self.target)
                        } else {
                            Query::Ping
                        },
                        timeout: config.timeout,
                    }));
                }
                None
            }
            Phase::Write {
                queued,
                pending,
                attempted,
                ..
            } => {
                if *pending >= steady.alpha.clamp(1, K) {
                    return None;
                }
                let WriteTarget {
                    destination,
                    has_item,
                } = queued.pop_front()?;
                let query = match &self.goal {
                    Goal::Announce(info_hash, port, false) => Query::AnnouncePeer {
                        info_hash: *info_hash,
                        port: Some(*port),
                        implied_port: None,
                        token: &destination.token,
                    },
                    Goal::Announce(info_hash, port, true) => Query::AnnounceSeed {
                        info_hash: *info_hash,
                        port: Some(*port),
                        implied_port: None,
                        token: &destination.token,
                    },
                    Goal::PutItem { item, cas, .. } => {
                        items::put_query(item, cas.filter(|_| has_item), &destination.token)
                    }
                    _ => return None,
                };
                *pending += 1;
                *attempted += 1;
                Some(transmit(Request {
                    addr: destination.contact.addr,
                    expected_id: Some(destination.contact.id),
                    kind: RequestKind::Write,
                    query,
                    timeout: steady.timeout,
                }))
            }
        }
    }

    fn lookup_request(request: LookupRequest, timeout: Duration) -> Request<'static> {
        Request {
            addr: request.contact.addr,
            expected_id: Some(request.contact.id),
            kind: if request.kind == LookupKind::SampleInfohashes {
                RequestKind::Sample
            } else {
                RequestKind::Lookup
            },
            query: request.query(),
            timeout,
        }
    }

    pub(super) fn on_response(
        &mut self,
        transaction: TransactionId,
        kind: RequestKind,
        contact: NodeContact,
        reply: &Response<'_>,
        now: Instant,
        accept: impl Fn(NodeContact) -> bool,
    ) {
        match (&mut self.phase, kind) {
            (
                Phase::Lookup {
                    lookup,
                    seeds,
                    seed_requests,
                    ..
                },
                RequestKind::Seed,
            ) => {
                *seed_requests -= 1;
                if self.goal.queries_peers() {
                    lookup.on_seed_response(contact, reply, |node| {
                        !seeds.contains(&node.addr) && accept(node)
                    });
                } else {
                    lookup.add_bootstrap_seed(contact);
                }
            }
            (Phase::Lookup { lookup, seeds, .. }, RequestKind::Lookup | RequestKind::Sample) => {
                if let Goal::GetItem {
                    seq,
                    salt,
                    best,
                    responses,
                    mutable,
                } = &mut self.goal
                {
                    let Ok(item) = items::verified_item(reply.item.as_ref(), self.target, salt)
                    else {
                        lookup.on_failure(transaction);
                        return;
                    };
                    *responses += usize::from(reply.token.is_some() || reply.item.is_some());
                    if let Some(item) = item.filter(|item| {
                        let newer = item
                            .sequence()
                            .is_some_and(|next| seq.is_none_or(|min| next > min));
                        (item.sequence().is_none() || newer)
                            && best
                                .as_ref()
                                .is_none_or(|best| best.sequence() < item.sequence())
                            && mutable.is_none_or(|mutable| mutable.decode(item).is_some())
                    }) {
                        *best = Some(item);
                    }
                }
                lookup.on_response(transaction, contact.addr, reply, now, |node| {
                    (!self.goal.queries_peers() || !seeds.contains(&node.addr)) && accept(node)
                });
            }
            (
                Phase::Write {
                    pending,
                    acknowledged,
                    ..
                },
                RequestKind::Write,
            ) => {
                *pending -= 1;
                *acknowledged += 1;
            }
            _ => {}
        }
    }

    pub(super) fn offer_peer_routes(
        &mut self,
        contact: NodeContact,
        reply: &Response<'_>,
        accept: impl Fn(NodeContact) -> bool,
    ) {
        if self.cold_lookup
            && let Phase::Lookup { lookup, seeds, .. } = &mut self.phase
        {
            if !seeds.contains(&contact.addr) {
                lookup.add_bootstrap_seed(contact);
            }
            lookup.add_referrals(reply, |node| !seeds.contains(&node.addr) && accept(node));
        }
    }

    pub(super) fn emit_early_peers(&mut self, events: &mut VecDeque<OperationEvent>) {
        if let (Some(delivered), Phase::Lookup { lookup, .. }) =
            (&mut self.early_peers, &self.phase)
            && delivered.is_empty()
            && lookup.peers().next().is_some()
        {
            delivered.extend(lookup.peers());
            events.push_back(
                Event::PeersFound {
                    info_hash: self.target,
                    peers: delivered.clone(),
                }
                .into(),
            );
        }
    }

    pub(super) fn awaits_discovery(&self) -> bool {
        (self.early_peers.as_ref().is_some_and(Vec::is_empty)
            || self.cold_lookup && matches!(self.goal, Goal::Scrape))
            && matches!(self.phase, Phase::Lookup { .. })
    }

    pub(super) fn on_failure(
        &mut self,
        transaction: TransactionId,
        kind: RequestKind,
        now: Instant,
        timed_out: bool,
    ) {
        match (&mut self.phase, kind) {
            (Phase::Lookup { seed_requests, .. }, RequestKind::Seed) => *seed_requests -= 1,
            (Phase::Lookup { lookup, .. }, RequestKind::Lookup | RequestKind::Sample) => {
                if timed_out {
                    lookup.on_timeout(transaction, now);
                } else {
                    lookup.on_failure(transaction);
                }
            }
            (Phase::Write { pending, .. }, RequestKind::Write) => {
                *pending -= 1;
            }
            _ => {}
        }
    }

    pub(super) fn lookup_kind(&self) -> LookupKind {
        self.goal.lookup_kind()
    }

    pub(super) fn completion_slots(&self) -> usize {
        if matches!(
            (&self.goal, &self.phase),
            (Goal::Announce(..), Phase::Write { .. })
        ) {
            return 1;
        }
        self.goal.completion_slots()
            + usize::from(self.early_peers.as_ref().is_some_and(Vec::is_empty))
    }

    pub(super) fn can_progress(&self) -> bool {
        match &self.phase {
            Phase::Lookup {
                lookup,
                seeds,
                next_seed,
                seed_requests,
            } => *next_seed == seeds.len() && *seed_requests == 0 && lookup.is_done(),
            Phase::Write {
                queued, pending, ..
            } => queued.is_empty() && *pending == 0,
        }
    }

    pub(super) fn mutable_result(&self) -> Option<(ResolveOwner, ResolveResult)> {
        let Goal::GetItem {
            mutable: Some(mutable),
            best,
            ..
        } = &self.goal
        else {
            return None;
        };
        let target = self.target;
        let update = best.as_ref().and_then(|item| {
            Some(MutableUpdate {
                target,
                info_hash: mutable.decode(item)?,
                seq: item.sequence()?,
            })
        });
        Some((mutable.owner, ResolveResult { target, update }))
    }

    pub(super) fn advance(mut self, events: &mut VecDeque<OperationEvent>) -> Option<Self> {
        let mut emit = |event| events.push_back(OperationEvent::Public(event));
        match self.phase {
            Phase::Lookup { lookup, .. } => {
                if matches!(self.goal, Goal::Scrape) {
                    events.push_back(OperationEvent::ScrapeDone {
                        lookup_id: self.id,
                        info_hash: self.target,
                        filters: lookup.into_scrape_filters(),
                    });
                    return None;
                }
                let mut result = lookup.into_traversal_result();
                if let Some(delivered) = &self.early_peers {
                    result
                        .peers
                        .retain(|peer| delivered.binary_search(peer).is_err());
                }
                if let Goal::GetPeers(info_hash) | Goal::Announce(info_hash, ..) = self.goal
                    && !result.peers.is_empty()
                {
                    emit(Event::PeersFound {
                        info_hash,
                        peers: result.peers,
                    });
                }
                match self.goal {
                    Goal::FindNode(target) => emit(Event::LookupDone {
                        target,
                        kind: LookupKind::FindNode,
                        nodes: result.nodes,
                    }),
                    Goal::Bootstrap { .. } => emit(Event::LookupDone {
                        target: self.target,
                        kind: LookupKind::FindNode,
                        nodes: result.nodes,
                    }),
                    Goal::GetPeers(info_hash) => emit(Event::LookupDone {
                        target: info_hash,
                        kind: LookupKind::GetPeers,
                        nodes: result.nodes,
                    }),
                    Goal::Announce(..) | Goal::PutItem { .. } => {
                        self.phase = Phase::Write {
                            queued: result.write_targets.into(),
                            pending: 0,
                            acknowledged: 0,
                            attempted: 0,
                        };
                        return Some(self);
                    }
                    Goal::GetItem {
                        best, responses, ..
                    } => emit(Event::GetItemDone {
                        target: self.target,
                        item: best,
                        responses,
                    }),
                    Goal::SampleInfohashes => emit(Event::LookupDone {
                        target: self.target,
                        kind: LookupKind::SampleInfohashes,
                        nodes: result.nodes,
                    }),
                    Goal::Refresh | Goal::Scrape => {}
                }
            }
            Phase::Write {
                attempted,
                acknowledged,
                ..
            } => match self.goal {
                Goal::Announce(info_hash, ..) => emit(Event::AnnounceDone {
                    info_hash,
                    acknowledged,
                }),
                Goal::PutItem { .. } => emit(Event::PutItemDone {
                    target: self.target,
                    attempted,
                    acknowledged,
                }),
                _ => {}
            },
        }
        None
    }
}
