//! Peer exchange (BEP 11) policy. The message format and the per-connection history of what
//! was already announced live in `nt_wire::pex`; the connected-peer table is owned by the
//! torrent actor, so the actor produces the messages and the peer tasks only frame them.
//!
//! * Private torrents neither send nor accept PEX. A magnet torrent cannot tell whether it is
//!   private until the metadata is in, so before that it advertises `ut_pex` and accepts
//!   addresses (without DHT, PEX is its main source of peers) but sends none; addresses
//!   learned that way are dropped again, and their connections closed, if the torrent turns
//!   out to be private.
//! * Each PEX-capable peer gets an update at most every `pex_interval` (and never faster
//!   than the codec's 60 s). Only peers whose listen address is known are announced: peers
//!   we dialled, and incoming peers that sent their listen port (`p`).
//! * Received addresses go into the candidate list like tracker peers (bounded by the PEX
//!   budget of the address table, and dropped unless public, except from a peer on the local
//!   network); the peer task limits how often a peer may send them. The connection's
//!   negotiated swarm tags received addresses. Outbound contacts also respect the recipient's
//!   address scope.

use std::{net::IpAddr, time::Instant};

use bytes::Bytes;
use nt_core::{Id20, net::can_share_contact};
use nt_wire::pex::{MIN_SEND_INTERVAL, PeerFlags, PexPeer, PexState};

use super::Actor;
use crate::peer::PeerCmd;
use crate::stats::TorrentState;
use crate::transport::TransportKind;

impl Actor {
    /// Addresses a peer told us about.
    pub(super) fn on_pex_peers(&mut self, key: u32, addrs: Vec<(std::net::SocketAddr, PeerFlags)>) {
        if self.private || !self.shared.cfg.enable_pex {
            return;
        }
        let utp: Vec<_> = addrs
            .iter()
            .filter(|(_, f)| f.contains(PeerFlags::UTP))
            .map(|(a, _)| *a)
            .collect();
        let seeds = seed_addrs(&addrs);
        let punch: Vec<_> = addrs
            .iter()
            .filter(|(_, f)| f.contains(PeerFlags::HOLEPUNCH))
            .map(|(a, _)| *a)
            .collect();
        // A peer on the local network may well know others there.
        let Some(peer) = self.peers.get(&key) else {
            return;
        };
        let local = !crate::addr::is_public(peer.addr.ip());
        let swarm_id = peer.swarm_id;
        self.add_candidates_from(
            addrs.into_iter().map(|(a, _)| a).collect(),
            super::Source::Pex,
            local,
            swarm_id,
        );
        for a in seeds {
            if let Some(info) = self.known.get_mut(&a) {
                info.known_seed = true;
            }
        }
        for a in utp {
            if let Some(info) = self.known.get_mut(&a) {
                info.utp_hint = true;
            }
        }
        // The advertising peer is the one to ask for an introduction (BEP 55). Only a peer that
        // negotiated `ut_holepunch` itself can be a relay.
        if self.peers.get(&key).is_some_and(|p| p.holepunch) {
            for a in punch {
                if let Some(info) = self.known.get_mut(&a) {
                    info.holepunch_via = Some(key);
                }
            }
        }
    }

    /// Sends PEX updates to the peers that are due one.
    pub(super) fn pex_tick(&mut self, now: Instant) {
        if !self.shared.cfg.enable_pex
            || self.private
            || self.meta.is_none()
            || self.state == TorrentState::Checking
        {
            return;
        }
        let interval = self.shared.cfg.pex_interval.max(MIN_SEND_INTERVAL);
        let due: Vec<u32> = self
            .peers
            .iter()
            .filter(|(_, p)| p.connected && p.pex_capable && p.pex_next <= now)
            .map(|(k, _)| *k)
            .collect();
        if due.is_empty() {
            return;
        }
        let list: Vec<_> = self
            .peers
            .values()
            .filter(|p| p.connected)
            .filter_map(|p| {
                let mut bits = 0;
                if p.seed {
                    bits |= PeerFlags::SEED.bits();
                }
                if p.outgoing {
                    bits |= PeerFlags::REACHABLE.bits();
                }
                if p.transport == TransportKind::Utp {
                    bits |= PeerFlags::UTP.bits();
                }
                if p.holepunch {
                    bits |= PeerFlags::HOLEPUNCH.bits();
                }
                Some((
                    p.swarm_id,
                    PexPeer {
                        addr: p.listen?,
                        flags: PeerFlags::from_bits(bits),
                    },
                ))
            })
            .collect();
        for key in due {
            let Some(p) = self.peers.get_mut(&key) else {
                continue;
            };
            p.pex_next = now + interval;
            let state = p
                .pex
                .get_or_insert_with(|| PexState::new(p.listen.unwrap_or(p.addr)));
            let peers = visible_contacts(&list, p.swarm_id, p.addr.ip());
            if let Some(msg) = state.next_message(peers, now) {
                let _ = p.tx.send(PeerCmd::Pex(Bytes::from(msg.encode())));
            }
        }
    }

    /// The torrent turned out to be private: forget peers that only PEX told us about.
    pub(super) fn drop_pex_sources(&mut self) {
        let gone = self.known.drop_open_discovery();
        self.candidates.retain(|a| !gone.contains(a));
        let keys: Vec<u32> = self
            .peers
            .iter()
            .filter(|(_, p)| gone.contains(&p.addr))
            .map(|(&k, _)| k)
            .collect();
        for key in keys {
            self.mark_closing(key);
        }
    }
}

fn visible_contacts(
    contacts: &[(Id20, PexPeer)],
    swarm_id: Id20,
    requester: IpAddr,
) -> impl Iterator<Item = PexPeer> + '_ {
    contacts.iter().filter_map(move |&(id, peer)| {
        (id == swarm_id && can_share_contact(peer.addr.ip(), requester)).then_some(peer)
    })
}

/// The addresses a PEX message flags as seeds (or upload-only peers).
fn seed_addrs(addrs: &[(std::net::SocketAddr, PeerFlags)]) -> Vec<std::net::SocketAddr> {
    addrs
        .iter()
        .filter(|(_, f)| f.contains(PeerFlags::SEED))
        .map(|(a, _)| crate::addr::canonical(*a))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::torrent::addrbook::{AddrBook, Source};

    #[test]
    fn pex_contacts_match_the_recipient_scope_and_swarm() {
        let swarm = Id20([1; 20]);
        let other_swarm = Id20([2; 20]);
        let contacts = [
            (swarm, "192.0.2.1:6881"),
            (swarm, "192.168.1.2:6881"),
            (swarm, "[fd00::1]:6881"),
            (swarm, "127.0.0.1:6881"),
            (swarm, "[fe80::1]:6881"),
            (other_swarm, "192.0.2.8:6881"),
        ]
        .map(|(id, addr)| {
            (
                id,
                PexPeer {
                    addr: addr.parse().expect("valid endpoint"),
                    flags: PeerFlags::from_bits(0),
                },
            )
        });
        for (requester, visible) in [
            ("192.0.2.2", &[0][..]),
            ("192.168.1.3", &[0, 1, 2][..]),
            ("fd00::2", &[0, 1, 2][..]),
            ("::ffff:127.0.0.2", &[0, 3][..]),
            ("fe80::2", &[0, 4][..]),
        ] {
            let requester = requester.parse().expect("requester IP");
            let peers = visible_contacts(&contacts, swarm, requester)
                .map(|p| p.addr)
                .collect::<Vec<_>>();
            let expected = visible
                .iter()
                .map(|&i| contacts[i].1.addr)
                .collect::<Vec<_>>();
            assert_eq!(peers, expected);
        }
    }

    #[test]
    fn the_pex_seed_flag_sets_known_seed() {
        let a: std::net::SocketAddr = "203.0.113.1:6881".parse().unwrap();
        let b: std::net::SocketAddr = "203.0.113.2:6881".parse().unwrap();
        let flagged = [
            (a, PeerFlags::from_bits(0x02 | 0x04)),
            (b, PeerFlags::from_bits(0x04)),
        ];
        let mut book = AddrBook::default();
        for (addr, _) in &flagged {
            book.insert(*addr, Source::Pex, Id20([0; 20]));
        }
        for addr in seed_addrs(&flagged) {
            book.get_mut(&addr).unwrap().known_seed = true;
        }
        assert!(book.get(&a).unwrap().known_seed);
        assert!(!book.get(&b).unwrap().known_seed);
    }
}
