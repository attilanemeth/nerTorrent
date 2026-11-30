use std::collections::{HashMap, hash_map::Entry};
use std::net::SocketAddr;

use super::TorrentId;

#[derive(Debug)]
enum Members {
    One(TorrentId),
    Shared(Vec<TorrentId>),
}

/// Reverse membership for retained peers. Most endpoints need only one ID.
#[derive(Debug, Default)]
pub(super) struct EndpointIndex(HashMap<SocketAddr, Members>);

impl EndpointIndex {
    pub fn insert(&mut self, addr: SocketAddr, torrent: TorrentId) {
        match self.0.entry(addr) {
            Entry::Vacant(entry) => {
                entry.insert(Members::One(torrent));
            }
            Entry::Occupied(mut entry) => {
                let members = entry.get_mut();
                match members {
                    Members::One(first) => *members = Members::Shared(vec![*first, torrent]),
                    Members::Shared(members) => members.push(torrent),
                }
            }
        }
    }

    pub fn remove(&mut self, addr: SocketAddr, torrent: TorrentId) {
        let Entry::Occupied(mut entry) = self.0.entry(addr) else {
            return;
        };
        match entry.get_mut() {
            Members::One(id) if *id == torrent => {
                entry.remove();
            }
            Members::One(_) => {}
            Members::Shared(members) => {
                if let Some(index) = members.iter().position(|&id| id == torrent) {
                    members.swap_remove(index);
                    if let [last] = members[..] {
                        entry.insert(Members::One(last));
                    }
                }
            }
        }
    }

    pub fn torrents(&self, addr: SocketAddr) -> &[TorrentId] {
        match self.0.get(&addr) {
            Some(Members::One(id)) => std::slice::from_ref(id),
            Some(Members::Shared(members)) => members,
            None => &[],
        }
    }
}
