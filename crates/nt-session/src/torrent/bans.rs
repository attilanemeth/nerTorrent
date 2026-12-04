use std::collections::{HashMap, VecDeque, hash_map::Entry};
use std::net::{IpAddr, SocketAddr};

use nt_resume::BanMetadata;

use super::BanKey;

const MAX_LIVE_BANS: usize = nt_resume::MAX_BANNED_PEERS - 1;

#[derive(Default)]
pub(super) struct BanList {
    entries: HashMap<BanKey, BanMetadata>,
    oldest_first: VecDeque<BanKey>,
}

impl BanList {
    pub(super) fn contains(&self, key: &BanKey) -> bool {
        self.entries.contains_key(key)
    }

    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    /// Records a new ban and reports whether the persistent bans changed.
    pub(super) fn insert(&mut self, key: BanKey, metadata: BanMetadata) -> bool {
        let Entry::Vacant(entry) = self.entries.entry(key) else {
            return false;
        };
        entry.insert(metadata);
        self.oldest_first.push_back(key);
        let mut persisted = matches!(key, BanKey::Ip(_));
        if self.oldest_first.len() > MAX_LIVE_BANS
            && let Some(oldest) = self.oldest_first.pop_front()
        {
            self.entries.remove(&oldest);
            persisted |= matches!(oldest, BanKey::Ip(_));
        }
        persisted
    }

    pub(super) fn snapshot(&self) -> Vec<(IpAddr, BanMetadata)> {
        self.oldest_first
            .iter()
            .filter_map(|key| match key {
                BanKey::Ip(ip) => Some((*ip, self.entries[key])),
                BanKey::Addr(_) => None,
            })
            .collect()
    }

    pub(super) fn restore(&mut self, mut bans: Vec<(IpAddr, BanMetadata)>) {
        // Older snapshots used hash map order. Timestamps recover their age order,
        // and list order breaks ties (including records that have no timestamps).
        bans.sort_by_key(|(_, metadata)| metadata.timestamp);
        // Restored bans predate any bans applied during this run.
        let current = std::mem::take(self);
        for (ip, metadata) in bans {
            let key = BanKey::of(SocketAddr::new(ip, 0));
            if matches!(key, BanKey::Ip(_)) && !current.contains(&key) {
                self.insert(key, metadata);
            }
        }
        for key in current.oldest_first {
            self.insert(key, current.entries[&key]);
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use nt_core::{Bitfield, Id20, InfoHash};
    use nt_resume::{MAX_BANNED_PEERS, Stats, load_record};
    use nt_storage::StorageLayout;
    use std::sync::Arc;

    use super::*;
    use crate::resume::{self, Snapshot, StatFn};

    #[test]
    fn a_checkpoint_survives_more_bans_than_the_resume_limit() {
        let temp = tempfile::tempdir().unwrap();
        let ip = |index: usize| IpAddr::from((0xc000_0000 + index as u32).to_be_bytes());
        let ih = InfoHash::V1(Id20([42; 20]));
        let total = MAX_BANNED_PEERS + 1;
        let mut live = BanList::default();
        let mut oversized = Vec::new();
        for index in 0..total {
            let ban = BanMetadata {
                reason: Some(resume::BAN_CORRUPT),
                timestamp: Some(42), // A burst within one second still evicts in insertion order.
            };
            live.insert(BanKey::Ip(ip(index)), ban);
            oversized.push((ip(index), ban));
        }
        assert_eq!(live.len(), MAX_LIVE_BANS);
        assert!(!live.contains(&BanKey::Ip(ip(total - MAX_LIVE_BANS - 1))));
        assert!(live.contains(&BanKey::Ip(ip(total - MAX_LIVE_BANS))));
        let mut restored = BanList::default();
        restored.restore(live.snapshot());
        assert_eq!(restored.snapshot(), live.snapshot());

        let stat: StatFn = Arc::new(|_| Ok(None));
        let layout = StorageLayout::new(Vec::new(), nt_core::BLOCK_SIZE).unwrap();
        // The second write exercises the encoder's fallback independently of the live cap.
        for (bans, expected) in [
            (live.snapshot(), MAX_LIVE_BANS),
            (oversized, MAX_BANNED_PEERS),
        ] {
            let have = Bitfield::new(0);
            let stats = Stats {
                downloaded: 1234,
                ..Stats::default()
            };
            resume::write(
                temp.path(),
                &stat,
                &layout,
                Snapshot {
                    info_hash: ih,
                    save_path: temp.path().to_owned(),
                    save_volume: None,
                    have,
                    hybrid_verified: false,
                    bans,
                    stats: stats.clone(),
                    partial: Default::default(),
                    paused: false,
                    file_priorities: Vec::new(),
                    sequential: false,
                },
                &std::sync::atomic::AtomicBool::new(false),
            )
            .unwrap();
            let record = load_record(temp.path(), ih).unwrap().unwrap();
            assert_eq!(record.data.stats, stats);
            assert_eq!(
                record.data.banned_peers,
                (total - expected..total).map(ip).collect::<Vec<_>>()
            );
            assert_eq!(record.ban_metadata.len(), expected);
        }
    }
}
