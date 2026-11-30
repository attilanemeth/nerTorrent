use std::collections::HashMap;

use nt_api::TorrentId;
use nt_api::alert::Alert;
use nt_api::snapshot::Snapshot;

/// Tracks names from previous snapshots to report background removal failures.
#[derive(Debug, Default)]
pub struct RemovalToasts {
    names: HashMap<TorrentId, String>,
}

impl RemovalToasts {
    /// Returns the toast texts for errors of unlisted torrents and remembers the visible names.
    ///
    /// Call this every time alerts are drained, even when the snapshot version is unchanged.
    /// Listed torrents already show their errors in their rows and moves report through their
    /// replies. Removed names are retained in case a background removal fails later.
    pub fn messages(&mut self, alerts: &[Alert], snapshot: &Snapshot) -> Vec<String> {
        let messages = alerts
            .iter()
            .filter_map(|alert| match alert {
                Alert::TorrentError { id, code } if !snapshot.torrents.contains_key(id) => {
                    let name = self.names.get(id).map_or("a removed torrent", String::as_str);
                    Some(format!(
                        "Removing {name} did not finish cleanly ({code:?}); some files may be left behind"
                    ))
                }
                _ => None,
            })
            .collect();
        if self.names.len() > 4096 {
            self.names
                .retain(|id, _| snapshot.torrents.contains_key(id));
        }
        for (id, torrent) in &snapshot.torrents {
            self.names
                .entry(*id)
                .or_insert_with(|| torrent.row.name.clone());
        }
        messages
    }
}
