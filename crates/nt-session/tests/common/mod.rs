use std::time::Duration;

use nt_session::{TorrentHandle, TorrentStats};

pub const IO_TIMEOUT: Duration = Duration::from_secs(120);

pub async fn wait_for_stats(
    h: &TorrentHandle,
    timeout: Duration,
    what: &str,
    ready: impl Fn(&TorrentStats) -> bool,
) -> TorrentStats {
    let mut h = h.clone();
    tokio::time::timeout(timeout, async {
        loop {
            let stats = h.stats();
            if ready(&stats) {
                return stats;
            }
            assert!(
                h.changed().await,
                "torrent stopped waiting for {what}: {stats:?}"
            );
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}: {:?}", h.stats()))
}
