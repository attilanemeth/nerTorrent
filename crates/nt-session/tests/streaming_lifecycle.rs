//! Streaming windows and pending reads across pause and selection changes.

#![allow(clippy::unwrap_used)]

#[path = "common/verified_reader.rs"]
mod verified_reader;

use std::io;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{FilePriority, Session, SessionConfig, StreamError, TorrentHandle, TorrentState};
use tracing_subscriber::fmt::MakeWriter;

const PIECE: usize = 64 * 1024;
const NAME: &str = "lifecycle";

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl io::Write for Log {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Log {
    type Writer = Log;
    fn make_writer(&'a self) -> Log {
        self.clone()
    }
}

impl Log {
    fn missed(&self) -> usize {
        String::from_utf8_lossy(&self.0.lock().unwrap())
            .matches("streaming deadline missed")
            .count()
    }
}

fn torrent() -> Metainfo {
    let a: Vec<u8> = (0..PIECE * 8).map(|i| (i % 251) as u8).collect();
    let b: Vec<u8> = (0..PIECE * 4).map(|i| (i % 241) as u8).collect();
    let all: Vec<u8> = a.iter().chain(&b).copied().collect();
    let pieces: Vec<u8> = all.chunks(PIECE).flat_map(|c| nt_hash::sha1(c).0).collect();
    let list: Vec<OwnedValue> = [("a.bin", a.len()), ("b.bin", b.len())]
        .iter()
        .map(|(n, l)| {
            OwnedValue::dict()
                .with("length", *l as i64)
                .with("path", vec![OwnedValue::from(*n)])
        })
        .collect();
    let info = OwnedValue::dict()
        .with("files", list)
        .with("name", NAME)
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap()
}

async fn leech() -> (Session, TorrentHandle, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        enable_pex: false,
        enable_portmap: false,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    let h = session.add_torrent(torrent(), dir.path()).unwrap();
    let t0 = Instant::now();
    while h.stats().state != TorrentState::Downloading {
        assert!(t0.elapsed() < Duration::from_secs(20));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    (session, h, dir)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_set_while_paused_gets_deadlines_on_activation() {
    let log = Log::default();
    tracing::subscriber::set_global_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .with_writer(log.clone())
            .finish(),
    )
    .unwrap();
    let (_s, h, _dir) = leech().await;
    h.pause().await.unwrap();
    // Four pieces at 32 KiB/s: deadlines at 0, 2, 4 and 6 seconds after the window starts.
    h.set_streaming_range(0, 0, (4 * PIECE) as u64, 32 * 1024)
        .await
        .unwrap();
    assert!(h.stats().streaming);
    tokio::time::sleep(Duration::from_secs(7)).await;
    h.resume().await.unwrap();
    assert!(h.stats().streaming);
    // The torrent runs again (first tick within a second). Aged deadlines would all be
    // reported missed at once; a window scheduled on activation has at most its first one due.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let missed = log.missed();
    assert!(
        missed <= 1,
        "{missed} deadlines aged while the torrent was paused"
    );
    h.clear_streaming().await.unwrap();
    assert!(!h.stats().streaming);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pending_read_ends_when_its_file_is_skipped() {
    let (_s, h, _dir) = leech().await;
    let verified = verified_reader::open(&h, 0).await.unwrap();
    let chunk = tokio::spawn(async move { verified.pull(0, 100).await });
    let reader = {
        let h = h.clone();
        tokio::spawn(async move { h.read_range(0, 0, 100).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!reader.is_finished());
    h.set_file_priority(0, FilePriority::Skip).await.unwrap();
    let res = tokio::time::timeout(Duration::from_secs(10), reader)
        .await
        .expect("the read is still waiting for a piece that will never come")
        .unwrap();
    assert_eq!(res, Err(StreamError::Skipped));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(10), chunk)
            .await
            .unwrap()
            .unwrap(),
        Err(nt_session::ReaderError::Skipped)
    );
}
