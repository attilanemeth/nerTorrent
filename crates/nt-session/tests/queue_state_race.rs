//! A session shut down and replaced at once on the same state dir: the old queue task must
//! have written its final state and ended when `shutdown` returns, and the two writers must
//! never share a staging file. Regression test for `could not write the queue state: No such
//! file or directory` about a second after the old shutdown.

#![allow(clippy::unwrap_used)]

use std::io;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::queue::QueueConfig;
use nt_session::{Session, SessionConfig, TorrentHandle};

const PIECE: usize = 32 * 1024;
const LEN: usize = PIECE * 4;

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

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Log {
    type Writer = Log;
    fn make_writer(&'a self) -> Log {
        self.clone()
    }
}

/// The subscriber is process-global: this file must stay a single-test file.
fn log() -> Log {
    static LOG: OnceLock<Log> = OnceLock::new();
    LOG.get_or_init(|| {
        let log = Log::default();
        tracing::subscriber::set_global_default(
            tracing_subscriber::fmt()
                .with_writer(log.clone())
                .with_ansi(false)
                .with_max_level(tracing::Level::WARN)
                .finish(),
        )
        .unwrap();
        log
    })
    .clone()
}

impl Log {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

fn meta(n: u64) -> Metainfo {
    let bytes: Vec<u8> = (0..LEN).map(|i| (i as u64 * 31 + n * 7) as u8).collect();
    let pieces: Vec<u8> = bytes
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", bytes.len() as i64)
        .with("name", format!("r{n}.bin").as_str())
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap()
}

fn config(state: &std::path::Path) -> SessionConfig {
    SessionConfig {
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        enable_lsd: false,
        store_buffer_bytes: 1024 * 1024,
        state_dir: Some(state.to_path_buf()),
        queue: QueueConfig {
            active_downloads: 1,
            ..QueueConfig::default()
        },
        ..SessionConfig::default()
    }
}

/// `(position, auto_managed)` of every torrent in `queue.state`, in the order of `hs`.
fn saved(state: &std::path::Path, hs: &[TorrentHandle]) -> Vec<(String, String)> {
    let text = std::fs::read_to_string(state.join("queue.state")).unwrap();
    hs.iter()
        .map(|h| {
            let ih = h.info_hash().to_string();
            let line = text
                .lines()
                .find(|l| l.starts_with(&ih))
                .unwrap_or_else(|| panic!("{ih} missing in:\n{text}"));
            let f: Vec<&str> = line.split(' ').collect();
            (f[1].to_owned(), f[2].to_owned())
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_successor_session_on_the_same_state_dir_never_collides_with_the_old_queue_writer() {
    let log = log();
    let state = tempfile::tempdir().unwrap();
    let saves: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let metas: Vec<Metainfo> = (1..=3).map(meta).collect();

    for round in 0..5 {
        let a = Session::new(config(state.path())).await.unwrap();
        let hs: Vec<TorrentHandle> = metas
            .iter()
            .zip(&saves)
            .map(|(m, d)| a.add_torrent(m.clone(), d.path()).unwrap())
            .collect();
        hs[2].queue_top().await.unwrap();
        hs[1].set_auto_managed(false).await.unwrap();
        hs[0].set_share_ratio_limit(Some(2.0)).await.unwrap();
        a.shutdown().await;
        drop(a);
        if round == 0 {
            // Nothing may write the file once `shutdown` has returned: let a few queue ticks
            // (250 ms each) pass, once, and check the file is untouched.
            let stamp = || {
                let m = std::fs::metadata(state.path().join("queue.state")).unwrap();
                (m.modified().unwrap(), m.len())
            };
            let before = stamp();
            tokio::time::sleep(Duration::from_millis(1200)).await;
            assert_eq!(
                stamp(),
                before,
                "queue.state written after shutdown returned"
            );
        }

        // At once, on the same dir, with changes that make the new queue task write.
        let b = Session::new(config(state.path())).await.unwrap();
        let hs: Vec<TorrentHandle> = metas
            .iter()
            .zip(&saves)
            .map(|(m, d)| b.add_torrent(m.clone(), d.path()).unwrap())
            .collect();
        hs[0].queue_top().await.unwrap();
        hs[1].set_auto_managed(true).await.unwrap();
        hs[2].set_auto_managed(false).await.unwrap();
        b.shutdown().await;
        drop(b);

        // Let any stray write of the second session show itself.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let got = saved(state.path(), &hs);
        assert_eq!(
            got,
            [
                ("0".to_owned(), "1".to_owned()),
                ("2".to_owned(), "1".to_owned()),
                ("1".to_owned(), "0".to_owned()),
            ],
            "round {round}"
        );
    }
    let names: Vec<_> = std::fs::read_dir(state.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        !names.iter().any(|n| n.starts_with("queue.state.")),
        "stray staging files: {names:?}"
    );
    let logged = log.text();
    assert!(
        !logged.contains("could not write the queue state"),
        "{logged}"
    );
    assert!(!logged.contains("did not end in time"), "{logged}");
}
