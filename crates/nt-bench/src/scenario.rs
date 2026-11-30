//! In-process swarm scenarios on loopback.
//!
//! Every seeder and leecher is its own [`Session`] (own listen socket, own storage and
//! hasher threads) living in this process; trackers are disabled and peers are wired up
//! with `add_peers`. Seeders share the generated data directory read-only (they only
//! read it), leechers each get an empty directory of their own.
//!
//! Because everything is one process, CPU time and RSS in [`RunReport`] cover seeders
//! and leechers together. Use `scripts/compare.sh` to isolate one leecher process.

use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use nt_metainfo::Metainfo;
use nt_session::{Session, SessionConfig, TorrentHandle, TorrentState};

use crate::data::{self, Built, Layout};
use crate::proc::{self, CpuTimes};

/// What to run.
#[derive(Debug, Clone)]
pub struct Scenario {
    /// Name used in reports.
    pub name: String,
    /// Number of seeding sessions (each seeds every torrent).
    pub seeders: usize,
    /// Number of leeching sessions (each downloads every torrent).
    pub leechers: usize,
    /// Number of distinct torrents.
    pub torrents: usize,
    /// File layout of each torrent.
    pub layout: Layout,
    /// Piece length in bytes.
    pub piece_len: u32,
    /// Also connect leechers to each other (needs `leechers > 1` to matter).
    pub mesh: bool,
    /// Per-leecher-torrent download timeout, measured from the start of the transfer.
    pub timeout: Duration,
    /// Content seed.
    pub seed: u64,
    /// Session `max_open_files` (`None` = engine default).
    pub max_open_files: Option<usize>,
}

/// Outcome of one (leecher, torrent) download.
#[derive(Debug, Clone)]
pub struct Timing {
    /// Torrent index.
    pub torrent: usize,
    /// Leecher index.
    pub leecher: usize,
    /// Seconds from transfer start until the torrent reported complete (or the timeout).
    pub secs: f64,
    /// Whether it finished before the timeout.
    pub completed: bool,
    /// Pieces that failed hash verification.
    pub hash_failures: u64,
    /// Payload bytes received from peers (duplicates included).
    pub downloaded: u64,
}

/// Everything measured in one run.
#[derive(Debug, Clone)]
pub struct RunReport {
    /// The scenario that produced it.
    pub scenario: Scenario,
    /// Payload bytes per torrent.
    pub bytes_per_torrent: u64,
    /// Pieces per torrent.
    pub pieces_per_torrent: usize,
    /// Seconds spent generating data (not part of any other number).
    pub gen_secs: f64,
    /// Seconds spent in the seeders' initial hash check (not part of any other number).
    pub seed_check_secs: f64,
    /// Transfer wall time: first request to last completion.
    pub wall_secs: f64,
    /// One entry per (leecher, torrent).
    pub timings: Vec<Timing>,
    /// CPU consumed by the whole process during the transfer, if measurable.
    pub cpu: Option<CpuTimes>,
    /// Process RSS in KiB after the transfer (peak on Linux, current on macOS).
    pub rss_kib: Option<u64>,
}

impl RunReport {
    /// Every download finished.
    #[must_use]
    pub fn complete(&self) -> bool {
        self.timings.iter().all(|t| t.completed)
    }

    /// Total hash failures over all leechers and torrents.
    #[must_use]
    pub fn hash_failures(&self) -> u64 {
        self.timings.iter().map(|t| t.hash_failures).sum()
    }

    /// Payload bytes delivered to all leechers (what they verified), over wall time.
    #[must_use]
    pub fn aggregate_bytes_per_sec(&self) -> f64 {
        let total = self.bytes_per_torrent as f64 * self.timings.len() as f64;
        if self.wall_secs > 0.0 {
            total / self.wall_secs
        } else {
            0.0
        }
    }

    /// Slowest / fastest completion over all (leecher, torrent) pairs. 1.0 is perfectly
    /// fair; `None` when fewer than two downloads finished.
    #[must_use]
    pub fn fairness_spread(&self) -> Option<f64> {
        let done: Vec<f64> = self
            .timings
            .iter()
            .filter(|t| t.completed)
            .map(|t| t.secs)
            .collect();
        if done.len() < 2 {
            return None;
        }
        let max = done.iter().copied().fold(f64::MIN, f64::max);
        let min = done.iter().copied().fold(f64::MAX, f64::min);
        (min > 0.0).then_some(max / min)
    }

    /// Per leecher: the time its last torrent finished.
    #[must_use]
    pub fn leecher_secs(&self) -> Vec<f64> {
        let mut v = vec![0.0f64; self.scenario.leechers];
        for t in &self.timings {
            v[t.leecher] = v[t.leecher].max(t.secs);
        }
        v
    }
}

/// The built-in scenarios, with user-overridable sizes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// 1 seeder, 1 leecher, 1 torrent.
    Single,
    /// 4 seeders, 1 leecher, 1 torrent.
    MultiPeer,
    /// 1 seeder, 1 leecher, many torrents: cross-torrent fairness.
    MultiTorrent,
    /// 1 torrent of thousands of 4-64 KiB files.
    SmallFiles,
}

impl Kind {
    /// All scenarios, in run order.
    pub const ALL: [Self; 4] = [
        Self::Single,
        Self::MultiPeer,
        Self::MultiTorrent,
        Self::SmallFiles,
    ];

    /// CLI name.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Single => "single",
            Self::MultiPeer => "multi-peer",
            Self::MultiTorrent => "multi-torrent",
            Self::SmallFiles => "small-files",
        }
    }

    /// Parses a CLI name.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|k| k.name() == s)
    }
}

/// Overrides for the built-in scenarios; `None` keeps the scenario's default.
#[derive(Debug, Clone, Default)]
pub struct Overrides {
    /// Payload bytes per torrent.
    pub size: Option<u64>,
    /// Number of torrents.
    pub torrents: Option<usize>,
    /// Files per torrent (`small-files`: count of 4-64 KiB files).
    pub files: Option<usize>,
    /// Seeder count.
    pub seeders: Option<usize>,
    /// Leecher count.
    pub leechers: Option<usize>,
    /// Piece length.
    pub piece_len: Option<u32>,
    /// Leecher mesh.
    pub mesh: bool,
    /// Timeout seconds.
    pub timeout_secs: Option<u64>,
    /// Content seed.
    pub seed: Option<u64>,
    /// Session `max_open_files`.
    pub max_open_files: Option<usize>,
}

const MIB: u64 = 1024 * 1024;

/// Builds the [`Scenario`] for a built-in kind.
#[must_use]
pub fn builtin(kind: Kind, o: &Overrides) -> Scenario {
    let seed = o.seed.unwrap_or(1);
    let (seeders, leechers, torrents, layout, piece_len) = match kind {
        Kind::Single => (
            1,
            1,
            1,
            // One big file plus a few small ones so pieces span file boundaries.
            split_big(o.size.unwrap_or(1024 * MIB), o.files.unwrap_or(4)),
            1024 * 1024,
        ),
        Kind::MultiPeer => (
            4,
            1,
            1,
            split_big(o.size.unwrap_or(1024 * MIB), o.files.unwrap_or(4)),
            1024 * 1024,
        ),
        Kind::MultiTorrent => (
            1,
            1,
            20,
            split_big(o.size.unwrap_or(50 * MIB), o.files.unwrap_or(3)),
            256 * 1024,
        ),
        Kind::SmallFiles => (
            1,
            1,
            1,
            Layout::ranged(o.files.unwrap_or(5000), 4 * 1024, 64 * 1024, seed),
            256 * 1024,
        ),
    };
    Scenario {
        name: kind.name().to_owned(),
        seeders: o.seeders.unwrap_or(seeders),
        leechers: o.leechers.unwrap_or(leechers),
        torrents: o.torrents.unwrap_or(torrents),
        layout,
        piece_len: o.piece_len.unwrap_or(piece_len),
        mesh: o.mesh,
        timeout: Duration::from_secs(o.timeout_secs.unwrap_or(600)),
        seed,
        max_open_files: o.max_open_files,
    }
}

/// `total` bytes as one huge file (≈ 94 %) plus `files - 1` small ones.
fn split_big(total: u64, files: usize) -> Layout {
    if files <= 1 {
        return Layout::uniform(1, total);
    }
    let small = (total / 16 / (files as u64 - 1)).max(1);
    let huge = total.saturating_sub(small * (files as u64 - 1));
    Layout::huge_plus_small(huge, files - 1, small)
}

fn config(listen: bool, sc: &Scenario) -> SessionConfig {
    SessionConfig {
        max_open_files: sc
            .max_open_files
            .unwrap_or(SessionConfig::default().max_open_files),
        listen_addr: listen.then(|| SocketAddr::from(([127, 0, 0, 1], 0))),
        enable_trackers: false,
        enable_dht: false,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

fn io_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

/// Runs `sc` using `work` as scratch space (data, leecher downloads). Nothing is deleted.
///
/// # Errors
/// Filesystem or session errors. A download that merely times out is *not* an error; it
/// shows up as `completed == false` in the report.
pub async fn run(sc: &Scenario, work: &Path) -> io::Result<RunReport> {
    // 1. Data + torrents.
    let t = Instant::now();
    let data_root = work.join("seed");
    std::fs::create_dir_all(&data_root)?;
    let mut built: Vec<Built> = Vec::new();
    for i in 0..sc.torrents {
        let (root, layout, name) = (
            data_root.clone(),
            sc.layout.clone(),
            format!("{}-{i:02}", sc.name),
        );
        let (piece_len, seed) = (sc.piece_len, sc.seed.wrapping_add(i as u64 * 7919));
        built.push(
            tokio::task::spawn_blocking(move || {
                data::build(&root, &name, &layout, piece_len, seed)
            })
            .await
            .map_err(io_err)??,
        );
    }
    let gen_secs = t.elapsed().as_secs_f64();
    let metas: Vec<Metainfo> = built
        .iter()
        .map(|b| Metainfo::from_bytes(&b.torrent).map_err(io_err))
        .collect::<io::Result<_>>()?;

    // 2. Seeders: start and wait until every torrent is verified and seeding.
    let t = Instant::now();
    let mut seeders = Vec::new();
    let mut seed_addrs = Vec::new();
    let mut seed_handles: Vec<TorrentHandle> = Vec::new();
    for _ in 0..sc.seeders {
        let s = Session::new(config(true, sc)).await?;
        seed_addrs.push(
            s.local_addr()
                .ok_or_else(|| io_err("seeder has no address"))?,
        );
        for m in &metas {
            seed_handles.push(s.add_torrent(m.clone(), &data_root).map_err(io_err)?);
        }
        seeders.push(s);
    }
    for h in &mut seed_handles {
        let st = tokio::time::timeout(Duration::from_secs(900), h.wait_complete())
            .await
            .map_err(|_| io_err("seeder check timed out"))?;
        if st.state != TorrentState::Seeding {
            return Err(io_err(format!("seeder not seeding: {st:?}")));
        }
    }
    let seed_check_secs = t.elapsed().as_secs_f64();

    // 3. Leechers.
    let mut leechers = Vec::new();
    let mut leech_addrs = Vec::new();
    for _ in 0..sc.leechers {
        let s = Session::new(config(sc.mesh, sc)).await?;
        if let Some(a) = s.local_addr() {
            leech_addrs.push(a);
        }
        leechers.push(s);
    }
    let mut dirs: Vec<PathBuf> = Vec::new();
    for j in 0..sc.leechers {
        let d = work.join(format!("leech{j}"));
        std::fs::create_dir_all(&d)?;
        dirs.push(d);
    }

    // 4. Transfer.
    let cpu0 = proc::cpu_times();
    let start = Instant::now();
    let mut tasks = Vec::new();
    for (j, s) in leechers.iter().enumerate() {
        for (i, m) in metas.iter().enumerate() {
            let mut h = s.add_torrent(m.clone(), &dirs[j]).map_err(io_err)?;
            let mut peers = seed_addrs.clone();
            if sc.mesh {
                peers.extend(
                    leech_addrs
                        .iter()
                        .copied()
                        .filter(|a| Some(*a) != s.local_addr()),
                );
            }
            h.add_peers(peers).await;
            let timeout = sc.timeout;
            tasks.push(tokio::spawn(async move {
                let r = tokio::time::timeout(timeout, h.wait_complete()).await;
                let secs = start.elapsed().as_secs_f64();
                let st = h.stats();
                let completed = r.is_ok_and(|s| s.is_complete());
                (
                    Timing {
                        torrent: i,
                        leecher: j,
                        secs,
                        completed,
                        hash_failures: st.hash_failures,
                        downloaded: st.downloaded,
                    },
                    h,
                )
            }));
        }
    }
    let mut timings = Vec::new();
    let mut handles = Vec::new();
    for t in tasks {
        let (timing, h) = t.await.map_err(io_err)?;
        timings.push(timing);
        handles.push(h);
    }
    let wall_secs = start.elapsed().as_secs_f64();
    let cpu = proc::cpu_times().zip(cpu0).map(|(a, b)| a.since(b));
    let rss_kib = proc::rss_kib();

    // 5. Shut down (flushes files) before anyone inspects the output.
    for h in handles.iter().chain(&seed_handles) {
        h.shutdown().await;
    }
    drop((leechers, seeders));

    Ok(RunReport {
        scenario: sc.clone(),
        bytes_per_torrent: built.first().map_or(0, |b| b.total_bytes),
        pieces_per_torrent: built.first().map_or(0, |b| b.num_pieces),
        gen_secs,
        seed_check_secs,
        wall_secs,
        timings,
        cpu,
        rss_kib,
    })
}
