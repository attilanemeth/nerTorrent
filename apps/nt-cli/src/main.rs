//! Headless nertorrent command-line client.
//!
//! ```text
//! nt info <file.torrent | magnet:URI>
//! nt download <file.torrent | magnet:URI> [-o DIR] [--seed] [--peer ADDR]...
//!             [--save-torrent PATH] [--store-buffer-mib N] [--no-portmap]
//!             [--state-dir PATH | --no-state]
//!             [--listen ADDR] [--encryption disabled|enabled|required] [--utp disabled|enabled|prefer]
//! nt download-batch --manifest FILE.json -o DIR [--listen ADDR] [--no-trackers] [--no-dht]
//!                   [--no-portmap] [--utp ..] [--encryption ..] [--max-peers N] [--json]
//!                   [--preallocation sparse|none|full] [--disk-threads N]
//! nt verify <file.torrent> [-o DIR]
//! nt create <path> [-o FILE] [--tracker URL]... [--piece-size N] [--private]
//!           [--v1|--v2|--hybrid] [--comment TEXT] [--web-seed URL]... [--created-by TEXT]
//!           [--no-date] [--force]
//! ```

#![forbid(unsafe_code)]

use std::borrow::Cow;
use std::io::Write as _;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{Duration, Instant};

mod batch;
mod content_warning;
mod create;
#[cfg(target_os = "macos")]
#[path = "../../shared/macos_startup.rs"]
mod macos_startup;
mod manifest;

use clap::{Parser, Subcommand};
use nt_metainfo::{Magnet, Metainfo, torrent_file_bytes};
use nt_session::{Session, SessionConfig, TorrentState, TorrentStats};

#[derive(Parser, Debug)]
#[command(name = "nt", version, about = "nertorrent command-line client")]
struct Cli {
    /// Engine runtime worker threads (default: cores / 4, at least 4, at most 16).
    #[arg(long, global = true, value_parser = clap::value_parser!(u16).range(1..=256))]
    workers: Option<u16>,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand, Debug)]
enum Cmd {
    /// Print what a .torrent file or a magnet link contains (a magnet link has no file
    /// list: that comes from peers when you download it).
    Info {
        /// Path to the .torrent file, or a `magnet:` URI.
        torrent: String,
    },
    /// Download a torrent.
    Download {
        /// Path to the .torrent file, or a `magnet:` URI (the metadata is fetched from
        /// peers first).
        torrent: String,
        /// Directory to save into.
        #[arg(short, long, default_value = ".")]
        output: PathBuf,
        #[command(flatten)]
        local_paths: LocalPaths,
        /// Keep seeding after the download finishes (until Ctrl-C).
        #[arg(long)]
        seed: bool,
        /// Extra peer to connect to (repeatable), e.g. 127.0.0.1:6881.
        #[arg(long = "peer")]
        peers: Vec<SocketAddr>,
        /// Listen port for incoming connections (0 = random, omit = 6881).
        #[arg(long)]
        port: Option<u16>,
        /// Bind incoming TCP and uTP to this address (use port 0 for an ephemeral port).
        #[arg(long, conflicts_with = "port")]
        listen: Option<SocketAddr>,
        /// Don't contact trackers (use with --peer).
        #[arg(long)]
        no_trackers: bool,
        /// Don't use the DHT (trackers and --peer only).
        #[arg(long)]
        no_dht: bool,
        /// Don't use Local Service Discovery (LAN peers by multicast).
        #[arg(long)]
        no_lsd: bool,
        /// IP blocklist file (eMule .dat, PeerGuardian or CIDR lines).
        #[arg(long, value_name = "FILE")]
        ip_filter: Option<PathBuf>,
        /// Don't download from web seeds (the torrent's `url-list`, a magnet's `ws`).
        #[arg(long)]
        no_webseed: bool,
        /// Directory for state kept between runs: resume data (`resume/`, so a stopped or
        /// killed download continues without a full recheck) and the DHT routing table
        /// (`dht.dat`). Default: `~/Library/Application Support/nertorrent` on macOS,
        /// `$XDG_DATA_HOME/nertorrent` (or `~/.local/share/nertorrent`) on Linux,
        /// `%APPDATA%\nertorrent` on Windows.
        #[arg(long, value_name = "PATH", conflicts_with = "no_state")]
        state_dir: Option<PathBuf>,
        /// Keep nothing between runs: no resume data (every start checks all existing data)
        /// and no DHT state file.
        #[arg(long)]
        no_state: bool,
        /// Seconds between resume checkpoints of a torrent that made progress (each syncs
        /// the data to disk first). Also written on completion and on a clean stop.
        #[arg(long, value_name = "SECS", default_value_t = 30, value_parser = clap::value_parser!(u64).range(1..=3600))]
        checkpoint_secs: u64,
        /// Don't ask the router to forward the listen port (UPnP / NAT-PMP / PCP).
        #[arg(long)]
        no_portmap: bool,
        /// Maximum peer connections.
        #[arg(long, default_value_t = 100)]
        max_peers: usize,
        /// Store buffer in MiB (1..4095, default: 1/128 of the RAM, 64 MiB to 128 MiB): bounds received data waiting for disk.
        #[arg(long, value_name = "MIB")]
        store_buffer_mib: Option<usize>,
        /// Background-sync a torrent's files after this many MiB of writes (default 128, 0:
        /// only at checkpoints and completion). Keeps the final flush small.
        #[arg(long, value_name = "MIB")]
        sync_mib: Option<u64>,
        /// Upload limit in KiB/s for all peers together (0 or unset: unlimited).
        #[arg(long, value_name = "KIB")]
        max_up_kib: Option<u64>,
        /// Download limit in KiB/s for all peers together (0 or unset: unlimited).
        #[arg(long, value_name = "KIB")]
        max_down_kib: Option<u64>,
        /// Peer connection encryption (MSE/PE): `enabled` obfuscates the handshake (plaintext
        /// payload unless the peer insists on RC4) and falls back to plain BitTorrent,
        /// `required` is RC4 only, `disabled` never starts MSE.
        #[arg(long, value_enum, default_value_t = Encryption::Enabled)]
        encryption: Encryption,
        /// Peer transport: `enabled` accepts uTP and tries TCP first, `prefer` tries uTP
        /// first and falls back to TCP, `disabled` is TCP only (the UDP socket is then used
        /// for UDP trackers only).
        #[arg(long, value_enum, default_value_t = Utp::Enabled)]
        utp: Utp,
        /// Print one JSON line with the final numbers (for benchmarks).
        #[arg(long)]
        json: bool,
        /// Print live session memory gauges to stderr every second.
        #[arg(long)]
        memory_stats: bool,
        /// With a magnet link: write the fetched metadata as a .torrent file here.
        #[arg(long, value_name = "PATH")]
        save_torrent: Option<PathBuf>,
    },
    /// Download many torrents at once in one session (see `scripts/load/README.md`): the
    /// manifest lists each torrent's `.torrent` path and explicit peers. Progress goes to
    /// stdout as JSON lines (one per torrent at startup, at least once a second while active,
    /// and at its terminal state); diagnostics go to stderr. Exits 0 once every torrent is
    /// complete and flushed, non-zero if one fails or on Ctrl-C.
    DownloadBatch {
        /// Manifest file: `{"version":1,"torrents":[{"id","torrent","peers":[..]}]}`.
        #[arg(long, value_name = "FILE")]
        manifest: PathBuf,
        /// Directory to save into.
        #[arg(short, long, default_value = ".")]
        output: PathBuf,
        /// Address for incoming connections (default 0.0.0.0:6881; port 0 = random).
        #[arg(long, value_name = "ADDR")]
        listen: Option<SocketAddr>,
        /// Don't contact trackers.
        #[arg(long)]
        no_trackers: bool,
        /// Don't use the DHT.
        #[arg(long)]
        no_dht: bool,
        /// Don't use Local Service Discovery (LAN peers by multicast).
        #[arg(long)]
        no_lsd: bool,
        /// IP blocklist file (eMule .dat, PeerGuardian or CIDR lines).
        #[arg(long, value_name = "FILE")]
        ip_filter: Option<PathBuf>,
        /// Directory for state kept between runs (resume data and the DHT routing table).
        #[arg(long, value_name = "PATH", conflicts_with = "no_state")]
        state_dir: Option<PathBuf>,
        /// Keep nothing between runs.
        #[arg(long)]
        no_state: bool,
        /// Don't ask the router to forward the listen port.
        #[arg(long)]
        no_portmap: bool,
        /// Maximum peer connections per torrent.
        #[arg(long, default_value_t = 100)]
        max_peers: usize,
        /// Store buffer in MiB (1..4095, default: 1/128 of the RAM, 64 MiB to 128 MiB), shared by all torrents.
        #[arg(long, value_name = "MIB")]
        store_buffer_mib: Option<usize>,
        /// How to allocate payload files (default: sparse).
        #[arg(long, value_enum)]
        preallocation: Option<Allocation>,
        /// Disk worker threads, from 1 to 256 (default: session tuning).
        #[arg(long, value_name = "N", value_parser = clap::value_parser!(u16).range(1..=256))]
        disk_threads: Option<u16>,
        /// Background-sync a torrent's files after this many MiB of writes (default 128, 0:
        /// only at checkpoints and completion). Keeps the final flush small.
        #[arg(long, value_name = "MIB")]
        sync_mib: Option<u64>,
        /// Upload limit in KiB/s for all peers together (0 or unset: unlimited).
        #[arg(long, value_name = "KIB")]
        max_up_kib: Option<u64>,
        /// Download limit in KiB/s for all peers together (0 or unset: unlimited).
        #[arg(long, value_name = "KIB")]
        max_down_kib: Option<u64>,
        /// Peer connection encryption (MSE/PE): `enabled`, `required` or `disabled`.
        #[arg(long, value_enum, default_value_t = Encryption::Enabled)]
        encryption: Encryption,
        /// Peer transport: `enabled`, `prefer` or `disabled` (TCP only).
        #[arg(long, value_enum, default_value_t = Utp::Enabled)]
        utp: Utp,
        /// Accepted for the load harness: progress is always printed as JSON lines.
        #[arg(long)]
        json: bool,
    },
    /// Create a .torrent from a file or directory (hybrid v1 + v2 unless --v1 / --v2).
    Create(create::Args),
    /// Check files on disk against a torrent and report how many pieces are good.
    Verify {
        /// Path to the .torrent file.
        torrent: PathBuf,
        /// Directory holding the data.
        #[arg(short, long, default_value = ".")]
        output: PathBuf,
        #[command(flatten)]
        local_paths: LocalPaths,
    },
}

#[derive(clap::Args, Debug, Default)]
struct LocalPaths {
    /// Existing multi-file root directory name (one component).
    #[arg(long, value_name = "NAME")]
    root_name: Option<String>,
    /// Map an original torrent-relative file or folder to an existing local path.
    /// Repeatable; use '/' separators and omit the multi-file root.
    #[arg(long = "path-map", value_name = "FROM=TO", value_parser = parse_path_mapping)]
    path_mappings: Vec<(String, String)>,
}

fn parse_path_mapping(value: &str) -> Result<(String, String), String> {
    let (from, to) = value
        .split_once('=')
        .filter(|(from, to)| !from.is_empty() && !to.is_empty())
        .ok_or("--path-map requires nonempty FROM=TO paths")?;
    for path in [from, to] {
        if !path
            .split('/')
            .all(nt_metainfo::path::is_sanitized_component)
        {
            return Err(
                "--path-map paths must use portable, nonempty '/'-separated components".into(),
            );
        }
    }
    Ok((from.to_owned(), to.to_owned()))
}

impl LocalPaths {
    fn apply(self, target: &mut Target) -> Result<(), String> {
        match target {
            Target::File(meta) => {
                if let Some(name) = self.root_name {
                    meta.set_storage_root_name(name).map_err(str::to_owned)?;
                }
                meta.set_storage_path_mappings(self.path_mappings)
                    .map_err(|error| error.to_string())
            }
            Target::Magnet(_) if self.root_name.is_some() || !self.path_mappings.is_empty() => {
                Err("--root-name and --path-map require torrent metainfo, not a magnet".into())
            }
            Target::Magnet(_) => Ok(()),
        }
    }
}

fn main() -> ExitCode {
    #[cfg(target_os = "macos")]
    let malloc_reexec = macos_startup::enable_malloc_space_efficient();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();
    #[cfg(target_os = "macos")]
    if let Err(error) = malloc_reexec {
        tracing::debug!(%error, "could not enable MallocSpaceEfficient at startup");
    }

    let cli = Cli::parse();
    // The engine runs on its own multi-threaded runtime (ARCHITECTURE §3).
    let workers = cli
        .workers
        .map_or_else(nt_session::default_worker_threads, usize::from);
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .thread_name("nt-worker")
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("error: cannot start runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    match rt.block_on(run(cli)) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

/// What the user gave us: a `.torrent` file or a magnet link.
enum Target {
    File(Box<Metainfo>),
    Magnet(Box<Magnet>),
}

fn is_magnet(s: &str) -> bool {
    s.get(..7)
        .is_some_and(|p| p.eq_ignore_ascii_case("magnet:"))
}

fn load_target(s: &str) -> Result<Target, String> {
    if is_magnet(s) {
        Magnet::parse(s)
            .map(|m| Target::Magnet(Box::new(m)))
            .map_err(|e| format!("bad magnet link: {e}"))
    } else {
        load(&PathBuf::from(s)).map(|m| Target::File(Box::new(m)))
    }
}

fn load(path: &PathBuf) -> Result<Metainfo, String> {
    let file = std::fs::File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    Metainfo::from_reader(file).map_err(|e| format!("{}: {e}", path.display()))
}

async fn run(cli: Cli) -> Result<ExitCode, String> {
    match cli.cmd {
        Cmd::Info { torrent } => {
            match load_target(&torrent).map_err(|err| terminal_text(&err).into_owned())? {
                Target::File(m) => print_info(&m),
                Target::Magnet(m) => print_magnet(&m),
            }
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Create(args) => create::run(args).await,
        Cmd::Verify {
            torrent,
            output,
            local_paths,
        } => {
            let mut target = Target::File(Box::new(load(&torrent)?));
            local_paths.apply(&mut target)?;
            let Target::File(m) = target else {
                unreachable!()
            };
            let cfg = SessionConfig {
                listen_addr: None,
                enable_trackers: false,
                enable_dht: false,
                enable_lsd: false,
                enable_pex: false,
                enable_holepunch: false,
                enable_portmap: false,
                enable_webseeds: false,
                utp: nt_session::UtpPolicy::Disabled,
                queue: nt_session::queue::QueueConfig::unlimited(),
                ..SessionConfig::default()
            };
            let session = Session::new(cfg).await.map_err(|e| e.to_string())?;
            let started = Instant::now();
            let mut h = session
                .add_torrent_async_with_options(
                    *m,
                    &output,
                    nt_session::AddTorrentOptions {
                        seed_only: true,
                        ..Default::default()
                    },
                )
                .await
                .map_err(|e| e.to_string())?;
            while h.stats().state == TorrentState::Checking {
                if !h.changed().await {
                    break;
                }
            }
            let st = h.stats();
            println!(
                "{}/{} pieces OK ({:.1}%) in {:.1}s",
                st.pieces_have,
                st.pieces_total,
                st.progress() * 100.0,
                started.elapsed().as_secs_f64()
            );
            h.shutdown().await;
            session.shutdown().await;
            if let Some(error) = &st.error {
                eprintln!("{}", terminal_text(error));
            }
            Ok(if st.is_durable_complete() && st.error.is_none() {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(2)
            })
        }
        Cmd::DownloadBatch {
            manifest,
            output,
            listen,
            no_trackers,
            no_dht,
            no_lsd,
            ip_filter,
            state_dir,
            no_state,
            no_portmap,
            max_peers,
            store_buffer_mib,
            preallocation,
            disk_threads,
            sync_mib,
            max_up_kib,
            max_down_kib,
            encryption,
            utp,
            json: _,
        } => {
            let entries = manifest::load(&manifest)?;
            let jobs = entries
                .into_iter()
                .map(|e| {
                    Ok(batch::Job {
                        meta: load(&e.torrent)?,
                        id: e.id,
                        peers: e.peers,
                    })
                })
                .collect::<Result<Vec<_>, String>>()?;
            let defaults = SessionConfig::default();
            let cfg = SessionConfig {
                listen_addr: Some(listen.unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], 6881)))),
                enable_trackers: !no_trackers,
                enable_dht: !no_dht,
                enable_lsd: !no_lsd,
                ip_filter_path: ip_filter,
                enable_portmap: !no_portmap,
                state_dir: if no_state {
                    None
                } else {
                    state_dir.or_else(default_state_dir)
                },
                encryption: encryption.into(),
                utp: utp.into(),
                max_peers_per_torrent: max_peers,
                preallocation: preallocation.map_or(defaults.preallocation, Into::into),
                disk_threads: disk_threads.map_or(defaults.disk_threads, usize::from),
                store_buffer_bytes: store_buffer_mib.map_or(defaults.store_buffer_bytes, |m| {
                    m.clamp(1, 4095) * 1024 * 1024
                }),
                sync_threshold_bytes: sync_mib.map_or(defaults.sync_threshold_bytes, |m| {
                    m.saturating_mul(1024 * 1024)
                }),
                upload_limit: kib_limit(max_up_kib),
                download_limit: kib_limit(max_down_kib),
                queue: nt_session::queue::QueueConfig::unlimited(),
                ..defaults
            };
            let session = Session::new(cfg).await.map_err(|e| e.to_string())?;
            if let Some(a) = session.local_addr() {
                eprintln!("listening on {a}, {} torrents", jobs.len());
            }
            let result = batch::run(&session, jobs, &output, &mut std::io::stdout(), async {
                let _ = tokio::signal::ctrl_c().await;
            })
            .await;
            session.shutdown().await;
            Ok(match result? {
                batch::Outcome::Complete => ExitCode::SUCCESS,
                batch::Outcome::Failed => ExitCode::FAILURE,
                batch::Outcome::Interrupted => {
                    eprintln!("interrupted");
                    ExitCode::from(130)
                }
            })
        }
        Cmd::Download {
            torrent,
            output,
            local_paths,
            seed,
            peers,
            port,
            listen,
            no_trackers,
            no_dht,
            no_lsd,
            ip_filter,
            no_webseed,
            no_portmap,
            state_dir,
            no_state,
            checkpoint_secs,
            max_peers,
            store_buffer_mib,
            sync_mib,
            max_up_kib,
            max_down_kib,
            encryption,
            utp,
            json,
            memory_stats,
            save_torrent,
        } => {
            let mut target = load_target(&torrent)?;
            local_paths.apply(&mut target)?;
            let cfg = SessionConfig {
                listen_addr: Some(
                    listen
                        .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], port.unwrap_or(6881)))),
                ),
                enable_trackers: !no_trackers,
                enable_dht: !no_dht,
                enable_lsd: !no_lsd,
                ip_filter_path: ip_filter,
                enable_webseeds: !no_webseed,
                enable_portmap: !no_portmap,
                state_dir: if no_state {
                    None
                } else {
                    state_dir.or_else(default_state_dir)
                },
                encryption: encryption.into(),
                utp: utp.into(),
                max_peers_per_torrent: max_peers,
                store_buffer_bytes: store_buffer_mib
                    .map_or(SessionConfig::default().store_buffer_bytes, |m| {
                        m.clamp(1, 4095) * 1024 * 1024
                    }),
                sync_threshold_bytes: sync_mib
                    .map_or(SessionConfig::default().sync_threshold_bytes, |m| {
                        m.saturating_mul(1024 * 1024)
                    }),
                checkpoint_interval: Duration::from_secs(checkpoint_secs),
                upload_limit: kib_limit(max_up_kib),
                download_limit: kib_limit(max_down_kib),
                queue: nt_session::queue::QueueConfig::unlimited(),
                ..SessionConfig::default()
            };
            let session = Session::new(cfg).await.map_err(|e| e.to_string())?;
            if listen.is_some() {
                if let Some(addr) = session.local_addr() {
                    eprintln!("listening on {addr}");
                }
                if let Some(addr) = session.udp_addr() {
                    eprintln!("UDP listening on {addr}");
                }
            }
            if let Some(mut rx) = session.portmap_state() {
                tokio::spawn(async move {
                    if let Ok(st) = rx.wait_for(|s| s.tcp.is_some()).await
                        && let Some(e) = st.tcp
                    {
                        eprintln!("port mapped: {} via {}", e.external, e.via);
                    }
                });
            }
            let is_magnet = matches!(&target, Target::Magnet(_));
            let magnet_trackers;
            let mut h = match target {
                Target::File(m) => {
                    magnet_trackers = [Vec::new()];
                    if save_torrent.is_some() {
                        eprintln!("--save-torrent only applies to magnet links; ignored");
                    }
                    eprintln!("{}", m.name);
                    content_warning::print(&m);
                    session
                        .add_torrent_async(*m, &output)
                        .await
                        .map_err(|e| e.to_string())?
                }
                Target::Magnet(m) => {
                    magnet_trackers = [m.trackers.clone()];
                    eprintln!("magnet {}: fetching metadata", m.info_hash);
                    session.add_magnet(*m, &output).map_err(|e| e.to_string())?
                }
            };
            // The CLI downloads what it is asked to: a record left by a GUI that paused this
            // torrent must not keep it paused here.
            let _ = h.resume().await;
            if !peers.is_empty() {
                h.add_peers(peers).await;
            }
            let started = Instant::now();
            let initial_metadata = h.metainfo();
            if is_magnet && let Some(meta) = &initial_metadata {
                content_warning::print(meta);
            }
            let mut announced_metadata = !is_magnet || initial_metadata.is_some();
            drop(initial_metadata);
            let mut announced_resume = false;
            let mut waiting_for_storage = false;
            let mut download_started: Option<Instant> = None;
            let mut start_bytes = 0;
            let mut ctrl_c = std::pin::pin!(tokio::signal::ctrl_c());
            let mut memory_tick = tokio::time::interval(Duration::from_secs(1));
            memory_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let (final_stats, outcome) = loop {
                tokio::select! {
                    _ = memory_tick.tick(), if memory_stats => {
                        eprintln!("\nmemory t={:.1}s {:?}", started.elapsed().as_secs_f64(), session.memory_stats());
                    }
                    alive = h.changed() => {
                        let st = h.stats();
                        if !announced_metadata && let Some(meta) = h.metainfo() {
                            announced_metadata = true;
                            content_warning::print(&meta);
                            eprintln!(
                                "\n{}: metadata fetched in {:.1}s ({} files, {})",
                                meta.name,
                                started.elapsed().as_secs_f64(),
                                meta.files.iter().filter(|f| !f.pad).count(),
                                human(meta.content_length()),
                            );
                            if let Some(path) = &save_torrent {
                                save_metainfo(path, &meta, &magnet_trackers)?;
                                eprintln!("saved {}", path.display());
                            }
                        }
                        if !announced_resume
                            && matches!(st.state, TorrentState::Downloading | TorrentState::Seeding)
                        {
                            announced_resume = true;
                            if st.pieces_resumed > 0 {
                                eprintln!(
                                    "\nresumed {}/{} pieces ({} read again, {} verified) in {:.1}s",
                                    st.pieces_resumed,
                                    st.pieces_total,
                                    st.pieces_rechecked,
                                    st.pieces_have,
                                    started.elapsed().as_secs_f64(),
                                );
                            } else if st.pieces_have > 0 {
                                eprintln!(
                                    "\nfound {}/{} pieces on disk ({} checked) in {:.1}s",
                                    st.pieces_have,
                                    st.pieces_total,
                                    st.pieces_rechecked,
                                    started.elapsed().as_secs_f64(),
                                );
                            }
                        }
                        if alive {
                            if st.state == TorrentState::Downloading && download_started.is_none() {
                                download_started = Some(Instant::now());
                                start_bytes = st.verified_bytes;
                            }
                            print_progress(&st, session.dht_stats().as_ref(), &mut waiting_for_storage);
                        }
                        if let Some(outcome) = DownloadOutcome::from_stats(&st, seed, alive) {
                            break (st, outcome);
                        }
                    }
                    _ = &mut ctrl_c => break (h.stats(), DownloadOutcome::Interrupted),
                }
            };
            eprintln!();
            let secs = download_started.map_or(0.0, |t| t.elapsed().as_secs_f64());
            let fetched = final_stats.verified_bytes.saturating_sub(start_bytes);
            let avg = if secs > 0.0 {
                fetched as f64 / secs
            } else {
                0.0
            };
            if json {
                println!(
                    "{{\"complete\":{},\"seconds\":{:.3},\"bytes\":{},\"avg_bytes_per_sec\":{:.0},\"downloaded\":{},\"hash_failures\":{},\"wasted_bytes\":{},\"pieces_resumed\":{},\"pieces_rechecked\":{},\"peers\":{},\"unchoked_by_remote\":{},\"requests_outstanding\":{}}}",
                    final_stats.is_durable_complete(),
                    secs,
                    fetched,
                    avg,
                    final_stats.downloaded,
                    final_stats.hash_failures,
                    final_stats.wasted_bytes,
                    final_stats.pieces_resumed,
                    final_stats.pieces_rechecked,
                    final_stats.peers,
                    final_stats.unchoked_by_remote,
                    final_stats.requests_outstanding
                );
            } else {
                eprintln!(
                    "{} in {:.1}s, average {}/s, {} hash failures",
                    human(fetched),
                    secs,
                    human(avg as u64),
                    final_stats.hash_failures
                );
            }
            h.shutdown().await;
            session.shutdown().await;
            match outcome {
                DownloadOutcome::Failed => eprintln!(
                    "error: {}",
                    terminal_text(final_stats.error.as_deref().unwrap_or("unknown"))
                ),
                DownloadOutcome::Closed => {
                    eprintln!("error: torrent stopped before completing the download");
                }
                DownloadOutcome::Complete | DownloadOutcome::Interrupted => {}
            }
            Ok(outcome.exit_code())
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DownloadOutcome {
    Complete,
    Failed,
    Closed,
    Interrupted,
}

impl DownloadOutcome {
    fn from_stats(st: &TorrentStats, seed: bool, alive: bool) -> Option<Self> {
        if st.is_terminal_error() {
            Some(Self::Failed)
        } else if !st.waiting_for_storage && st.is_durable_complete() && (!seed || !alive) {
            Some(Self::Complete)
        } else if !alive {
            Some(Self::Closed)
        } else {
            None
        }
    }

    fn exit_code(self) -> ExitCode {
        match self {
            Self::Complete => ExitCode::SUCCESS,
            Self::Failed | Self::Closed => ExitCode::FAILURE,
            Self::Interrupted => ExitCode::from(130),
        }
    }
}

/// Writes the resolved metainfo and magnet trackers as a .torrent file.
fn save_metainfo(path: &Path, meta: &Metainfo, trackers: &[Vec<String>]) -> Result<(), String> {
    let out = torrent_file_bytes(meta, trackers, &meta.url_list);
    std::fs::write(path, out).map_err(|e| format!("{}: {e}", path.display()))
}

/// Keeps ordinary text intact while making terminal control characters visible.
fn terminal_text(text: &str) -> Cow<'_, str> {
    if !text.chars().any(char::is_control) {
        return Cow::Borrowed(text);
    }
    let mut escaped = String::with_capacity(text.len());
    for ch in text.chars() {
        if ch.is_control() {
            escaped.extend(ch.escape_default());
        } else {
            escaped.push(ch);
        }
    }
    Cow::Owned(escaped)
}

fn storage_wait_message(st: &TorrentStats, waiting: &mut bool) -> Option<String> {
    match (
        std::mem::replace(waiting, st.waiting_for_storage),
        st.waiting_for_storage,
    ) {
        (false, true) => Some(format!(
            "waiting for save location: {}",
            terminal_text(st.error.as_deref().unwrap_or("unknown"))
        )),
        (true, false) if !st.is_terminal_error() => Some("save location is back".to_owned()),
        _ => None,
    }
}

#[cfg(test)]
mod download_tests {
    use super::*;

    pub(super) async fn stats(state: TorrentState) -> TorrentStats {
        // Take an empty snapshot from a magnet with discovery disabled.
        let session = Session::new(SessionConfig {
            listen_addr: None,
            enable_trackers: false,
            enable_dht: false,
            enable_lsd: false,
            enable_portmap: false,
            utp: nt_session::UtpPolicy::Disabled,
            ..SessionConfig::default()
        })
        .await
        .expect("test session");
        let magnet = Magnet::parse("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567")
            .expect("test magnet");
        let root = tempfile::tempdir().expect("test save directory");
        let handle = session.add_magnet(magnet, root.path()).expect("add magnet");
        let mut st = handle.stats();
        handle.shutdown().await;
        session.shutdown().await;
        st.state = state;
        st.pieces_total = 1;
        st.total_bytes = 16_384;
        st
    }

    #[tokio::test]
    async fn download_waits_for_storage_then_completes() {
        let mut st = stats(TorrentState::Downloading).await;
        assert_eq!(DownloadOutcome::from_stats(&st, false, true), None);

        // The volume disappeared during the final flush, with every piece verified.
        st.state = TorrentState::Error;
        st.pieces_have = st.pieces_total;
        st.waiting_for_storage = true;
        assert_eq!(DownloadOutcome::from_stats(&st, false, true), None);
        assert_eq!(
            DownloadOutcome::from_stats(&st, false, false),
            Some(DownloadOutcome::Closed)
        );
        assert_eq!(DownloadOutcome::Closed.exit_code(), ExitCode::FAILURE);

        st.waiting_for_storage = false;
        assert_eq!(
            DownloadOutcome::from_stats(&st, false, true),
            Some(DownloadOutcome::Failed)
        );
        assert_eq!(DownloadOutcome::Failed.exit_code(), ExitCode::FAILURE);

        st.state = TorrentState::Checking;
        assert_eq!(DownloadOutcome::from_stats(&st, false, true), None);
        st.state = TorrentState::Seeding;
        assert_eq!(DownloadOutcome::from_stats(&st, false, true), None);

        st.durable = true;
        assert_eq!(
            DownloadOutcome::from_stats(&st, false, true),
            Some(DownloadOutcome::Complete)
        );
        assert_eq!(DownloadOutcome::Complete.exit_code(), ExitCode::SUCCESS);
        assert_eq!(DownloadOutcome::from_stats(&st, true, true), None);
    }

    #[tokio::test]
    async fn interrupted_storage_wait_returns_130() {
        let mut st = stats(TorrentState::Error).await;
        st.waiting_for_storage = true;
        st.pieces_have = st.pieces_total;
        assert!(st.is_complete());
        assert!(!st.is_durable_complete());
        assert_eq!(DownloadOutcome::from_stats(&st, false, true), None);
        assert_eq!(
            DownloadOutcome::Interrupted.exit_code(),
            ExitCode::from(130)
        );
    }

    #[tokio::test]
    async fn storage_wait_prints_once_per_outage() {
        let mut waiting = false;
        let mut st = stats(TorrentState::Error).await;
        st.waiting_for_storage = true;
        st.error = Some("drive\nmissing".to_owned());
        let expected = Some(r"waiting for save location: drive\nmissing");
        assert_eq!(storage_wait_message(&st, &mut waiting).as_deref(), expected);
        assert_eq!(storage_wait_message(&st, &mut waiting), None);

        st.state = TorrentState::Checking;
        st.waiting_for_storage = false;
        st.error = None;
        assert_eq!(
            storage_wait_message(&st, &mut waiting).as_deref(),
            Some("save location is back")
        );
        assert_eq!(storage_wait_message(&st, &mut waiting), None);

        st.state = TorrentState::Error;
        st.waiting_for_storage = true;
        st.error = Some("drive\nmissing".to_owned());
        assert_eq!(storage_wait_message(&st, &mut waiting).as_deref(), expected);

        st.waiting_for_storage = false;
        assert_eq!(storage_wait_message(&st, &mut waiting), None);
        assert!(!waiting);
    }

    #[tokio::test]
    async fn progress_status_uses_verification_admission_not_completed_pieces() {
        let mut st = stats(TorrentState::Paused).await;
        st.pieces_rechecked = 0;
        st.verification = nt_session::VerificationState::Queued;
        assert_eq!(progress_state(&st), Some("verify queued"));
        st.verification = nt_session::VerificationState::Checking;
        assert_eq!(progress_state(&st), Some("checking"));
        st.verification = nt_session::VerificationState::Idle;
        assert_eq!(progress_state(&st), Some("paused"));
        st.state = TorrentState::Error;
        st.verification = nt_session::VerificationState::Checking;
        assert_eq!(progress_state(&st), Some("error"));
        st.waiting_for_storage = true;
        assert_eq!(progress_state(&st), None);
    }
}

#[cfg(test)]
mod terminal_output_tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn terminal_text_emits_no_controls(input in any::<String>()) {
            let output = terminal_text(&input);
            prop_assert!(!output.chars().any(char::is_control));
            if !input.chars().any(char::is_control) {
                prop_assert_eq!(output.as_ref(), input.as_str());
            }
        }
    }
}

fn print_magnet(m: &Magnet) {
    println!("info hash:    {}", m.info_hash);
    if let Some(n) = &m.display_name {
        println!("name:         {}", terminal_text(n));
    }
    println!("trackers:     {}", m.trackers.len());
    for t in &m.trackers {
        println!("  {}", terminal_text(t));
    }
    println!("peers (x.pe): {}", m.peers.len());
    for p in &m.peers {
        println!("  {p}");
    }
    if !m.web_seeds.is_empty() {
        println!("web seeds:    {}", m.web_seeds.len());
        for w in &m.web_seeds {
            println!("  {}", terminal_text(w));
        }
    }
    if !m.select_only.is_empty() {
        let ranges: Vec<String> = m
            .select_only
            .iter()
            .map(|r| {
                if r.start() == r.end() {
                    r.start().to_string()
                } else {
                    format!("{}-{}", r.start(), r.end())
                }
            })
            .collect();
        println!("select only:  {}", ranges.join(","));
    }
    println!("(files and sizes are not in a magnet link: download it to fetch them)");
}

fn print_info(m: &Metainfo) {
    println!("name:         {}", terminal_text(&m.name));
    println!("info hash:    {}", m.info_hash);
    println!(
        "size:         {} ({} bytes)",
        human(m.content_length()),
        m.content_length()
    );
    println!(
        "pieces:       {} × {}",
        m.num_pieces(),
        human(u64::from(m.piece_length))
    );
    println!(
        "files:        {}",
        m.files.iter().filter(|f| !f.pad).count()
    );
    println!("private:      {}", m.private);
    for (i, tier) in m.trackers.iter().enumerate() {
        println!("tier {i}:       {}", terminal_text(&tier.join(" ")));
    }
    for f in m.files.iter().filter(|f| !f.pad).take(20) {
        println!(
            "  {:>10}  {}",
            human(f.length),
            terminal_text(&f.path.join("/"))
        );
    }
}

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
enum Allocation {
    Sparse,
    None,
    Full,
}

impl From<Allocation> for nt_session::Preallocation {
    fn from(mode: Allocation) -> Self {
        match mode {
            Allocation::Sparse => Self::Sparse,
            Allocation::None => Self::None,
            Allocation::Full => Self::Full,
        }
    }
}

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
enum Encryption {
    Disabled,
    Enabled,
    Required,
}

impl From<Encryption> for nt_session::EncryptionPolicy {
    fn from(e: Encryption) -> Self {
        match e {
            Encryption::Disabled => Self::Disabled,
            Encryption::Enabled => Self::Enabled,
            Encryption::Required => Self::Required,
        }
    }
}

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
enum Utp {
    Disabled,
    Enabled,
    Prefer,
}

impl From<Utp> for nt_session::UtpPolicy {
    fn from(u: Utp) -> Self {
        match u {
            Utp::Disabled => Self::Disabled,
            Utp::Enabled => Self::Enabled,
            Utp::Prefer => Self::Prefer,
        }
    }
}

/// The per-user data directory for nertorrent, from the environment (no extra crate);
/// `None` when the platform's variables are unset.
fn default_state_dir() -> Option<PathBuf> {
    let var = |k: &str| {
        std::env::var_os(k)
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
    };
    if cfg!(windows) {
        var("APPDATA").map(|d| d.join("nertorrent"))
    } else if cfg!(target_os = "macos") {
        var("HOME").map(|d| d.join("Library/Application Support/nertorrent"))
    } else {
        var("XDG_DATA_HOME")
            .filter(|d| d.is_absolute())
            .or_else(|| var("HOME").map(|d| d.join(".local/share")))
            .map(|d| d.join("nertorrent"))
    }
}

fn progress_state(st: &TorrentStats) -> Option<&'static str> {
    if st.state == TorrentState::Error {
        return (!st.waiting_for_storage).then_some("error");
    }
    if st.moving {
        return Some("moving");
    }
    match st.verification {
        nt_session::VerificationState::Queued => return Some("verify queued"),
        nt_session::VerificationState::Checking => return Some("checking"),
        nt_session::VerificationState::Idle => {}
    }
    Some(match st.state {
        TorrentState::FetchingMetadata => "metadata",
        TorrentState::Checking => "checking",
        TorrentState::Downloading => "downloading",
        TorrentState::Paused => "paused",
        TorrentState::Seeding => "seeding",
        TorrentState::Finished => "finished",
        TorrentState::Error => "error",
    })
}

fn print_progress(st: &TorrentStats, dht: Option<&nt_session::DhtStats>, waiting: &mut bool) {
    if let Some(message) = storage_wait_message(st, waiting) {
        eprintln!("\n{message}");
    }
    let Some(state) = progress_state(st) else {
        return;
    };
    let mut err = std::io::stderr().lock();
    let _ = write!(
        err,
        "\r{state:<11} {:>5.1}%  {:>9}/s down  {:>9}/s up  peers {:>3} ({} enc, {} plain; {} tcp, {} utp; +{} connecting, {} known)   ",
        st.progress() * 100.0,
        human(st.download_rate),
        human(st.upload_rate),
        st.peers,
        st.peers_encrypted,
        st.peers_plaintext,
        st.peers_tcp,
        st.peers_utp,
        st.connecting,
        st.candidates
    );
    if st.webseeds_active > 0 || st.webseed_downloaded > 0 {
        let _ = write!(
            err,
            "web {} ({})  ",
            st.webseeds_active,
            human(st.webseed_downloaded)
        );
    }
    if let Some(d) = dht {
        let _ = write!(
            err,
            "dht {} nodes, {} peers  ",
            d.nodes_good + d.nodes_questionable,
            st.dht_peers
        );
    }
    let _ = err.flush();
}

fn human(b: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = b as f64;
    let mut u = 0;
    while v >= 1024.0 && u < UNITS.len() - 1 {
        v /= 1024.0;
        u += 1;
    }
    if u == 0 {
        format!("{b} B")
    } else {
        format!("{v:.1} {}", UNITS[u])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_path_options_parse_repeated_rules_and_root_override() {
        let cli = Cli::try_parse_from([
            "nt",
            "download",
            "file.torrent",
            "--root-name",
            "Existing",
            "--path-map",
            "season=Season One",
            "--path-map",
            "season/episode=Special/episode",
        ])
        .unwrap();
        let Cmd::Download { local_paths, .. } = cli.cmd else {
            panic!("download")
        };
        assert_eq!(local_paths.root_name.as_deref(), Some("Existing"));
        assert_eq!(
            local_paths.path_mappings,
            vec![
                ("season".into(), "Season One".into()),
                ("season/episode".into(), "Special/episode".into()),
            ]
        );
        for value in [
            "missing",
            "=target",
            "source=",
            "a=../outside",
            "a=/absolute",
            "a=b//c",
        ] {
            assert!(
                Cli::try_parse_from(["nt", "download", "file.torrent", "--path-map", value])
                    .is_err()
            );
        }
        assert!(
            Cli::try_parse_from([
                "nt",
                "verify",
                "file.torrent",
                "--path-map",
                "a=existing/a",
                "--root-name",
                "Existing"
            ])
            .is_ok()
        );
    }

    #[test]
    fn local_path_options_reject_magnets_before_session_start() {
        let mut target =
            load_target("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567").unwrap();
        let options = LocalPaths {
            root_name: None,
            path_mappings: vec![("a".into(), "b".into())],
        };
        assert!(
            options
                .apply(&mut target)
                .unwrap_err()
                .contains("not a magnet")
        );
    }
    use nt_bencode::OwnedValue;

    #[tokio::test]
    async fn verify_preserves_missing_and_corrupt_payload_in_all_formats() {
        use nt_metainfo::builder::{PieceSize, TorrentFormat};
        use nt_storage::create::{BuildInput, BuildOptions, CancellationToken, build_torrent};
        for format in [TorrentFormat::V1, TorrentFormat::V2, TorrentFormat::Hybrid] {
            for missing in [Some("empty"), Some("data"), None] {
                let webseed = std::net::TcpListener::bind("127.0.0.1:0").expect("web seed");
                webseed.set_nonblocking(true).expect("nonblocking listener");
                let dir = tempfile::tempdir().expect("temporary directory");
                let payload = dir.path().join("payload");
                std::fs::create_dir(&payload).expect("payload directory");
                std::fs::write(payload.join("data"), b"right").expect("data");
                std::fs::write(payload.join("empty"), b"").expect("empty");
                let mut options = BuildOptions::default();
                options.metainfo.format = format;
                options.metainfo.piece_size = PieceSize::Bytes(16_384);
                options.metainfo.url_list = vec![format!(
                    "http://{}/",
                    webseed.local_addr().expect("address")
                )];
                let built = build_torrent(
                    BuildInput::Path(payload.clone()),
                    options,
                    &CancellationToken::default(),
                    |_| {},
                )
                .expect("metainfo");
                let torrent = dir.path().join("check.torrent");
                std::fs::write(&torrent, built.torrent.bytes()).expect("save metainfo");
                if let Some(name) = missing {
                    std::fs::remove_file(payload.join(name)).expect("remove file");
                } else {
                    std::fs::write(payload.join("data"), b"wrong").expect("corrupt data");
                }
                let result = run(Cli {
                    workers: None,
                    cmd: Cmd::Verify {
                        torrent,
                        output: dir.path().to_path_buf(),
                        local_paths: LocalPaths::default(),
                    },
                })
                .await
                .expect("verification command");
                assert_eq!(result, ExitCode::from(2));
                assert_eq!(payload.join("empty").exists(), missing != Some("empty"));
                if missing == Some("data") {
                    assert!(!payload.join("data").exists());
                } else {
                    assert_eq!(
                        std::fs::read(payload.join("data")).expect("read unchanged data"),
                        if missing.is_some() {
                            b"right"
                        } else {
                            b"wrong"
                        }
                    );
                }
                assert!(
                    matches!(webseed.accept(), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock)
                );
            }
        }
    }

    #[test]
    fn batch_parses_preallocation_and_disk_threads() {
        use nt_session::Preallocation;

        let base = ["nt", "download-batch", "--manifest", "manifest.json"];
        for (value, expected) in [
            ("sparse", Preallocation::Sparse),
            ("none", Preallocation::None),
            ("full", Preallocation::Full),
        ] {
            let cli = Cli::try_parse_from(base.into_iter().chain([
                "--preallocation",
                value,
                "--disk-threads",
                "4",
            ]))
            .expect("parse batch options");
            let Cmd::DownloadBatch {
                preallocation,
                disk_threads,
                ..
            } = cli.cmd
            else {
                panic!("expected DownloadBatch");
            };
            assert_eq!(preallocation.map(Preallocation::from), Some(expected));
            assert_eq!(disk_threads, Some(4));
        }
        let default = Cli::try_parse_from(base).expect("parse default batch options");
        assert!(matches!(
            default.cmd,
            Cmd::DownloadBatch {
                preallocation: None,
                disk_threads: None,
                ..
            }
        ));
        for invalid in [
            ["--preallocation", "unknown"],
            ["--disk-threads", "0"],
            ["--disk-threads", "257"],
        ] {
            assert!(Cli::try_parse_from(base.into_iter().chain(invalid)).is_err());
        }
    }

    #[test]
    fn load_rejects_a_torrent_over_the_read_limit() {
        let dir = tempfile::tempdir().expect("temporary directory");
        let path = dir.path().join("oversized.torrent");
        let limit = nt_metainfo::MetainfoLimits::default().bencode.max_input_len;
        std::fs::File::create(&path)
            .expect("create torrent")
            .set_len(limit as u64 + 1)
            .expect("set torrent size");

        assert_eq!(
            load(&path).expect_err("oversized torrent"),
            format!(
                "{}: torrent exceeds the {limit}-byte input limit",
                path.display()
            )
        );
    }

    #[test]
    fn saved_torrent_keeps_info_hash_and_trackers() {
        let info = OwnedValue::dict()
            .with("length", 5_i64)
            .with("name", "x.bin")
            .with("piece length", 16384_i64)
            .with("pieces", vec![7u8; 20]);
        let file = OwnedValue::dict().with("info", info).to_bytes();
        let meta = Metainfo::from_bytes(&file).expect("parse");
        let dir = std::env::temp_dir().join(format!("nt-cli-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("mkdir");
        for trackers in [
            Vec::new(),
            vec![
                "http://t.example/announce".to_owned(),
                "udp://u.example:80".to_owned(),
            ],
        ] {
            let path = dir.join("out.torrent");
            let count = trackers.len();
            save_metainfo(&path, &meta, &[trackers]).expect("save");
            let back = Metainfo::from_bytes(&std::fs::read(&path).expect("read")).expect("reparse");
            assert_eq!(back.info_hash, meta.info_hash);
            assert_eq!(back.name, meta.name);
            assert_eq!(back.trackers.iter().flatten().count(), count);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn saved_v2_torrent_can_be_added_with_verified_piece_layer() {
        use nt_metainfo::builder::{PieceSize, TorrentFormat};
        use nt_storage::create::{BuildInput, BuildOptions, CancellationToken, build_torrent};

        let dir = tempfile::tempdir().expect("temporary directory");
        let payload = dir.path().join("payload.bin");
        std::fs::write(&payload, vec![42; 20_000]).expect("write payload");
        let mut options = BuildOptions::default();
        options.metainfo.format = TorrentFormat::V2;
        options.metainfo.piece_size = PieceSize::Bytes(16_384);
        let built = build_torrent(
            BuildInput::Path(payload),
            options,
            &CancellationToken::default(),
            |_| {},
        )
        .expect("build v2 torrent");
        let meta = &built.torrent.metainfo;
        let layer = meta.piece_layer(0).expect("source piece layer");
        assert_eq!(layer.len(), 2);

        let path = dir.path().join("exported.torrent");
        save_metainfo(&path, meta, &[]).expect("save v2 torrent");
        let parsed = Metainfo::from_bytes(&std::fs::read(&path).expect("read export"))
            .expect("parse export and verify piece layer");
        assert_eq!(parsed.info_hash, meta.info_hash);
        assert_eq!(parsed.piece_layer(0), Some(layer));

        let session = Session::new(SessionConfig {
            listen_addr: None,
            enable_trackers: false,
            enable_dht: false,
            enable_portmap: false,
            utp: nt_session::UtpPolicy::Disabled,
            queue: nt_session::queue::QueueConfig::unlimited(),
            ..SessionConfig::default()
        })
        .await
        .expect("start offline session");
        let handle = session
            .add_torrent(parsed, dir.path())
            .expect("re-add exported torrent");
        handle.shutdown().await;
        session.shutdown().await;
    }
}

/// KiB/s from the command line to the session's bytes-per-second limit; 0 means unlimited.
fn kib_limit(kib: Option<u64>) -> Option<u64> {
    kib.filter(|&k| k != 0).map(|k| k.saturating_mul(1024))
}
