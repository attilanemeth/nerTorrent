//! `nt create`: build a `.torrent` from a file or directory.
//!
//! The blocking driver (`nt_storage::create::build_torrent`: disk pool reads, hasher pool)
//! runs on tokio's blocking pool, never on a worker. Ctrl-C trips its cancellation token.

use std::io::{IsTerminal as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use clap::ArgGroup;
use nt_metainfo::builder::{BuildOptions as MetainfoOptions, PieceSize, TorrentFormat};
use nt_metainfo::{MAX_PIECE_LENGTH, Magnet, Metainfo};
use nt_storage::create::{
    BuildError, BuildInput, BuildOptions, BuildProgress, CancellationToken, build_torrent,
};

#[cfg(test)]
mod tests;

const MIN_PIECE_SIZE: u32 = 16 * 1024;

#[derive(clap::Args, Debug, Default)]
#[command(group(ArgGroup::new("format").args(["v1", "v2", "hybrid"])))]
pub struct Args {
    /// File or directory to create a torrent from (its name becomes the torrent name).
    pub path: PathBuf,
    /// Output file (default: `<name>.torrent` in the current directory).
    #[arg(short, long)]
    pub output: Option<PathBuf>,
    /// Tracker URL (repeatable; each one is its own tier, in order).
    #[arg(long = "tracker", value_name = "URL")]
    pub trackers: Vec<String>,
    /// Piece size in bytes, or with a suffix (16K, 256KiB, 4M, 4MiB). A power of two,
    /// at least 16 KiB. Default: chosen from the total size (at most ~2048 pieces).
    #[arg(long, value_name = "SIZE", value_parser = parse_piece_size)]
    pub piece_size: Option<u32>,
    /// Set the private flag (BEP 27: no DHT or peer exchange).
    #[arg(long)]
    pub private: bool,
    /// BitTorrent v1 only (SHA-1 pieces).
    #[arg(long)]
    pub v1: bool,
    /// BitTorrent v2 only (BEP 52, SHA-256 merkle trees).
    #[arg(long)]
    pub v2: bool,
    /// Hybrid v1 + v2 (BEP 47 padding in multi-file torrents). This is the default.
    #[arg(long)]
    pub hybrid: bool,
    /// Free-form comment stored in the torrent.
    #[arg(long)]
    pub comment: Option<String>,
    /// HTTP(S) web seed URL (BEP 19, repeatable).
    #[arg(long = "web-seed", value_name = "URL")]
    pub web_seeds: Vec<String>,
    /// The `created by` field (default: `nertorrent <version>`).
    #[arg(long, value_name = "TEXT")]
    pub created_by: Option<String>,
    /// Omit `creation date`, so the same input always produces the same file.
    #[arg(long)]
    pub no_date: bool,
    /// Overwrite the output file if it exists.
    #[arg(long)]
    pub force: bool,
}

/// Parses `16384`, `16K`, `256KiB`, `4M`, `4MiB` (binary units, case-insensitive) and checks
/// that the result is a power of two between 16 KiB and the engine's maximum.
pub fn parse_piece_size(s: &str) -> Result<u32, String> {
    let s = s.trim();
    let digits = s.bytes().take_while(u8::is_ascii_digit).count();
    let (num, suffix) = s.split_at(digits);
    let too_large = || format!("piece size `{s}` is too large (maximum 256 MiB)");
    let n: u64 = match num.parse() {
        Ok(n) => n,
        Err(_) if !num.is_empty() => return Err(too_large()),
        Err(_) => return Err(format!("`{s}` is not a size")),
    };
    let mult: u64 = match suffix.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" | "kib" => 1 << 10,
        "m" | "mb" | "mib" => 1 << 20,
        _ => {
            return Err(format!(
                "unknown size suffix `{suffix}` (use K, KiB, M or MiB)"
            ));
        }
    };
    let bytes = n
        .checked_mul(mult)
        .and_then(|b| u32::try_from(b).ok())
        .filter(|&b| b <= MAX_PIECE_LENGTH)
        .ok_or_else(too_large)?;
    if bytes < MIN_PIECE_SIZE || !bytes.is_power_of_two() {
        return Err(format!(
            "piece size must be a power of two of at least 16 KiB, got {bytes} bytes"
        ));
    }
    Ok(bytes)
}

/// A finished torrent file.
#[derive(Debug)]
pub struct Created {
    pub output: PathBuf,
    pub meta: Metainfo,
    pub magnet: String,
}

#[derive(Debug)]
pub enum CreateError {
    Cancelled,
    Failed(String),
    /// The output exists, but its directory barrier failed.
    Published {
        output: PathBuf,
        error: std::io::Error,
    },
}

impl From<String> for CreateError {
    fn from(s: String) -> Self {
        Self::Failed(s)
    }
}

fn default_output(path: &Path) -> Result<PathBuf, String> {
    let abs = std::fs::canonicalize(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let name = abs
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| format!("{}: cannot derive a torrent name", path.display()))?;
    Ok(PathBuf::from(format!("{name}.torrent")))
}

/// Builds the torrent and writes it (blocking). Build failure or cancellation leaves
/// the output untouched. A directory-barrier failure returns [`CreateError::Published`]
/// because the new output is already visible.
pub fn execute(
    args: &Args,
    cancel: &CancellationToken,
    progress: impl FnMut(BuildProgress),
) -> Result<Created, CreateError> {
    execute_with_writer(args, cancel, progress, write_output)
}

fn execute_with_writer(
    args: &Args,
    cancel: &CancellationToken,
    progress: impl FnMut(BuildProgress),
    write_output: impl FnOnce(&Path, &[u8], bool) -> Result<(), CreateError>,
) -> Result<Created, CreateError> {
    let output = match &args.output {
        Some(o) => o.clone(),
        None => default_output(&args.path)?,
    };
    if output.exists() {
        if !args.force {
            return Err(CreateError::Failed(format!(
                "{} already exists (use --force to overwrite)",
                output.display()
            )));
        }
        // An existing output inside the input would be hashed into the torrent it replaces.
        if let (Ok(out), Ok(inp)) = (
            std::fs::canonicalize(&output),
            std::fs::canonicalize(&args.path),
        ) && out.starts_with(&inp)
        {
            return Err(CreateError::Failed(format!(
                "{} is inside the input; choose another -o or remove it first",
                output.display()
            )));
        }
    }
    let format = if args.v1 {
        TorrentFormat::V1
    } else if args.v2 {
        TorrentFormat::V2
    } else {
        TorrentFormat::Hybrid
    };
    let options = BuildOptions {
        metainfo: MetainfoOptions {
            format,
            piece_size: args.piece_size.map_or(PieceSize::Auto, PieceSize::Bytes),
            announce_list: args.trackers.iter().map(|t| vec![t.clone()]).collect(),
            url_list: args.web_seeds.clone(),
            private: args.private,
            comment: args.comment.clone(),
            created_by: Some(
                args.created_by
                    .clone()
                    .unwrap_or_else(|| format!("nertorrent {}", env!("CARGO_PKG_VERSION"))),
            ),
            creation_date: (!args.no_date).then(unix_now),
            ..MetainfoOptions::default()
        },
        ..BuildOptions::default()
    };
    // Follow a top-level symlink: the driver skips symlinks it meets while walking.
    let input =
        std::fs::canonicalize(&args.path).map_err(|e| format!("{}: {e}", args.path.display()))?;
    let created =
        build_torrent(BuildInput::Path(input), options, cancel, progress).map_err(|e| match e {
            BuildError::Cancelled => CreateError::Cancelled,
            e => CreateError::Failed(e.to_string()),
        })?;
    if cancel.is_cancelled() {
        return Err(CreateError::Cancelled);
    }
    let bytes = created.torrent.bytes();
    let meta = Metainfo::from_bytes(bytes).map_err(|e| e.to_string())?;
    write_output(&output, bytes, args.force)?;
    let magnet = Magnet {
        info_hash: meta.info_hash,
        display_name: Some(meta.name.clone()),
        trackers: meta.trackers.iter().flatten().cloned().collect(),
        web_seeds: meta.url_list.clone(),
        peers: Vec::new(),
        select_only: Vec::new(),
    }
    .to_uri();
    Ok(Created {
        output,
        meta,
        magnet,
    })
}

fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

fn write_output(path: &Path, bytes: &[u8], force: bool) -> Result<(), CreateError> {
    write_output_synced(path, bytes, force, |directory| directory.sync_entries())
}

fn write_output_synced(
    path: &Path,
    bytes: &[u8],
    force: bool,
    sync_directory: impl FnOnce(&nt_storage::bound::SaveDirectory) -> std::io::Result<()>,
) -> Result<(), CreateError> {
    let err = |e: std::io::Error| format!("{}: {e}", path.display());
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let parent = parent.canonicalize().map_err(err)?;
    let directory =
        nt_storage::bound::SaveDirectory::open_within(&parent, None, false).map_err(err)?;
    let mut temporary = tempfile::NamedTempFile::new_in(&parent).map_err(err)?;
    temporary.write_all(bytes).map_err(err)?;
    temporary.as_file().sync_all().map_err(err)?;
    if force {
        temporary.persist(path).map_err(|error| err(error.error))?;
    } else {
        temporary
            .persist_noclobber(path)
            .map_err(|error| err(error.error))?;
    }
    sync_directory(&directory).map_err(|error| CreateError::Published {
        output: path.to_path_buf(),
        error,
    })
}

fn mib(b: u64) -> f64 {
    b as f64 / (1024.0 * 1024.0)
}

/// One updating stderr line: percent, hashed MiB, MiB/s, ETA.
struct Reporter {
    start: Instant,
    last: Option<Instant>,
    live: bool,
}

impl Reporter {
    fn new() -> Self {
        Self {
            start: Instant::now(),
            last: None,
            live: std::io::stderr().is_terminal(),
        }
    }

    fn update(&mut self, p: BuildProgress) {
        let now = Instant::now();
        let done = p.bytes_hashed >= p.total_bytes;
        let throttled = self
            .last
            .is_some_and(|l| now.duration_since(l) < Duration::from_millis(100));
        if !self.live || (!done && throttled) {
            return;
        }
        self.last = Some(now);
        let secs = now.duration_since(self.start).as_secs_f64();
        let rate = if secs > 0.0 {
            mib(p.bytes_hashed) / secs
        } else {
            0.0
        };
        let pct = if p.total_bytes == 0 {
            100.0
        } else {
            p.bytes_hashed as f64 * 100.0 / p.total_bytes as f64
        };
        let eta = if rate > 0.0 && !done {
            format!("{:.0}s", mib(p.total_bytes - p.bytes_hashed) / rate)
        } else {
            "-".to_owned()
        };
        eprint!(
            "\r{pct:5.1}%  {:.1}/{:.1} MiB  {rate:.1} MiB/s  ETA {eta}\x1b[K",
            mib(p.bytes_hashed),
            mib(p.total_bytes),
        );
    }

    fn finish(&self) {
        if self.live {
            eprint!("\r\x1b[K");
        }
    }
}

pub async fn run(args: Args) -> Result<ExitCode, String> {
    let cancel = CancellationToken::default();
    let worker_cancel = cancel.clone();
    let started = Instant::now();
    let reporter = Arc::new(Mutex::new(Reporter::new()));
    let rep = Arc::clone(&reporter);
    let mut job = tokio::task::spawn_blocking(move || {
        execute(&args, &worker_cancel, |p| {
            if let Ok(mut r) = rep.lock() {
                r.update(p);
            }
        })
    });
    let result = tokio::select! {
        r = &mut job => r,
        _ = tokio::signal::ctrl_c() => {
            cancel.cancel();
            job.await
        }
    };
    if let Ok(r) = reporter.lock() {
        r.finish();
    }
    match result.map_err(|e| format!("create task failed: {e}"))? {
        Ok(c) => {
            let secs = started.elapsed().as_secs_f64();
            let rate = if secs > 0.0 {
                mib(c.meta.total_length) / secs
            } else {
                0.0
            };
            let format = match (c.meta.info_hash.v1(), c.meta.info_hash.v2()) {
                (Some(_), Some(_)) => "hybrid",
                (Some(_), None) => "v1",
                _ => "v2",
            };
            eprintln!(
                "hashed {:.1} MiB in {secs:.1}s ({rate:.1} MiB/s)",
                mib(c.meta.total_length)
            );
            println!("name:         {}", c.meta.name);
            println!("format:       {format}");
            println!(
                "pieces:       {} x {} KiB",
                c.meta.num_pieces(),
                c.meta.piece_length / 1024
            );
            if let Some(h) = c.meta.info_hash.v1() {
                println!("info hash v1: {h}");
            }
            if let Some(h) = c.meta.info_hash.v2() {
                println!("info hash v2: {h}");
            }
            println!("magnet:       {}", c.magnet);
            println!("torrent:      {}", c.output.display());
            Ok(ExitCode::SUCCESS)
        }
        Err(CreateError::Cancelled) => {
            eprintln!("cancelled");
            Ok(ExitCode::from(130))
        }
        Err(CreateError::Failed(e)) => Err(e),
        Err(CreateError::Published { output, error }) => Err(format!(
            "{}: output was published but durability is unconfirmed: {error}",
            output.display()
        )),
    }
}
