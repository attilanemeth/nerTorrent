//! `nt-harness`: generate benchmark torrents and run local swarm scenarios.
//!
//! ```text
//! nt-harness gen --out DIR --files N --size BYTES [--piece-len N] [--seed N] [--name NAME]
//! nt-harness run --scenario single|multi-peer|multi-torrent|small-files|all [--size ..] [--json]
//! ```

#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand};
use nt_bench::data::{self, Layout};
use nt_bench::report;
use nt_bench::scenario::{self, Kind, Overrides};

#[derive(Parser, Debug)]
#[command(
    name = "nt-harness",
    version,
    about = "nertorrent local swarm benchmark harness"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand, Debug)]
enum Cmd {
    /// Write deterministic data and a matching .torrent (for external-client comparisons).
    ///
    /// Creates `OUT/<name>/...` and `OUT/<name>.torrent`; seed with `nt download
    /// <torrent> -o OUT --seed`.
    Gen {
        /// Output directory.
        #[arg(long)]
        out: PathBuf,
        /// Number of files.
        #[arg(long, default_value_t = 1)]
        files: usize,
        /// Size of EACH file in bytes.
        #[arg(long, default_value_t = 256 * 1024 * 1024)]
        size: u64,
        /// Make file sizes random in 4..=64 KiB instead (ignores --size).
        #[arg(long)]
        small: bool,
        /// Piece length in bytes.
        #[arg(long, default_value_t = 1024 * 1024)]
        piece_len: u32,
        /// Content seed.
        #[arg(long, default_value_t = 1)]
        seed: u64,
        /// Torrent / directory name.
        #[arg(long, default_value = "bench")]
        name: String,
    },
    /// Run a built-in scenario in-process on 127.0.0.1.
    Run(RunArgs),
}

#[derive(Args, Debug)]
struct RunArgs {
    /// single | multi-peer | multi-torrent | small-files | all
    #[arg(long)]
    scenario: String,
    /// Payload bytes per torrent (default: 1 GiB, multi-torrent 50 MiB).
    #[arg(long)]
    size: Option<u64>,
    /// Number of torrents.
    #[arg(long)]
    torrents: Option<usize>,
    /// Files per torrent (small-files: number of 4-64 KiB files).
    #[arg(long)]
    files: Option<usize>,
    /// Number of seeder sessions.
    #[arg(long)]
    seeders: Option<usize>,
    /// Number of leecher sessions.
    #[arg(long)]
    leechers: Option<usize>,
    /// Piece length in bytes.
    #[arg(long)]
    piece_len: Option<u32>,
    /// Also connect leechers to each other.
    #[arg(long)]
    mesh: bool,
    /// Per-download timeout in seconds.
    #[arg(long)]
    timeout: Option<u64>,
    /// Content seed.
    #[arg(long)]
    seed: Option<u64>,
    /// Session max_open_files (file-handle LRU capacity).
    #[arg(long)]
    max_open_files: Option<usize>,
    /// Print one JSON line per scenario on stdout (the table goes to stderr).
    #[arg(long)]
    json: bool,
    /// Work directory (default: a fresh dir under the system temp dir).
    #[arg(long)]
    dir: Option<PathBuf>,
    /// Keep the generated data and downloads.
    #[arg(long)]
    keep: bool,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();
    let rt = match tokio::runtime::Builder::new_multi_thread()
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
    match rt.block_on(real_main(cli)) {
        Ok(ok) => {
            if ok {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(2)
            }
        }
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn real_main(cli: Cli) -> Result<bool, String> {
    match cli.cmd {
        Cmd::Gen {
            out,
            files,
            size,
            small,
            piece_len,
            seed,
            name,
        } => {
            let layout = if small {
                Layout::ranged(files, 4 * 1024, 64 * 1024, seed)
            } else {
                Layout::uniform(files, size)
            };
            std::fs::create_dir_all(&out).map_err(|e| e.to_string())?;
            let o = out.clone();
            let n = name.clone();
            let built =
                tokio::task::spawn_blocking(move || data::build(&o, &n, &layout, piece_len, seed))
                    .await
                    .map_err(|e| e.to_string())?
                    .map_err(|e| e.to_string())?;
            let path = out.join(format!("{name}.torrent"));
            std::fs::write(&path, &built.torrent).map_err(|e| e.to_string())?;
            println!(
                "{} ({}, {} pieces) -> {}",
                name,
                report::human_bytes(built.total_bytes as f64),
                built.num_pieces,
                path.display()
            );
            Ok(true)
        }
        Cmd::Run(a) => run(a).await,
    }
}

async fn run(a: RunArgs) -> Result<bool, String> {
    let kinds: Vec<Kind> = if a.scenario == "all" {
        Kind::ALL.to_vec()
    } else {
        vec![Kind::parse(&a.scenario).ok_or_else(|| {
            format!(
                "unknown scenario '{}' (single, multi-peer, multi-torrent, small-files, all)",
                a.scenario
            )
        })?]
    };
    let o = Overrides {
        size: a.size,
        torrents: a.torrents,
        files: a.files,
        seeders: a.seeders,
        leechers: a.leechers,
        piece_len: a.piece_len,
        mesh: a.mesh,
        timeout_secs: a.timeout,
        seed: a.seed,
        max_open_files: a.max_open_files,
    };
    let base = match &a.dir {
        Some(d) => {
            std::fs::create_dir_all(d).map_err(|e| e.to_string())?;
            d.clone()
        }
        None => std::env::temp_dir(),
    };
    let mut all_ok = true;
    for kind in kinds {
        let sc = scenario::builtin(kind, &o);
        let tmp = tempfile::Builder::new()
            .prefix(&format!("nt-harness-{}-", kind.name()))
            .tempdir_in(&base)
            .map_err(|e| e.to_string())?;
        let result = scenario::run(&sc, tmp.path()).await;
        let work = if a.keep {
            let p = tmp.keep();
            eprintln!("kept {}", p.display());
            None
        } else {
            Some(tmp)
        };
        drop(work);
        let r = result.map_err(|e| format!("{}: {e}", kind.name()))?;
        if a.json {
            eprint!("{}", report::table(&r));
            println!("{}", report::json(&r));
        } else {
            print!("{}", report::table(&r));
        }
        all_ok &= r.complete() && r.hash_failures() == 0;
    }
    Ok(all_ok)
}
