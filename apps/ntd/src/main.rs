//! `ntd`: headless nertorrent daemon with a Transmission-compatible RPC.
//!
//! Starts the engine, applies the saved live settings, serves the RPC and shuts the engine
//! down cleanly on SIGINT/SIGTERM (Ctrl-C on Windows). See `docs/DAEMON.md`.

#[cfg(target_os = "macos")]
#[path = "../../shared/macos_startup.rs"]
mod macos_startup;

use std::error::Error;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use nt_engine::{Engine, EngineConfig};
use ntdaemon::config::{self, Config};
use ntdaemon::http::{self, HttpState};
use ntdaemon::rpc::{Context, Rpc};
use ntdaemon::state::{self, LiveSettings};
use ntdaemon::update;
use ntops::speed::SpeedState;
use ntops::watch::WatchDefaults;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tracing_subscriber::EnvFilter;

/// Headless nertorrent daemon with a Transmission-compatible RPC.
#[derive(Debug, Parser)]
#[command(version, about)]
struct Args {
    /// Config file (default: the platform config directory, `ntd/ntd.toml`).
    #[arg(long, short, value_name = "FILE")]
    config: Option<PathBuf>,
    /// Print a commented default config and exit.
    #[arg(long)]
    print_default_config: bool,
    /// Log filter, for example `info` or `ntd=debug,warn`. Overrides `RUST_LOG`.
    #[arg(long, value_name = "FILTER")]
    log_level: Option<String>,
}

fn main() -> ExitCode {
    #[cfg(target_os = "macos")]
    let malloc_reexec = macos_startup::enable_malloc_space_efficient();

    let args = Args::parse();
    if args.print_default_config {
        print!("{}", config::DEFAULT_CONFIG_TEMPLATE);
        return ExitCode::SUCCESS;
    }
    init_logging(args.log_level.as_deref());
    #[cfg(target_os = "macos")]
    if let Err(error) = malloc_reexec {
        tracing::debug!(%error, "could not enable MallocSpaceEfficient at startup");
    }
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("ntd: {e}");
            ExitCode::FAILURE
        }
    }
}

fn init_logging(level: Option<&str>) {
    let filter = level
        .and_then(|l| EnvFilter::try_new(l).ok())
        .or_else(|| EnvFilter::try_from_default_env().ok())
        .unwrap_or_else(|| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
}

fn run(args: &Args) -> Result<(), Box<dyn Error>> {
    let home = config::home_dir();
    let (path, required) = match &args.config {
        Some(path) => (path.clone(), true),
        None => (
            config::default_config_path(home.as_deref())
                .ok_or("no home directory; use --config")?,
            false,
        ),
    };
    let config = Config::load(&path, required, home.as_deref())?;
    config.validate(nt_engine::default_state_dir().as_deref())?;
    config.prepare()?;
    // Load the rate limits, tracker policy and proxy before the engine restores torrents.
    let live = state::load(&state::path(&config.state_dir))?;
    // The effective pair (alternative mode, or an active schedule) must be known before the
    // engine starts. The time zone is only read when a schedule needs it.
    let now = live
        .as_ref()
        .is_some_and(|live| live.speed_schedule.enabled)
        .then(ntops::speed::system_now)
        .flatten();
    let (speed, limits) = state::startup_speed(live.as_ref(), now.as_ref());
    let settings = state::startup_settings(&config.engine, live.as_ref(), limits)?;
    let engine = Engine::start_with_magnet_selection(
        EngineConfig {
            state_dir: config.state_dir.clone(),
            settings,
        },
        ntops::magnet_selection_policy(|| true),
    )
    .map_err(|e| format!("cannot start the engine: {e}"))?;

    // The engine has its own runtime; this one serves HTTP, watches folders and checks for releases.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("ntd-http")
        .enable_all()
        .build()?;
    runtime.block_on(daemon(config, Arc::new(engine), speed))
}

async fn daemon(
    config: Config,
    engine: Arc<Engine>,
    speed: SpeedState,
) -> Result<(), Box<dyn Error>> {
    let result = serve(&config, &engine, speed).await;
    // Whatever happened, let every torrent write its resume data.
    engine.shutdown().await;
    tracing::info!("stopped");
    result
}

async fn serve(
    config: &Config,
    engine: &Arc<Engine>,
    speed: SpeedState,
) -> Result<(), Box<dyn Error>> {
    // Reload under the engine's state-directory lock in case an exiting daemon saved an edit.
    let state_file = state::path(engine.state_dir());
    let live = tokio::task::spawn_blocking(move || state::load(&state_file))
        .await??
        .unwrap_or_else(|| LiveSettings::initial(&config.engine))
        .with_incomplete_defaults(config);
    if let Err(e) =
        state::apply_session_settings(engine, live.session_settings(&config.engine)).await
    {
        tracing::warn!("cannot apply the saved live settings: {e}");
    }
    let listener = TcpListener::bind(config.rpc.bind)
        .await
        .map_err(|e| format!("cannot listen on {}: {e}", config.rpc.bind))?;
    let addr = listener.local_addr()?;
    if config.web.enabled && !addr.ip().is_loopback() && !config.web.secure_cookie {
        tracing::warn!(
            "web UI on {addr} without TLS: use it only on a trusted network or behind a TLS proxy"
        );
    }
    let ctx = Context::new(
        Arc::clone(engine),
        config.engine.clone(),
        engine.state_dir().to_path_buf(),
        config.download_dir.clone(),
        config.web.allowed_dirs.clone(),
        live,
    );
    ctx.set_startup_speed(speed);
    ctx.start_speed_scheduler().await;
    if !config.auth_enabled() {
        tracing::warn!(
            "authentication is off (rpc.password is empty); only Host names that are IP \
             addresses, localhost or in rpc.host_whitelist are served"
        );
    }
    let rpc = Rpc::new(Arc::clone(&ctx));
    if config.rpc.enabled {
        rpc.warm_torrent_cache().await;
    }
    let (updates, release_info) = if config
        .update
        .check_enabled(std::env::var("NTD_UPDATE_CHECK").ok().as_deref())
    {
        let (sender, receiver) = watch::channel(None);
        let period = Duration::from_secs(config.update.interval_hours * 3600);
        (
            Some(tokio::spawn(update::run(period, sender))),
            Some(receiver),
        )
    } else {
        (None, None)
    };
    let state = HttpState::with_release_updates(rpc, config, release_info);
    tracing::info!(
        "ntd {} listening on http://{}{}",
        env!("CARGO_PKG_VERSION"),
        addr,
        if config.rpc.enabled {
            config.rpc.path.as_str()
        } else {
            " (Transmission RPC disabled)"
        }
    );
    let (stop_watch, watch_shutdown) = oneshot::channel();
    let watcher = (!config.watch.is_empty()).then(|| {
        let engine = Arc::clone(engine);
        let folders = config.watch.iter().map(Into::into).collect();
        let defaults = WatchDefaults {
            download_dir: config.download_dir.clone(),
            incomplete_dir: config
                .incomplete_dir_enabled
                .then(|| config.incomplete_dir.clone())
                .filter(|dir| !dir.as_os_str().is_empty()),
            start_paused: false,
        };
        let interval = Duration::from_secs(config.watch_options.interval_secs);
        tokio::spawn(async move {
            ntops::watch::run(&engine, folders, defaults, interval, watch_shutdown).await
        })
    });
    let result = http::serve(listener, state, async move {
        shutdown_signal().await;
        let _ = stop_watch.send(());
    })
    .await;
    if let Some(updates) = updates {
        updates.abort();
    }
    ctx.stop_speed_scheduler().await;
    ctx.drain_settings_writes().await;
    if let Some(watcher) = watcher {
        watcher.await??;
    }
    result?;
    Ok(())
}

#[cfg(unix)]
async fn shutdown_signal() {
    use tokio::signal::unix::{SignalKind, signal};
    let (Ok(mut int), Ok(mut term)) = (
        signal(SignalKind::interrupt()),
        signal(SignalKind::terminate()),
    ) else {
        tracing::error!("cannot install signal handlers; stop with SIGKILL");
        std::future::pending::<()>().await;
        return;
    };
    tokio::select! {
        _ = int.recv() => tracing::info!("SIGINT received, shutting down"),
        _ = term.recv() => tracing::info!("SIGTERM received, shutting down"),
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() {
    if tokio::signal::ctrl_c().await.is_ok() {
        tracing::info!("Ctrl-C received, shutting down");
    } else {
        std::future::pending::<()>().await;
    }
}
