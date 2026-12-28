//! Polls operator-configured directories for settled local metainfo files.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::fmt;
use std::fs::{self, Metadata};
use std::future::poll_fn;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::task::Poll;
use std::time::{Duration, Instant, SystemTime};

use nt_api::command::{Command, CommandErrorCode, CommandOutcome, MetainfoSource};
use nt_engine::Engine;
use tokio::sync::oneshot;
use tokio::task::spawn_blocking;
use tokio::time::{self, MissedTickBehavior};

use crate::preview::{MAX_TORRENT_BYTES, open_preview, read_capped};
use crate::{Error, Result, run_with_scope};

/// Maximum number of directories accepted by [`run`].
pub const MAX_FOLDERS: usize = 16;
/// Maximum number of candidates examined per directory per scan.
pub const MAX_CANDIDATES: usize = 1_000;
const MAX_HISTORY: usize = MAX_CANDIDATES;
const SETTLE: Duration = Duration::from_secs(2);
const RETRY_SCANS: u64 = 10;

/// What to do with the input after the engine accepts it or reports a duplicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AfterAdd {
    /// Append `.added`, trying numbered suffixes if necessary.
    /// Filesystems without a native no-replace rename must support hard links.
    #[default]
    Rename,
    /// Remove the input file.
    Delete,
}

/// Operator configuration for a non-recursive watch directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchFolder {
    /// Directory to poll.
    pub dir: PathBuf,
    /// Override for the download directory.
    pub download_dir: Option<PathBuf>,
    /// Override for whether to add torrents paused.
    pub start_paused: Option<bool>,
    /// Disposition of accepted or duplicate metainfo.
    pub after_add: AfterAdd,
}

/// Global add settings used when a folder does not override them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchDefaults {
    /// Default download directory.
    pub download_dir: PathBuf,
    /// Initial storage directory when incomplete downloads use a separate folder.
    pub incomplete_dir: Option<PathBuf>,
    /// Whether torrents start paused by default.
    pub start_paused: bool,
}

/// The stat values of one regular file in a watch directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScannedEntry {
    /// Bare file name, in the platform's native encoding.
    pub name: OsString,
    /// Length in bytes.
    pub len: u64,
    /// Filesystem modification time, used only for equality checks.
    pub mtime: SystemTime,
}

/// An effect requested by [`WatchState`] after a scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Read and submit this stable file.
    Ingest(OsString),
    /// A tracked file disappeared from the directory.
    Forget(OsString),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Stamp {
    len: u64,
    mtime: SystemTime,
}

impl Stamp {
    fn from_metadata(metadata: &Metadata) -> io::Result<Option<Self>> {
        if !metadata.is_file() {
            return Ok(None);
        }
        Ok(Some(Self {
            len: metadata.len(),
            mtime: metadata.modified()?,
        }))
    }
}

#[derive(Debug)]
struct Observation {
    stamp: Stamp,
    since: Instant,
    offered: bool,
}

#[derive(Debug)]
enum Disposition {
    Handled,
    Retry,
}

#[derive(Debug)]
struct History {
    stamp: Stamp,
    scan: u64,
    disposition: Disposition,
}

/// Tracks file stability and retry decisions for one directory, without I/O or clock reads.
///
/// Retains at most 1,000 failure records across scan windows and evicts the oldest on overflow.
#[derive(Debug, Default)]
pub struct WatchState {
    scan: u64,
    previous: BTreeMap<OsString, Observation>,
    history: BTreeMap<OsString, History>,
    after: Option<OsString>,
    page_since: Option<Instant>,
}

impl WatchState {
    /// Observes a directory and returns its actions. Each input name should occur once.
    ///
    /// A file must match its previous observation and have been unchanged for at least
    /// two seconds. Overflow candidates are visited in name order in subsequent windows.
    pub fn on_scan(&mut self, now: Instant, entries: &[ScannedEntry]) -> Vec<Action> {
        let mut page = self.page();
        for entry in entries {
            page.push(
                &entry.name,
                Stamp {
                    len: entry.len,
                    mtime: entry.mtime,
                },
            );
        }
        self.apply_scan(now, page.finish(|_, stamp| Some(stamp)))
    }

    fn page<T>(&self) -> Page<T> {
        Page {
            after: self.after.clone(),
            missing: self
                .previous
                .keys()
                .chain(self.history.keys())
                .cloned()
                .collect(),
            candidates: BTreeMap::new(),
            overflow: false,
        }
    }

    fn apply_scan(&mut self, now: Instant, scan: Scan) -> Vec<Action> {
        self.scan = self.scan.saturating_add(1);
        let mut actions = Vec::new();
        for name in scan.missing {
            self.history.remove(&name);
            actions.push(Action::Forget(name));
        }
        let previous = std::mem::take(&mut self.previous);
        for (name, stamp) in scan.entries {
            if self
                .history
                .get(&name)
                .is_some_and(|record| record.stamp != stamp)
            {
                self.history.remove(&name);
            }
            let observation = previous.get(&name).filter(|old| old.stamp == stamp);
            let mut offered = observation.is_some_and(|old| old.offered);
            let since = observation.map_or(now, |old| old.since);
            let ready = self.history.get(&name).is_none_or(|record| {
                matches!(record.disposition, Disposition::Retry)
                    && self.scan.saturating_sub(record.scan) >= RETRY_SCANS
            });
            if !offered
                && ready
                && observation.is_some()
                && now.saturating_duration_since(since) >= SETTLE
            {
                actions.push(Action::Ingest(name.clone()));
                offered = true;
            }
            self.previous.insert(
                name,
                Observation {
                    stamp,
                    since,
                    offered,
                },
            );
        }
        // Keep a full window through the settle scan before advancing past it.
        if self.after.is_none() && scan.next.is_none() {
            self.page_since = None;
        } else if now.saturating_duration_since(*self.page_since.get_or_insert(now)) >= SETTLE {
            self.after = scan.next;
            self.page_since = None;
        }
        actions
    }

    /// Schedules another attempt for an offered file after ten scans.
    ///
    /// Returns true on the first failure for the current size and modification time.
    /// A new version starts settling immediately, independently of the retry schedule.
    pub fn record_retry(&mut self, name: &OsStr) -> bool {
        let Some(observation) = self.previous.get_mut(name) else {
            return false;
        };
        observation.offered = false;
        let stamp = observation.stamp;
        let first = !self.history.contains_key(name);
        self.remember(name, stamp, Disposition::Retry);
        first
    }

    fn record_handled(&mut self, name: &OsStr, stamp: Stamp) {
        self.remember(name, stamp, Disposition::Handled);
    }

    fn remember(&mut self, name: &OsStr, stamp: Stamp, disposition: Disposition) {
        if self.history.len() == MAX_HISTORY
            && !self.history.contains_key(name)
            && let Some((oldest, _)) = self.history.iter().min_by_key(|(_, record)| record.scan)
        {
            let oldest = oldest.clone();
            self.history.remove(&oldest);
        }
        self.history.insert(
            name.to_owned(),
            History {
                stamp,
                scan: self.scan,
                disposition,
            },
        );
    }

    fn reset(&mut self, name: &OsStr) {
        self.previous.remove(name);
        self.history.remove(name);
    }
}

fn eligible(name: &OsStr) -> bool {
    let path = Path::new(name);
    matches!(path.components().next(), Some(Component::Normal(part)) if part == name)
        && !name.as_encoded_bytes().starts_with(b".")
        && path
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("torrent"))
}

struct Page<T> {
    after: Option<OsString>,
    missing: BTreeSet<OsString>,
    candidates: BTreeMap<OsString, T>,
    overflow: bool,
}

impl<T> Page<T> {
    fn push(&mut self, name: &OsStr, value: T) {
        if !eligible(name) {
            return;
        }
        self.missing.remove(name);
        if self.after.as_deref().is_some_and(|after| name <= after) {
            return;
        }
        if self.candidates.len() == MAX_CANDIDATES {
            self.overflow = true;
            if self
                .candidates
                .last_key_value()
                .is_some_and(|(last, _)| name >= last)
            {
                return;
            }
            self.candidates.pop_last();
        }
        self.candidates.insert(name.to_owned(), value);
    }

    fn finish(self, mut stat: impl FnMut(&OsStr, T) -> Option<Stamp>) -> Scan {
        let next = if self.overflow {
            self.candidates
                .last_key_value()
                .map(|(name, _)| name.clone())
        } else {
            None
        };
        Scan {
            entries: self
                .candidates
                .into_iter()
                .filter_map(|(name, value)| stat(&name, value).map(|stamp| (name, stamp)))
                .collect(),
            missing: self.missing,
            next,
        }
    }
}

struct Scan {
    entries: BTreeMap<OsString, Stamp>,
    missing: BTreeSet<OsString>,
    next: Option<OsString>,
}

fn scan_directory(dir: &Path, mut page: Page<()>) -> io::Result<(Scan, Option<io::Error>)> {
    for entry in fs::read_dir(dir)? {
        page.push(&entry?.file_name(), ());
    }
    let mut error = None;
    let scan = page.finish(|name, ()| match stamp_at(&dir.join(name)) {
        Ok(stamp) => stamp,
        Err(err) if err.kind() == io::ErrorKind::NotFound => None,
        Err(err) => {
            error.get_or_insert(err);
            None
        }
    });
    Ok((scan, error))
}

fn stamp_at(path: &Path) -> io::Result<Option<Stamp>> {
    Stamp::from_metadata(&fs::symlink_metadata(path)?)
}

fn still_matches(path: &Path, stamp: Stamp) -> io::Result<bool> {
    match stamp_at(path) {
        Ok(current) => Ok(current == Some(stamp)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

enum ReadTorrent {
    Changed,
    TooLarge,
    Bytes(Vec<u8>),
}

fn read_torrent(path: &Path, stamp: Stamp) -> io::Result<ReadTorrent> {
    if !still_matches(path, stamp)? {
        return Ok(ReadTorrent::Changed);
    }
    if stamp.len > MAX_TORRENT_BYTES as u64 {
        return Ok(ReadTorrent::TooLarge);
    }
    let mut file = open_preview(path, false)?;
    if Stamp::from_metadata(&file.metadata()?)? != Some(stamp) {
        return Ok(ReadTorrent::Changed);
    }
    let bytes = read_capped(&mut file)?;
    if bytes.len() as u64 != stamp.len
        || Stamp::from_metadata(&file.metadata()?)? != Some(stamp)
        || !still_matches(path, stamp)?
    {
        return Ok(ReadTorrent::Changed);
    }
    Ok(ReadTorrent::Bytes(bytes))
}

#[derive(Clone, Copy)]
enum Cleanup {
    Archive(&'static str),
    Delete,
}

impl Cleanup {
    fn apply(self, path: &Path, stamp: Stamp) -> io::Result<()> {
        match self {
            Self::Archive(suffix) => archive(path, suffix, stamp),
            Self::Delete if still_matches(path, stamp)? => fs::remove_file(path),
            Self::Delete => Ok(()),
        }
    }
}

fn archive(path: &Path, suffix: &str, stamp: Stamp) -> io::Result<()> {
    for index in 0..=99 {
        if !still_matches(path, stamp)? {
            return Ok(());
        }
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        if index != 0 {
            name.push(format!(".{index}"));
        }
        match rename_no_replace(path, Path::new(&name), stamp) {
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            result => return result,
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "all archive names are occupied",
    ))
}

fn rename_no_replace(source: &Path, destination: &Path, stamp: Stamp) -> io::Result<()> {
    #[cfg(any(
        target_vendor = "apple",
        target_os = "linux",
        target_os = "android",
        target_os = "redox"
    ))]
    {
        use rustix::fs::{CWD, RenameFlags, renameat_with};
        use rustix::io::Errno;

        match renameat_with(CWD, source, CWD, destination, RenameFlags::NOREPLACE) {
            Ok(()) => return Ok(()),
            Err(Errno::NOSYS | Errno::INVAL | Errno::OPNOTSUPP) => {}
            Err(error) => return Err(error.into()),
        }
    }
    // A hard link reserves the new name atomically on filesystems without no-replace rename.
    fs::hard_link(source, destination)?;
    if still_matches(source, stamp)? {
        fs::remove_file(source)?;
    }
    Ok(())
}

fn log(level: tracing::Level, dir: &Path, message: fmt::Arguments<'_>) {
    if level == tracing::Level::INFO {
        tracing::info!(dir = %dir.display(), "watch: {message}");
    } else {
        tracing::warn!(dir = %dir.display(), "watch: {message}");
    }
}

async fn on_worker<T: Send + 'static>(
    task: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    spawn_blocking(task).await.map_err(io::Error::other)?
}

/// The polling and ingestion state for one configured folder.
#[derive(Debug)]
pub struct Watcher<'a> {
    engine: &'a Engine,
    folder: WatchFolder,
    defaults: WatchDefaults,
    state: WatchState,
    scan_failed: bool,
}

impl<'a> Watcher<'a> {
    /// Creates a watcher with the given operator-validated paths and add defaults.
    pub fn new(engine: &'a Engine, folder: WatchFolder, defaults: WatchDefaults) -> Self {
        Self {
            engine,
            folder,
            defaults,
            state: WatchState::default(),
            scan_failed: false,
        }
    }

    /// Scans one folder and applies its actions using the supplied monotonic time.
    ///
    /// The caller can supply a simulated clock. Filesystem failures are logged and can
    /// be retried on later scans.
    pub async fn scan_once(&mut self, now: Instant) {
        self.scan_with(|| now).await;
    }

    async fn scan_with(&mut self, now: impl FnOnce() -> Instant) {
        let dir = self.folder.dir.clone();
        let page = self.state.page();
        let scan = on_worker(move || scan_directory(&dir, page)).await;
        let (scan, error) = match scan {
            Ok((scan, error)) => (Some(scan), error),
            Err(error) => (None, Some(error)),
        };
        if let Some(error) = &error
            && !self.scan_failed
        {
            log(
                tracing::Level::WARN,
                &self.folder.dir,
                format_args!("could not fully scan directory: {error}"),
            );
        }
        self.scan_failed = error.is_some();

        if let Some(scan) = scan {
            for action in self.state.apply_scan(now(), scan) {
                if let Action::Ingest(name) = action {
                    self.ingest(&name).await;
                }
            }
        }
    }

    async fn ingest(&mut self, name: &OsStr) {
        let stamp = self.state.previous[name].stamp;
        let path = self.folder.dir.join(name);
        let read = on_worker({
            let path = path.clone();
            move || read_torrent(&path, stamp)
        })
        .await;
        let cleanup = match read {
            Ok(ReadTorrent::Bytes(bytes)) => match self.add(bytes, name).await {
                Some(cleanup) => cleanup,
                None => return,
            },
            Ok(ReadTorrent::TooLarge) => {
                log(
                    tracing::Level::WARN,
                    &self.folder.dir,
                    format_args!("{name:?} exceeds 32 MiB"),
                );
                Cleanup::Archive(".invalid")
            }
            Ok(ReadTorrent::Changed) => {
                self.state.reset(name);
                return;
            }
            Err(error) => {
                self.retry(name, format_args!("could not read metainfo: {error}"));
                return;
            }
        };
        match on_worker(move || cleanup.apply(&path, stamp)).await {
            Ok(()) => self.state.reset(name),
            Err(error) => {
                log(
                    tracing::Level::WARN,
                    &self.folder.dir,
                    format_args!("could not archive or delete {name:?}: {error}"),
                );
                self.state.record_handled(name, stamp);
            }
        }
    }

    async fn add(&mut self, bytes: Vec<u8>, name: &OsStr) -> Option<Cleanup> {
        let save_path = self
            .folder
            .download_dir
            .as_ref()
            .unwrap_or(&self.defaults.download_dir);
        let command = Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(bytes),
            incomplete_path: crate::incomplete_path_for(
                save_path,
                self.defaults.incomplete_dir.as_deref(),
            ),
            save_path: save_path.clone(),
            paused: self
                .folder
                .start_paused
                .unwrap_or(self.defaults.start_paused),
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        };
        match run_with_scope(self.engine, command, None).await {
            Ok(CommandOutcome::Added { .. }) => {}
            Err(error) if error.code == CommandErrorCode::Duplicate => {
                log(
                    tracing::Level::INFO,
                    &self.folder.dir,
                    format_args!("{name:?} is already in the library"),
                );
            }
            Err(error) if error.code == CommandErrorCode::InvalidInput => {
                log(
                    tracing::Level::WARN,
                    &self.folder.dir,
                    format_args!("{name:?} was rejected as invalid"),
                );
                return Some(Cleanup::Archive(".invalid"));
            }
            Err(error) => {
                self.retry(name, format_args!("engine rejected add ({:?})", error.code));
                return None;
            }
            Ok(_) => {
                self.retry(name, format_args!("unexpected engine reply"));
                return None;
            }
        }
        Some(match self.folder.after_add {
            AfterAdd::Rename => Cleanup::Archive(".added"),
            AfterAdd::Delete => Cleanup::Delete,
        })
    }

    fn retry(&mut self, name: &OsStr, error: fmt::Arguments<'_>) {
        if self.state.record_retry(name) {
            log(
                tracing::Level::WARN,
                &self.folder.dir,
                format_args!("retrying {name:?}: {error}"),
            );
        }
    }

    async fn poll(mut self, interval: Duration) {
        let mut tick = time::interval(interval);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            let dir = self.folder.dir.clone();
            let scan = self.scan_with(|| time::Instant::now().into_std());
            tokio::pin!(scan);
            tokio::select! {
                biased;
                () = &mut scan => {}
                _ = tick.tick() => {
                    log(tracing::Level::WARN, &dir, format_args!("previous scan is still running"));
                    scan.await;
                    tick.reset();
                }
            }
        }
    }
}

/// Polls the configured folders until shutdown is sent or its sender is dropped.
///
/// This future drives all folders in the calling Tokio task. Slow filesystem work for one
/// folder is skipped on subsequent ticks while that work is still in flight. Shutdown stops
/// polling immediately. A blocking call or engine command already submitted may finish later.
///
/// # Errors
///
/// Returns an error if more than [`MAX_FOLDERS`] folders are supplied or the interval is zero.
pub async fn run(
    engine: &Engine,
    folders: Vec<WatchFolder>,
    defaults: WatchDefaults,
    interval: Duration,
    mut shutdown: oneshot::Receiver<()>,
) -> Result<()> {
    if folders.len() > MAX_FOLDERS {
        return Err(Error::new(format!(
            "at most {MAX_FOLDERS} watch folders are allowed"
        )));
    }
    if interval.is_zero() {
        return Err(Error::new(
            "watch polling interval must be greater than zero",
        ));
    }
    if folders.is_empty() {
        return Ok(());
    }

    let mut watches: Vec<_> = folders
        .into_iter()
        .map(|folder| Box::pin(Watcher::new(engine, folder, defaults.clone()).poll(interval)))
        .collect();
    poll_fn(|cx| {
        if Pin::new(&mut shutdown).poll(cx).is_ready() {
            return Poll::Ready(());
        }
        for watch in &mut watches {
            let _ = watch.as_mut().poll(cx);
        }
        Poll::Pending
    })
    .await;
    Ok(())
}

#[cfg(test)]
mod tests;
