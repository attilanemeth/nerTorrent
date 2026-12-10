//! `ntd.json`: the live settings the daemon updates through its RPC and web API.
//!
//! Global limits and queue slots are applied again after every engine start, as the desktop
//! app's `apply_live` does.

use std::io::Write;
use std::path::{Path, PathBuf};

use nt_api::command::{Command, LimitScope, Limits, SeedingGoals, SessionSettings};
use nt_engine::{Engine, EngineSettings};
use serde::{Deserialize, Serialize};

use crate::config::Config;

/// The file name inside `state_dir`.
pub const FILE_NAME: &str = "ntd.json";

/// Slots when a queue is switched off (the engine has no "unlimited" other than a huge count).
const UNLIMITED_SLOTS: u32 = u32::MAX;

/// Live settings. Speed limits use kB/s (1 kB = 1000 B), seeding idle limits use minutes,
/// and seeding ratios are decimal numbers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct LiveSettings {
    /// Overrides the config's `download_dir` for `torrent-add` without `download-dir`.
    pub download_dir: Option<PathBuf>,
    /// Overrides the configured incomplete directory. An empty path clears it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incomplete_dir: Option<PathBuf>,
    /// Overrides whether new RPC adds use the incomplete directory.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incomplete_dir_enabled: Option<bool>,
    #[serde(skip)]
    pub(crate) default_incomplete_dir: PathBuf,
    #[serde(skip)]
    pub(crate) default_incomplete_dir_enabled: bool,
    /// `speed-limit-down` in kB/s.
    pub speed_limit_down: u64,
    /// `speed-limit-down-enabled`.
    pub speed_limit_down_enabled: bool,
    /// `speed-limit-up` in kB/s.
    pub speed_limit_up: u64,
    /// `speed-limit-up-enabled`.
    pub speed_limit_up_enabled: bool,
    /// `download-queue-size`.
    pub download_queue_size: u32,
    /// `download-queue-enabled`.
    pub download_queue_enabled: bool,
    /// `seed-queue-size`.
    pub seed_queue_size: u32,
    /// `seed-queue-enabled`.
    pub seed_queue_enabled: bool,
    /// `seedRatioLimit`.
    pub seed_ratio_limit: f64,
    /// `seedRatioLimited`.
    pub seed_ratio_limited: bool,
    /// `idle-seeding-limit` in minutes (the engine's seed time, see `docs/DAEMON.md` §6).
    pub idle_seeding_limit: u64,
    /// `idle-seeding-limit-enabled`.
    pub idle_seeding_limit_enabled: bool,
    /// Web override for announcing to every tracker tier of public torrents.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub announce_to_all_tiers: Option<bool>,
    /// Web override for announcing to every tracker in each selected tier of public torrents.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub announce_to_all_trackers: Option<bool>,
}

impl Default for LiveSettings {
    fn default() -> Self {
        Self {
            download_dir: None,
            incomplete_dir: None,
            incomplete_dir_enabled: None,
            default_incomplete_dir: PathBuf::new(),
            default_incomplete_dir_enabled: false,
            speed_limit_down: 100,
            speed_limit_down_enabled: false,
            speed_limit_up: 100,
            speed_limit_up_enabled: false,
            // The engine's own defaults (3 downloads, 5 seeds).
            download_queue_size: 3,
            download_queue_enabled: true,
            seed_queue_size: 5,
            seed_queue_enabled: true,
            seed_ratio_limit: 2.0,
            seed_ratio_limited: false,
            idle_seeding_limit: 30,
            idle_seeding_limit_enabled: false,
            announce_to_all_tiers: None,
            announce_to_all_trackers: None,
        }
    }
}

impl LiveSettings {
    /// Supplies the TOML defaults for settings without a saved RPC override.
    #[must_use]
    pub fn with_incomplete_defaults(mut self, config: &Config) -> Self {
        self.default_incomplete_dir
            .clone_from(&config.incomplete_dir);
        self.default_incomplete_dir_enabled = config.incomplete_dir_enabled;
        self
    }

    pub(crate) fn incomplete_dir(&self) -> &Path {
        self.incomplete_dir
            .as_deref()
            .unwrap_or(&self.default_incomplete_dir)
    }

    pub(crate) fn incomplete_dir_enabled(&self) -> bool {
        self.incomplete_dir_enabled
            .unwrap_or(self.default_incomplete_dir_enabled)
    }

    /// The first-run values: queue sizes and seeding limits from the config's `[engine]`
    /// table, so those keys keep working until `session-set` changes them.
    #[must_use]
    pub fn initial(engine: &EngineSettings) -> Self {
        let defaults = Self::default();
        let queue = |n: usize, default: u32| match u32::try_from(n) {
            Ok(0) => (default, false),
            Ok(n) => (n, true),
            Err(_) => (u32::MAX, true),
        };
        let (download_queue_size, download_queue_enabled) =
            queue(engine.active_downloads, defaults.download_queue_size);
        let (seed_queue_size, seed_queue_enabled) =
            queue(engine.active_seeds, defaults.seed_queue_size);
        Self {
            download_queue_size,
            download_queue_enabled,
            seed_queue_size,
            seed_queue_enabled,
            seed_ratio_limit: engine
                .share_ratio_limit_percent
                .map_or(defaults.seed_ratio_limit, |p| f64::from(p) / 100.0),
            seed_ratio_limited: engine.share_ratio_limit_percent.is_some(),
            idle_seeding_limit: engine
                .seed_time_limit_mins
                .unwrap_or(defaults.idle_seeding_limit),
            idle_seeding_limit_enabled: engine.seed_time_limit_mins.is_some(),
            ..defaults
        }
    }

    /// Global rate limits in bytes per second; `None` is unlimited.
    #[must_use]
    pub fn limits(&self) -> Limits {
        let bytes = |enabled: bool, kbps: u64| enabled.then(|| kbps.saturating_mul(1000));
        Limits {
            upload: bytes(self.speed_limit_up_enabled, self.speed_limit_up),
            download: bytes(self.speed_limit_down_enabled, self.speed_limit_down),
        }
    }

    /// The default seeding goals for torrents without their own.
    #[must_use]
    pub fn seeding_goals(&self) -> SeedingGoals {
        SeedingGoals {
            // `as` saturates, and NaN becomes 0.
            ratio_milli: self
                .seed_ratio_limited
                .then(|| (self.seed_ratio_limit.max(0.0) * 1000.0).round() as u32),
            seed_time_secs: self
                .idle_seeding_limit_enabled
                .then(|| self.idle_seeding_limit.saturating_mul(60)),
            ..SeedingGoals::default()
        }
    }

    /// Effective public tracker policy as `(all tiers, all trackers in each selected tier)`.
    #[must_use]
    pub fn tracker_announce_policy(&self, engine: &EngineSettings) -> (bool, bool) {
        (
            self.announce_to_all_tiers
                .unwrap_or(engine.announce_to_all_tiers),
            self.announce_to_all_trackers
                .unwrap_or(engine.announce_to_all_trackers),
        )
    }

    fn session_settings(&self, engine: &EngineSettings) -> SessionSettings {
        let slots = |enabled: bool, size: u32| if enabled { size } else { UNLIMITED_SLOTS };
        let (all_tiers, all_trackers) = self.tracker_announce_policy(engine);
        SessionSettings {
            active_downloads: Some(slots(self.download_queue_enabled, self.download_queue_size)),
            active_seeds: Some(slots(self.seed_queue_enabled, self.seed_queue_size)),
            // `EngineSettings` says 0 is unlimited; `SessionSettings` says 0 is no slots.
            active_checking: Some(match u32::try_from(engine.active_checking) {
                Ok(0) | Err(_) => UNLIMITED_SLOTS,
                Ok(n) => n,
            }),
            active_limit: Some(UNLIMITED_SLOTS),
            seeding_goals: Some(self.seeding_goals()),
            announce_to_all_tiers: Some(all_tiers),
            announce_to_all_trackers: Some(all_trackers),
        }
    }
}

/// Path of `ntd.json` inside `state_dir`.
#[must_use]
pub fn path(state_dir: &Path) -> PathBuf {
    state_dir.join(FILE_NAME)
}

/// Reads the file. `Ok(None)` when it does not exist yet.
///
/// # Errors
/// The file exists but cannot be read or parsed. The daemon refuses to start rather than
/// silently dropping saved settings.
pub fn load(path: &Path) -> Result<Option<LiveSettings>, String> {
    match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|e| format!("{}: {e}; fix or delete the file", path.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("cannot read {}: {e}", path.display())),
    }
}

/// Writes the file through a temporary file and a rename.
///
/// # Errors
/// The file cannot be written.
pub fn save(path: &Path, settings: &LiveSettings) -> std::io::Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let bytes = serde_json::to_vec_pretty(settings).map_err(std::io::Error::other)?;
    let tmp = path.with_extension("json.tmp");
    let mut f = std::fs::File::create(&tmp)?;
    f.write_all(&bytes)?;
    f.sync_all()?;
    std::fs::rename(&tmp, path)
}

/// Applies the settings that take effect without a restart: global rate limits, queue slots
/// default seeding goals and public tracker announce policy.
///
/// # Errors
/// The engine rejected a command (its message).
pub async fn apply(
    engine: &Engine,
    settings: &LiveSettings,
    engine_settings: &EngineSettings,
) -> Result<(), String> {
    engine
        .command(Command::SetLimits {
            scope: LimitScope::Global,
            limits: settings.limits(),
        })
        .await
        .map_err(|e| e.message)?;
    engine
        .command(Command::SetSessionSettings {
            settings: settings.session_settings(engine_settings),
        })
        .await
        .map(|_| ())
        .map_err(|e| e.message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_partial_file_and_atomic_write() {
        let dir = tempfile::tempdir().unwrap();
        let path = path(&dir.path().join("sub"));
        assert_eq!(load(&path).unwrap(), None);
        let s = LiveSettings {
            speed_limit_down: 500,
            speed_limit_down_enabled: true,
            download_dir: Some(PathBuf::from("/data")),
            announce_to_all_tiers: Some(false),
            ..LiveSettings::default()
        };
        let engine = EngineSettings {
            announce_to_all_trackers: true,
            ..EngineSettings::default()
        };
        assert_eq!(s.tracker_announce_policy(&engine), (false, true));
        save(&path, &s).unwrap();
        assert_eq!(load(&path).unwrap(), Some(s));
        assert!(
            !path.with_extension("json.tmp").exists(),
            "temp file renamed away"
        );
        std::fs::write(&path, r#"{"seed_queue_size":9}"#).unwrap();
        let partial = load(&path).unwrap().unwrap();
        assert_eq!(partial.seed_queue_size, 9);
        assert_eq!(partial.download_queue_size, 3);
        assert_eq!(partial.tracker_announce_policy(&engine), (true, true));
        std::fs::write(&path, "garbage").unwrap();
        assert!(load(&path).unwrap_err().contains("fix or delete"));
    }

    #[test]
    fn incomplete_overrides_take_precedence_without_persisting_toml_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let path = path(dir.path());
        let config = Config {
            incomplete_dir: dir.path().join("staging"),
            incomplete_dir_enabled: true,
            ..Config::default()
        };
        std::fs::write(&path, r#"{"speed_limit_down":500}"#).unwrap();
        let mut live = load(&path)
            .unwrap()
            .unwrap()
            .with_incomplete_defaults(&config);
        assert_eq!(live.incomplete_dir(), config.incomplete_dir);
        assert!(live.incomplete_dir_enabled());
        save(&path, &live).unwrap();
        let saved = load(&path).unwrap().unwrap();
        assert_eq!(saved.incomplete_dir, None);
        assert_eq!(saved.incomplete_dir_enabled, None);

        live.incomplete_dir = Some(PathBuf::new());
        live.incomplete_dir_enabled = Some(false);
        save(&path, &live).unwrap();
        let reloaded = load(&path)
            .unwrap()
            .unwrap()
            .with_incomplete_defaults(&config);
        assert!(reloaded.incomplete_dir().as_os_str().is_empty());
        assert!(!reloaded.incomplete_dir_enabled());
    }

    #[test]
    fn limits_are_decimal_kilobytes_and_only_when_enabled() {
        let mut s = LiveSettings::default();
        assert_eq!(s.limits(), Limits::default());
        s.speed_limit_down = 250;
        s.speed_limit_down_enabled = true;
        s.speed_limit_up_enabled = true;
        s.speed_limit_up = 0;
        assert_eq!(
            s.limits(),
            Limits {
                download: Some(250_000),
                upload: Some(0)
            }
        );
    }

    #[test]
    fn seeding_goals_follow_the_enabled_flags() {
        let mut s = LiveSettings::default();
        assert_eq!(s.seeding_goals(), SeedingGoals::default());
        s.seed_ratio_limited = true;
        s.seed_ratio_limit = 1.5;
        s.idle_seeding_limit_enabled = true;
        s.idle_seeding_limit = 10;
        let g = s.seeding_goals();
        assert_eq!(g.ratio_milli, Some(1500));
        assert_eq!(g.seed_time_secs, Some(600));
        s.seed_ratio_limit = -3.0;
        assert_eq!(s.seeding_goals().ratio_milli, Some(0));
    }

    #[test]
    fn initial_takes_queue_and_seeding_from_the_engine_table() {
        let engine = EngineSettings {
            active_downloads: 0,
            active_seeds: 7,
            share_ratio_limit_percent: Some(150),
            seed_time_limit_mins: Some(90),
            ..EngineSettings::default()
        };
        let s = LiveSettings::initial(&engine);
        assert!(!s.download_queue_enabled);
        assert!(s.seed_queue_enabled);
        assert_eq!(s.seed_queue_size, 7);
        assert!(s.seed_ratio_limited);
        assert!((s.seed_ratio_limit - 1.5).abs() < f64::EPSILON);
        assert!(s.idle_seeding_limit_enabled);
        assert_eq!(s.idle_seeding_limit, 90);
        let slots = s.session_settings(&engine);
        assert_eq!(slots.active_downloads, Some(UNLIMITED_SLOTS));
        assert_eq!(slots.active_seeds, Some(7));
    }
}
