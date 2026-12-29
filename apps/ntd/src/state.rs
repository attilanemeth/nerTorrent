//! `ntd.json`: the live settings the daemon updates through its RPC and web API.
//!
//! The daemon settings writer applies these policies after every engine start.

use std::io::Write;
use std::path::{Path, PathBuf};

use nt_api::command::{Command, Limits, SeedingGoals, SessionSettings};
use nt_engine::{Engine, EngineSettings, ProxySettings};
use ntops::speed::{
    DEFAULT_ALT_KB, MAX_SPEED_KB, SpeedPolicy, SpeedSchedule, SpeedState, ZonedDateTime,
};
use ntops::{LabelDefinition, validate_label_definitions};
use serde::{Deserialize, Serialize};

use crate::config::{Config, open_trusted_directory};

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
    /// Application-owned defaults for final download folders of new torrents.
    pub label_definitions: Vec<LabelDefinition>,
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
    /// Alternative download and upload limits in decimal kB/s.
    pub alt_speed_down: u64,
    pub alt_speed_up: u64,
    /// Persistent mode for use when the schedule is disabled.
    pub manual_alt_enabled: bool,
    /// Alternative speed schedule in the daemon's local time.
    pub speed_schedule: SpeedSchedule,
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
    /// Web override for the whole `[engine.proxy]` table, password included. Absent inherits
    /// the configuration file. It takes effect when ntd restarts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proxy: Option<ProxySettings>,
}

impl Default for LiveSettings {
    fn default() -> Self {
        Self {
            download_dir: None,
            label_definitions: Vec::new(),
            incomplete_dir: None,
            incomplete_dir_enabled: None,
            default_incomplete_dir: PathBuf::new(),
            default_incomplete_dir_enabled: false,
            speed_limit_down: 100,
            speed_limit_down_enabled: false,
            speed_limit_up: 100,
            speed_limit_up_enabled: false,
            alt_speed_down: DEFAULT_ALT_KB,
            alt_speed_up: DEFAULT_ALT_KB,
            manual_alt_enabled: false,
            speed_schedule: SpeedSchedule::default(),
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
            proxy: None,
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

    /// Normal rate limits in bytes per second, with `None` for unlimited.
    #[must_use]
    pub fn normal_limits(&self) -> Limits {
        let bytes = |enabled: bool, kbps: u64| enabled.then(|| kbps.saturating_mul(1000));
        Limits {
            upload: bytes(self.speed_limit_up_enabled, self.speed_limit_up),
            download: bytes(self.speed_limit_down_enabled, self.speed_limit_down),
        }
    }

    /// Alternative global limits in bytes per second.
    #[must_use]
    pub fn alternative_limits(&self) -> Limits {
        Limits {
            upload: Some(self.alt_speed_up.saturating_mul(1000)),
            download: Some(self.alt_speed_down.saturating_mul(1000)),
        }
    }

    pub(crate) fn speed_policy(&self) -> SpeedPolicy {
        SpeedPolicy {
            normal: self.normal_limits(),
            alternative: self.alternative_limits(),
            manual_enabled: self.manual_alt_enabled,
            schedule: self.speed_schedule,
        }
    }

    fn validate_speed(&self) -> Result<(), String> {
        self.speed_schedule.validate()?;
        if self.alt_speed_up > MAX_SPEED_KB || self.alt_speed_down > MAX_SPEED_KB {
            return Err(format!(
                "alternative speed limits must be between 0 and {MAX_SPEED_KB} kB/s"
            ));
        }
        Ok(())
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

    /// The proxy ntd starts with: the saved override, or the configuration file's.
    #[must_use]
    pub fn effective_proxy(&self, engine: &EngineSettings) -> ProxySettings {
        self.proxy.clone().unwrap_or_else(|| engine.proxy.clone())
    }

    /// Projects the live queue, seeding goals and tracker policy.
    pub fn session_settings(&self, engine: &EngineSettings) -> SessionSettings {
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

/// The speed state and the effective global limits ntd starts the engine with: the
/// alternative pair if the saved manual mode or an active schedule says so. `now` is the
/// local time, `None` when the time zone cannot be read.
#[must_use]
pub fn startup_speed(
    live: Option<&LiveSettings>,
    now: Option<&ZonedDateTime>,
) -> (SpeedState, Limits) {
    let policy = live.map_or_else(
        || LiveSettings::default().speed_policy(),
        LiveSettings::speed_policy,
    );
    SpeedState::at_startup(policy, now)
}

/// The engine settings ntd starts with, combining the configuration's `[engine]` table
/// with the effective global `limits` (see [`startup_speed`]), the live tracker announce policy and proxy override.
///
/// # Errors
/// The saved proxy override is not usable. ntd then refuses to start instead of falling back
/// to a direct connection; the message contains no credentials.
pub fn startup_settings(
    engine: &EngineSettings,
    live: Option<&LiveSettings>,
    limits: Limits,
) -> Result<EngineSettings, String> {
    let mut settings = engine.clone();
    settings.initial_global_limits = limits;
    let Some(live) = live else {
        return Ok(settings);
    };
    (
        settings.announce_to_all_tiers,
        settings.announce_to_all_trackers,
    ) = live.tracker_announce_policy(engine);
    if let Some(proxy) = &live.proxy {
        ntops::validate_proxy(proxy, &engine.network_interface)
            .map_err(|e| format!("invalid proxy in {FILE_NAME}: {e}; fix or delete the file"))?;
        settings.proxy = proxy.clone();
    }
    Ok(settings)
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
        Ok(bytes) => {
            let invalid =
                |message: &str| format!("{}: {message}; fix or delete the file", path.display());
            let settings: LiveSettings =
                serde_json::from_slice(&bytes).map_err(|error| invalid(&error.to_string()))?;
            validate_label_definitions(&settings.label_definitions)
                .map_err(|error| invalid(&error.message))?;
            settings.validate_speed().map_err(|error| invalid(&error))?;
            Ok(Some(settings))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("cannot read {}: {e}", path.display())),
    }
}

/// Whether a published settings update reached durable storage.
#[derive(Debug)]
pub enum SaveOutcome {
    Durable,
    /// The new settings are visible, but their directory sync failed.
    Published(std::io::Error),
}

/// Writes the file through a temporary file and a rename. The file can hold the proxy password,
/// so on Unix it is readable by its owner only.
///
/// # Errors
/// The file cannot be written or published. A failure after publication is returned
/// as [`SaveOutcome::Published`]; callers must keep the new settings and retry durability.
pub fn save(path: &Path, settings: &LiveSettings) -> std::io::Result<SaveOutcome> {
    save_synced(path, settings, |directory| directory.sync_entries())
}

pub(crate) fn save_synced(
    path: &Path,
    settings: &LiveSettings,
    sync_directory: impl FnOnce(&nt_storage::bound::SaveDirectory) -> std::io::Result<()>,
) -> std::io::Result<SaveOutcome> {
    let parent = path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let (dir, directory) =
        open_trusted_directory(parent, "state_dir").map_err(std::io::Error::other)?;
    let name = path.file_name().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "settings path has no file name",
        )
    })?;
    let output = dir.join(name);
    let bytes = serde_json::to_vec_pretty(settings).map_err(std::io::Error::other)?;
    // `NamedTempFile` creates the file with mode 0600 on Unix; the permissions are set again
    // explicitly so the result does not depend on the crate's default.
    let mut file = tempfile::NamedTempFile::new_in(&dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        file.as_file()
            .set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    file.write_all(&bytes)?;
    file.as_file().sync_all()?;
    file.persist(&output).map_err(|e| e.error)?;
    Ok(match sync_directory(&directory) {
        Ok(()) => SaveOutcome::Durable,
        Err(error) => SaveOutcome::Published(error),
    })
}

/// Applies queue slots, seeding goals and public tracker announce policy.
///
/// # Errors
/// The engine rejected the command (its message).
/// Applies queue slots, seeding goals and public tracker announce policy.
pub async fn apply_session_settings(
    engine: &Engine,
    settings: SessionSettings,
) -> Result<(), String> {
    engine
        .command(Command::SetSessionSettings { settings })
        .await
        .map(|_| ())
        .map_err(|e| e.message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directory_sync_failure_keeps_the_published_settings_visible_for_retry() {
        let dir = tempfile::tempdir().unwrap();
        let path = path(dir.path());
        let previous = LiveSettings::default();
        assert!(matches!(
            save(&path, &previous).unwrap(),
            SaveOutcome::Durable
        ));
        let next = LiveSettings {
            seed_queue_size: 17,
            ..previous
        };
        let outcome = save_synced(&path, &next, |_| {
            Err(std::io::Error::other("directory sync failed"))
        })
        .unwrap();
        assert!(matches!(outcome, SaveOutcome::Published(_)));
        assert_eq!(load(&path).unwrap().unwrap(), next);
        assert!(matches!(save(&path, &next).unwrap(), SaveOutcome::Durable));
        assert_eq!(load(&path).unwrap().unwrap(), next);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn first_save_resolves_a_trusted_alias_and_its_missing_suffix() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real");
        std::fs::create_dir(&real).unwrap();
        let alias = dir.path().join("alias");
        std::os::unix::fs::symlink(&real, &alias).unwrap();
        let original = alias.join("missing/chain/ntd.json");
        let settings = LiveSettings {
            seed_queue_size: 23,
            ..LiveSettings::default()
        };

        assert!(matches!(
            save(&original, &settings).unwrap(),
            SaveOutcome::Durable
        ));

        let resolved = real.join("missing/chain/ntd.json");
        assert!(resolved.is_file());
        assert_eq!(load(&original).unwrap(), Some(settings));
        assert_eq!(
            std::fs::read_dir(resolved.parent().unwrap())
                .unwrap()
                .count(),
            1
        );
        assert!(alias.symlink_metadata().unwrap().file_type().is_symlink());
    }

    #[test]
    fn legacy_settings_default_to_empty_label_definitions() {
        let dir = tempfile::tempdir().unwrap();
        let path = path(dir.path());
        std::fs::write(&path, br#"{"speed_limit_down":500}"#).unwrap();
        let settings = load(&path).unwrap().unwrap();
        assert_eq!(settings.speed_limit_down, 500);
        assert!(settings.label_definitions.is_empty());
    }

    #[test]
    fn label_definitions_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let path = path(dir.path());
        let mut settings = LiveSettings {
            label_definitions: vec![
                LabelDefinition {
                    name: "TV".into(),
                    download_dir: Some(dir.path().join("tv")),
                },
                LabelDefinition {
                    name: "Archive".into(),
                    download_dir: None,
                },
            ],
            ..LiveSettings::default()
        };
        save(&path, &settings).unwrap();
        assert_eq!(load(&path).unwrap().unwrap(), settings);
        settings.label_definitions.push(LabelDefinition {
            name: "tv".into(),
            download_dir: None,
        });
        save(&path, &settings).unwrap();
        assert!(load(&path).unwrap_err().contains("Duplicate label"));
    }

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
        let leftovers = std::fs::read_dir(path.parent().unwrap()).unwrap().count();
        assert_eq!(leftovers, 1, "only ntd.json remains after the rename");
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

    fn toml_proxy() -> ProxySettings {
        ProxySettings {
            kind: nt_engine::ProxyKind::Socks5,
            host: "toml.example".into(),
            port: 1080,
            username: Some("alice".into()),
            password: Some("toml-secret".into()),
            ..ProxySettings::default()
        }
    }

    #[test]
    fn proxy_override_survives_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = path(dir.path());
        let engine = EngineSettings {
            proxy: toml_proxy(),
            ..EngineSettings::default()
        };
        let override_proxy = ProxySettings {
            kind: nt_engine::ProxyKind::Http,
            host: "web.example".into(),
            port: 8080,
            force_proxy: true,
            ..ProxySettings::default()
        };
        let live = LiveSettings {
            proxy: Some(override_proxy.clone()),
            ..LiveSettings::default()
        };
        save(&path, &live).unwrap();
        let loaded = load(&path).unwrap().unwrap();
        assert_eq!(loaded.effective_proxy(&engine), override_proxy);
        let started = startup_settings(&engine, Some(&loaded), Limits::default()).unwrap();
        assert_eq!(started.proxy, override_proxy);
        assert_eq!(engine.proxy, toml_proxy(), "the TOML table is untouched");
    }

    #[test]
    fn unrelated_save_preserves_toml_proxy_inheritance() {
        let dir = tempfile::tempdir().unwrap();
        let path = path(dir.path());
        let engine = EngineSettings {
            proxy: toml_proxy(),
            ..EngineSettings::default()
        };
        let mut live = LiveSettings::initial(&engine);
        live.speed_limit_up = 77;
        save(&path, &live).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(
            !text.contains("proxy") && !text.contains("toml-secret"),
            "{text}"
        );
        let loaded = load(&path).unwrap().unwrap();
        assert_eq!(loaded.proxy, None);
        assert_eq!(loaded.effective_proxy(&engine), toml_proxy());
        assert_eq!(
            startup_settings(&engine, Some(&loaded), Limits::default())
                .unwrap()
                .proxy,
            toml_proxy()
        );
        // A file from an older ntd has no proxy key at all.
        std::fs::write(&path, r#"{"seed_queue_size":9}"#).unwrap();
        assert_eq!(load(&path).unwrap().unwrap().proxy, None);
    }

    #[test]
    fn disabled_proxy_overrides_toml() {
        let engine = EngineSettings {
            proxy: toml_proxy(),
            ..EngineSettings::default()
        };
        let live = LiveSettings {
            proxy: Some(ProxySettings::default()),
            ..LiveSettings::default()
        };
        let json = serde_json::to_string(&live).unwrap();
        let loaded: LiveSettings = serde_json::from_str(&json).unwrap();
        let started = startup_settings(&engine, Some(&loaded), Limits::default()).unwrap();
        assert_eq!(started.proxy.kind, nt_engine::ProxyKind::None);
        assert!(!started.proxy.force_proxy);
    }

    #[test]
    fn invalid_proxy_override_fails_closed() {
        let engine = EngineSettings::default();
        for proxy in [
            ProxySettings {
                kind: nt_engine::ProxyKind::Socks5,
                host: String::new(),
                port: 1080,
                ..ProxySettings::default()
            },
            ProxySettings {
                kind: nt_engine::ProxyKind::Http,
                host: "p.example".into(),
                port: 1,
                username: Some("leaky-secret".into()),
                ..ProxySettings::default()
            },
            ProxySettings {
                force_proxy: true,
                ..ProxySettings::default()
            },
        ] {
            let live = LiveSettings {
                proxy: Some(proxy),
                ..LiveSettings::default()
            };
            let error = startup_settings(&engine, Some(&live), Limits::default()).unwrap_err();
            assert!(error.contains("invalid proxy"), "{error}");
            assert!(!error.contains("leaky-secret"), "{error}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn saved_file_is_private_even_with_a_loose_umask_and_existing_file() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let path = path(dir.path());
        std::fs::write(&path, "{}").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o666)).unwrap();
        let live = LiveSettings {
            proxy: Some(toml_proxy()),
            ..LiveSettings::default()
        };
        save(&path, &live).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[test]
    fn limits_are_decimal_kilobytes_and_only_when_enabled() {
        let mut s = LiveSettings::default();
        assert_eq!(s.normal_limits(), Limits::default());
        s.speed_limit_down = 250;
        s.speed_limit_down_enabled = true;
        s.speed_limit_up_enabled = true;
        s.speed_limit_up = 0;
        assert_eq!(
            s.normal_limits(),
            Limits {
                download: Some(250_000),
                upload: Some(0)
            }
        );
    }

    #[test]
    fn startup_limits_are_the_effective_pair() {
        let engine = EngineSettings::default();
        let mut s = LiveSettings {
            speed_limit_down_enabled: true,
            speed_limit_down: 250,
            alt_speed_down: 30,
            alt_speed_up: 20,
            ..LiveSettings::default()
        };
        let normal = s.normal_limits();
        let alternative = s.alternative_limits();

        // No saved file: unlimited.
        let (_, limits) = startup_speed(None, None);
        assert_eq!(limits, Limits::default());

        // Saved manual mode without a schedule.
        let (_, limits) = startup_speed(Some(&s), None);
        assert_eq!(limits, normal);
        assert_eq!(
            startup_settings(&engine, Some(&s), limits)
                .unwrap()
                .initial_global_limits,
            normal
        );
        s.manual_alt_enabled = true;
        let (state, limits) = startup_speed(Some(&s), None);
        assert_eq!(limits, alternative);
        assert_eq!(
            startup_settings(&engine, Some(&s), limits)
                .unwrap()
                .initial_global_limits,
            alternative
        );
        assert!(state.status(s.speed_policy()).enabled);

        // An enabled schedule decides: Monday 2026-03-30 10:00 UTC is inside 09:00-17:00,
        // 20:00 is outside, and an unreadable zone falls back to the saved mode.
        s.speed_schedule = SpeedSchedule {
            enabled: true,
            ..SpeedSchedule::default()
        };
        s.manual_alt_enabled = false;
        let inside = ntops::speed::zoned_at(1_774_864_800, "UTC").unwrap();
        let outside = ntops::speed::zoned_at(1_774_900_800, "UTC").unwrap();
        assert_eq!(startup_speed(Some(&s), Some(&inside)).1, alternative);
        s.manual_alt_enabled = true;
        assert_eq!(startup_speed(Some(&s), Some(&outside)).1, normal);
        assert_eq!(startup_speed(Some(&s), None).1, alternative);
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
