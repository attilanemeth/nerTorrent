//! App settings, kept as JSON in the app config directory.

use std::collections::BTreeSet;
use std::fs;
use std::io::{self, Write as _};
use std::path::{Component, Path, PathBuf};

use nt_api::command::{Limits, Preallocation};
use nt_engine::EngineSettings;
use ntops::kib_to_bytes;
use ntops::speed::{DEFAULT_ALT_KB, SpeedPolicy, SpeedSchedule};
use ntops::watch::{AfterAdd, MAX_FOLDERS, WatchFolder};
use ntops::{LabelDefinition, validate_label_definitions};
use ntweb::auth::PasswordHash;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Appearance {
    #[default]
    System,
    Light,
    Dark,
}

/// Global transfer limits in KiB/s. `None` is unlimited; 0 stops that direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RateLimits {
    pub download_kib: Option<u64>,
    pub upload_kib: Option<u64>,
}

impl RateLimits {
    pub(crate) fn bytes_per_second(self) -> Limits {
        Limits {
            upload: kib_to_bytes(self.upload_kib),
            download: kib_to_bytes(self.download_kib),
        }
    }
}

/// Alternative transfer limits in KiB/s. Zero stops that direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AlternativeLimits {
    pub download_kib: u64,
    pub upload_kib: u64,
}

impl Default for AlternativeLimits {
    fn default() -> Self {
        // The closest whole KiB/s to the 50 kB/s web and RPC default.
        let kib = (DEFAULT_ALT_KB * 1000 + 512) / 1024;
        Self {
            download_kib: kib,
            upload_kib: kib,
        }
    }
}

/// Queue slots, applied live. Unlike the engine's startup settings, 0 means no slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct QueueSettings {
    pub active_downloads: u32,
    pub active_seeds: u32,
    pub active_checking: u32,
    pub active_limit: u32,
}

impl Default for QueueSettings {
    // The engine's own defaults (3 downloads, 5 seeds, 1 check, 500 active in all).
    fn default() -> Self {
        Self {
            active_downloads: 3,
            active_seeds: 5,
            active_checking: 1,
            active_limit: 500,
        }
    }
}

/// Default seeding goals for torrents without their own. A missing goal is disabled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct SeedingDefaults {
    pub ratio_milli: Option<u32>,
    pub seed_time_secs: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchFolderSetting {
    pub dir: PathBuf,
    pub download_dir: Option<PathBuf>,
    pub start_paused: Option<bool>,
    #[serde(default, with = "AfterAddSetting")]
    pub after_add: AfterAdd,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "AfterAdd", rename_all = "snake_case")]
enum AfterAddSetting {
    Rename,
    Delete,
}

impl From<WatchFolderSetting> for WatchFolder {
    fn from(setting: WatchFolderSetting) -> Self {
        Self {
            dir: setting.dir,
            download_dir: setting.download_dir,
            start_paused: setting.start_paused,
            after_add: setting.after_add,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AppSettings {
    pub download_dir: PathBuf,
    pub label_definitions: Vec<LabelDefinition>,
    pub incomplete_dir: Option<PathBuf>,
    pub incomplete_dir_enabled: bool,
    pub start_paused: bool,
    pub watch_folders: Vec<WatchFolderSetting>,
    pub watch_interval_secs: u64,
    pub notify_download_finished: bool,
    pub warn_suspicious_files: bool,
    pub skip_suspicious_files: bool,
    pub auto_check_updates: bool,
    pub appearance: Appearance,
    /// How space is reserved for new downloads.
    pub preallocation: Preallocation,
    pub limits: RateLimits,
    pub alternative_limits: AlternativeLimits,
    pub manual_alt_enabled: bool,
    pub speed_schedule: SpeedSchedule,
    pub queue: QueueSettings,
    pub seeding: SeedingDefaults,
    pub engine: EngineSettings,
}

impl AppSettings {
    pub(crate) fn active_incomplete_dir(&self) -> Option<&Path> {
        if self.incomplete_dir_enabled {
            self.incomplete_dir.as_deref()
        } else {
            None
        }
    }

    pub(crate) fn apply_edits(&mut self, baseline: &Self, draft: Self) {
        macro_rules! apply {
            ($($($field:ident).+),+ $(,)?) => {$(
                if draft.$($field).+ != baseline.$($field).+ {
                    self.$($field).+ = draft.$($field).+;
                }
            )+};
        }
        apply!(
            download_dir,
            label_definitions,
            incomplete_dir,
            incomplete_dir_enabled,
            start_paused,
            watch_folders,
            watch_interval_secs,
            notify_download_finished,
            warn_suspicious_files,
            skip_suspicious_files,
            auto_check_updates,
            appearance,
            preallocation,
            engine.listen_port,
            engine.network_interface,
            engine.enable_portmap,
            engine.max_peers_per_torrent,
            engine.connects_per_second,
            engine.upload_slots,
            engine.encryption,
            engine.tcp_recv_lowat,
            engine.utp,
            engine.enable_dht,
            engine.enable_pex,
            engine.enable_lsd,
            engine.ip_filter_path,
            engine.enable_trackers,
            engine.keep_resume_data,
            engine.store_buffer_mib,
            engine.sync_threshold_mib,
            engine.checkpoint_secs,
            engine.disk_threads,
            engine.hasher_threads,
            engine.worker_threads,
            engine.alert_capacity,
            engine.max_metadata_kib,
            engine.active_downloads,
            engine.active_seeds,
            engine.active_checking,
            engine.share_ratio_limit_percent,
            engine.seed_time_limit_mins,
            engine.create_symlinks,
            // `engine.proxy` is edited only through `ProxyUpdate`, because clients never see the password.
            engine.announce_to_all_tiers,
            engine.announce_to_all_trackers,
            limits.download_kib,
            limits.upload_kib,
            alternative_limits.download_kib,
            alternative_limits.upload_kib,
            speed_schedule.enabled,
            speed_schedule.begin_minute,
            speed_schedule.end_minute,
            speed_schedule.days,
            queue.active_downloads,
            queue.active_seeds,
            queue.active_checking,
            queue.active_limit,
            seeding.ratio_milli,
            seeding.seed_time_secs,
        );
    }

    pub(crate) fn speed_policy(&self) -> SpeedPolicy {
        SpeedPolicy {
            normal: self.limits.bytes_per_second(),
            alternative: Limits {
                download: kib_to_bytes(Some(self.alternative_limits.download_kib)),
                upload: kib_to_bytes(Some(self.alternative_limits.upload_kib)),
            },
            manual_enabled: self.manual_alt_enabled,
            schedule: self.speed_schedule,
        }
    }

    pub(crate) fn validate_speed_settings(&self) -> Result<(), String> {
        self.speed_schedule.validate()?;
        if [
            self.alternative_limits.download_kib,
            self.alternative_limits.upload_kib,
        ]
        .into_iter()
        .any(|speed| speed > u64::MAX / 1024)
        {
            return Err("alternative speed limit is too large".into());
        }
        Ok(())
    }

    pub(crate) fn validate_watch_settings(&self, state_dir: &Path) -> Result<(), String> {
        if !(1..=3600).contains(&self.watch_interval_secs) {
            return Err("The watch interval must be between 1 and 3600 seconds.".into());
        }
        if self.watch_folders.len() > MAX_FOLDERS {
            return Err(format!("At most {MAX_FOLDERS} watch folders are allowed."));
        }
        if self.watch_folders.is_empty() {
            return Ok(());
        }

        let state_dir = directory_identity(state_dir)
            .map_err(|error| format!("Cannot resolve the app state directory: {error}"))?;
        let mut seen = BTreeSet::new();
        for (index, folder) in self.watch_folders.iter().enumerate() {
            let label = format!("Watch folder {}", index + 1);
            let dir = validate_watch_dir(&folder.dir, &state_dir, &label)?;
            if !seen.insert(dir) {
                return Err(format!("{label} is already in the list."));
            }
            if let Some(dir) = &folder.download_dir {
                validate_watch_dir(
                    dir,
                    &state_dir,
                    &format!("Download folder for watch folder {}", index + 1),
                )?;
            }
        }
        Ok(())
    }

    pub(crate) fn validate_label_folders(&self) -> Result<(), String> {
        validate_label_definitions(&self.label_definitions).map_err(|error| error.message)?;
        for definition in &self.label_definitions {
            if let Some(dir) = &definition.download_dir {
                directory_identity(dir).map_err(|error| {
                    format!(
                        "Cannot use download folder for label '{}': {error}",
                        definition.name
                    )
                })?;
            }
        }
        Ok(())
    }

    pub(crate) fn engine_restart_needed(saved: &EngineSettings, active: &EngineSettings) -> bool {
        EngineSettings {
            announce_to_all_tiers: active.announce_to_all_tiers,
            announce_to_all_trackers: active.announce_to_all_trackers,
            ..saved.clone()
        } != *active
    }
}

impl Default for AppSettings {
    fn default() -> Self {
        Self {
            download_dir: default_download_dir(),
            label_definitions: Vec::new(),
            incomplete_dir: None,
            incomplete_dir_enabled: false,
            start_paused: false,
            watch_folders: Vec::new(),
            watch_interval_secs: 5,
            notify_download_finished: true,
            warn_suspicious_files: true,
            skip_suspicious_files: true,
            auto_check_updates: true,
            appearance: Appearance::System,
            preallocation: Preallocation::Sparse,
            limits: RateLimits::default(),
            alternative_limits: AlternativeLimits::default(),
            manual_alt_enabled: false,
            speed_schedule: SpeedSchedule::default(),
            queue: QueueSettings::default(),
            seeding: SeedingDefaults::default(),
            engine: EngineSettings::default(),
        }
    }
}

fn validate_watch_dir(path: &Path, state_dir: &Path, label: &str) -> Result<PathBuf, String> {
    if !path.is_absolute() {
        return Err(format!("{label} must be an absolute path."));
    }
    let dir = directory_identity(path).map_err(|error| format!("Cannot use {label}: {error}"))?;
    if dir.starts_with(state_dir) {
        return Err(format!("{label} must be outside the app state directory."));
    }
    Ok(dir)
}

/// Resolve aliases for comparison while allowing an absent directory on a removable volume.
fn directory_identity(path: &Path) -> io::Result<PathBuf> {
    for ancestor in path.ancestors() {
        match fs::symlink_metadata(ancestor) {
            Ok(_) => {
                let resolved = fs::canonicalize(ancestor)?;
                if !fs::metadata(&resolved)?.is_dir() {
                    return Err(io::ErrorKind::NotADirectory.into());
                }
                let suffix = path.strip_prefix(ancestor).map_err(io::Error::other)?;
                if suffix
                    .components()
                    .any(|component| !matches!(component, Component::Normal(_) | Component::CurDir))
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "cannot resolve the missing part of the path",
                    ));
                }
                return Ok(resolved.join(suffix));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Err(io::ErrorKind::NotFound.into())
}

/// Desktop listener settings. The password field stores a verifier.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RemoteAccessSettings {
    pub enabled: bool,
    pub port: u16,
    pub allow_lan: bool,
    pub username: String,
    pub password: Option<PasswordHash>,
    pub allowed_dirs: Vec<PathBuf>,
}

impl Default for RemoteAccessSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            port: 9092,
            allow_lan: false,
            username: "admin".into(),
            password: None,
            allowed_dirs: Vec::new(),
        }
    }
}

/// On-disk settings. Desktop IPC serializes `AppSettings` separately from credentials.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct SavedSettings {
    #[serde(flatten)]
    pub app: AppSettings,
    pub remote_access: RemoteAccessSettings,
    /// External player chosen through the desktop's native picker.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) player_path: Option<PathBuf>,
    /// The desktop-selected download folder preserved across remote default changes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) implicit_remote_root: Option<PathBuf>,
}

impl SavedSettings {
    pub fn allowed_dirs(&self) -> &[PathBuf] {
        if self.remote_access.allowed_dirs.is_empty() {
            std::slice::from_ref(
                self.implicit_remote_root
                    .as_ref()
                    .unwrap_or(&self.app.download_dir),
            )
        } else {
            &self.remote_access.allowed_dirs
        }
    }
}

#[must_use]
pub fn default_download_dir() -> PathBuf {
    let home = std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" })
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);
    home.map_or_else(|| PathBuf::from("."), |h| h.join("Downloads"))
}

/// True when neither `path` nor any existing ancestor is a dangling symlink, i.e. the
/// settings file is genuinely absent (a new installation).
fn config_missing(path: &Path) -> std::io::Result<bool> {
    for (depth, entry) in path.ancestors().enumerate() {
        match entry.symlink_metadata() {
            Ok(_) if depth == 0 => return Ok(false),
            Ok(metadata) => {
                let metadata = if metadata.is_symlink() {
                    entry.metadata()?
                } else {
                    metadata
                };
                if !metadata.is_dir() {
                    return Err(std::io::ErrorKind::NotADirectory.into());
                }
                return Ok(true);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(true)
}

/// Loads the settings, using defaults for a new installation.
pub fn load(path: &Path) -> std::io::Result<SavedSettings> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            // A dangling symlink (the file itself or a parent directory) is an existing
            // configuration whose contents are unavailable: never fall back to defaults,
            // which would drop a fail-closed network interface setting.
            return if config_missing(path)? {
                Ok(SavedSettings::default())
            } else {
                Err(error)
            };
        }
        Err(error) => return Err(error),
    };
    let mut settings: SavedSettings = serde_json::from_slice(&bytes).map_err(|error| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "invalid JSON settings at line {}, column {}",
                error.line(),
                error.column()
            ),
        )
    })?;
    validate_label_definitions(&settings.app.label_definitions)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    settings
        .app
        .validate_speed_settings()
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    settings.app.engine.migrate_legacy_store_buffer();
    settings.app.engine.migrate_legacy_thread_counts();
    Ok(settings)
}

/// Writes the settings through a temporary file and a rename.
///
/// # Errors
/// The file cannot be written.
pub fn save(path: &Path, settings: &SavedSettings) -> std::io::Result<()> {
    let dir = path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(dir)?;
    let bytes = serde_json::to_vec_pretty(settings).map_err(std::io::Error::other)?;
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        file.as_file()
            .set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    file.write_all(&bytes)?;
    file.as_file().sync_all()?;
    file.persist(path).map_err(|err| err.error)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn existing_settings_with_read_or_decode_errors_fail_to_load() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        std::fs::create_dir(&path).unwrap();
        assert!(load(&path).is_err());
        std::fs::remove_dir(&path).unwrap();

        for contents in [
            "garbage",
            r#"{"engine":{"network_interface":{"address":"not an IP"}}}"#,
            r#"{"engine":{"network_interface":{"interface":"wg0"},"listen_port":"invalid"}}"#,
        ] {
            std::fs::write(&path, contents).unwrap();
            assert_eq!(
                load(&path).unwrap_err().kind(),
                std::io::ErrorKind::InvalidData
            );
            assert_eq!(std::fs::read_to_string(&path).unwrap(), contents);
        }
    }

    #[cfg(unix)]
    #[test]
    fn dangling_settings_symlink_fails_to_load() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        std::os::unix::fs::symlink(dir.path().join("missing.json"), &path).unwrap();
        assert!(load(&path).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn dangling_parent_directory_symlink_fails_to_load() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("config");
        std::os::unix::fs::symlink(dir.path().join("unmounted"), &config).unwrap();
        assert!(load(&config.join("settings.json")).is_err());
        // A genuinely new installation still gets defaults.
        assert!(load(&dir.path().join("fresh").join("settings.json")).is_ok());
    }

    #[test]
    fn tracker_edits_merge_with_web_edits_without_requiring_restart() {
        let baseline = AppSettings::default();
        let mut current = baseline.clone();
        current.engine.announce_to_all_trackers = true;
        let mut draft = baseline.clone();
        draft.engine.announce_to_all_tiers = false;
        current.apply_edits(&baseline, draft);
        assert!(!current.engine.announce_to_all_tiers);
        assert!(current.engine.announce_to_all_trackers);
        assert!(!AppSettings::engine_restart_needed(
            &current.engine,
            &baseline.engine
        ));

        let mut draft = baseline.clone();
        draft.engine.listen_port = 7001;
        current.apply_edits(&baseline, draft);
        assert!(!current.engine.announce_to_all_tiers);
        assert!(current.engine.announce_to_all_trackers);
        assert!(AppSettings::engine_restart_needed(
            &current.engine,
            &baseline.engine
        ));
    }

    #[test]
    fn round_trip_and_partial_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cfg/settings.json");
        assert_eq!(load(&path).unwrap(), SavedSettings::default());
        let s = SavedSettings {
            app: AppSettings {
                incomplete_dir: Some(dir.path().join("incomplete")),
                incomplete_dir_enabled: true,
                start_paused: true,
                watch_folders: vec![WatchFolderSetting {
                    dir: dir.path().join("watch"),
                    download_dir: Some(dir.path().join("downloads")),
                    start_paused: Some(false),
                    after_add: AfterAdd::Delete,
                }],
                watch_interval_secs: 15,
                notify_download_finished: false,
                warn_suspicious_files: false,
                skip_suspicious_files: false,
                auto_check_updates: false,
                appearance: Appearance::Dark,
                ..AppSettings::default()
            },
            remote_access: RemoteAccessSettings {
                enabled: true,
                port: 9093,
                allow_lan: true,
                username: "remote".into(),
                password: Some(PasswordHash::new("a private password").unwrap()),
                allowed_dirs: vec![dir.path().to_path_buf()],
            },
            implicit_remote_root: None,
            player_path: Some(dir.path().join("player")),
        };
        save(&path, &s).unwrap();
        assert_eq!(load(&path).unwrap(), s);
        assert!(
            !std::fs::read_to_string(&path)
                .unwrap()
                .contains("a private password")
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
            save(&path, &s).unwrap();
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        let download_dir = dir.path().join("downloads");
        let mut partial = serde_json::json!({"start_paused": true, "download_dir": download_dir});
        std::fs::write(&path, partial.to_string()).unwrap();
        let legacy = load(&path).unwrap();
        assert!(legacy.app.start_paused);
        assert_eq!(legacy.app.incomplete_dir, None);
        assert!(!legacy.app.incomplete_dir_enabled);
        assert!(legacy.app.watch_folders.is_empty());
        assert_eq!(legacy.app.watch_interval_secs, 5);
        assert!(legacy.app.notify_download_finished);
        assert!(legacy.app.warn_suspicious_files);
        assert!(legacy.app.skip_suspicious_files);
        assert!(legacy.app.auto_check_updates);
        assert_eq!(legacy.allowed_dirs(), std::slice::from_ref(&download_dir));
        let remote = legacy.remote_access;
        assert!(!remote.enabled);
        assert_eq!(remote.port, 9092);
        assert!(!remote.allow_lan);
        assert_eq!(remote.username, "admin");
        assert!(remote.password.is_none());
        assert!(remote.allowed_dirs.is_empty());
        // Old files without the live settings keep their defaults.
        assert_eq!(load(&path).unwrap().app.queue, QueueSettings::default());
        assert_eq!(
            load(&path).unwrap().app.preallocation,
            Preallocation::Sparse
        );
        let implicit_root = dir.path().join("desktop");
        partial["implicit_remote_root"] = serde_json::json!(implicit_root);
        std::fs::write(&path, partial.to_string()).unwrap();
        let with_root = load(&path).unwrap();
        assert_eq!(with_root.app.download_dir, download_dir);
        assert_eq!(
            with_root.allowed_dirs(),
            std::slice::from_ref(&implicit_root)
        );
        save(&path, &with_root).unwrap();
        assert_eq!(load(&path).unwrap(), with_root);
        // The old auto-sized value migrates to Auto; null and a missing field are Auto.
        let legacy = EngineSettings::legacy_auto_store_buffer_mib();
        std::fs::write(
            &path,
            format!(r#"{{"engine":{{"store_buffer_mib":{legacy}}}}}"#),
        )
        .unwrap();
        assert_eq!(load(&path).unwrap().app.engine.store_buffer_mib, None);
        std::fs::write(
            &path,
            format!(r#"{{"engine":{{"store_buffer_mib":{}}}}}"#, legacy + 1),
        )
        .unwrap();
        assert_eq!(
            load(&path).unwrap().app.engine.store_buffer_mib,
            Some(legacy + 1)
        );
        std::fs::write(&path, r#"{"engine":{"store_buffer_mib":null}}"#).unwrap();
        assert_eq!(load(&path).unwrap().app.engine.store_buffer_mib, None);
        std::fs::write(&path, r#"{"engine":{}}"#).unwrap();
        assert_eq!(load(&path).unwrap().app.engine.store_buffer_mib, None);
        // Thread counts: the auto values of this machine (today's and the old fixed rule)
        // migrate to Auto, other values are kept, null and missing fields are Auto.
        let (now, old) = EngineSettings::auto_and_legacy_thread_counts();
        let write = |json: String| std::fs::write(&path, json).unwrap();
        let counts = |c: [usize; 3]| {
            format!(
                r#"{{"engine":{{"disk_threads":{},"hasher_threads":{},"worker_threads":{}}}}}"#,
                c[0], c[1], c[2]
            )
        };
        let got = || {
            let e = load(&path).unwrap().app.engine;
            (e.disk_threads, e.hasher_threads, e.worker_threads)
        };
        write(counts(now));
        assert_eq!(got(), (None, None, None));
        write(counts(old));
        assert_eq!(got(), (None, None, None));
        // legacy + 1 (a value no auto rule gives on this machine) is kept.
        let keep = |i: usize| (1..).find(|n| *n != now[i] && *n != old[i]).unwrap();
        let (d, h, w) = (keep(0), keep(1), keep(2));
        write(counts([d, h, w]));
        assert_eq!(got(), (Some(d), Some(h), Some(w)));
        write(
            r#"{"engine":{"disk_threads":null,"hasher_threads":null,"worker_threads":null}}"#
                .into(),
        );
        assert_eq!(got(), (None, None, None));
        write(r#"{"engine":{}}"#.into());
        assert_eq!(got(), (None, None, None));
    }

    #[test]
    fn legacy_settings_default_to_empty_label_definitions() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        fs::write(&path, br#"{"start_paused":true}"#).unwrap();
        let settings = load(&path).unwrap();
        assert!(settings.app.start_paused);
        assert!(settings.app.label_definitions.is_empty());
    }

    #[test]
    fn label_definitions_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let mut settings = SavedSettings::default();
        settings.app.label_definitions = vec![
            LabelDefinition {
                name: "TV".into(),
                download_dir: Some(dir.path().join("tv")),
            },
            LabelDefinition {
                name: "Archive".into(),
                download_dir: None,
            },
        ];
        save(&path, &settings).unwrap();
        assert_eq!(load(&path).unwrap(), settings);
        let json: serde_json::Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert_eq!(
            json["label_definitions"][1],
            serde_json::json!({"name": "Archive", "download_dir": null})
        );
    }
}
