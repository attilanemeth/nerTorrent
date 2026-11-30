//! App settings, kept as JSON in the app config directory.

use std::io::Write as _;
use std::path::{Path, PathBuf};

use nt_api::command::Preallocation;
use nt_engine::EngineSettings;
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
#[serde(default)]
pub struct AppSettings {
    pub download_dir: PathBuf,
    pub start_paused: bool,
    pub auto_check_updates: bool,
    pub appearance: Appearance,
    /// How space is reserved for new downloads.
    pub preallocation: Preallocation,
    pub limits: RateLimits,
    pub queue: QueueSettings,
    pub seeding: SeedingDefaults,
    pub engine: EngineSettings,
}

impl AppSettings {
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
            start_paused,
            auto_check_updates,
            appearance,
            preallocation,
            engine,
            limits.download_kib,
            limits.upload_kib,
            queue.active_downloads,
            queue.active_seeds,
            queue.active_checking,
            queue.active_limit,
            seeding.ratio_milli,
            seeding.seed_time_secs,
        );
    }
}

impl Default for AppSettings {
    fn default() -> Self {
        Self {
            download_dir: default_download_dir(),
            start_paused: false,
            auto_check_updates: true,
            appearance: Appearance::System,
            preallocation: Preallocation::Sparse,
            limits: RateLimits::default(),
            queue: QueueSettings::default(),
            seeding: SeedingDefaults::default(),
            engine: EngineSettings::default(),
        }
    }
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
}

impl SavedSettings {
    pub fn allowed_dirs(&self) -> &[PathBuf] {
        if self.remote_access.allowed_dirs.is_empty() {
            std::slice::from_ref(&self.app.download_dir)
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

/// Loads the settings; a missing or unreadable file gives the defaults.
#[must_use]
pub fn load(path: &Path) -> SavedSettings {
    match std::fs::read(path) {
        Ok(bytes) => {
            let mut s: SavedSettings = serde_json::from_slice(&bytes).unwrap_or_else(|e| {
                tracing::warn!(
                    "{}: invalid settings at line {}, column {}; using defaults",
                    path.display(),
                    e.line(),
                    e.column()
                );
                SavedSettings::default()
            });
            // Old versions saved the auto-sized store buffer as an explicit value.
            s.app.engine.migrate_legacy_store_buffer();
            // Same for the thread counts.
            s.app.engine.migrate_legacy_thread_counts();
            s
        }
        Err(_) => SavedSettings::default(),
    }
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
    fn round_trip_and_partial_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cfg/settings.json");
        assert_eq!(load(&path), SavedSettings::default());
        let s = SavedSettings {
            app: AppSettings {
                start_paused: true,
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
        };
        save(&path, &s).unwrap();
        assert_eq!(load(&path), s);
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
        std::fs::write(&path, r#"{"start_paused":true}"#).unwrap();
        assert!(load(&path).app.start_paused);
        assert!(load(&path).app.auto_check_updates);
        let remote = load(&path).remote_access;
        assert!(!remote.enabled);
        assert_eq!(remote.port, 9092);
        assert!(!remote.allow_lan);
        assert_eq!(remote.username, "admin");
        assert!(remote.password.is_none());
        assert!(remote.allowed_dirs.is_empty());
        // Old files without the live settings keep their defaults.
        assert_eq!(load(&path).app.queue, QueueSettings::default());
        assert_eq!(load(&path).app.preallocation, Preallocation::Sparse);
        // The old auto-sized value migrates to Auto; null and a missing field are Auto.
        let legacy = EngineSettings::legacy_auto_store_buffer_mib();
        std::fs::write(
            &path,
            format!(r#"{{"engine":{{"store_buffer_mib":{legacy}}}}}"#),
        )
        .unwrap();
        assert_eq!(load(&path).app.engine.store_buffer_mib, None);
        std::fs::write(
            &path,
            format!(r#"{{"engine":{{"store_buffer_mib":{}}}}}"#, legacy + 1),
        )
        .unwrap();
        assert_eq!(load(&path).app.engine.store_buffer_mib, Some(legacy + 1));
        std::fs::write(&path, r#"{"engine":{"store_buffer_mib":null}}"#).unwrap();
        assert_eq!(load(&path).app.engine.store_buffer_mib, None);
        std::fs::write(&path, r#"{"engine":{}}"#).unwrap();
        assert_eq!(load(&path).app.engine.store_buffer_mib, None);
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
            let e = load(&path).app.engine;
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
        std::fs::write(&path, "garbage").unwrap();
        assert_eq!(load(&path), SavedSettings::default());
    }
}
