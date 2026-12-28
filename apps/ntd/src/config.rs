//! The TOML configuration file: parsing, `~` expansion, validation and the default template.

use std::collections::BTreeSet;
use std::fmt;
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};

use nt_engine::EngineSettings;
use nt_storage::bound::SaveDirectory;
use ntops::watch::{AfterAdd, MAX_FOLDERS, WatchFolder};
use serde::Deserialize;

/// The path Sonarr, Radarr and Transmission remotes use.
pub const DEFAULT_RPC_PATH: &str = "/transmission/rpc";

/// A commented template for `ntd --print-default-config`.
pub const DEFAULT_CONFIG_TEMPLATE: &str = r#"# ntd configuration. Active values below are the defaults.

# torrents.json, resume data and ntd.json live here. Never share it with the desktop app.
# The platform default is shown for Linux; macOS uses ~/Library/Application Support/ntd,
# Windows %APPDATA%\ntd.
state_dir = "~/.local/share/ntd"
# Default save directory for torrent-add without a download-dir. Created if missing.
download_dir = "~/Downloads"
# Optional separate folder for incomplete RPC downloads. Must be inside [web] allowed_dirs.
incomplete_dir = ""
incomplete_dir_enabled = false

[rpc]
enabled = true                    # false returns HTTP 404 on Transmission RPC paths
bind = "127.0.0.1:9091"            # Transmission's default port
path = "/transmission/rpc"         # also served: /transmission/rpc/ and /rpc
username = ""
password = ""                      # or: password_file = "/run/secrets/ntd"
# A non-loopback bind without a password is refused unless this is true.
allow_unauthenticated = false
# Extra Host names accepted when authentication is off (DNS rebinding guard).
host_whitelist = []

[web]
enabled = true                    # serve the web UI and native API on [rpc] bind
# Web and RPC save paths must be inside one of these directories. Empty uses download_dir above.
allowed_dirs = []
secure_cookie = false             # set true behind an HTTPS reverse proxy
session_idle_days = 7

# Uncomment and repeat to watch up to 16 directories for .torrent files.
# [[watch]]
# dir = "~/Torrents/incoming"    # required and outside state_dir
# download_dir = "~/Downloads"   # optional; defaults to the top-level download_dir
# start_paused = true             # optional; defaults to false
# after_add = "rename"            # "rename" (append .added) or "delete"
#
# [watch_options]
# interval_secs = 5               # 1 to 3600 seconds between scans

[update]
check = true                      # contact GitHub for release notifications; NTD_UPDATE_CHECK=0 disables
interval_hours = 24               # 1 to 168 hours between checks

# nt_engine::EngineSettings; every field is optional.
[engine]
# network_interface = "any"      # or { interface = "wg0" } or { address = "10.8.0.2" }
listen_port = 6881
# Ask the router (UPnP IGD, NAT-PMP, PCP) to forward the listen port. Turn it off in Docker
# bridge networks; it is already off while network_interface selects a VPN binding.
enable_portmap = true
tcp_recv_lowat = true             # reduce TCP Piece read wakeups on Linux and Android
announce_to_all_tiers = true      # public torrents announce to every tracker tier
announce_to_all_trackers = false  # one working tracker per selected tier for public torrents
# Allow torrent URL downloads from private or local network addresses.
metainfo_url_allow_local = false
ownership_check_secs = 60          # active path/identity checks; 0 disables periodic checks
"#;

/// A configuration problem. The message says what to change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError(pub String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

fn err<T>(msg: impl Into<String>) -> Result<T, ConfigError> {
    Err(ConfigError(msg.into()))
}

/// The whole configuration file.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// Torrent list, resume data and `ntd.json`.
    pub state_dir: PathBuf,
    /// Default save directory.
    pub download_dir: PathBuf,
    /// Separate directory for incomplete RPC downloads. Empty uses the final directory.
    pub incomplete_dir: PathBuf,
    /// Use the incomplete directory for new RPC adds when configured.
    pub incomplete_dir_enabled: bool,
    /// The RPC server.
    pub rpc: RpcConfig,
    /// Web UI and restrictions shared by remote interfaces.
    pub web: WebConfig,
    /// Operator-configured watch directories.
    pub watch: Vec<WatchFolderConfig>,
    /// Watch folder polling settings.
    pub watch_options: WatchOptions,
    /// Release notifications.
    pub update: UpdateConfig,
    /// Startup settings of the engine.
    pub engine: EngineSettings,
}

/// The `[rpc]` table.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RpcConfig {
    /// Serve the Transmission RPC paths.
    pub enabled: bool,
    /// Listen address.
    pub bind: SocketAddr,
    /// RPC path.
    pub path: String,
    /// Basic auth user name.
    pub username: String,
    /// Basic auth password; empty switches authentication off.
    pub password: String,
    /// Read the password from this file instead (trailing newline removed).
    pub password_file: Option<PathBuf>,
    /// Allow a non-loopback bind without a password.
    pub allow_unauthenticated: bool,
    /// Extra `Host` names accepted when authentication is off.
    pub host_whitelist: Vec<String>,
}

/// The `[web]` table.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WebConfig {
    /// Serve the web UI and native HTTP API.
    pub enabled: bool,
    /// Allowed save roots. An empty list uses the configured `download_dir`.
    pub allowed_dirs: Vec<PathBuf>,
    /// Require HTTPS for the web session cookie.
    pub secure_cookie: bool,
    /// Expire web sessions after this many days without use.
    pub session_idle_days: u32,
}

/// A `[[watch]]` entry. Each directory is required and the other fields override defaults.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WatchFolderConfig {
    dir: PathBuf,
    download_dir: Option<PathBuf>,
    start_paused: Option<bool>,
    #[serde(default, with = "WatchAfterAdd")]
    after_add: AfterAdd,
}

#[derive(Deserialize)]
#[serde(remote = "AfterAdd", rename_all = "snake_case")]
enum WatchAfterAdd {
    Rename,
    Delete,
}

impl From<&WatchFolderConfig> for WatchFolder {
    fn from(config: &WatchFolderConfig) -> Self {
        Self {
            dir: config.dir.clone(),
            download_dir: config.download_dir.clone(),
            start_paused: config.start_paused,
            after_add: config.after_add,
        }
    }
}

/// The `[watch_options]` table.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WatchOptions {
    /// Seconds between watch folder scans.
    pub interval_secs: u64,
}

impl Default for WatchOptions {
    fn default() -> Self {
        Self { interval_secs: 5 }
    }
}

/// The `[update]` table.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct UpdateConfig {
    /// Check GitHub for new releases.
    pub check: bool,
    /// Hours between checks.
    pub interval_hours: u64,
}

impl Default for UpdateConfig {
    fn default() -> Self {
        Self {
            check: true,
            interval_hours: 24,
        }
    }
}

impl UpdateConfig {
    /// Whether to check after applying the `NTD_UPDATE_CHECK` override.
    #[must_use]
    pub fn check_enabled(&self, env: Option<&str>) -> bool {
        self.check
            && !env.is_some_and(|value| {
                ["0", "false", "no", "off"]
                    .iter()
                    .any(|disabled| value.trim().eq_ignore_ascii_case(disabled))
            })
    }
}

impl Default for WebConfig {
    fn default() -> Self {
        let defaults = ntweb::WebConfig::default();
        Self {
            enabled: true,
            allowed_dirs: Vec::new(),
            secure_cookie: defaults.secure_cookie,
            session_idle_days: defaults.session_idle_days,
        }
    }
}

impl Default for RpcConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            bind: SocketAddr::from(([127, 0, 0, 1], 9091)),
            path: DEFAULT_RPC_PATH.to_owned(),
            username: String::new(),
            password: String::new(),
            password_file: None,
            allow_unauthenticated: false,
            host_whitelist: Vec::new(),
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        let home = home_dir();
        Self {
            state_dir: default_state_dir(home.as_deref()),
            download_dir: home
                .as_deref()
                .map_or_else(|| PathBuf::from("Downloads"), |h| h.join("Downloads")),
            incomplete_dir: PathBuf::new(),
            incomplete_dir_enabled: false,
            rpc: RpcConfig::default(),
            web: WebConfig::default(),
            watch: Vec::new(),
            watch_options: WatchOptions::default(),
            update: UpdateConfig::default(),
            engine: EngineSettings::default(),
        }
    }
}

/// The user's home directory from the environment.
#[must_use]
pub fn home_dir() -> Option<PathBuf> {
    std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" })
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

fn env_dir(key: &str) -> Option<PathBuf> {
    std::env::var_os(key)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
}

/// The default `state_dir`: next to, but never the same as, the desktop app's.
#[must_use]
pub fn default_state_dir(home: Option<&Path>) -> PathBuf {
    let base = if cfg!(windows) {
        env_dir("APPDATA")
    } else if cfg!(target_os = "macos") {
        home.map(|h| h.join("Library/Application Support"))
    } else {
        env_dir("XDG_DATA_HOME").or_else(|| home.map(|h| h.join(".local/share")))
    };
    base.map_or_else(|| PathBuf::from("ntd-state"), |b| b.join("ntd"))
}

/// The default config file: `$XDG_CONFIG_HOME/ntd/ntd.toml` on Linux, the platform config
/// directory elsewhere. `None` when there is no home directory.
#[must_use]
pub fn default_config_path(home: Option<&Path>) -> Option<PathBuf> {
    let base = if cfg!(windows) {
        env_dir("APPDATA")
    } else if cfg!(target_os = "macos") {
        home.map(|h| h.join("Library/Application Support"))
    } else {
        env_dir("XDG_CONFIG_HOME").or_else(|| home.map(|h| h.join(".config")))
    };
    base.map(|b| b.join("ntd/ntd.toml"))
}

/// Replaces a leading `~` with the home directory (left alone when there is none, so the
/// absolute-path check reports it).
#[must_use]
pub fn expand_tilde(path: &Path, home: Option<&Path>) -> PathBuf {
    let mut parts = path.components();
    match (parts.next(), home) {
        (Some(std::path::Component::Normal(first)), Some(home)) if first == "~" => {
            home.join(parts.as_path())
        }
        _ => path.to_path_buf(),
    }
}

impl Config {
    /// Parses `text`, expands `~` and reads `password_file`.
    ///
    /// # Errors
    /// Invalid TOML or values, an unreadable password file, or both `password` and
    /// `password_file` set.
    pub fn parse(text: &str, home: Option<&Path>) -> Result<Self, ConfigError> {
        let mut cfg: Self = toml::from_str(text).map_err(|e| ConfigError(e.to_string()))?;
        cfg.state_dir = expand_tilde(&cfg.state_dir, home);
        cfg.download_dir = expand_tilde(&cfg.download_dir, home);
        cfg.incomplete_dir = expand_tilde(&cfg.incomplete_dir, home);
        for dir in &mut cfg.web.allowed_dirs {
            *dir = expand_tilde(dir, home);
        }
        for folder in &mut cfg.watch {
            folder.dir = expand_tilde(&folder.dir, home);
            if let Some(dir) = &mut folder.download_dir {
                *dir = expand_tilde(dir, home);
            }
        }
        if let Some(file) = cfg.rpc.password_file.take() {
            if !cfg.rpc.password.is_empty() {
                return err("rpc.password and rpc.password_file are both set; use one");
            }
            let file = expand_tilde(&file, home);
            let secret = std::fs::read_to_string(&file).map_err(|e| {
                ConfigError(format!(
                    "cannot read rpc.password_file {}: {e}",
                    file.display()
                ))
            })?;
            cfg.rpc.password = secret.trim_end_matches(['\n', '\r']).to_owned();
            cfg.rpc.password_file = Some(file);
        }
        Ok(cfg)
    }

    /// Loads the file at `path`. Defaults apply only when the optional path is absent.
    ///
    /// # Errors
    /// The file cannot be read or parsed, including a dangling config symlink.
    pub fn load(path: &Path, required: bool, home: Option<&Path>) -> Result<Self, ConfigError> {
        let read_error = |e| ConfigError(format!("cannot read {}: {e}", path.display()));
        if !required && optional_config_missing(path).map_err(read_error)? {
            return Self::parse("", home);
        }
        let text = std::fs::read_to_string(path).map_err(read_error)?;
        Self::parse(&text, home).map_err(|e| ConfigError(format!("{}: {e}", path.display())))
    }

    /// Whether Basic authentication is on (a password is set).
    #[must_use]
    pub fn auth_enabled(&self) -> bool {
        !self.rpc.password.is_empty()
    }

    /// Checks the rules from `docs/DAEMON.md` §3. `app_state_dir` is the desktop app's
    /// `nt_engine::default_state_dir()`, which `state_dir` must not be.
    ///
    /// # Errors
    /// The first rule that is broken, with a message that says what to change.
    pub fn validate(&self, app_state_dir: Option<&Path>) -> Result<(), ConfigError> {
        if !(1..=168).contains(&self.update.interval_hours) {
            return err("update.interval_hours must be between 1 and 168");
        }
        if !self.auth_enabled()
            && !self.rpc.bind.ip().is_loopback()
            && !self.rpc.allow_unauthenticated
        {
            return err(format!(
                "rpc.bind {} is not a loopback address and no rpc.password is set; set a \
                 password or set rpc.allow_unauthenticated = true",
                self.rpc.bind
            ));
        }
        if !self.rpc.path.starts_with('/') || self.rpc.path.chars().any(char::is_whitespace) {
            return err(format!(
                "rpc.path must start with '/' and contain no spaces (got {:?})",
                self.rpc.path
            ));
        }
        require_absolute(&self.download_dir, "download_dir")?;
        for dir in &self.web.allowed_dirs {
            if !dir.is_absolute() {
                return err(format!(
                    "web.allowed_dirs entries must be absolute paths (got {}); '~' needs a home directory",
                    dir.display()
                ));
            }
        }
        if !self.incomplete_dir.as_os_str().is_empty() {
            require_absolute(&self.incomplete_dir, "incomplete_dir")?;
            let roots = if self.web.allowed_dirs.is_empty() {
                std::slice::from_ref(&self.download_dir)
            } else {
                &self.web.allowed_dirs
            };
            crate::paths::authorize_path(roots, &self.incomplete_dir)
                .map_err(|e| ConfigError(format!("incomplete_dir {e}")))?;
        }
        require_absolute(&self.state_dir, "state_dir")?;
        if let Some(app) = app_state_dir
            && same_dir(&self.state_dir, app)
        {
            return err(format!(
                "state_dir {} is the desktop app's state directory; ntd needs its own",
                self.state_dir.display()
            ));
        }
        self.validate_watch()
    }

    fn validate_watch(&self) -> Result<(), ConfigError> {
        if !(1..=3600).contains(&self.watch_options.interval_secs) {
            return err("watch_options.interval_secs must be between 1 and 3600");
        }
        if self.watch.len() > MAX_FOLDERS {
            return err(format!(
                "at most {MAX_FOLDERS} [[watch]] entries are allowed"
            ));
        }
        if self.watch.is_empty() {
            return Ok(());
        }

        let state_dir = resolve_watch_path(&self.state_dir, "state_dir")?;
        let mut seen = BTreeSet::new();
        for (index, folder) in self.watch.iter().enumerate() {
            let entry = format!("watch[{}]", index + 1);
            let dir = resolve_watch_path(&folder.dir, &format!("{entry}.dir"))?;
            if let Some(download_dir) = &folder.download_dir {
                require_absolute(download_dir, &format!("{entry}.download_dir"))?;
            }
            if dir.starts_with(&state_dir) {
                return err(format!(
                    "{entry}.dir {} must be outside state_dir {}",
                    folder.dir.display(),
                    self.state_dir.display()
                ));
            }
            if !seen.insert(dir) {
                return err(format!("duplicate {entry}.dir {}", folder.dir.display()));
            }
        }
        Ok(())
    }

    /// Creates `download_dir` and `state_dir` if they are missing, resolving trusted aliases
    /// and syncing every newly created parent before returning.
    ///
    /// # Errors
    /// A directory cannot be resolved, created, or synced.
    pub fn prepare(&self) -> Result<(), ConfigError> {
        for (dir, field) in [
            (&self.download_dir, "download_dir"),
            (&self.state_dir, "state_dir"),
        ] {
            open_trusted_directory(dir, field)?;
        }
        Ok(())
    }
}

/// Opens a caller-trusted local directory through its resolved spelling. Resolving before the
/// bound open accepts a symlinked final parent while retaining the created suffix for the
/// parent-directory barriers.
pub(crate) fn open_trusted_directory(
    path: &Path,
    field: &str,
) -> Result<(PathBuf, SaveDirectory), ConfigError> {
    open_trusted_directory_synced(path, field, SaveDirectory::sync_new_root_parents)
}

fn open_trusted_directory_synced(
    path: &Path,
    field: &str,
    sync_parents: impl FnOnce(&SaveDirectory) -> io::Result<()>,
) -> Result<(PathBuf, SaveDirectory), ConfigError> {
    let absolute =
        std::path::absolute(path.components().collect::<PathBuf>()).map_err(|error| {
            ConfigError(format!(
                "cannot resolve {field} {}: {error}",
                path.display()
            ))
        })?;
    let resolved = resolve_watch_path(&absolute, field)?;
    let directory = SaveDirectory::open(&resolved).map_err(|error| {
        ConfigError(format!(
            "cannot open {field} {}: {error}",
            resolved.display()
        ))
    })?;
    sync_parents(&directory).map_err(|error| {
        ConfigError(format!(
            "cannot sync {field} {}: {error}",
            resolved.display()
        ))
    })?;
    Ok((resolved, directory))
}

fn require_absolute(path: &Path, field: &str) -> Result<(), ConfigError> {
    if path.is_absolute() {
        Ok(())
    } else {
        err(format!(
            "{field} must be an absolute path (got {}); '~' needs a home directory",
            path.display()
        ))
    }
}

fn resolve_watch_path(path: &Path, field: &str) -> Result<PathBuf, ConfigError> {
    require_absolute(path, field)?;
    // Canonicalize aliases even when the last components have yet to be created.
    for prefix in path.ancestors() {
        match prefix.canonicalize() {
            Ok(mut resolved) => {
                let suffix = path.components().skip(prefix.components().count());
                for component in suffix {
                    match component {
                        Component::ParentDir => {
                            resolved.pop();
                        }
                        Component::CurDir => {}
                        _ => resolved.push(component.as_os_str()),
                    }
                }
                return Ok(resolved);
            }
            // A dangling symlink is an entry whose destination could not be resolved.
            Err(error)
                if error.kind() == ErrorKind::NotFound
                    && prefix
                        .symlink_metadata()
                        .is_err_and(|e| e.kind() == ErrorKind::NotFound) => {}
            Err(error) => {
                return err(format!(
                    "cannot resolve {field} {}: {error}",
                    prefix.display()
                ));
            }
        }
    }
    err(format!("cannot resolve {field} {}", path.display()))
}

fn optional_config_missing(path: &Path) -> std::io::Result<bool> {
    // Check entries without following the last component. A dangling link in a parent
    // directory can also make an existing configuration path look absent.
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

fn same_dir(a: &Path, b: &Path) -> bool {
    a == b
        || matches!(
            (std::fs::canonicalize(a), std::fs::canonicalize(b)),
            (Ok(x), Ok(y)) if x == y
        )
}

#[cfg(test)]
mod watch_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn test_home() -> &'static Path {
        Path::new(if cfg!(windows) {
            r"C:\Users\u"
        } else {
            "/home/u"
        })
    }

    fn parse(text: &str) -> Config {
        Config::parse(text, Some(test_home())).expect("parses")
    }

    #[test]
    fn template_parses_and_matches_the_defaults() {
        let cfg = parse(DEFAULT_CONFIG_TEMPLATE);
        assert_eq!(cfg.rpc.bind, RpcConfig::default().bind);
        assert!(cfg.rpc.enabled);
        assert!(cfg.web.enabled);
        assert!(cfg.web.allowed_dirs.is_empty());
        assert!(!cfg.web.secure_cookie);
        assert_eq!(cfg.web.session_idle_days, 7);
        assert!(cfg.watch.is_empty());
        assert_eq!(cfg.watch_options.interval_secs, 5);
        assert!(cfg.update.check);
        assert_eq!(cfg.update.interval_hours, 24);
        assert_eq!(cfg.rpc.path, DEFAULT_RPC_PATH);
        assert_eq!(cfg.download_dir, test_home().join("Downloads"));
        assert!(cfg.incomplete_dir.as_os_str().is_empty());
        assert!(!cfg.incomplete_dir_enabled);
        assert_eq!(cfg.state_dir, test_home().join(".local/share/ntd"));
        assert_eq!(cfg.engine.listen_port, 6881);
        assert!(cfg.engine.tcp_recv_lowat);
        assert!(cfg.engine.announce_to_all_tiers);
        assert!(!cfg.engine.announce_to_all_trackers);
        assert!(!cfg.auth_enabled());
        cfg.validate(None).expect("loopback defaults are valid");
    }

    #[test]
    fn incomplete_dir_is_expanded_and_checked_even_when_disabled() {
        let home = tempfile::tempdir().unwrap();
        let mut cfg =
            Config::parse("incomplete_dir = '~/downloads/staging'", Some(home.path())).unwrap();
        cfg.download_dir = home.path().join("downloads");
        cfg.state_dir = home.path().join("state");
        assert_eq!(cfg.incomplete_dir, cfg.download_dir.join("staging"));
        cfg.validate(None).unwrap();

        cfg.incomplete_dir = home.path().join("staging");
        assert!(
            cfg.validate(None)
                .unwrap_err()
                .0
                .contains("outside [web] allowed_dirs")
        );
        cfg.web.allowed_dirs = vec![home.path().to_path_buf()];
        cfg.validate(None).unwrap();

        cfg.incomplete_dir = PathBuf::from("relative");
        assert!(
            cfg.validate(None)
                .unwrap_err()
                .0
                .contains("incomplete_dir must be an absolute path")
        );
    }

    #[test]
    fn debian_config_uses_service_paths_and_loopback_rpc() {
        let cfg = parse(include_str!("../packaging/ntd.toml"));
        assert_eq!(cfg.state_dir, Path::new("/var/lib/ntd"));
        assert_eq!(cfg.download_dir, Path::new("/var/lib/ntd/downloads"));
        assert_eq!(cfg.rpc.bind, SocketAddr::from(([127, 0, 0, 1], 9091)));
        assert!(cfg.rpc.enabled);
        // The packaged paths are absolute on Unix, where the service runs.
        #[cfg(unix)]
        cfg.validate(None).expect("Debian defaults are valid");
    }

    #[test]
    fn empty_file_is_all_defaults() {
        let cfg = parse("");
        assert_eq!(cfg.rpc.bind.port(), 9091);
        assert!(cfg.rpc.enabled);
        assert!(cfg.web.allowed_dirs.is_empty());
        assert!(cfg.rpc.host_whitelist.is_empty());
        assert!(cfg.watch.is_empty());
        assert_eq!(cfg.watch_options.interval_secs, 5);
        assert!(cfg.update.check);
        assert_eq!(cfg.update.interval_hours, 24);
    }

    #[test]
    fn unknown_keys_are_rejected() {
        assert!(Config::parse("bogus = 1", None).is_err());
        assert!(Config::parse("[rpc]\nbogus = 1", None).is_err());
        assert!(Config::parse("[web]\nbogus = 1", None).is_err());
        assert!(Config::parse("[update]\nbogus = 1", None).is_err());
    }

    #[test]
    fn update_interval_is_validated_even_when_disabled() {
        for hours in [0, 1, 24, 168, 169] {
            let cfg = parse(&format!(
                "[update]\ncheck = false\ninterval_hours = {hours}"
            ));
            assert!(!cfg.update.check);
            assert_eq!(cfg.update.interval_hours, hours);
            if (1..=168).contains(&hours) {
                cfg.validate(None).expect("valid interval");
            } else {
                let error = cfg.validate(None).expect_err("invalid interval");
                assert!(error.0.contains("update.interval_hours"));
            }
        }
        assert!(Config::parse("[update]\ninterval_hours = -1", None).is_err());
    }

    #[test]
    fn environment_can_only_disable_update_checks() {
        let defaults = parse("").update;
        for value in ["0", "false", "no", "off", " FALSE "] {
            assert!(!defaults.check_enabled(Some(value)), "{value}");
        }
        assert!(defaults.check_enabled(None));
        assert!(defaults.check_enabled(Some("other")));
        assert!(
            !parse("[update]\ncheck = false")
                .update
                .check_enabled(Some("true"))
        );
    }

    #[test]
    fn web_allowed_dirs_support_tilde_and_require_absolute_paths() {
        let home = std::env::temp_dir();
        let mut cfg = Config::parse(
            "[rpc]\nenabled = false\n[web]\nallowed_dirs = [\"~/media\"]",
            Some(&home),
        )
        .expect("config parses");
        cfg.download_dir = home.join("downloads");
        cfg.state_dir = home.join("state");
        assert!(!cfg.rpc.enabled);
        assert_eq!(cfg.web.allowed_dirs, [home.join("media")]);
        cfg.validate(None).expect("absolute paths");

        cfg.web.allowed_dirs.push(PathBuf::from("relative"));
        let error = cfg.validate(None).expect_err("relative paths are invalid");
        assert!(error.0.contains("web.allowed_dirs"));
    }

    #[test]
    fn parses_torrent_network_binding() {
        use nt_engine::NetworkInterface;
        for (value, expected) in [
            (r#""any""#, NetworkInterface::Any),
            (
                r#"{ interface = "wg0" }"#,
                NetworkInterface::Interface("wg0".into()),
            ),
            (
                r#"{ address = "10.8.0.2" }"#,
                NetworkInterface::Address("10.8.0.2".parse().unwrap()),
            ),
        ] {
            let config = parse(&format!("[engine]\nnetwork_interface = {value}"));
            assert_eq!(config.engine.network_interface, expected);
        }
    }

    #[test]
    fn tilde_expansion() {
        let home = Some(Path::new("/home/u"));
        assert_eq!(
            expand_tilde(Path::new("~/a/b"), home),
            Path::new("/home/u/a/b")
        );
        assert_eq!(expand_tilde(Path::new("~"), home), Path::new("/home/u"));
        assert_eq!(expand_tilde(Path::new("/x/~/y"), home), Path::new("/x/~/y"));
        assert_eq!(expand_tilde(Path::new("~x/y"), home), Path::new("~x/y"));
        assert_eq!(expand_tilde(Path::new("~/a"), None), Path::new("~/a"));
    }

    #[test]
    fn non_loopback_needs_a_password_or_the_opt_out() {
        let mut cfg = parse("[rpc]\nbind = \"0.0.0.0:9091\"");
        let msg = cfg.validate(None).unwrap_err().0;
        assert!(msg.contains("allow_unauthenticated"), "{msg}");
        cfg.rpc.allow_unauthenticated = true;
        cfg.validate(None).expect("opt-out accepted");
        cfg.rpc.allow_unauthenticated = false;
        cfg.rpc.password = "secret".into();
        cfg.validate(None).expect("password accepted");
        let v6 = parse("[rpc]\nbind = \"[::1]:9091\"");
        v6.validate(None).expect("IPv6 loopback is loopback");
    }

    #[test]
    fn directories_must_be_absolute() {
        let mut cfg = parse("");
        cfg.download_dir = PathBuf::from("Downloads");
        assert!(cfg.validate(None).unwrap_err().0.contains("download_dir"));
        let mut cfg = parse("");
        cfg.state_dir = PathBuf::from("state");
        assert!(cfg.validate(None).unwrap_err().0.contains("state_dir"));
        // Without a home directory a `~` path stays relative and is reported.
        let cfg = Config::parse("download_dir = \"~/d\"", None).unwrap();
        assert!(cfg.validate(None).is_err());
    }

    #[test]
    fn state_dir_must_not_be_the_desktop_apps() {
        let cfg = parse("state_dir = \"~/nertorrent\"");
        let err = cfg
            .validate(Some(&test_home().join("nertorrent")))
            .unwrap_err();
        assert!(err.0.contains("desktop app"), "{err}");
        cfg.validate(Some(&test_home().join("other")))
            .expect("different");
    }

    #[test]
    fn state_dir_equality_follows_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real");
        std::fs::create_dir(&real).unwrap();
        #[cfg(unix)]
        {
            let link = dir.path().join("link");
            std::os::unix::fs::symlink(&real, &link).unwrap();
            assert!(same_dir(&real, &link));
        }
        assert!(!same_dir(&real, &dir.path().join("none")));
    }

    #[test]
    fn rpc_path_must_be_a_path() {
        let mut cfg = parse("");
        cfg.rpc.path = "rpc".into();
        assert!(cfg.validate(None).is_err());
        cfg.rpc.path = "/a b".into();
        assert!(cfg.validate(None).is_err());
    }

    #[test]
    fn password_file_is_read_and_trimmed() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("pw");
        std::fs::write(&file, "hunter2\n").unwrap();
        let text = format!("[rpc]\npassword_file = {:?}", file.to_str().unwrap());
        let cfg = Config::parse(&text, None).unwrap();
        assert_eq!(cfg.rpc.password, "hunter2");
        assert!(cfg.auth_enabled());

        let both = format!(
            "[rpc]\npassword = \"x\"\npassword_file = {:?}",
            file.to_str().unwrap()
        );
        assert!(Config::parse(&both, None).is_err());
        let missing = format!(
            "[rpc]\npassword_file = {:?}",
            dir.path().join("none").to_str().unwrap()
        );
        assert!(Config::parse(&missing, None).is_err());
    }

    #[test]
    fn missing_file_defaults_unless_required() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("none.toml");
        assert!(Config::load(&path, false, None).is_ok());
        assert!(Config::load(&path, true, None).is_err());
        assert!(Config::load(&dir.path().join("missing/ntd.toml"), false, None).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn optional_config_symlink_must_be_readable() {
        use std::{fs, os::unix::fs::symlink};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ntd.toml");
        let target = dir.path().join("target.toml");
        symlink("target.toml", &path).unwrap();
        let error = Config::load(&path, false, None).expect_err("dangling link");
        assert!(
            error
                .to_string()
                .contains(&format!("cannot read {}", path.display()))
        );

        // A readable target works. A directory cannot be read as a config file.
        fs::write(
            &target,
            "[engine]\nnetwork_interface = { interface = \"wg0\" }",
        )
        .unwrap();
        let config = Config::load(&path, false, None).unwrap();
        assert_eq!(
            config.engine.network_interface,
            nt_engine::NetworkInterface::Interface("wg0".into())
        );
        fs::remove_file(&target).unwrap();
        fs::create_dir(&target).unwrap();
        assert!(Config::load(&path, false, None).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn optional_config_path_rejects_a_dangling_parent_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let alias = dir.path().join("config");
        std::os::unix::fs::symlink("missing", &alias).unwrap();
        assert!(Config::load(&alias.join("ntd/ntd.toml"), false, None).is_err());

        std::fs::create_dir(dir.path().join("missing")).unwrap();
        assert!(Config::load(&alias.join("ntd/ntd.toml"), false, None).is_ok());
    }

    #[test]
    fn prepare_creates_the_directories() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = parse("");
        cfg.download_dir = dir.path().join("a/dl");
        cfg.state_dir = dir.path().join("b/state");
        cfg.prepare().unwrap();
        assert!(cfg.download_dir.is_dir() && cfg.state_dir.is_dir());
    }

    #[test]
    fn trusted_directory_creation_propagates_parent_sync_failure() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing/child");
        let mut calls = 0;
        let result = open_trusted_directory_synced(&missing, "state_dir", |_| {
            calls += 1;
            Err(io::Error::other("injected parent sync failure"))
        });
        assert!(
            result
                .unwrap_err()
                .0
                .contains("injected parent sync failure")
        );
        assert_eq!(calls, 1);
    }

    #[cfg(unix)]
    #[test]
    fn prepare_resolves_trusted_aliases_before_creating_directories() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real");
        std::fs::create_dir(&real).unwrap();
        let alias = dir.path().join("alias");
        std::os::unix::fs::symlink(&real, &alias).unwrap();
        let mut cfg = parse("");
        cfg.download_dir = alias.join("a/dl");
        cfg.state_dir = alias.join("b/state");

        cfg.prepare().unwrap();

        assert!(real.join("a/dl").is_dir());
        assert!(real.join("b/state").is_dir());
        assert!(alias.symlink_metadata().unwrap().file_type().is_symlink());
    }

    #[test]
    fn port_mapping_option_defaults_on_and_can_be_turned_off() {
        assert!(parse("").engine.enable_portmap);
        assert!(parse("[engine]\nlisten_port = 6881").engine.enable_portmap);
        assert!(
            parse("[engine]\nenable_portmap = true")
                .engine
                .enable_portmap
        );
        assert!(
            !parse("[engine]\nenable_portmap = false")
                .engine
                .enable_portmap
        );
        assert!(parse(DEFAULT_CONFIG_TEMPLATE).engine.enable_portmap);
    }

    #[test]
    fn template_line_matches_the_docker_entrypoint_rewrite() {
        // release/public/.github/docker/entrypoint.sh switches port mapping off in the image by
        // rewriting a line of this template in the [engine] table (`^enable_portmap[ \t]*=`) and
        // fails when it finds none. Keep exactly one such line, in that table.
        let mut section = "";
        let mut found = Vec::new();
        for line in DEFAULT_CONFIG_TEMPLATE.lines() {
            if line.starts_with('[') {
                section = line;
            }
            if line.starts_with("enable_portmap") {
                found.push((section, line));
            }
        }
        assert_eq!(found, [("[engine]", "enable_portmap = true")]);
    }

    #[test]
    fn engine_table_overrides_settings() {
        let cfg = parse(
            "[engine]\nlisten_port = 51413\nenable_dht = false\ntcp_recv_lowat = false\n\
             announce_to_all_tiers = false\nannounce_to_all_trackers = true",
        );
        assert_eq!(cfg.engine.listen_port, 51413);
        assert!(!cfg.engine.enable_dht);
        assert!(!cfg.engine.tcp_recv_lowat);
        assert!(!cfg.engine.announce_to_all_tiers);
        assert!(cfg.engine.announce_to_all_trackers);
    }
}
