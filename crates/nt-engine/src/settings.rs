//! Engine settings: the subset of `SessionConfig` a GUI exposes.
//!
//! [`EngineSettings`] provides startup settings to [`Engine::start`](crate::Engine::start).
//! Rate limits, queue slots, default seeding goals and the public tracker announce policy
//! can be changed live with
//! [`Command::SetLimits`](nt_api::command::Command::SetLimits) and
//! [`Command::SetSessionSettings`](nt_api::command::Command::SetSessionSettings).
//! Other engine settings take effect the next time the engine starts.
//!
//! The struct is serde-friendly with `#[serde(default)]`, so a UI can store it as JSON and
//! older files keep loading when fields are added.

use nt_api::command::Limits;
use serde::{Deserialize, Serialize};

pub use nt_session::NetworkInterface;

/// Message stream encryption policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Encryption {
    /// Plaintext connections only.
    Disabled,
    /// Accept and try both encrypted and plaintext connections.
    #[default]
    Enabled,
    /// Encrypted connections only.
    Required,
}

/// uTP policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Utp {
    /// TCP only.
    Disabled,
    /// Use both TCP and uTP.
    #[default]
    Enabled,
    /// Try uTP first for outgoing connections.
    Prefer,
}

/// Proxy type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxyKind {
    /// No proxy.
    #[default]
    None,
    /// SOCKS5 (RFC 1928), with optional username and password.
    Socks5,
    /// HTTP `CONNECT` proxy.
    Http,
}

/// SOCKS5 / HTTP CONNECT proxy for peers, HTTP(S) trackers and web seeds.
///
/// The password is stored in clear in the settings file (no keychain yet; see DECISIONS.md),
/// so keep that file private. `Debug` redacts both credentials.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ProxySettings {
    /// Proxy protocol; [`ProxyKind::None`] turns the proxy off.
    pub kind: ProxyKind,
    /// Proxy host name or IP address.
    pub host: String,
    /// Proxy port.
    pub port: u16,
    /// Username, if the proxy needs authentication.
    pub username: Option<String>,
    /// Password, if the proxy needs authentication.
    pub password: Option<String>,
    /// Outgoing peer connections go through the proxy.
    pub peers: bool,
    /// HTTP(S) tracker requests go through the proxy.
    pub trackers: bool,
    /// Web seed requests go through the proxy.
    pub web_seeds: bool,
    /// Leak nothing: no listener, uTP, DHT, LSD, port mapping or UDP trackers; everything
    /// else goes through the proxy.
    pub force_proxy: bool,
}

impl Default for ProxySettings {
    fn default() -> Self {
        Self {
            kind: ProxyKind::None,
            host: String::new(),
            port: 0,
            username: None,
            password: None,
            peers: true,
            trackers: true,
            web_seeds: true,
            force_proxy: false,
        }
    }
}

impl std::fmt::Debug for ProxySettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redact = |v: &Option<String>| v.as_ref().map(|_| "<redacted>");
        f.debug_struct("ProxySettings")
            .field("kind", &self.kind)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("username", &redact(&self.username))
            .field("password", &redact(&self.password))
            .field("peers", &self.peers)
            .field("trackers", &self.trackers)
            .field("web_seeds", &self.web_seeds)
            .field("force_proxy", &self.force_proxy)
            .finish()
    }
}

/// Engine settings. All of them are read once, when the engine starts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct EngineSettings {
    /// TCP and UDP listen port; 0 picks a random one.
    pub listen_port: u16,
    /// Restrict torrent traffic to a local interface or IP on Linux and macOS.
    ///
    /// Use [`NetworkInterface::is_supported`] to check platform support. Startup rejects
    /// restricted modes on unsupported platforms, including Windows.
    /// The selection is read at startup. The running engine automatically stops and
    /// resumes networking as the selected interface or address disappears and returns.
    pub network_interface: NetworkInterface,
    /// Ask the router (PCP, NAT-PMP, UPnP) to forward the listen port.
    pub enable_portmap: bool,
    /// Maximum peer connections per torrent.
    pub max_peers_per_torrent: usize,
    /// New outgoing connection attempts per torrent per second.
    pub connects_per_second: usize,
    /// Regular upload slots per torrent (plus one optimistic slot under load).
    pub upload_slots: usize,
    /// Global upload and download limits in bytes per second, applied before any torrent
    /// is restored. Each direction defaults to unlimited (`None`); `Some(0)` stops it.
    /// Send [`Command::SetLimits`](nt_api::command::Command::SetLimits) with global scope
    /// to change the limits after startup.
    pub initial_global_limits: Limits,
    /// Message stream encryption policy.
    pub encryption: Encryption,
    /// Reduce TCP wakeups while receiving Piece bodies on Linux and Android (default on).
    pub tcp_recv_lowat: bool,
    /// uTP policy.
    pub utp: Utp,
    /// Use the Mainline DHT (BEP 5) for non-private torrents.
    pub enable_dht: bool,
    /// Exchange peers with other clients (BEP 11); never for private torrents.
    pub enable_pex: bool,
    /// Local Service Discovery (BEP 14) on the LAN.
    pub enable_lsd: bool,
    /// IP blocklist file (eMule `.dat`, PeerGuardian, CIDR); read when the engine starts.
    pub ip_filter_path: Option<std::path::PathBuf>,
    /// Contact trackers.
    pub enable_trackers: bool,
    /// Announce to every tracker tier for public torrents. Defaults to true.
    /// Can be changed live with [`Command::SetSessionSettings`](nt_api::command::Command::SetSessionSettings).
    pub announce_to_all_tiers: bool,
    /// Announce to every tracker in each selected tier for public torrents. Defaults to false.
    /// Can be changed live with [`Command::SetSessionSettings`](nt_api::command::Command::SetSessionSettings).
    pub announce_to_all_trackers: bool,
    /// Keep resume data and the DHT routing table in the state directory.
    pub keep_resume_data: bool,
    /// Store buffer in MiB; `None` (Auto) uses the machine-scaled default,
    /// `clamp(RAM/128, 64 MiB, 128 MiB)`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_buffer_mib: Option<u64>,
    /// Written MiB per torrent after which the data is flushed to disk mid-download
    /// (0: flush only at checkpoints and on completion). Ignored on HFS+, exFAT and FAT.
    pub sync_threshold_mib: u64,
    /// How often a torrent whose progress changed writes its resume record, in seconds.
    pub checkpoint_secs: u64,
    /// Minimum interval between background ownership-structure checks of an active
    /// torrent, in seconds. Defaults to 60; 0 disables periodic checks.
    ///
    /// Checks inspect paths and file identities, not payload contents. Work is
    /// staggered and bounded, so a busy or slow filesystem can delay a check.
    /// External changes to managed payload paths while the engine runs are unsupported.
    pub ownership_check_secs: u64,
    /// Disk threads; `None` (Auto) is `clamp(cores/4, 4, 8)`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_threads: Option<usize>,
    /// Hasher threads; `None` (Auto) is `clamp(cores/2, 2, 16)`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hasher_threads: Option<usize>,
    /// Tokio worker threads; `None` (Auto) is `clamp(cores/4, 4, 16)`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_threads: Option<usize>,
    /// Maximum retained engine alerts; the oldest is dropped (and counted) when full.
    /// Clamped to 1..=100000, so 0 means 1.
    pub alert_capacity: usize,
    /// Largest accepted magnet metadata, in KiB.
    pub max_metadata_kib: u32,
    /// Torrents that download at once; the rest wait in the queue. 0 = unlimited.
    pub active_downloads: usize,
    /// Torrents that seed at once; the rest wait in the queue. 0 = unlimited.
    pub active_seeds: usize,
    /// Torrents that check their files at once. Defaults to 0 (unlimited);
    /// disk and hasher pools still bound execution.
    pub active_checking: usize,
    /// Pause a torrent when it has uploaded this percentage of what it downloaded (150 =
    /// ratio 1.5). A torrent found complete counts its size as downloaded. `None`: never.
    pub share_ratio_limit_percent: Option<u32>,
    /// Pause a torrent after it has seeded this many minutes. `None`: never.
    pub seed_time_limit_mins: Option<u64>,
    /// Proxy for peers, trackers and web seeds.
    pub proxy: ProxySettings,
    /// Allow HTTP(S) metainfo fetches to reach private, loopback and link-local addresses.
    /// Defaults to false. Enable only when the caller can trust those destinations.
    pub metainfo_url_allow_local: bool,
    /// Create the BEP 47 symlinks of multi-file torrents once their payload is complete
    /// (off by default: links stay virtual). Only links the engine created are ever
    /// removed again, with the torrent's files.
    pub create_symlinks: bool,
}

impl Default for EngineSettings {
    fn default() -> Self {
        let d = nt_session::SessionConfig::default();
        Self {
            listen_port: 6881,
            network_interface: NetworkInterface::Any,
            enable_portmap: d.enable_portmap,
            max_peers_per_torrent: d.max_peers_per_torrent,
            connects_per_second: d.connects_per_second,
            upload_slots: d.upload_slots,
            initial_global_limits: Limits::default(),
            encryption: Encryption::Enabled,
            tcp_recv_lowat: d.tcp_recv_lowat,
            utp: Utp::Enabled,
            enable_dht: d.enable_dht,
            enable_pex: d.enable_pex,
            enable_lsd: d.enable_lsd,
            ip_filter_path: None,
            enable_trackers: d.enable_trackers,
            announce_to_all_tiers: d.announce_to_all_tiers,
            announce_to_all_trackers: d.announce_to_all_trackers,
            keep_resume_data: true,
            store_buffer_mib: None,
            sync_threshold_mib: d.sync_threshold_bytes / (1024 * 1024),
            checkpoint_secs: d.checkpoint_interval.as_secs(),
            ownership_check_secs: 60,
            disk_threads: None,
            hasher_threads: None,
            worker_threads: None,
            alert_capacity: nt_api::alert::DEFAULT_ALERT_CAPACITY,
            max_metadata_kib: d.max_metadata_size / 1024,
            active_downloads: d.queue.active_downloads,
            active_seeds: d.queue.active_seeds,
            active_checking: 0,
            share_ratio_limit_percent: None,
            seed_time_limit_mins: None,
            proxy: ProxySettings::default(),
            metainfo_url_allow_local: d.metainfo_url_allow_local,
            create_symlinks: false,
        }
    }
}

/// Largest alert queue we keep.
const MAX_ALERT_CAPACITY: usize = 100_000;

fn unlimited_if_zero(n: usize) -> usize {
    if n == 0 { usize::MAX } else { n }
}

/// The store buffer the pre-2026-11-26 auto rule, `clamp(RAM/128, 64 MiB, 1 GiB)`, gave for
/// `ram` bytes, in MiB (64 if the RAM size is unknown).
fn legacy_auto_store_buffer_mib(ram: Option<u64>) -> u64 {
    ram.map_or(64, |r| (r / 128 / (1024 * 1024)).clamp(64, 1024))
}

impl EngineSettings {
    /// Turns a store buffer that equals what the old auto rule produced on a machine with
    /// `ram` bytes into Auto. Older versions saved the auto-sized value as if the user had
    /// chosen it, which would freeze the old, larger default. A value the user changed to
    /// something else is kept; one that happens to equal the old auto value cannot be told
    /// apart and becomes Auto.
    pub fn migrate_legacy_store_buffer_for(&mut self, ram: Option<u64>) {
        if self.store_buffer_mib == Some(legacy_auto_store_buffer_mib(ram)) {
            self.store_buffer_mib = None;
        }
    }

    /// The store buffer in MiB the old auto rule gave on this machine.
    #[must_use]
    pub fn legacy_auto_store_buffer_mib() -> u64 {
        legacy_auto_store_buffer_mib(nt_session::Tuning::machine().ram_bytes)
    }

    /// [`Self::migrate_legacy_store_buffer_for`] with this machine's memory.
    pub fn migrate_legacy_store_buffer(&mut self) {
        self.migrate_legacy_store_buffer_for(nt_session::Tuning::machine().ram_bytes);
    }

    /// Turns thread counts that equal what an auto rule gave on a machine with `cores` logical
    /// cores into Auto. Older versions saved the auto-sized counts as if the user had chosen
    /// them. Two rules count: today's (`nt_session::Tuning`: workers `clamp(cores/4, 4, 16)`,
    /// hashers `clamp(cores/2, 2, 16)`, disk `clamp(cores/4, 4, 8)`) and the fixed one before
    /// DECISIONS 2026-11-25 (workers `min(cores, 4)`, hashers 2, disk 4). A value the user
    /// changed to something else is kept; one that happens to equal an auto value cannot be
    /// told apart and becomes Auto.
    pub fn migrate_legacy_thread_counts_for(&mut self, cores: usize) {
        let cores = cores.max(1);
        let now = nt_session::Tuning::for_machine(cores, None, None);
        let auto = |v: &mut Option<usize>, today: usize, old: usize| {
            if matches!(*v, Some(n) if n == today || n == old) {
                *v = None;
            }
        };
        auto(&mut self.disk_threads, now.disk_threads, 4);
        auto(&mut self.hasher_threads, now.hasher_threads, 2);
        auto(&mut self.worker_threads, now.worker_threads, cores.min(4));
    }

    /// The auto thread counts `(disk, hasher, worker)` and the fixed pre-2026-11-25 ones, for
    /// this machine; tests of the load path use them.
    #[must_use]
    pub fn auto_and_legacy_thread_counts() -> ([usize; 3], [usize; 3]) {
        let cores = nt_session::Tuning::machine().cores;
        let t = nt_session::Tuning::for_machine(cores, None, None);
        (
            [t.disk_threads, t.hasher_threads, t.worker_threads],
            [4, 2, cores.min(4)],
        )
    }

    /// [`Self::migrate_legacy_thread_counts_for`] with this machine's core count.
    pub fn migrate_legacy_thread_counts(&mut self) {
        self.migrate_legacy_thread_counts_for(nt_session::Tuning::machine().cores);
    }

    /// The alert queue capacity with out-of-range values clamped to 1..=100000.
    pub(crate) fn alert_capacity(&self) -> usize {
        self.alert_capacity.clamp(1, MAX_ALERT_CAPACITY)
    }

    /// Builds the session configuration. Out-of-range values are clamped.
    pub(crate) fn session_config(
        &self,
        state_dir: Option<std::path::PathBuf>,
    ) -> nt_session::SessionConfig {
        use nt_session::{EncryptionPolicy, SessionConfig, UtpPolicy};
        let d = SessionConfig::default();
        SessionConfig {
            listen_addr: Some(std::net::SocketAddr::from(([0, 0, 0, 0], self.listen_port))),
            network_interface: self.network_interface.clone(),
            enable_portmap: self.enable_portmap,
            max_peers_per_torrent: self.max_peers_per_torrent.clamp(1, 5000),
            connects_per_second: self.connects_per_second.clamp(1, 1000),
            upload_slots: self.upload_slots.clamp(1, 100),
            upload_limit: self.initial_global_limits.upload,
            download_limit: self.initial_global_limits.download,
            encryption: match self.encryption {
                Encryption::Disabled => EncryptionPolicy::Disabled,
                Encryption::Enabled => EncryptionPolicy::Enabled,
                Encryption::Required => EncryptionPolicy::Required,
            },
            tcp_recv_lowat: self.tcp_recv_lowat,
            utp: match self.utp {
                Utp::Disabled => UtpPolicy::Disabled,
                Utp::Enabled => UtpPolicy::Enabled,
                Utp::Prefer => UtpPolicy::Prefer,
            },
            enable_dht: self.enable_dht,
            enable_pex: self.enable_pex,
            enable_lsd: self.enable_lsd,
            ip_filter_path: self.ip_filter_path.clone(),
            enable_trackers: self.enable_trackers,
            announce_to_all_tiers: self.announce_to_all_tiers,
            announce_to_all_trackers: self.announce_to_all_trackers,
            state_dir: if self.keep_resume_data {
                state_dir
            } else {
                None
            },
            store_buffer_bytes: self.store_buffer_mib.map_or(d.store_buffer_bytes, |m| {
                (m.clamp(1, 4095) as usize) * 1024 * 1024
            }),
            sync_threshold_bytes: self.sync_threshold_mib.saturating_mul(1024 * 1024),
            checkpoint_interval: std::time::Duration::from_secs(self.checkpoint_secs.max(1)),
            disk_threads: self.disk_threads.map_or(d.disk_threads, |n| n.clamp(1, 64)),
            hasher_threads: self
                .hasher_threads
                .map_or(d.hasher_threads, |n| n.clamp(1, 64)),
            max_metadata_size: self
                .max_metadata_kib
                .clamp(16, 64 * 1024)
                .saturating_mul(1024),
            metainfo_url_allow_local: self.metainfo_url_allow_local,
            queue: nt_session::queue::QueueConfig {
                active_downloads: unlimited_if_zero(self.active_downloads),
                active_seeds: unlimited_if_zero(self.active_seeds),
                active_checking: unlimited_if_zero(self.active_checking),
                ..d.queue
            },
            share_ratio_limit: self.share_ratio_limit_percent.map(|p| f64::from(p) / 100.0),
            seed_time_limit: self
                .seed_time_limit_mins
                .map(|m| std::time::Duration::from_secs(m.saturating_mul(60))),
            proxy: nt_session::ProxyConfig {
                kind: match self.proxy.kind {
                    ProxyKind::None => nt_session::ProxyKind::None,
                    ProxyKind::Socks5 => nt_session::ProxyKind::Socks5,
                    ProxyKind::Http => nt_session::ProxyKind::Http,
                },
                host: self.proxy.host.clone(),
                port: self.proxy.port,
                username: self.proxy.username.clone(),
                password: self.proxy.password.clone(),
                peers: self.proxy.peers,
                trackers: self.proxy.trackers,
                web_seeds: self.proxy.web_seeds,
                force_proxy: self.proxy.force_proxy,
            },
            symlinks: if self.create_symlinks {
                nt_session::SymlinkPolicy::Create
            } else {
                nt_session::SymlinkPolicy::Skip
            },
            ..d
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verification_defaults_do_not_cap_ready_torrents_and_preserve_explicit_limits() {
        let legacy: EngineSettings = serde_json::from_str(r#"{"listen_port":7000}"#).unwrap();
        let queue = legacy.session_config(None).queue;
        assert_eq!((queue.active_downloads, queue.active_seeds), (3, 5));
        assert_eq!(queue.active_checking, usize::MAX);
        for (limit, expected) in [(0, usize::MAX), (1, 1), (6, 6)] {
            let settings: EngineSettings =
                serde_json::from_value(serde_json::json!({"active_checking": limit})).unwrap();
            let saved = serde_json::to_string(&settings).unwrap();
            let restored: EngineSettings = serde_json::from_str(&saved).unwrap();
            assert_eq!(
                restored.session_config(None).queue.active_checking,
                expected
            );
        }
    }

    #[test]
    fn metainfo_url_local_destinations_require_opt_in() {
        let legacy: EngineSettings = serde_json::from_str(r#"{"listen_port":7000}"#).unwrap();
        assert!(!legacy.session_config(None).metainfo_url_allow_local);

        let opted_in: EngineSettings =
            serde_json::from_str(r#"{"metainfo_url_allow_local":true}"#).unwrap();
        assert!(opted_in.session_config(None).metainfo_url_allow_local);
    }

    #[test]
    fn public_tracker_announce_defaults_and_explicit_values_round_trip() {
        let legacy: EngineSettings = serde_json::from_str(r#"{"listen_port":7000}"#).unwrap();
        let config = legacy.session_config(None);
        assert!(config.announce_to_all_tiers);
        assert!(!config.announce_to_all_trackers);

        let edited = EngineSettings {
            announce_to_all_tiers: false,
            announce_to_all_trackers: true,
            ..legacy
        };
        let saved = serde_json::to_string(&edited).unwrap();
        let loaded: EngineSettings = serde_json::from_str(&saved).unwrap();
        assert_eq!(loaded, edited);
        let config = loaded.session_config(None);
        assert!(!config.announce_to_all_tiers);
        assert!(config.announce_to_all_trackers);
    }

    #[test]
    fn tcp_recv_lowat_defaults_on_and_preserves_opt_out() {
        let old: EngineSettings = serde_json::from_str(r#"{"listen_port":7000}"#).unwrap();
        assert!(old.session_config(None).tcp_recv_lowat);

        let disabled: EngineSettings = serde_json::from_str(r#"{"tcp_recv_lowat":false}"#).unwrap();
        assert!(!disabled.session_config(None).tcp_recv_lowat);
    }

    #[test]
    fn proxy_settings_map_and_redact() {
        let s = EngineSettings {
            proxy: ProxySettings {
                kind: ProxyKind::Socks5,
                host: "10.0.0.1".into(),
                port: 1080,
                username: Some("bob-user".into()),
                password: Some("hunter2-pass".into()),
                force_proxy: true,
                ..ProxySettings::default()
            },
            ..EngineSettings::default()
        };
        let c = s.session_config(None);
        assert_eq!(c.proxy.kind, nt_session::ProxyKind::Socks5);
        assert_eq!(c.proxy.port, 1080);
        assert!(c.proxy.force_proxy && c.proxy.peers);
        let shown = format!("{s:?} {c:?}");
        assert!(
            !shown.contains("bob-user") && !shown.contains("hunter2-pass"),
            "{shown}"
        );
        // An old settings file without the key keeps the defaults.
        let old: EngineSettings =
            serde_json::from_str(r#"{"listen_port":7000}"#).unwrap_or_default();
        assert_eq!(old.proxy, ProxySettings::default());
    }

    #[test]
    fn store_buffer_is_auto_unless_set_and_old_auto_values_migrate() {
        const GIB: u64 = 1024 * 1024 * 1024;
        let d = nt_session::SessionConfig::default();
        let auto = EngineSettings::default();
        assert_eq!(auto.store_buffer_mib, None);
        // Auto is left out of the file so older apps (plain u64) still parse it.
        assert!(
            !serde_json::to_string(&auto)
                .unwrap()
                .contains("store_buffer_mib")
        );
        assert_eq!(
            auto.session_config(None).store_buffer_bytes,
            d.store_buffer_bytes
        );
        let set = EngineSettings {
            store_buffer_mib: Some(256),
            ..EngineSettings::default()
        };
        assert_eq!(
            set.session_config(None).store_buffer_bytes,
            256 * 1024 * 1024
        );
        // An old file with a plain number still loads.
        let old: EngineSettings = serde_json::from_str(r#"{"store_buffer_mib":192}"#).unwrap();
        assert_eq!(old.store_buffer_mib, Some(192));
        // 24 GiB: the old rule gave 192; 192 migrates, anything else stays.
        for (saved, want) in [
            (192, None),
            (128, Some(128)),
            (96, Some(96)),
            (256, Some(256)),
        ] {
            let mut s = EngineSettings {
                store_buffer_mib: Some(saved),
                ..EngineSettings::default()
            };
            s.migrate_legacy_store_buffer_for(Some(24 * GIB));
            assert_eq!(s.store_buffer_mib, want, "saved {saved}");
        }
        // Small machine (64 MiB floor) and unknown RAM; a big one hit the 1 GiB cap.
        for (ram, saved) in [(Some(2 * GIB), 64), (None, 64), (Some(256 * GIB), 1024)] {
            let mut s = EngineSettings {
                store_buffer_mib: Some(saved),
                ..EngineSettings::default()
            };
            s.migrate_legacy_store_buffer_for(ram);
            assert_eq!(s.store_buffer_mib, None, "ram {ram:?}");
        }
    }

    #[test]
    fn thread_counts_are_auto_unless_set_and_old_auto_values_migrate() {
        let d = nt_session::SessionConfig::default();
        let auto = EngineSettings::default();
        assert_eq!(
            (auto.disk_threads, auto.hasher_threads, auto.worker_threads),
            (None, None, None)
        );
        let json = serde_json::to_string(&auto).unwrap();
        for key in ["disk_threads", "hasher_threads", "worker_threads"] {
            assert!(!json.contains(key), "{key}");
        }
        let c = auto.session_config(None);
        assert_eq!(
            (c.disk_threads, c.hasher_threads),
            (d.disk_threads, d.hasher_threads)
        );
        let set = EngineSettings {
            disk_threads: Some(6),
            hasher_threads: Some(100),
            ..EngineSettings::default()
        };
        let c = set.session_config(None);
        assert_eq!((c.disk_threads, c.hasher_threads), (6, 64));
        // An old file with plain numbers still loads.
        let old: EngineSettings =
            serde_json::from_str(r#"{"disk_threads":4,"hasher_threads":2,"worker_threads":3}"#)
                .unwrap();
        assert_eq!(
            (old.disk_threads, old.hasher_threads, old.worker_threads),
            (Some(4), Some(2), Some(3))
        );
        let migrated = |cores, disk, hasher, worker| {
            let mut s = EngineSettings {
                disk_threads: Some(disk),
                hasher_threads: Some(hasher),
                worker_threads: Some(worker),
                ..EngineSettings::default()
            };
            s.migrate_legacy_thread_counts_for(cores);
            (s.disk_threads, s.hasher_threads, s.worker_threads)
        };
        // 10 cores: today 4 / 5 / 4. Old rule 4 / 2 / 4. All of these become Auto.
        assert_eq!(migrated(10, 4, 5, 4), (None, None, None));
        assert_eq!(migrated(10, 4, 2, 4), (None, None, None));
        // 2 cores: old workers were min(2, 4) = 2, today 4.
        assert_eq!(migrated(2, 4, 2, 2), (None, None, None));
        assert_eq!(migrated(2, 4, 2, 4), (None, None, None));
        // 64 cores: today 8 / 16 / 16; the old fixed 4 / 2 / 4 also count.
        assert_eq!(migrated(64, 8, 16, 16), (None, None, None));
        assert_eq!(migrated(64, 4, 2, 4), (None, None, None));
        // Other values stay, each field on its own.
        assert_eq!(migrated(10, 5, 6, 5), (Some(5), Some(6), Some(5)));
        assert_eq!(migrated(10, 5, 5, 8), (Some(5), None, Some(8)));
        assert_eq!(migrated(10, 4, 3, 3), (None, Some(3), Some(3)));
    }

    #[test]
    fn symlinks_are_off_unless_enabled() {
        let c = EngineSettings::default().session_config(None);
        assert_eq!(c.symlinks, nt_session::SymlinkPolicy::Skip);
        // An old settings file without the key keeps links virtual.
        let old: EngineSettings = serde_json::from_str(r#"{"listen_port":7000}"#).unwrap();
        assert!(!old.create_symlinks);
        let on = EngineSettings {
            create_symlinks: true,
            ..EngineSettings::default()
        };
        assert_eq!(
            on.session_config(None).symlinks,
            nt_session::SymlinkPolicy::Create
        );
    }

    #[test]
    fn initial_global_limits_default_and_round_trip() {
        let legacy: EngineSettings = serde_json::from_str(r#"{"listen_port":7000}"#).unwrap();
        assert_eq!(legacy.initial_global_limits, Limits::default());

        let settings = EngineSettings {
            initial_global_limits: Limits {
                upload: Some(0),
                download: Some(24_000),
            },
            ..legacy
        };
        let saved = serde_json::to_string(&settings).unwrap();
        let loaded: EngineSettings = serde_json::from_str(&saved).unwrap();
        assert_eq!(loaded, settings);
    }

    #[test]
    fn defaults_round_trip_and_clamp() {
        let s = EngineSettings::default();
        let json = serde_json::to_string(&s).unwrap_or_default();
        let back: EngineSettings = serde_json::from_str(&json).unwrap_or_default();
        assert_eq!(s, back);
        // A partial file keeps defaults for missing keys.
        let p: EngineSettings = serde_json::from_str(r#"{"listen_port":7000}"#).unwrap_or_default();
        assert_eq!(p.listen_port, 7000);
        assert_eq!(p.upload_slots, s.upload_slots);
        assert_eq!(p.alert_capacity, s.alert_capacity);
        assert_eq!(s.alert_capacity, 2000);
        assert_eq!(s.alert_capacity(), 2000);
        for (set, want) in [(0, 1), (1, 1), (usize::MAX, 100_000)] {
            let e = EngineSettings {
                alert_capacity: set,
                ..EngineSettings::default()
            };
            assert_eq!(e.alert_capacity(), want);
        }
        let wild = EngineSettings {
            max_peers_per_torrent: 0,
            disk_threads: Some(0),
            ..s
        };
        let c = wild.session_config(None);
        assert_eq!(c.max_peers_per_torrent, 1);
        assert_eq!(c.disk_threads, 1);
    }
}
