//! Session settings shared by application hosts and clients.

use std::path::{Path, PathBuf};

use nt_api::command::Preallocation;
use serde::{Deserialize, Serialize};

use crate::LabelDefinition;
use crate::proxy::{ProxyUpdate, ProxyView};
use crate::speed::{MAX_SPEED_KB, SpeedSchedule};

/// Session settings. A read returns every value. On update, omitted and null
/// fields leave the corresponding settings unchanged.
#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SessionSettings {
    /// Default directory for new downloads.
    pub download_dir: Option<PathBuf>,
    /// Label defaults for new downloads. An empty list clears the definitions.
    pub label_definitions: Option<Vec<LabelDefinition>>,
    /// Whether this host accepts updates to the definitions through the web API. Read-only.
    pub label_definitions_editable: Option<bool>,
    /// Directory for incomplete data from new downloads.
    pub incomplete_dir: Option<PathBuf>,
    /// Whether new downloads use the incomplete directory when configured.
    pub incomplete_dir_enabled: Option<bool>,
    /// Host default for whether new torrents start paused. Read-only.
    pub start_paused: Option<bool>,
    /// Host allocation policy for new torrents. Read-only; absent uses the engine default.
    pub preallocation: Option<Preallocation>,
    /// Global download limit in kB/s (1000 bytes per second).
    pub speed_limit_down: Option<u64>,
    /// Whether the global download limit applies.
    pub speed_limit_down_enabled: Option<bool>,
    /// Global upload limit in kB/s (1000 bytes per second).
    pub speed_limit_up: Option<u64>,
    /// Whether the global upload limit applies.
    pub speed_limit_up_enabled: Option<bool>,
    /// Whether alternative limits are in effect. A changed value requests a manual switch.
    pub alt_speed_enabled: Option<bool>,
    /// Alternative download limit in kB/s (1000 bytes per second).
    pub alt_speed_down: Option<u64>,
    /// Alternative upload limit in kB/s (1000 bytes per second).
    pub alt_speed_up: Option<u64>,
    /// Whether the weekly alternative speed schedule is enabled.
    pub alt_speed_time_enabled: Option<bool>,
    /// Inclusive start, in minutes since local midnight.
    pub alt_speed_time_begin: Option<u16>,
    /// Exclusive end, in minutes since local midnight.
    pub alt_speed_time_end: Option<u16>,
    /// Selected start days, Sunday in bit 0 through Saturday in bit 6.
    pub alt_speed_time_day: Option<u8>,
    /// Number of active download slots.
    pub download_queue_size: Option<u32>,
    /// Whether the download queue limit applies.
    pub download_queue_enabled: Option<bool>,
    /// Number of active seeding slots.
    pub seed_queue_size: Option<u32>,
    /// Whether the seeding queue limit applies.
    pub seed_queue_enabled: Option<bool>,
    /// Default seeding share ratio.
    pub seed_ratio_limit: Option<f64>,
    /// Whether the default share ratio applies.
    pub seed_ratio_limited: Option<bool>,
    /// Default limit for time spent seeding, in minutes.
    pub idle_seeding_limit: Option<u64>,
    /// Whether the default seeding time limit applies.
    pub idle_seeding_limit_enabled: Option<bool>,
    /// Persisted torrent network selection. Desktop applies changes on engine restart.
    /// The daemon reads this field from its startup config.
    pub network_interface: Option<nt_engine::NetworkInterface>,
    /// Host support for strict interface and address binding. Read-only.
    pub network_interface_supported: Option<bool>,
    /// Whether this host accepts updates to the setting through the web API. Read-only.
    pub network_interface_editable: Option<bool>,
    /// Announce to every tracker tier for public torrents.
    pub announce_to_all_tiers: Option<bool>,
    /// Announce to every tracker in each selected tier for public torrents.
    pub announce_to_all_trackers: Option<bool>,
    /// Proxy settings without the password. Read-only: returned by `get_session_settings` and
    /// ignored by `set_session_settings`. Absent when the host does not expose the proxy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proxy: Option<ProxyView>,
    /// A partial proxy change. Write-only; it takes effect when the engine restarts.
    #[serde(skip_serializing)]
    pub proxy_update: Option<ProxyUpdate>,
    /// Directories the host accepts for saving files (absolute paths). Read-only: returned
    /// by `get_session_settings` and ignored by `set_session_settings`.
    pub allowed_dirs: Option<Vec<PathBuf>>,
}

/// Selects the configured incomplete directory for an add, when it differs from its final path.
pub fn incomplete_path_for(save_path: &Path, incomplete_dir: Option<&Path>) -> Option<PathBuf> {
    incomplete_dir
        .filter(|path| !path.as_os_str().is_empty() && *path != save_path)
        .map(Path::to_owned)
}

impl SessionSettings {
    /// Validates individual fields before any host-side edits.
    pub fn validate_speed_fields(&self) -> Result<(), String> {
        if [self.alt_speed_down, self.alt_speed_up]
            .into_iter()
            .flatten()
            .any(|speed| speed > MAX_SPEED_KB)
        {
            return Err(format!(
                "speed limits must be between 0 and {MAX_SPEED_KB} kB/s"
            ));
        }
        // Validate the shape without resolving the enabled flag against saved settings.
        SpeedSchedule {
            enabled: false,
            ..self.merge_speed_schedule(SpeedSchedule::default())
        }
        .validate()
    }

    /// Merges the optional schedule fields. The serialized settings writer validates
    /// the result, since a partial edit can depend on settings changed by another client.
    #[must_use]
    pub fn merge_speed_schedule(&self, current: SpeedSchedule) -> SpeedSchedule {
        SpeedSchedule {
            enabled: self.alt_speed_time_enabled.unwrap_or(current.enabled),
            begin_minute: self.alt_speed_time_begin.unwrap_or(current.begin_minute),
            end_minute: self.alt_speed_time_end.unwrap_or(current.end_minute),
            days: self.alt_speed_time_day.unwrap_or(current.days),
        }
    }

    /// Selects the incomplete directory for an add before transport-specific path checks.
    pub fn incomplete_path_for(&self, save_path: &Path) -> Option<PathBuf> {
        if self.incomplete_dir_enabled == Some(true) {
            incomplete_path_for(save_path, self.incomplete_dir.as_deref())
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn incomplete_settings_round_trip_and_default_on_older_json() {
        let legacy: SessionSettings =
            serde_json::from_str(r#"{"download_dir":"downloads"}"#).unwrap();
        assert_eq!(legacy.incomplete_dir, None);
        assert_eq!(legacy.incomplete_dir_enabled, None);
        let settings = SessionSettings {
            incomplete_dir: Some(PathBuf::from("incomplete")),
            incomplete_dir_enabled: Some(true),
            ..legacy
        };
        let settings: SessionSettings =
            serde_json::from_str(&serde_json::to_string(&settings).unwrap()).unwrap();
        assert_eq!(settings.incomplete_dir_enabled, Some(true));
        assert_eq!(
            settings.incomplete_path_for(Path::new("downloads")),
            Some(PathBuf::from("incomplete"))
        );
        assert_eq!(settings.incomplete_path_for(Path::new("incomplete")), None);
        let disabled = SessionSettings {
            incomplete_dir_enabled: Some(false),
            ..settings
        };
        assert_eq!(disabled.incomplete_path_for(Path::new("downloads")), None);
    }
}
