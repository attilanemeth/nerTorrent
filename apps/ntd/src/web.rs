//! Daemon policy and persistence for the native web API.

use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;

use nt_api::TorrentId;
use nt_engine::Engine;
use ntweb::{ApiHost, SessionSettings, SessionSettingsError};

use crate::paths::{AuthorizedPath, PathError, authorize_path};
use crate::rpc::{Context, session};

pub(crate) struct Host(pub(crate) Arc<Context>);

impl ApiHost for Host {
    fn check_save_path(&self, path: &Path) -> Result<AuthorizedPath, PathError> {
        authorize_path(self.0.allowed_dirs(), path)
    }

    fn get_session_settings(&self) -> SessionSettings {
        let (live, speed) = self.0.live_with_speed();
        let (all_tiers, all_trackers) = live.tracker_announce_policy(&self.0.engine_settings);
        SessionSettings {
            label_definitions_editable: Some(true),
            download_dir: Some(
                live.download_dir
                    .clone()
                    .unwrap_or_else(|| self.0.default_download_dir.clone()),
            ),
            start_paused: Some(false),
            preallocation: None,
            speed_limit_down: Some(live.speed_limit_down),
            speed_limit_down_enabled: Some(live.speed_limit_down_enabled),
            speed_limit_up: Some(live.speed_limit_up),
            speed_limit_up_enabled: Some(live.speed_limit_up_enabled),
            alt_speed_enabled: Some(speed.enabled),
            alt_speed_down: Some(live.alt_speed_down),
            alt_speed_up: Some(live.alt_speed_up),
            alt_speed_time_enabled: Some(live.speed_schedule.enabled),
            alt_speed_time_begin: Some(live.speed_schedule.begin_minute),
            alt_speed_time_end: Some(live.speed_schedule.end_minute),
            alt_speed_time_day: Some(live.speed_schedule.days),
            download_queue_size: Some(live.download_queue_size),
            download_queue_enabled: Some(live.download_queue_enabled),
            seed_queue_size: Some(live.seed_queue_size),
            seed_queue_enabled: Some(live.seed_queue_enabled),
            seed_ratio_limit: Some(live.seed_ratio_limit),
            seed_ratio_limited: Some(live.seed_ratio_limited),
            idle_seeding_limit: Some(live.idle_seeding_limit),
            idle_seeding_limit_enabled: Some(live.idle_seeding_limit_enabled),
            announce_to_all_tiers: Some(all_tiers),
            announce_to_all_trackers: Some(all_trackers),
            allowed_dirs: Some(self.0.allowed_dirs().to_vec()),
            network_interface: Some(self.0.engine_settings.network_interface.clone()),
            network_interface_supported: None,
            network_interface_editable: Some(false),
            proxy: Some(ntops::ProxyView::from(
                &live.effective_proxy(&self.0.engine_settings),
            )),
            proxy_update: None,
            incomplete_dir: Some(live.incomplete_dir())
                .filter(|dir| !dir.as_os_str().is_empty())
                .map(Path::to_path_buf),
            incomplete_dir_enabled: Some(live.incomplete_dir_enabled()),
            label_definitions: Some(live.label_definitions),
        }
    }

    fn set_session_settings(
        &self,
        settings: SessionSettings,
    ) -> Pin<Box<dyn Future<Output = Result<(), SessionSettingsError>> + Send + '_>> {
        Box::pin(async move {
            if settings
                .network_interface
                .as_ref()
                .is_some_and(|binding| binding != &self.0.engine_settings.network_interface)
            {
                return Err(
                    "Update [engine].network_interface in the daemon configuration and restart ntd"
                        .to_owned()
                        .into(),
                );
            }
            session::apply(&self.0, settings).await
        })
    }

    fn remove_torrent<'a>(
        &'a self,
        _: &'a Engine,
        id: TorrentId,
        delete_files: bool,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(self.0.remove_torrent(id, delete_files))
    }
}
