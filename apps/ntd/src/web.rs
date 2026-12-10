//! Daemon policy and persistence for the native web API.

use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;

use nt_api::TorrentId;
use nt_engine::Engine;
use ntweb::{ApiHost, SessionSettings};

use crate::paths::{AuthorizedPath, authorize_path};
use crate::rpc::{Context, session};

pub(crate) struct Host(pub(crate) Arc<Context>);

impl ApiHost for Host {
    fn check_save_path(&self, path: &Path) -> Result<AuthorizedPath, String> {
        authorize_path(self.0.allowed_dirs(), path).map_err(|err| err.to_string())
    }

    fn get_session_settings(&self) -> SessionSettings {
        let live = self.0.live();
        let (all_tiers, all_trackers) = live.tracker_announce_policy(&self.0.engine_settings);
        SessionSettings {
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
            incomplete_dir: Some(live.incomplete_dir())
                .filter(|dir| !dir.as_os_str().is_empty())
                .map(Path::to_path_buf),
            incomplete_dir_enabled: Some(live.incomplete_dir_enabled()),
        }
    }

    fn set_session_settings(
        &self,
        settings: SessionSettings,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
        Box::pin(async move {
            if settings
                .network_interface
                .as_ref()
                .is_some_and(|binding| binding != &self.0.engine_settings.network_interface)
            {
                return Err(
                    "Update [engine].network_interface in the daemon configuration and restart ntd"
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
