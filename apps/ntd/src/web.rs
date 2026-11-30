//! Daemon policy and persistence for the native web API.

use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;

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
        SessionSettings {
            download_dir: Some(
                live.download_dir
                    .unwrap_or_else(|| self.0.default_download_dir.clone()),
            ),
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
            allowed_dirs: Some(self.0.allowed_dirs().to_vec()),
        }
    }

    fn set_session_settings(
        &self,
        settings: SessionSettings,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
        Box::pin(session::apply(&self.0, settings))
    }
}
