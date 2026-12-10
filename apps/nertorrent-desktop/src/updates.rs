//! Release checks, signed installation and restart for the desktop app.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use nt_api::snapshot::TorrentState;
use serde::{Deserialize, Serialize};
use tauri::ipc::Channel;
use tauri::utils::config::Config;
use tauri::{AppHandle, Emitter, Manager, State};
use tauri_plugin_updater::{
    Config as UpdaterConfig, Error, Update, UpdaterBuilder, UpdaterExt as _,
};
use tokio::sync::Semaphore;
use tokio::time::{self, MissedTickBehavior};

use crate::{AppState, Res, lock};

mod http;
mod manifest;

const PLACEHOLDER: &str = "REPLACE_WITH_UPDATER_PUBLIC_KEY";
const FIRST_CHECK: Duration = Duration::from_secs(30);
const CHECK_INTERVAL: Duration = Duration::from_hours(24);
const PROGRESS_INTERVAL: Duration = Duration::from_millis(200);
const BUSY: &str = "An update operation is already in progress.";

fn has_public_key(pubkey: Option<&str>) -> bool {
    pubkey.is_some_and(|key| !key.trim().is_empty() && key.trim() != PLACEHOLDER)
}

#[cfg(target_os = "linux")]
fn can_install_here() -> bool {
    use tauri::utils::{config::BundleType, platform::bundle_type};

    // Also reject packaged binaries if their environment happens to contain APPIMAGE.
    std::env::var_os("APPIMAGE").is_some()
        && !matches!(bundle_type(), Some(BundleType::Deb | BundleType::Rpm))
}

#[cfg(target_os = "macos")]
fn can_install_here() -> bool {
    true
}

#[cfg(target_os = "windows")]
fn can_install_here() -> bool {
    use tauri::utils::{config::BundleType, platform::bundle_type};

    // Only an installed copy can be replaced; a bare nertorrent.exe (cargo run) cannot.
    matches!(bundle_type(), Some(BundleType::Nsis | BundleType::Msi))
}

#[derive(Clone, Serialize)]
pub(crate) struct UpdateInfo {
    version: String,
    notes: Option<String>,
    date: Option<String>,
    can_install: bool,
}

struct Offer {
    update: Update,
    awaiting_confirmation: bool,
    // Kept only if a torrent became active during the download and we need confirmation.
    downloaded: Option<Vec<u8>>,
}

impl Offer {
    fn info(&self, can_install: bool) -> UpdateInfo {
        UpdateInfo {
            version: self.update.version.clone(),
            notes: self.update.body.clone(),
            date: self.update.date.map(|date| date.date().to_string()),
            can_install,
        }
    }
}

enum Lifecycle {
    Running,
    Applying,
    #[cfg(any(windows, test))]
    HandingOff,
    Quitting,
}

pub(crate) struct Updates {
    enabled: bool,
    can_install: bool,
    operations: Semaphore,
    offer: Mutex<Option<Offer>>,
    lifecycle: Mutex<Lifecycle>,
}

impl Updates {
    pub(crate) fn new(config: &Config) -> Self {
        let pubkey = config
            .plugins
            .0
            .get("updater")
            .and_then(|config| config.get("pubkey"))
            .and_then(serde_json::Value::as_str);
        Self {
            // Store builds are updated by the Microsoft Store, never by the app itself.
            enabled: !cfg!(feature = "store") && has_public_key(pubkey),
            can_install: can_install_here(),
            operations: Semaphore::new(1),
            offer: Mutex::new(None),
            lifecycle: Mutex::new(Lifecycle::Running),
        }
    }

    pub(crate) fn enabled(&self) -> bool {
        self.enabled
    }

    pub(crate) fn can_quit(&self) -> bool {
        let mut lifecycle = lock(&self.lifecycle);
        match *lifecycle {
            Lifecycle::Applying => false,
            #[cfg(any(windows, test))]
            Lifecycle::HandingOff => false,
            _ => {
                *lifecycle = Lifecycle::Quitting;
                true
            }
        }
    }

    fn begin_install(&self) -> Res<()> {
        let mut lifecycle = lock(&self.lifecycle);
        if !matches!(*lifecycle, Lifecycle::Running) {
            return Err("nerTorrent is closing.".into());
        }
        *lifecycle = Lifecycle::Applying;
        Ok(())
    }

    #[cfg(any(windows, test))]
    fn begin_handoff(&self, shutdown: impl FnOnce()) {
        *lock(&self.lifecycle) = Lifecycle::HandingOff;
        shutdown();
    }

    fn retry_after_install_failure(&self) -> bool {
        let mut lifecycle = lock(&self.lifecycle);
        #[cfg(any(windows, test))]
        if matches!(*lifecycle, Lifecycle::HandingOff) {
            return false;
        }
        *lifecycle = Lifecycle::Running;
        true
    }

    async fn apply_install(
        &self,
        install: impl FnOnce() -> tauri_plugin_updater::Result<()> + Send + 'static,
        request_restart: impl FnOnce(),
        report_handoff_failure: impl AsyncFnOnce(),
    ) -> Res<InstallReply> {
        match tokio::task::spawn_blocking(install).await {
            Ok(Ok(())) => {
                // macOS and Linux return after replacing the bundle. Windows exits from
                // within the updater after launching its installer.
                request_restart();
                return Ok(InstallReply::Restarting);
            }
            Ok(Err(error)) => warn_updater(error, "update installation failed"),
            Err(error) => tracing::warn!(%error, "update installation worker failed"),
        }
        if !self.retry_after_install_failure() {
            report_handoff_failure().await;
        }
        Err("Could not install the update.".into())
    }

    async fn check(&self, app: &AppHandle, automatic: bool) -> Res<Option<UpdateInfo>> {
        if !self.enabled {
            return Ok(None);
        }
        let Ok(_operation) = self.operations.try_acquire() else {
            return if automatic {
                Ok(None)
            } else {
                Err(BUSY.into())
            };
        };
        let update = self.fetch_offer(app).await.map_err(|error| {
            warn_updater(error, "update check failed");
            "Could not check for updates.".to_owned()
        })?;
        let info = {
            let mut current = lock(&self.offer);
            *current = update.map(|update| {
                let previous = current.as_mut().filter(|old| {
                    old.update.version == update.version && old.update.signature == update.signature
                });
                let (awaiting_confirmation, downloaded) = previous
                    .map(|old| (old.awaiting_confirmation, old.downloaded.take()))
                    .unwrap_or_default();
                Offer {
                    update,
                    awaiting_confirmation,
                    downloaded,
                }
            });
            current.as_ref().map(|offer| offer.info(self.can_install))
        };
        if automatic {
            let _ = app.emit_to("main", "desktop-update", &info);
        }
        Ok(info)
    }

    async fn fetch_offer(&self, app: &AppHandle) -> tauri_plugin_updater::Result<Option<Update>> {
        let config = updater_config(app.config())?;
        let client = http::client(&config).await?;
        #[cfg(not(target_os = "linux"))]
        let appimage_target: Option<String> = None;
        #[cfg(target_os = "linux")]
        let appimage_target = (!self.can_install)
            .then(tauri_plugin_updater::target)
            .flatten()
            .map(|target| format!("{target}-appimage"));
        http::fetch_offer(
            |url| http::manifest_request(&client, url),
            &config.endpoints,
            &app.package_info().version.to_string(),
            manifest::LIMIT,
            appimage_target.as_deref(),
            |manifest, target| {
                let app = app.clone();
                let target = target.map(str::to_owned);
                http::blocking(move || {
                    restore_offer(updater_builder(&app), manifest, target.as_deref())
                })
            },
        )
        .await
    }
}

fn updater_config(config: &Config) -> tauri_plugin_updater::Result<UpdaterConfig> {
    let updater = config
        .plugins
        .0
        .get("updater")
        .ok_or(Error::EmptyEndpoints)?;
    Ok(UpdaterConfig::deserialize(updater)?)
}

fn updater_builder(app: &AppHandle) -> UpdaterBuilder {
    let builder = app.updater_builder();
    #[cfg(windows)]
    let builder = {
        let app = app.clone();
        builder.on_before_exit(move || {
            let state = app.state::<AppState>();
            state.updates.begin_handoff(|| state.shutdown_blocking());
            // This callback replaces the updater's default Tauri cleanup.
            app.cleanup_before_exit();
        })
    };
    builder
}

fn restore_offer(
    builder: UpdaterBuilder,
    manifest: serde_json::Value,
    target: Option<&str>,
) -> tauri_plugin_updater::Result<Option<Update>> {
    let builder = match target {
        Some(target) => builder.target(target),
        None => builder,
    };
    builder.build()?.restore_update(manifest)
}

fn warn_updater(error: Error, action: &'static str) {
    let reason = match error {
        Error::Reqwest(error) => error.without_url().to_string(),
        Error::SignatureUtf8(_) => "could not decode the update signature".into(),
        Error::Serialization(_) => "could not decode the update manifest".into(),
        error => error.to_string(),
    };
    tracing::warn!(%reason, "{action}");
}

async fn report_handoff_failure() {
    #[cfg(windows)]
    let _ = tokio::task::spawn_blocking(|| {
        rfd::MessageDialog::new()
            .set_title("nerTorrent")
            .set_level(rfd::MessageLevel::Error)
            .set_description(
                "The update installer could not start. Reopen nerTorrent to continue using the current version.",
            )
            .show();
    })
    .await;
    std::process::exit(1);
}

pub(crate) fn schedule(app: &AppHandle) {
    if !app.state::<AppState>().updates.enabled() {
        return;
    }
    let first_check = time::Instant::now() + FIRST_CHECK;
    let app = app.clone();
    tauri::async_runtime::spawn(async move {
        let mut tick = time::interval_at(first_check, CHECK_INTERVAL);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let state = app.state::<AppState>();
        loop {
            tick.tick().await;
            if state.settings.auto_check_updates() {
                let _ = state.updates.check(&app, true).await;
            }
        }
    });
}

#[tauri::command]
pub(crate) fn update_status(state: State<'_, AppState>) -> Option<UpdateInfo> {
    lock(&state.updates.offer)
        .as_ref()
        .map(|offer| offer.info(state.updates.can_install))
}

#[tauri::command]
pub(crate) async fn update_check(
    app: AppHandle,
    state: State<'_, AppState>,
) -> Res<Option<UpdateInfo>> {
    state.updates.check(&app, false).await
}

#[tauri::command]
pub(crate) fn update_dismiss(state: State<'_, AppState>, version: String) {
    if let Some(offer) = lock(&state.updates.offer)
        .as_mut()
        .filter(|offer| offer.update.version == version)
    {
        offer.awaiting_confirmation = false;
        offer.downloaded = None;
    }
}

#[derive(Clone, Serialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub(crate) enum Progress {
    Downloading { received: u64, total: Option<u64> },
    Applying,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum InstallReply {
    Confirm,
    Restarting,
}

fn has_active_downloads(state: &AppState) -> bool {
    state.engine().is_ok_and(|engine| {
        engine.snapshot().torrents.values().any(|torrent| {
            matches!(
                torrent.row.state,
                TorrentState::Downloading | TorrentState::FetchingMetadata
            )
        })
    })
}

async fn download(app: &AppHandle, update: &Update, progress: &Channel<Progress>) -> Res<Vec<u8>> {
    let mut last_sent: Option<Instant> = None;
    let result = async {
        let config = updater_config(app.config())?;
        let client = http::client(&config).await?;
        http::download(&client, update, http::ARTIFACT_LIMIT, |received, total| {
            if last_sent.is_none_or(|last| last.elapsed() >= PROGRESS_INTERVAL)
                || total == Some(received)
            {
                last_sent = Some(Instant::now());
                let _ = progress.send(Progress::Downloading { received, total });
            }
        })
        .await
    }
    .await;
    result.map_err(|error| {
        warn_updater(error, "update download or signature verification failed");
        "Could not download or verify the update.".to_owned()
    })
}

#[tauri::command]
pub(crate) async fn update_install(
    app: AppHandle,
    state: State<'_, AppState>,
    version: String,
    confirmed: bool,
    progress: Channel<Progress>,
) -> Res<InstallReply> {
    let updates = &state.updates;
    if !updates.enabled || !updates.can_install {
        return Err("This installation cannot update itself.".into());
    }
    let _operation = updates
        .operations
        .try_acquire()
        .map_err(|_| BUSY.to_owned())?;
    let active_downloads = has_active_downloads(&state);
    let (update, downloaded, confirmed) = {
        let mut current = lock(&updates.offer);
        let offer = current
            .as_mut()
            .filter(|offer| offer.update.version == version)
            .ok_or_else(|| "This update offer has changed. Check for updates again.".to_owned())?;
        let confirmed = confirmed && offer.awaiting_confirmation;
        if active_downloads && !confirmed {
            offer.awaiting_confirmation = true;
            return Ok(InstallReply::Confirm);
        }
        offer.awaiting_confirmation = false;
        (offer.update.clone(), offer.downloaded.take(), confirmed)
    };
    let bytes = match downloaded {
        Some(bytes) => bytes,
        None => download(&app, &update, &progress).await?,
    };
    if !confirmed && has_active_downloads(&state) {
        if let Some(offer) = lock(&updates.offer).as_mut() {
            offer.awaiting_confirmation = true;
            offer.downloaded = Some(bytes);
        }
        return Ok(InstallReply::Confirm);
    }
    updates.begin_install()?;
    let _ = progress.send(Progress::Applying);
    updates
        .apply_install(
            move || update.install(bytes),
            || app.request_restart(),
            report_handoff_failure,
        )
        .await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn checks_require_a_non_placeholder_public_key() {
        assert!(!has_public_key(None));
        assert!(!has_public_key(Some(" ")));
        assert!(!has_public_key(Some("REPLACE_WITH_UPDATER_PUBLIC_KEY")));
        assert!(!has_public_key(Some(" REPLACE_WITH_UPDATER_PUBLIC_KEY\n")));
        assert!(has_public_key(Some("configured-public-key")));
    }

    #[tokio::test]
    async fn failures_allow_retry_until_the_handoff_stops_services() {
        let updates = Arc::new(Updates::new(&Config::default()));
        let services = Arc::new(Mutex::new(Some(())));
        updates.begin_install().expect("start installation");
        assert!(!updates.can_quit());

        let result = updates
            .apply_install(
                || Err(Error::Io(std::io::Error::other("extraction failed"))),
                || panic!("failed extraction must not restart"),
                async || panic!("failed extraction must not exit"),
            )
            .await;
        assert!(matches!(result, Err(error) if error == "Could not install the update."));
        assert!(lock(&services).is_some());

        updates
            .begin_install()
            .expect("retry after extraction error");
        let worker_updates = Arc::clone(&updates);
        let worker_services = Arc::clone(&services);
        let mut reported_and_exited = false;
        let result = updates
            .apply_install(
                move || {
                    worker_updates.begin_handoff(|| {
                        assert!(worker_updates.lifecycle.try_lock().is_ok());
                        assert!(!worker_updates.can_quit());
                        lock(&worker_services).take().expect("shutdown runs once");
                    });
                    Err(Error::Io(std::io::Error::other("launch failed")))
                },
                || panic!("failed launch must not restart"),
                async || {
                    assert!(lock(&services).is_none());
                    reported_and_exited = true;
                },
            )
            .await;
        assert!(result.is_err());
        assert!(reported_and_exited);
        assert!(!updates.can_quit());
        assert!(updates.begin_install().is_err());
    }

    #[tokio::test]
    async fn worker_failure_after_handoff_also_reports_and_exits() {
        let updates = Arc::new(Updates::new(&Config::default()));
        updates.begin_install().expect("start installation");
        let worker_updates = Arc::clone(&updates);
        let mut reported_and_exited = false;
        let result = updates
            .apply_install(
                move || {
                    worker_updates.begin_handoff(|| {});
                    panic!("worker failed after handoff");
                },
                || panic!("failed worker must not restart"),
                async || reported_and_exited = true,
            )
            .await;
        assert!(result.is_err());
        assert!(reported_and_exited);
        assert!(!updates.can_quit());
    }
}
