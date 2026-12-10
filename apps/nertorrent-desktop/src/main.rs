//! nertorrent desktop app. Adapts shared `ntops` operations to Tauri IPC.

#![forbid(unsafe_code)]
// No console window on Windows release builds.
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod download_notifications;
mod logging;
#[cfg(target_os = "macos")]
#[path = "../../shared/macos_startup.rs"]
mod macos_startup;
mod remote;
mod settings;
mod settings_store;
#[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
mod updates;

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use download_notifications::DownloadNotifications;
use nt_api::command::{
    Command, DetailParts, FilePriority, MetainfoSource, Preallocation, QueueMove,
};
use nt_api::{FileIndex, TorrentId, TrackerRevision};
use nt_engine::create::{CancelToken, CreateFormat, CreateOptions, create_torrent, parse_tiers};
use nt_engine::{Engine, EngineConfig, EngineSettings, NetworkInterface, StartError};
use remote::{RemoteAccessStatus, RemoteAccessUpdate, RemoteServer};
use serde::{Deserialize, Serialize};
use settings::AppSettings;
use settings_store::{SettingsStore, apply_live};
use tauri::image::Image;
use tauri::menu::{Menu, MenuItem, PredefinedMenuItem};
use tauri::tray::TrayIconBuilder;
use tauri::{AppHandle, Emitter, Manager, RunEvent, State, WindowEvent};
use tauri_plugin_notification::{NotificationExt, PermissionState};
use tokio::sync::{Semaphore, SemaphorePermit, broadcast};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum OpenRequest {
    Magnet { value: String },
    File { value: String },
}

struct AppState {
    engine: Mutex<EngineSlot>,
    /// The engine settings the running engine was started with.
    active: Mutex<EngineSettings>,
    settings: Arc<SettingsStore>,
    remote: RemoteServer,
    removal_toasts: broadcast::Sender<String>,
    startup_error: Mutex<Option<String>>,
    pending: Mutex<Vec<OpenRequest>>,
    create_cancel: Mutex<Option<CancelToken>>,
    log_file: Option<logging::LogFile>,
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    updates: updates::Updates,
}

struct EngineSlot {
    engine: Option<Arc<Engine>>,
    generation: u64,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl AppState {
    fn engine(&self) -> Result<Arc<Engine>, String> {
        self.snapshot_source().map(|(engine, _)| engine)
    }

    fn snapshot_source(&self) -> Result<(Arc<Engine>, u64), String> {
        let slot = lock(&self.engine);
        let source = slot.engine.clone().map(|engine| (engine, slot.generation));
        drop(slot);
        source.ok_or_else(|| {
            lock(&self.startup_error)
                .clone()
                .unwrap_or_else(|| "the engine is not running".into())
        })
    }

    fn shutdown_blocking(&self) {
        let operation = tauri::async_runtime::block_on(drain_services(
            &self.remote,
            &self.settings.edits,
            async {
                self.settings.stop_watcher().await;
                let engine = lock(&self.engine).engine.take();
                if let Some(engine) = engine {
                    engine.shutdown().await;
                }
            },
        ));
        if let Some(operation) = operation {
            finish_shutdown(&self.remote, operation, || {
                if let Some(file) = &self.log_file {
                    file.stop();
                }
            });
        }
    }
}

async fn drain_services<'a>(
    remote: &'a RemoteServer,
    edits: &Semaphore,
    drain_engine: impl Future<Output = ()>,
) -> Option<SemaphorePermit<'a>> {
    let operation = remote.operation().await.ok()?;
    remote.stop().await;
    let _edit = edits.acquire().await;
    edits.close();
    drain_engine.await;
    Some(operation)
}

fn finish_shutdown(
    remote: &RemoteServer,
    _operation: SemaphorePermit<'_>,
    stop_log: impl FnOnce(),
) {
    stop_log();
    // Close admission only when both the async drain and synchronous log join are complete.
    remote.close_operations();
}

/// Starts the engine. If the listen port is taken, falls back to a random one.
fn start_engine(state_dir: &Path, settings: &EngineSettings) -> Result<Engine, String> {
    let config = |settings: EngineSettings| EngineConfig {
        state_dir: state_dir.to_path_buf(),
        settings,
    };
    Engine::start(config(settings.clone())).or_else(|first| {
        if matches!(first, StartError::StateDirInUse { .. })
            || matches!(&first, StartError::Io(error) if error.kind() == std::io::ErrorKind::Unsupported)
        {
            return Err(format!("cannot start the engine: {first}"));
        }
        tracing::warn!("engine start failed ({first}); retrying with a random port");
        let retry = EngineSettings {
            listen_port: 0,
            ..settings.clone()
        };
        Engine::start(config(retry)).map_err(|e| format!("cannot start the engine: {first}; {e}"))
    })
}

type Res<T> = Result<T, String>;

#[derive(Serialize)]
struct AppInfo {
    state_dir: String,
    error: Option<String>,
    platform: &'static str,
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    updater_enabled: bool,
}

#[tauri::command]
fn get_app_info(state: State<'_, AppState>) -> AppInfo {
    AppInfo {
        state_dir: state.settings.state_dir().display().to_string(),
        error: lock(&state.startup_error).clone(),
        platform: std::env::consts::OS,
        #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
        updater_enabled: state.updates.enabled(),
    }
}

#[derive(Clone, Serialize)]
struct DesktopSnapshot {
    generation: u64,
    #[serde(flatten)]
    reply: ntops::SnapshotReply,
}

#[tauri::command]
async fn get_snapshot(state: State<'_, AppState>) -> Res<DesktopSnapshot> {
    let (engine, generation) = state.snapshot_source()?;
    let reply = ntops::get_snapshot(&engine, ntops::SnapshotArgs {}).await;
    Ok(DesktopSnapshot { generation, reply })
}

#[tauri::command]
async fn get_torrent_settings(
    state: State<'_, AppState>,
    id: TorrentId,
) -> Res<ntops::TorrentSettings> {
    ntops::get_torrent_settings(&*state.engine()?, ntops::TorrentArgs { id })
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn get_detail(
    state: State<'_, AppState>,
    id: TorrentId,
    general: bool,
    parts: DetailParts,
) -> Res<ntops::DetailReply> {
    ntops::get_detail(&*state.engine()?, ntops::DetailArgs { id, general, parts })
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn get_session_rate_history(
    state: State<'_, AppState>,
) -> Res<nt_api::snapshot::RateHistory> {
    ntops::get_session_rate_history(&*state.engine()?, ntops::SessionRateHistoryArgs {})
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn fetch_torrent_url(
    state: State<'_, AppState>,
    url: String,
    cookie: Option<String>,
) -> Res<ntops::FetchedTorrent> {
    ntops::fetch_torrent_url(
        &*state.engine()?,
        ntops::FetchTorrentUrlArgs { url, cookie },
    )
    .await
    .map_err(|error| error.message)
}

#[tauri::command]
async fn preview_torrent(
    path: PathBuf,
    page: Option<ntops::PreviewPageArgs>,
) -> Res<ntops::TorrentPreviewReply> {
    ntops::preview_torrent_path(path, page)
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn preview_torrent_bytes(
    metainfo: String,
    page: Option<ntops::PreviewPageArgs>,
) -> Res<ntops::TorrentPreviewReply> {
    ntops::preview_torrent_bytes(decode_metainfo(&metainfo)?, page)
        .await
        .map_err(|error| error.message)
}

#[tauri::command]
async fn torrent_selection_summary(
    path: PathBuf,
    rules: ntops::PreviewSelectionRules,
    folder: Option<ntops::PreviewFolder>,
) -> Res<ntops::PreviewSelectionSummary> {
    ntops::torrent_selection_summary_path(path, rules, folder)
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn torrent_selection_summary_bytes(
    metainfo: String,
    rules: ntops::PreviewSelectionRules,
    folder: Option<ntops::PreviewFolder>,
) -> Res<ntops::PreviewSelectionSummary> {
    ntops::torrent_selection_summary_bytes(decode_metainfo(&metainfo)?, rules, folder)
        .await
        .map_err(|error| error.message)
}

fn decode_metainfo(metainfo: &str) -> Res<Vec<u8>> {
    const LIMIT: usize = ntops::MAX_TORRENT_BYTES;
    const TOO_LARGE: &str = "Torrent file exceeds 32 MiB.";
    if metainfo.len() > LIMIT.div_ceil(3) * 4 {
        return Err(TOO_LARGE.into());
    }
    let bytes = STANDARD
        .decode(metainfo)
        .map_err(|_| "Invalid base64 torrent metainfo.".to_owned())?;
    if bytes.len() > LIMIT {
        return Err(TOO_LARGE.into());
    }
    Ok(bytes)
}

#[tauri::command]
async fn download_disk_space(path: PathBuf) -> Option<u64> {
    ntops::download_disk_space(path)
        .await
        .ok()
        .map(|space| space.available)
}

#[tauri::command]
#[allow(
    clippy::too_many_arguments,
    reason = "keep the existing flat Tauri arguments compatible"
)]
async fn add_torrent_file(
    state: State<'_, AppState>,
    path: String,
    save_path: String,
    paused: bool,
    preallocation: Option<Preallocation>,
    file_priorities: Option<Vec<(nt_api::FileIndex, nt_api::command::FilePriority)>>,
    preview_info_hash: Option<String>,
    skip_default: Option<ntops::SkipDefaultSelection>,
    selection_rules: Option<ntops::PreviewSelectionRules>,
) -> Res<()> {
    let save_path = PathBuf::from(save_path);
    let (default_preallocation, incomplete_path) = state.settings.add_defaults(&save_path);
    let path = PathBuf::from(path);
    let (source, file_priorities) = local_torrent_source(
        path,
        preview_info_hash,
        file_priorities.unwrap_or_default(),
        skip_default,
        selection_rules,
    )
    .await?;
    let cmd = Command::AddTorrent {
        source,
        incomplete_path,
        save_path,
        paused,
        preallocation: preallocation.or(Some(default_preallocation)),
        file_priorities,
        labels: Vec::new(),
    };
    state
        .engine()?
        .command(cmd)
        .await
        .map(|_| ())
        .map_err(|e| e.message)
}

async fn local_torrent_source(
    path: PathBuf,
    info_hash: Option<String>,
    priorities: Vec<(FileIndex, FilePriority)>,
    skip_default: Option<ntops::SkipDefaultSelection>,
    selection_rules: Option<ntops::PreviewSelectionRules>,
) -> Res<(MetainfoSource, Vec<(FileIndex, FilePriority)>)> {
    if info_hash.is_none() && skip_default.is_none() && selection_rules.is_none() {
        return Ok((MetainfoSource::Path(path), priorities));
    }
    let (bytes, files) =
        ntops::prepare_local_torrent(path, info_hash, priorities, skip_default, selection_rules)
            .await
            .map_err(|error| error.message)?;
    Ok((MetainfoSource::Bytes(bytes), files))
}

#[tauri::command]
#[allow(
    clippy::too_many_arguments,
    reason = "match the flat Tauri arguments of add_torrent_file"
)]
async fn add_torrent_bytes(
    state: State<'_, AppState>,
    metainfo: String,
    save_path: String,
    paused: bool,
    preallocation: Option<Preallocation>,
    file_priorities: Option<Vec<(FileIndex, FilePriority)>>,
    preview_info_hash: Option<String>,
    skip_default: Option<ntops::SkipDefaultSelection>,
    selection_rules: Option<ntops::PreviewSelectionRules>,
) -> Res<()> {
    let save_path = PathBuf::from(save_path);
    let (default_preallocation, incomplete_path) = state.settings.add_defaults(&save_path);
    let preallocation = preallocation.or(Some(default_preallocation));
    let (bytes, file_priorities) = ntops::prepare_torrent_upload(
        decode_metainfo(&metainfo)?,
        preview_info_hash,
        file_priorities.unwrap_or_default(),
        skip_default,
        selection_rules,
    )
    .await
    .map_err(|error| error.message)?;
    ntops::add_torrent_file(
        &*state.engine()?,
        ntops::AddTorrentFileArgs {
            bytes,
            save_path,
            incomplete_path,
            paused,
            preallocation,
            file_priorities,
            labels: Vec::new(),
        },
    )
    .await
    .map(|_| ())
    .map_err(|error| error.message)
}

#[tauri::command]
async fn add_magnet(
    state: State<'_, AppState>,
    uri: String,
    save_path: String,
    paused: bool,
    preallocation: Option<Preallocation>,
    file_priorities: Option<Vec<(nt_api::FileIndex, nt_api::command::FilePriority)>>,
) -> Res<()> {
    let save_path = PathBuf::from(save_path);
    let (default_preallocation, incomplete_path) = state.settings.add_defaults(&save_path);
    ntops::add_magnet(
        &*state.engine()?,
        ntops::AddMagnetArgs {
            uri,
            save_path,
            incomplete_path,
            paused,
            preallocation: preallocation.or(Some(default_preallocation)),
            file_priorities: file_priorities.unwrap_or_default(),
        },
    )
    .await
    .map_err(|e| e.message)
}

#[tauri::command]
async fn add_magnet_for_selection(
    state: State<'_, AppState>,
    uri: String,
    save_path: PathBuf,
    paused: bool,
) -> Res<ntops::AddedTorrent> {
    let (preallocation, incomplete_path) = state.settings.add_defaults(&save_path);
    ntops::add_magnet_for_selection(
        &*state.engine()?,
        ntops::AddMagnetArgs {
            uri,
            save_path,
            incomplete_path,
            paused,
            preallocation: Some(preallocation),
            file_priorities: Vec::new(),
        },
        None,
    )
    .await
    .map_err(|e| e.message)
}

#[tauri::command]
async fn get_magnet_files(
    state: State<'_, AppState>,
    id: TorrentId,
    page: Option<ntops::PreviewPageArgs>,
) -> Res<ntops::MagnetFilesReply> {
    ntops::get_magnet_files(&*state.engine()?, ntops::MagnetFilesArgs { id, page })
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn magnet_selection_summary(
    state: State<'_, AppState>,
    id: TorrentId,
    rules: ntops::PreviewSelectionRules,
    folder: Option<ntops::PreviewFolder>,
) -> Res<ntops::PreviewSelectionSummary> {
    ntops::magnet_selection_summary(
        &*state.engine()?,
        ntops::MagnetSelectionSummaryArgs { id, rules, folder },
    )
    .await
    .map_err(|e| e.message)
}

#[tauri::command]
async fn confirm_file_selection(
    state: State<'_, AppState>,
    id: TorrentId,
    files: Vec<(FileIndex, FilePriority)>,
    paused: bool,
    skip_default: Option<ntops::SkipDefaultSelection>,
    selection_rules: Option<ntops::PreviewSelectionRules>,
) -> Res<()> {
    ntops::confirm_file_selection(
        &*state.engine()?,
        ntops::ConfirmFileSelectionArgs {
            id,
            files,
            paused,
            skip_default,
            selection_rules,
        },
    )
    .await
    .map_err(|e| e.message)
}

#[tauri::command]
async fn cancel_file_selection(state: State<'_, AppState>, id: TorrentId) -> Res<()> {
    ntops::cancel_file_selection(&*state.engine()?, ntops::TorrentArgs { id })
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn pause(state: State<'_, AppState>, ids: Vec<TorrentId>) -> Res<()> {
    ntops::pause(&*state.engine()?, ntops::TorrentIdsArgs { ids })
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn resume(state: State<'_, AppState>, ids: Vec<TorrentId>) -> Res<()> {
    ntops::resume(&*state.engine()?, ntops::TorrentIdsArgs { ids })
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn remove(state: State<'_, AppState>, ids: Vec<TorrentId>, delete_files: bool) -> Res<()> {
    ntops::remove(&*state.engine()?, ntops::RemoveArgs { ids, delete_files })
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn recheck(state: State<'_, AppState>, ids: Vec<TorrentId>) -> Res<()> {
    ntops::recheck(&*state.engine()?, ntops::TorrentIdsArgs { ids })
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn force_reannounce(state: State<'_, AppState>, ids: Vec<TorrentId>) -> Res<()> {
    ntops::force_reannounce(&*state.engine()?, ntops::TorrentIdsArgs { ids })
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn replace_trackers(
    state: State<'_, AppState>,
    id: TorrentId,
    tiers: Vec<Vec<String>>,
    if_current: Option<TrackerRevision>,
) -> Res<()> {
    ntops::replace_trackers(
        &*state.engine()?,
        ntops::ReplaceTrackersArgs {
            id,
            tiers,
            if_current,
        },
    )
    .await
    .map_err(|error| error.message)
}

#[tauri::command]
async fn move_storage(state: State<'_, AppState>, id: TorrentId, save_path: String) -> Res<()> {
    ntops::move_storage(
        &*state.engine()?,
        ntops::MoveStorageArgs {
            id,
            save_path: PathBuf::from(save_path),
        },
    )
    .await
    .map_err(|e| e.message)
}

#[tauri::command]
async fn set_sequential(state: State<'_, AppState>, ids: Vec<TorrentId>, enabled: bool) -> Res<()> {
    ntops::set_sequential(&*state.engine()?, ntops::SetEnabledArgs { ids, enabled })
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn set_labels(
    state: State<'_, AppState>,
    ids: Vec<TorrentId>,
    labels: Vec<String>,
) -> Res<()> {
    ntops::set_labels(&*state.engine()?, ntops::SetLabelsArgs { ids, labels })
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn set_auto_managed(
    state: State<'_, AppState>,
    ids: Vec<TorrentId>,
    enabled: bool,
) -> Res<()> {
    ntops::set_auto_managed(&*state.engine()?, ntops::SetEnabledArgs { ids, enabled })
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn queue_move(state: State<'_, AppState>, ids: Vec<TorrentId>, to: QueueMove) -> Res<()> {
    ntops::queue_move(&*state.engine()?, ntops::QueueMoveArgs { ids, to })
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn set_torrent_limits(
    state: State<'_, AppState>,
    ids: Vec<TorrentId>,
    set_download: bool,
    download_kib: Option<u64>,
    set_upload: bool,
    upload_kib: Option<u64>,
) -> Res<()> {
    ntops::set_torrent_limits(
        &*state.engine()?,
        ntops::SetTorrentLimitsArgs {
            ids,
            set_download,
            download_kib,
            set_upload,
            upload_kib,
        },
    )
    .await
    .map_err(|e| e.message)
}

#[tauri::command]
async fn set_seeding_goals(
    state: State<'_, AppState>,
    ids: Vec<TorrentId>,
    goals: ntops::SeedingGoalsPatch,
) -> Res<()> {
    ntops::set_seeding_goals(&*state.engine()?, ntops::SetSeedingGoalsArgs { ids, goals })
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn clear_seeding_goals(state: State<'_, AppState>, ids: Vec<TorrentId>) -> Res<()> {
    ntops::clear_seeding_goals(&*state.engine()?, ntops::TorrentIdsArgs { ids })
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn set_file_priorities(
    state: State<'_, AppState>,
    id: TorrentId,
    files: Vec<(FileIndex, FilePriority)>,
) -> Res<()> {
    ntops::set_file_priorities(
        &*state.engine()?,
        ntops::SetFilePrioritiesArgs { id, files },
    )
    .await
    .map_err(|e| e.message)
}

#[tauri::command]
async fn save_torrent(state: State<'_, AppState>, id: TorrentId, path: String) -> Res<()> {
    state
        .engine()?
        .save_torrent(id, PathBuf::from(path))
        .await
        .map_err(|e| e.message)
}

#[tauri::command]
async fn magnet_uri(state: State<'_, AppState>, id: TorrentId) -> Res<Option<String>> {
    Ok(state.engine()?.magnet_uri(id).await)
}

/// Shows a download in the system file manager: the content itself if it exists, else its folder.
#[tauri::command]
fn reveal(save_path: String, name: String) -> Res<()> {
    let base = PathBuf::from(&save_path);
    let content = base.join(&name);
    let target = if content.exists() { content } else { base };
    tauri_plugin_opener::reveal_item_in_dir(target).map_err(|e| e.to_string())
}

#[derive(Serialize)]
struct SettingsView {
    #[serde(flatten)]
    settings: AppSettings,
    network_interface_supported: bool,
}

#[tauri::command]
fn get_settings(state: State<'_, AppState>) -> SettingsView {
    SettingsView {
        settings: state.settings.app(),
        network_interface_supported: NetworkInterface::is_supported(),
    }
}

#[tauri::command]
async fn get_network_interfaces() -> Res<Vec<nt_engine::NetworkInterfaceInfo>> {
    tokio::task::spawn_blocking(nt_engine::network_interfaces)
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())
}

/// Result of `set_settings`: the settings are saved either way.
#[derive(Serialize)]
struct SettingsReply {
    /// The engine needs a restart to apply them.
    restart: bool,
    /// The live settings could not be applied to the running engine.
    warning: Option<String>,
}

/// Saves the settings. A failure to apply the live part is a warning, not an error, because
/// the settings are already saved and in effect for the next start.
#[tauri::command]
async fn set_settings(
    state: State<'_, AppState>,
    baseline: AppSettings,
    settings: AppSettings,
) -> Res<SettingsReply> {
    let warning = state
        .settings
        .update_app(|| state.engine().ok(), baseline, settings)
        .await?;
    let restart =
        AppSettings::engine_restart_needed(&state.settings.app().engine, &lock(&state.active));
    Ok(SettingsReply { restart, warning })
}

#[tauri::command]
async fn get_remote_access(state: State<'_, AppState>) -> Res<RemoteAccessStatus> {
    let server = &state.remote;
    let _operation = server.operation().await?;
    let config = state.settings.snapshot().remote_access;
    Ok(server.status(&config).await)
}

#[tauri::command]
async fn set_remote_access(
    state: State<'_, AppState>,
    request: tauri::ipc::Request<'_>,
) -> Res<RemoteAccessStatus> {
    let tauri::ipc::InvokeBody::Json(body) = request.body() else {
        return Err("Expected a JSON remote access object.".into());
    };
    let update = RemoteAccessUpdate::deserialize(body)
        .map_err(|_| "Invalid remote access settings.".to_owned())?;
    let server = &state.remote;
    let _operation = server.operation().await?;
    let store = Arc::clone(&state.settings);
    let permit = Arc::clone(&store.edits)
        .acquire_owned()
        .await
        .map_err(|e| e.to_string())?;
    let (config, changed) = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let mut next = store.snapshot();
        let config = update.apply(&next.remote_access)?;
        let changed = next.remote_access.listener_changed(&config);
        if next.remote_access != config {
            next.remote_access = config.clone();
            store.persist(next)?;
        }
        Ok::<_, String>((config, changed))
    })
    .await
    .map_err(|e| e.to_string())??;
    if changed || (config.enabled && !server.is_running()) {
        server
            .restart(
                &config,
                state.engine(),
                Arc::clone(&state.settings),
                state.removal_toasts.clone(),
            )
            .await;
    }
    Ok(server.status(&config).await)
}

#[tauri::command]
async fn restart_engine(state: State<'_, AppState>) -> Res<()> {
    state.settings.require_loaded()?;
    let server = &state.remote;
    let _operation = server.operation().await?;
    server.stop().await;
    let permit = state
        .settings
        .edits
        .acquire()
        .await
        .map_err(|e| e.to_string())?;
    state.settings.stop_watcher().await;
    let old = lock(&state.engine).engine.take();
    if let Some(old) = old {
        old.shutdown().await;
    }
    let app_settings = state.settings.snapshot();
    let result = match start_engine(state.settings.state_dir(), &app_settings.app.engine) {
        Ok(engine) => {
            let engine = Arc::new(engine);
            if let Err(e) = apply_live(&engine, &app_settings.app).await {
                tracing::warn!("cannot apply live settings: {e}");
            }
            state
                .settings
                .start_watcher(Arc::clone(&engine), &app_settings.app);
            {
                let mut slot = lock(&state.engine);
                slot.generation += 1;
                slot.engine = Some(Arc::clone(&engine));
            }
            *lock(&state.active) = app_settings.app.engine;
            *lock(&state.startup_error) = None;
            Ok(engine)
        }
        Err(e) => {
            *lock(&state.startup_error) = Some(e.clone());
            Err(e)
        }
    };
    drop(permit);
    server
        .restart(
            &app_settings.remote_access,
            result.clone(),
            Arc::clone(&state.settings),
            state.removal_toasts.clone(),
        )
        .await;
    result.map(|_| ())
}

#[derive(Deserialize)]
struct CreateRequest {
    source: PathBuf,
    output: PathBuf,
    format: CreateFormat,
    piece_size: Option<u32>,
    trackers: String,
    web_seeds: String,
    comment: String,
    private: bool,
    overwrite: bool,
}

#[derive(Serialize)]
struct CreatedInfo {
    output: String,
    name: String,
    total_bytes: u64,
    magnet: String,
}

#[tauri::command]
async fn create_torrent_cmd(
    app: AppHandle,
    state: State<'_, AppState>,
    req: CreateRequest,
) -> Res<CreatedInfo> {
    let token = CancelToken::default();
    *lock(&state.create_cancel) = Some(token.clone());
    let opts = CreateOptions {
        source: req.source,
        output: req.output,
        format: req.format,
        piece_size: req.piece_size,
        trackers: parse_tiers(&req.trackers),
        web_seeds: req
            .web_seeds
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(str::to_owned)
            .collect(),
        comment: Some(req.comment.trim().to_owned()).filter(|c| !c.is_empty()),
        private: req.private,
        overwrite: req.overwrite,
    };
    // Hashing runs on the engine's pools, driven from a blocking thread, never a worker.
    let job = tauri::async_runtime::spawn_blocking(move || {
        let mut last = Instant::now();
        create_torrent(&opts, &token, |p| {
            let done = p.bytes_hashed >= p.total_bytes;
            if done || last.elapsed() >= Duration::from_millis(100) {
                last = Instant::now();
                let _ = app.emit(
                    "create-progress",
                    serde_json::json!({ "hashed": p.bytes_hashed, "total": p.total_bytes }),
                );
            }
        })
    })
    .await;
    *lock(&state.create_cancel) = None;
    match job {
        Ok(Ok(c)) => Ok(CreatedInfo {
            output: c.output.display().to_string(),
            name: c.name,
            total_bytes: c.total_bytes,
            magnet: c.magnet,
        }),
        Ok(Err(e)) => Err(e.to_string()),
        Err(e) => Err(format!("create task failed: {e}")),
    }
}

#[tauri::command]
fn cancel_create(state: State<'_, AppState>) {
    if let Some(t) = lock(&state.create_cancel).as_ref() {
        t.cancel();
    }
}

#[tauri::command]
fn take_pending(state: State<'_, AppState>) -> Vec<OpenRequest> {
    std::mem::take(&mut *lock(&state.pending))
}

fn show_main(app: &AppHandle) {
    if let Some(w) = app.get_webview_window("main") {
        let _ = w.show();
        let _ = w.unminimize();
        let _ = w.set_focus();
    }
}

fn push_open(app: &AppHandle, req: OpenRequest) {
    let state = app.state::<AppState>();
    {
        let mut pending = lock(&state.pending);
        if !pending.contains(&req) {
            pending.push(req);
        }
    }
    show_main(app);
    let _ = app.emit("open-request", ());
}

fn has_ascii_prefix(arg: &str, prefix: &str) -> bool {
    arg.as_bytes()
        .get(..prefix.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(prefix.as_bytes()))
}

/// A magnet link or a path to a `.torrent` file, from argv.
fn parse_open_arg(arg: &str) -> Option<OpenRequest> {
    if has_ascii_prefix(arg, "magnet:?") {
        Some(OpenRequest::Magnet {
            value: arg.to_owned(),
        })
    } else if Path::new(arg)
        .extension()
        .is_some_and(|e| e.eq_ignore_ascii_case("torrent"))
    {
        Some(OpenRequest::File {
            value: arg.to_owned(),
        })
    } else {
        None
    }
}

fn parse_open_url(url: &url::Url) -> Option<OpenRequest> {
    if url.scheme() == "file" {
        let path = url.to_file_path().ok()?;
        parse_open_arg(&path.to_string_lossy())
    } else {
        parse_open_arg(url.as_str())
    }
}

fn open_arg(app: &AppHandle, arg: &str) {
    if let Some(request) = parse_open_arg(arg) {
        push_open(app, request);
    }
}

fn open_url(app: &AppHandle, url: &url::Url) {
    if let Some(request) = parse_open_url(url) {
        push_open(app, request);
    }
}

fn toggle_main(app: &AppHandle) {
    match app.get_webview_window("main") {
        Some(w) if w.is_visible().unwrap_or(false) && w.is_focused().unwrap_or(false) => {
            let _ = w.hide();
        }
        _ => show_main(app),
    }
}

fn setup_tray(app: &AppHandle) -> tauri::Result<()> {
    let toggle = MenuItem::with_id(app, "toggle", "Show / Hide", true, None::<&str>)?;
    let quit = MenuItem::with_id(app, "quit", "Quit nertorrent", true, None::<&str>)?;
    let menu = Menu::with_items(app, &[&toggle, &PredefinedMenuItem::separator(app)?, &quit])?;
    TrayIconBuilder::with_id("main")
        .icon(Image::from_bytes(include_bytes!("../icons/tray.png"))?)
        .icon_as_template(true)
        .tooltip("nerTorrent")
        .menu(&menu)
        .on_menu_event(|app, event| match event.id.as_ref() {
            "toggle" => toggle_main(app),
            "quit" => app.exit(0),
            _ => {}
        })
        .build(app)?;
    Ok(())
}

#[derive(Default)]
struct SnapshotPublisher {
    removal_toasts: ntops::RemovalToasts,
    last_sent: Option<(u64, u64)>,
}

impl SnapshotPublisher {
    fn sample(
        &mut self,
        generation: u64,
        reply: ntops::SnapshotReply,
        alerts: &[nt_api::alert::Alert],
    ) -> (Option<DesktopSnapshot>, Vec<String>) {
        if self.last_sent.is_some_and(|(last, _)| last != generation) {
            self.removal_toasts = ntops::RemovalToasts::default();
        }
        let messages = self.removal_toasts.messages(alerts, &reply.snapshot);
        let key = (generation, reply.snapshot.version);
        let snapshot =
            (self.last_sent != Some(key)).then_some(DesktopSnapshot { generation, reply });
        self.last_sent = Some(key);
        (snapshot, messages)
    }
}

fn notify_finished_downloads<'a>(
    app: &AppHandle,
    permission_granted: &mut bool,
    titles: impl Iterator<Item = &'a str>,
) {
    let mut titles = titles.peekable();
    if titles.peek().is_none() {
        return;
    }
    let native = app.notification();
    if !*permission_granted {
        // The plugin delegates desktop authorization to the OS on first delivery.
        *permission_granted = match native.request_permission() {
            Ok(state) => state == PermissionState::Granted,
            Err(error) => {
                tracing::warn!(%error, "could not request notification permission");
                false
            }
        };
    }
    // Consume every completion, even if permission isn't available.
    for title in titles {
        if *permission_granted
            && let Err(error) = native
                .builder()
                .title(title)
                .body("Download finished")
                .show()
        {
            tracing::warn!(%error, "could not show download notification");
        }
    }
}

fn push_snapshots(app: AppHandle, mut notifications: DownloadNotifications) {
    tauri::async_runtime::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut publisher = SnapshotPublisher::default();
        let mut notification_permission = false;
        loop {
            tick.tick().await;
            let state = app.state::<AppState>();
            let Ok((engine, generation)) = state.snapshot_source() else {
                continue;
            };
            // This loop drains alerts for both desktop IPC and web SSE. Names come from
            // earlier ticks, so a torrent removed since still has one.
            let alerts = engine.drain_alerts(256).await;
            let reply = ntops::SnapshotReply::read(&engine);
            notify_finished_downloads(
                &app,
                &mut notification_permission,
                notifications.finished(
                    &reply.snapshot,
                    &alerts,
                    state.settings.notify_download_finished(),
                ),
            );
            let (snapshot, messages) = publisher.sample(generation, reply, &alerts);
            for message in messages {
                let _ = app.emit("toast-error", &message);
                let _ = state.removal_toasts.send(message);
            }
            if let Some(snapshot) = snapshot {
                let _ = app.emit("snapshot", snapshot);
            }
        }
    });
}

fn main() {
    #[cfg(target_os = "macos")]
    let malloc_reexec = macos_startup::enable_malloc_space_efficient();

    // Both rustls providers are compiled in (the updater enables `ring`); pick the engine's
    // aws-lc-rs before the engine or the updater builds an HTTPS client.
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let builder = tauri::Builder::default()
        .plugin(tauri_plugin_single_instance::init(|app, args, _cwd| {
            // Magnet links arrive through the deep-link plugin; files and bare args here.
            for a in args.iter().skip(1) {
                if !has_ascii_prefix(a, "magnet:") {
                    open_arg(app, a);
                }
            }
            show_main(app);
        }))
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_deep_link::init())
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_notification::init());
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    let builder = builder
        .plugin(tauri_plugin_updater::Builder::new().build())
        .plugin(tauri_plugin_process::init());

    let app = builder
        .invoke_handler(tauri::generate_handler![
            get_app_info,
            get_snapshot,
            get_detail,
            get_session_rate_history,
            get_torrent_settings,
            recheck,
            force_reannounce,
            replace_trackers,
            move_storage,
            set_sequential,
            set_labels,
            set_auto_managed,
            queue_move,
            set_torrent_limits,
            set_seeding_goals,
            clear_seeding_goals,
            set_file_priorities,
            fetch_torrent_url,
            preview_torrent,
            preview_torrent_bytes,
            torrent_selection_summary,
            torrent_selection_summary_bytes,
            download_disk_space,
            add_torrent_file,
            add_torrent_bytes,
            add_magnet,
            add_magnet_for_selection,
            get_magnet_files,
            magnet_selection_summary,
            confirm_file_selection,
            cancel_file_selection,
            pause,
            resume,
            remove,
            save_torrent,
            magnet_uri,
            reveal,
            get_settings,
            get_network_interfaces,
            set_settings,
            get_remote_access,
            set_remote_access,
            restart_engine,
            create_torrent_cmd,
            cancel_create,
            take_pending,
            #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
            updates::update_status,
            #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
            updates::update_check,
            #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
            updates::update_install,
            #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
            updates::update_dismiss,
        ])
        .setup(move |app| {
            use tauri_plugin_deep_link::DeepLinkExt;
            let log_dir = app.path().app_log_dir();
            let log_file = logging::init(log_dir.as_ref().ok().cloned());
            if let Err(error) = log_dir {
                tracing::warn!(%error, "could not locate the desktop log directory");
            }
            #[cfg(target_os = "macos")]
            if let Err(error) = malloc_reexec {
                tracing::debug!(%error, "could not enable MallocSpaceEfficient at startup");
            }
            let config_dir = app.path().app_config_dir()?;
            let settings_path = config_dir.join("settings.json");
            let loaded = settings::load(&settings_path).map_err(|error| {
                format!("Cannot load desktop settings at {}: {error}. Repair the file and relaunch nerTorrent.", settings_path.display())
            });
            let store = Arc::new(SettingsStore::new(settings_path, loaded));
            let settings = store.snapshot();
            let mut notifications = DownloadNotifications::default();
            let start = store.require_loaded().and_then(|()| start_engine(store.state_dir(), &settings.app.engine));
            let (engine, error) = match start {
                Ok(e) => {
                    notifications = DownloadNotifications::from_startup(&e.snapshot());
                    let e = Arc::new(e);
                    tauri::async_runtime::block_on(async {
                        if let Err(err) = apply_live(&e, &settings.app).await {
                            tracing::warn!("cannot apply live settings: {err}");
                        }
                        store.start_watcher(Arc::clone(&e), &settings.app);
                    });
                    (Some(e), None)
                }
                Err(e) => {
                    tracing::error!("{e}");
                    (None, Some(e))
                }
            };
            app.manage(AppState {
                engine: Mutex::new(EngineSlot {
                    engine,
                    generation: 0,
                }),
                active: Mutex::new(settings.app.engine.clone()),
                settings: store,
                remote: RemoteServer::default(),
                removal_toasts: broadcast::channel(remote::TOAST_CAPACITY).0,
                startup_error: Mutex::new(error),
                pending: Mutex::new(Vec::new()),
                create_cancel: Mutex::new(None),
                log_file,
                #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
                updates: updates::Updates::new(app.config()),
            });
            setup_tray(app.handle())?;
            let state = app.state::<AppState>();
            let config = state.settings.snapshot().remote_access;
            tauri::async_runtime::block_on(async {
                state
                    .remote
                    .restart(
                        &config,
                        state.engine(),
                        Arc::clone(&state.settings),
                        state.removal_toasts.clone(),
                    )
                    .await;
            });
            push_snapshots(app.handle().clone(), notifications);
            #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
            updates::schedule(app.handle());

            let handle = app.handle().clone();
            app.deep_link().on_open_url(move |event| {
                for url in event.urls() {
                    open_url(&handle, &url);
                }
            });
            if let Ok(Some(urls)) = app.deep_link().get_current() {
                for url in urls {
                    open_url(app.handle(), &url);
                }
            }
            #[cfg(any(target_os = "linux", all(debug_assertions, windows)))]
            let _ = app.deep_link().register("magnet");
            for a in std::env::args().skip(1) {
                open_arg(app.handle(), &a);
            }
            Ok(())
        })
        .on_window_event(|window, event| {
            // Closing the window keeps the app (and its downloads) running in the tray.
            if let WindowEvent::CloseRequested { api, .. } = event {
                api.prevent_close();
                let _ = window.hide();
            }
        })
        .build(tauri::generate_context!());
    let app = match app {
        Ok(app) => app,
        Err(e) => {
            eprintln!("nerTorrent failed to start: {e}");
            std::process::exit(1);
        }
    };
    app.run(|app, event| match event {
        #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
        RunEvent::ExitRequested { code, api, .. } if code != Some(tauri::RESTART_EXIT_CODE) => {
            if !app.state::<AppState>().updates.can_quit() {
                api.prevent_exit();
            }
        }
        RunEvent::Exit => app.state::<AppState>().shutdown_blocking(),
        #[cfg(target_os = "macos")]
        RunEvent::Reopen { .. } => show_main(app),
        #[cfg(target_os = "macos")]
        RunEvent::Opened { urls } => {
            for url in &urls {
                open_url(app, url);
            }
        }
        _ => {}
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    // The preview pool has two slots and rejects excess work instead of queueing it.
    static PREVIEW_TESTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[tokio::test]
    async fn preview_command_reads_local_metainfo_and_checks_size() {
        let _preview = PREVIEW_TESTS.lock().await;
        let dir = tempfile::tempdir().expect("preview directory");
        let path = dir.path().join("test.torrent");
        let torrent = b"d4:infod6:lengthi1e4:name8:tiny.txt12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrstee";
        std::fs::write(&path, torrent).expect("write torrent");
        let ntops::TorrentPreviewReply::Legacy(preview) = preview_torrent(path.clone(), None)
            .await
            .expect("preview valid torrent")
        else {
            panic!("expected legacy preview");
        };
        assert_eq!(preview.name, "tiny.txt");
        assert_eq!(preview.total_size, 1);
        assert_eq!(preview.files[0].index, FileIndex(0));
        assert_eq!(preview.files[0].path, ["tiny.txt"]);
        assert_eq!(preview.files[0].size, 1);

        std::fs::write(&path, b"invalid").expect("write invalid torrent");
        assert!(
            preview_torrent(path.clone(), None)
                .await
                .expect_err("reject invalid torrent")
                .contains("not a valid torrent")
        );

        std::fs::File::create(&path)
            .expect("open oversized file")
            .set_len(ntops::MAX_TORRENT_BYTES as u64 + 1)
            .expect("extend sparse file");
        assert_eq!(
            preview_torrent(path, None)
                .await
                .expect_err("reject oversized torrent"),
            "Torrent file exceeds 32 MiB."
        );
    }

    mod preview_fixture {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../nt-ops/tests/fixtures/preview.rs"
        ));
    }

    mod torrent_bytes;

    #[tokio::test]
    async fn preview_command_and_add_reject_changed_local_metainfo_between_pages() {
        let _preview = PREVIEW_TESTS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.torrent");
        std::fs::write(
            &path,
            preview_fixture::files_with_directories("torrent-a", 121, "", true, |index| {
                (index == 120).then_some("extras")
            }),
        )
        .unwrap();
        let legacy = preview_torrent(path.clone(), None).await.unwrap_err();
        assert!(legacy.contains("Paged preview required"));
        let page: ntops::PreviewPageArgs = serde_json::from_value(serde_json::json!({})).unwrap();
        let first = preview_torrent(path.clone(), Some(page)).await.unwrap();
        let first = serde_json::to_value(first).unwrap();
        assert_eq!(first["files_total"], 121);
        assert_eq!(first["files"].as_array().unwrap().len(), 120);
        assert_eq!(first["files"][0]["path"], serde_json::json!(["file-0"]));
        let next = serde_json::json!({
            "cursor": first["next_cursor"], "infoHash": first["info_hash"],
        });
        let hash = first["info_hash"].as_str().unwrap();
        let wanted = serde_json::from_value(first["next_cursor"].clone()).unwrap();
        let rules = || ntops::PreviewSelectionRules {
            info_hash: hash.into(),
            default_wanted: false,
            edits: vec![ntops::PreviewSelectionEdit {
                index: wanted,
                folder_depth: None,
                wanted: Some(true),
                priority: None,
            }],
        };
        assert_eq!(
            torrent_selection_summary(path.clone(), rules(), None)
                .await
                .unwrap(),
            ntops::PreviewSelectionSummary {
                selected: 1,
                size: 1,
                folder: None,
            }
        );
        let folder = || ntops::PreviewFolder {
            index: wanted,
            folder_depth: 1,
        };
        assert_eq!(
            torrent_selection_summary(path.clone(), rules(), Some(folder()))
                .await
                .unwrap()
                .folder,
            Some(ntops::PreviewFolderSummary {
                selected: 1,
                count: 1,
            })
        );
        let invalid = preview_torrent(
            path.clone(),
            Some(ntops::PreviewPageArgs {
                cursor: Some("invalid".into()),
                info_hash: Some(hash.into()),
                filter: None,
            }),
        )
        .await
        .unwrap_err();
        assert!(invalid.contains("Invalid preview cursor"));
        std::fs::write(
            &path,
            preview_fixture::many_files("torrent-b", 121, "", true),
        )
        .unwrap();
        let page = Some(serde_json::from_value(next).unwrap());
        assert!(
            torrent_selection_summary(path.clone(), rules(), Some(folder()))
                .await
                .unwrap_err()
                .contains("metadata changed")
        );
        assert!(
            preview_torrent(path.clone(), page)
                .await
                .unwrap_err()
                .contains("metadata changed")
        );
        let submit = local_torrent_source(
            path.clone(),
            Some(hash.into()),
            vec![(FileIndex(1), FilePriority::High)],
            None,
            None,
        )
        .await;
        assert!(matches!(submit, Err(message) if message.contains("metadata changed")));
        let submit = local_torrent_source(
            path,
            None,
            Vec::new(),
            Some(ntops::SkipDefaultSelection {
                info_hash: hash.into(),
                exceptions: vec![(FileIndex(1), FilePriority::High)],
            }),
            None,
        )
        .await;
        assert!(matches!(submit, Err(message) if message.contains("metadata changed")));
    }

    #[test]
    fn start_engine_reports_a_locked_state_directory_once() {
        let dir = tempfile::tempdir().expect("state directory");
        let lock = std::fs::File::create(dir.path().join(".lock")).expect("lock file");
        lock.try_lock().expect("exclusive state directory lock");

        assert_eq!(
            start_engine(dir.path(), &EngineSettings::default()).expect_err("directory in use"),
            format!(
                "cannot start the engine: state directory {} is in use by another nertorrent instance",
                dir.path()
                    .canonicalize()
                    .expect("canonical state directory")
                    .display()
            )
        );
    }

    #[test]
    fn open_arg_handles_utf8_crossing_the_magnet_prefix_boundary() {
        let path = "abcdefgé.TORRENT";
        assert!(!path.is_char_boundary("magnet:?".len()));
        assert_eq!(
            parse_open_arg(path),
            Some(OpenRequest::File { value: path.into() })
        );
        assert_eq!(parse_open_arg("abcdefgé.txt"), None);
        let magnet = "MaGnEt:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567";
        assert_eq!(
            parse_open_arg(magnet),
            Some(OpenRequest::Magnet {
                value: magnet.into()
            })
        );
    }

    #[test]
    fn open_file_url_handles_utf8_crossing_the_magnet_prefix_boundary() {
        #[cfg(windows)]
        let path = r"C:\abcdé.torrent";
        #[cfg(not(windows))]
        let path = "/abcdefé.torrent";
        assert!(!path.is_char_boundary("magnet:?".len()));
        let url = url::Url::from_file_path(path).expect("valid absolute file path");
        assert_eq!(
            parse_open_url(&url),
            Some(OpenRequest::File { value: path.into() })
        );
    }

    #[test]
    fn main_window_does_not_grant_the_default_opener_capability() {
        let capability: serde_json::Value =
            serde_json::from_str(include_str!("../capabilities/default.json"))
                .expect("valid main window capability");
        let permissions = capability["permissions"]
            .as_array()
            .expect("permission list");
        assert!(
            !permissions
                .iter()
                .any(|permission| permission == "opener:default")
        );
    }

    #[test]
    fn publisher_sends_status_only_updates_and_accepts_a_lower_version_on_restart() {
        let mut publisher = SnapshotPublisher::default();
        let sample = |version, utp_connections| ntops::SnapshotReply {
            snapshot: Arc::new(nt_api::snapshot::Snapshot {
                version,
                ..Default::default()
            }),
            status: nt_engine::EngineStatus {
                utp_connections,
                ..Default::default()
            },
        };

        assert!(publisher.sample(1, sample(8, 0), &[]).0.is_some());
        let (update, _) = publisher.sample(1, sample(9, 1), &[]);
        let wire = serde_json::to_value(update.expect("status-only publication"))
            .expect("serializable desktop snapshot");
        assert_eq!(wire["generation"], 1);
        assert_eq!(wire["snapshot"]["version"], "9");
        assert_eq!(wire["status"]["utp_connections"], 1);
        assert!(publisher.sample(1, sample(9, 1), &[]).0.is_none());

        let (restart, _) = publisher.sample(2, sample(1, 0), &[]);
        let wire = serde_json::to_value(restart.expect("restarted engine publication"))
            .expect("serializable desktop snapshot");
        assert_eq!(wire["generation"], 2);
        assert_eq!(wire["snapshot"]["version"], "1");
        assert_eq!(wire["status"]["utp_connections"], 0);
        assert!(publisher.sample(2, sample(1, 0), &[]).0.is_none());
    }

    #[tokio::test]
    async fn disk_space_uses_the_download_path_and_rejects_files() {
        let path = std::env::temp_dir();
        assert!(
            download_disk_space(path.join("future/subdirectory"))
                .await
                .is_some()
        );
        let file = std::env::current_exe().unwrap();
        assert!(download_disk_space(file).await.is_none());
    }

    #[test]
    fn publisher_sends_alerts_at_equal_versions_and_clears_names_on_restart() {
        use nt_api::alert::Alert;
        use nt_api::command::CommandErrorCode;
        use nt_api::snapshot::{Snapshot, TorrentRow, TorrentSnapshot, TorrentState};

        let mut publisher = SnapshotPublisher::default();
        let id = TorrentId(1);
        let mut listed = Snapshot {
            version: 1,
            ..Default::default()
        };
        listed.torrents.insert(
            id,
            TorrentSnapshot::new(TorrentRow::new(
                id,
                "first engine's torrent".into(),
                PathBuf::new(),
                TorrentState::Paused,
            )),
        );
        publisher.sample(
            1,
            ntops::SnapshotReply {
                snapshot: Arc::new(listed),
                status: Default::default(),
            },
            &[],
        );
        let removed = ntops::SnapshotReply {
            snapshot: Arc::new(Snapshot {
                version: 2,
                ..Default::default()
            }),
            status: Default::default(),
        };
        publisher.sample(1, removed.clone(), &[]);

        let alerts = [Alert::TorrentError {
            id,
            code: CommandErrorCode::Io,
        }];
        let (update, messages) = publisher.sample(1, removed.clone(), &alerts);
        assert!(update.is_none());
        assert_eq!(messages.len(), 1);
        assert!(messages[0].starts_with("Removing first engine's torrent"));

        let (update, messages) = publisher.sample(2, removed, &alerts);
        assert!(update.is_some());
        assert_eq!(messages.len(), 1);
        assert!(messages[0].starts_with("Removing a removed torrent"));
    }
}
