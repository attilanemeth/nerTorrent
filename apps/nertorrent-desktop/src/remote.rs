//! Desktop listener lifecycle, IPC contract and policy for the native web API.

use std::collections::BTreeSet;
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, SocketAddrV4};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use nt_api::TorrentId;
use nt_engine::Engine;
use ntops::{ProxyView, apply_proxy_update};
use ntweb::auth::{Credentials, PasswordHash, SharedThrottle};
use ntweb::paths::{AuthorizedPath, PathError, authorize_path};
use ntweb::{ApiHost, ConfirmSheet, SessionSettings, SessionSettingsError, Web, WebConfig};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, SemaphorePermit, broadcast, oneshot};
use tokio::task::JoinHandle;

use crate::download_notifications::{SheetConfirmation, SuspiciousNotifications};
use crate::playback::PlaybackService;
use crate::settings::{QueueSettings, RemoteAccessSettings, SavedSettings};
use crate::settings_store::SettingsStore;
use crate::{Res, lock};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct RemoteAccessUpdate {
    enabled: bool,
    port: u16,
    allow_lan: bool,
    username: String,
    password: Option<String>,
    allowed_dirs: Vec<PathBuf>,
}

impl RemoteAccessUpdate {
    /// Validates the update and derives any new password verifier on a blocking worker.
    pub(crate) fn apply(self, old: &RemoteAccessSettings) -> Res<RemoteAccessSettings> {
        if self.allowed_dirs.iter().any(|path| !path.is_absolute()) {
            return Err("Allowed directories must be absolute paths.".into());
        }
        let password = match self.password {
            Some(password) if password.is_empty() => None,
            Some(password) => Some(
                PasswordHash::new(&password).map_err(|e| format!("Cannot set password: {e}"))?,
            ),
            None => old.password.clone(),
        };
        let update = RemoteAccessSettings {
            enabled: self.enabled,
            port: self.port,
            allow_lan: self.allow_lan,
            username: self.username,
            password,
            allowed_dirs: self.allowed_dirs,
        };
        update.validate()?;
        Ok(update)
    }
}

impl RemoteAccessSettings {
    fn validate(&self) -> Res<()> {
        if self.username.is_empty()
            || self.username.contains(':')
            || self.username.contains(char::is_control)
        {
            return Err(
                "The username must not be empty or contain ':' or control characters.".into(),
            );
        }
        if self.enabled && self.password.is_none() {
            return Err("A password is required to enable remote access.".into());
        }
        Ok(())
    }

    pub(crate) fn listener_changed(&self, next: &Self) -> bool {
        self.enabled != next.enabled
            || self.port != next.port
            || self.allow_lan != next.allow_lan
            || self.username != next.username
            || self.password != next.password
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RemoteAccessStatus {
    enabled: bool,
    port: u16,
    allow_lan: bool,
    username: String,
    password_set: bool,
    allowed_dirs: Vec<PathBuf>,
    running: bool,
    urls: Vec<String>,
    error: Option<String>,
}

pub(crate) struct RemoteServer {
    changes: Semaphore,
    runtime: Mutex<Runtime>,
    throttle: SharedThrottle,
    pub(crate) suspicious_notifications: Arc<Mutex<SuspiciousNotifications>>,
}

#[derive(Default)]
struct Runtime {
    running: Option<Running>,
    error: Option<String>,
}

impl Default for RemoteServer {
    fn default() -> Self {
        Self {
            changes: Semaphore::new(1),
            runtime: Mutex::default(),
            throttle: SharedThrottle::default(),
            suspicious_notifications: Arc::default(),
        }
    }
}

struct Running {
    task: JoinHandle<std::io::Result<()>>,
    stop: oneshot::Sender<()>,
    port: u16,
}

pub(crate) const TOAST_CAPACITY: usize = 8;

impl RemoteServer {
    /// Serializes the desktop operations that coordinate settings, engine and listener.
    pub(crate) async fn operation(&self) -> Res<SemaphorePermit<'_>> {
        self.changes.acquire().await.map_err(|e| e.to_string())
    }

    /// Marks shutdown complete while the shutdown caller still owns the operation permit.
    pub(crate) fn close_operations(&self) {
        self.changes.close();
    }

    pub(crate) fn is_running(&self) -> bool {
        active_port(&lock(&self.runtime)).is_some()
    }

    pub(crate) async fn restart(
        &self,
        config: &RemoteAccessSettings,
        engine: Res<(Arc<Engine>, u64)>,
        settings: Arc<SettingsStore>,
        toasts: broadcast::Sender<String>,
        playback: PlaybackService,
    ) {
        self.stop().await;
        if config.enabled
            && let Err(error) = self.start(config, engine, settings, toasts, playback).await
        {
            tracing::warn!(%error, "cannot start desktop remote access");
            lock(&self.runtime).error = Some(error);
        }
    }

    async fn start(
        &self,
        config: &RemoteAccessSettings,
        engine: Res<(Arc<Engine>, u64)>,
        settings: Arc<SettingsStore>,
        toasts: broadcast::Sender<String>,
        playback: PlaybackService,
    ) -> Res<()> {
        let password = config
            .password
            .clone()
            .ok_or("A password is required to enable remote access.")?;
        let (engine, generation) = engine?;
        let ip = if config.allow_lan {
            Ipv4Addr::UNSPECIFIED
        } else {
            Ipv4Addr::LOCALHOST
        };
        let addr = SocketAddrV4::new(ip, config.port);
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|e| format!("Cannot listen on {addr}: {e}"))?;
        let addr = listener.local_addr().map_err(|e| e.to_string())?;
        if config.allow_lan {
            tracing::warn!(
                "web UI on {addr} without TLS: use it only on a trusted network or behind a TLS proxy"
            );
        }
        let speed_updates = settings.speed_updates();
        let host = Arc::new(DesktopHost::new(
            settings,
            Arc::clone(&engine),
            generation,
            playback,
            Arc::clone(&self.suspicious_notifications),
        ));
        let web = Web::with_throttle(
            WebConfig {
                credentials: Some(Credentials::from_hash(&config.username, password)),
                ..WebConfig::default()
            },
            Arc::clone(&self.throttle),
        )
        .with_engine(Arc::clone(&engine))
        .with_removal_toasts(toasts)
        .with_speed_status(speed_updates)
        .with_api(engine, host);
        let (stop, shutdown) = oneshot::channel();
        let task = tokio::spawn(ntweb::serve(listener, Arc::new(web), async {
            let _ = shutdown.await;
        }));
        lock(&self.runtime).running = Some(Running {
            task,
            stop,
            port: addr.port(),
        });
        Ok(())
    }

    pub(crate) async fn stop(&self) {
        let running = {
            let mut runtime = lock(&self.runtime);
            runtime.error = None;
            runtime.running.take()
        };
        if let Some(running) = running {
            let _ = running.stop.send(());
            if let Err(error) = listener_result(running.task).await {
                tracing::warn!(%error, "desktop remote access stopped with an error");
            }
        }
    }

    pub(crate) async fn status(&self, config: &RemoteAccessSettings) -> RemoteAccessStatus {
        let (port, completed) = {
            let mut runtime = lock(&self.runtime);
            let port = active_port(&runtime);
            let completed = if port.is_none() {
                runtime.running.take()
            } else {
                None
            };
            (port, completed)
        };
        if let Some(running) = completed {
            let error = listener_result(running.task)
                .await
                .err()
                .unwrap_or_else(|| "Remote access stopped.".into());
            lock(&self.runtime).error = Some(error);
        }
        let urls = if let Some(port) = port {
            let mut urls = vec![format!("http://127.0.0.1:{port}/")];
            if config.allow_lan {
                let ips = tokio::task::spawn_blocking(lan_ipv4_addresses)
                    .await
                    .unwrap_or_default();
                urls.extend(ips.into_iter().map(|ip| format!("http://{ip}:{port}/")));
            }
            urls
        } else {
            Vec::new()
        };
        RemoteAccessStatus {
            enabled: config.enabled,
            port: config.port,
            allow_lan: config.allow_lan,
            username: config.username.clone(),
            password_set: config.password.is_some(),
            allowed_dirs: config.allowed_dirs.clone(),
            running: port.is_some(),
            urls,
            error: lock(&self.runtime).error.clone(),
        }
    }
}

fn active_port(runtime: &Runtime) -> Option<u16> {
    runtime
        .running
        .as_ref()
        .filter(|s| !s.task.is_finished())
        .map(|s| s.port)
}

async fn listener_result(task: JoinHandle<std::io::Result<()>>) -> Res<()> {
    task.await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())
}

fn lan_ipv4_addresses() -> BTreeSet<Ipv4Addr> {
    let Ok(networks) = sysinfo::Networks::new_with_refreshed_list() else {
        return BTreeSet::new();
    };
    networks
        .values()
        .flat_map(sysinfo::NetworkData::ip_networks)
        .filter_map(|network| match network.addr {
            IpAddr::V4(ip) if !ip.is_loopback() && !ip.is_unspecified() => Some(ip),
            _ => None,
        })
        .collect()
}

pub(crate) struct DesktopHost {
    settings: Arc<SettingsStore>,
    engine: Arc<Engine>,
    generation: u64,
    playback: PlaybackService,
    suspicious_notifications: Arc<Mutex<SuspiciousNotifications>>,
}

impl DesktopHost {
    pub(crate) fn new(
        settings: Arc<SettingsStore>,
        engine: Arc<Engine>,
        generation: u64,
        playback: PlaybackService,
        suspicious_notifications: Arc<Mutex<SuspiciousNotifications>>,
    ) -> Self {
        Self {
            settings,
            engine,
            generation,
            playback,
            suspicious_notifications,
        }
    }
}

impl ApiHost for DesktopHost {
    fn pause_torrent<'a>(
        &'a self,
        _engine: &'a Engine,
        id: TorrentId,
    ) -> Pin<Box<dyn Future<Output = Res<()>> + Send + 'a>> {
        Box::pin(
            self.playback
                .pause(Arc::clone(&self.engine), self.generation, id),
        )
    }

    fn remove_torrent<'a>(
        &'a self,
        _engine: &'a Engine,
        id: TorrentId,
        delete_files: bool,
    ) -> Pin<Box<dyn Future<Output = Res<()>> + Send + 'a>> {
        Box::pin(
            self.playback
                .remove(Arc::clone(&self.engine), self.generation, id, delete_files),
        )
    }

    fn begin_sheet_confirmation(&self) -> Option<ConfirmSheet<'_>> {
        let confirmation = SheetConfirmation::new(&self.suspicious_notifications, self.generation);
        Some(Box::new(move |id| confirmation.confirm(id)))
    }

    fn check_save_path(&self, path: &Path) -> Result<AuthorizedPath, PathError> {
        check_save_path(&self.settings.snapshot(), path)
    }

    fn get_session_settings(&self) -> SessionSettings {
        session_settings(
            &self.settings.snapshot(),
            self.settings.speed_status().enabled,
        )
    }

    fn set_session_settings(
        &self,
        update: SessionSettings,
    ) -> Pin<Box<dyn Future<Output = Result<(), SessionSettingsError>> + Send + '_>> {
        Box::pin(async move {
            let warning = self
                .settings
                .update_live(
                    || Some(Arc::clone(&self.engine)),
                    update.alt_speed_enabled,
                    move |settings| update_session(settings, update),
                )
                .await?;
            // The authoritative settings have already been saved, as in desktop IPC.
            warning.map_or(Ok(()), |warning| {
                Err(format!("Settings saved but could not be applied: {warning}").into())
            })
        })
    }
}

fn check_save_path(settings: &SavedSettings, path: &Path) -> Result<AuthorizedPath, PathError> {
    authorize_path(settings.allowed_dirs(), path)
}

fn session_settings(settings: &SavedSettings, alt_enabled: bool) -> SessionSettings {
    let app = &settings.app;
    SessionSettings {
        download_dir: Some(app.download_dir.clone()),
        label_definitions: Some(app.label_definitions.clone()),
        label_definitions_editable: Some(false),
        incomplete_dir: app.incomplete_dir.clone(),
        incomplete_dir_enabled: Some(app.incomplete_dir_enabled),
        start_paused: Some(app.start_paused),
        preallocation: Some(app.preallocation),
        speed_limit_down: Some(app.limits.download_kib.map_or(100, kib_to_kb)),
        speed_limit_down_enabled: Some(app.limits.download_kib.is_some()),
        speed_limit_up: Some(app.limits.upload_kib.map_or(100, kib_to_kb)),
        speed_limit_up_enabled: Some(app.limits.upload_kib.is_some()),
        alt_speed_enabled: Some(alt_enabled),
        alt_speed_down: Some(kib_to_kb(app.alternative_limits.download_kib)),
        alt_speed_up: Some(kib_to_kb(app.alternative_limits.upload_kib)),
        alt_speed_time_enabled: Some(app.speed_schedule.enabled),
        alt_speed_time_begin: Some(app.speed_schedule.begin_minute),
        alt_speed_time_end: Some(app.speed_schedule.end_minute),
        alt_speed_time_day: Some(app.speed_schedule.days),
        download_queue_size: Some(queue_size(
            app.queue.active_downloads,
            QueueSettings::default().active_downloads,
        )),
        download_queue_enabled: Some(app.queue.active_downloads != u32::MAX),
        seed_queue_size: Some(queue_size(
            app.queue.active_seeds,
            QueueSettings::default().active_seeds,
        )),
        seed_queue_enabled: Some(app.queue.active_seeds != u32::MAX),
        seed_ratio_limit: Some(
            app.seeding
                .ratio_milli
                .map_or(2.0, |milli| f64::from(milli) / 1000.0),
        ),
        seed_ratio_limited: Some(app.seeding.ratio_milli.is_some()),
        idle_seeding_limit: Some(
            app.seeding
                .seed_time_secs
                .map_or(30, |seconds| seconds / 60),
        ),
        idle_seeding_limit_enabled: Some(app.seeding.seed_time_secs.is_some()),
        announce_to_all_tiers: Some(app.engine.announce_to_all_tiers),
        announce_to_all_trackers: Some(app.engine.announce_to_all_trackers),
        allowed_dirs: Some(settings.allowed_dirs().to_vec()),
        network_interface: Some(app.engine.network_interface.clone()),
        network_interface_supported: None,
        network_interface_editable: Some(true),
        proxy: Some(ProxyView::from(&app.engine.proxy)),
        proxy_update: None,
    }
}

fn queue_size(slots: u32, default: u32) -> u32 {
    if slots == u32::MAX { default } else { slots }
}

fn update_session(settings: &mut SavedSettings, update: SessionSettings) -> Res<()> {
    update.validate_speed_fields()?;
    let schedule = update.merge_speed_schedule(settings.app.speed_schedule);
    schedule.validate()?;
    let incomplete_dir = update
        .incomplete_dir
        .as_ref()
        .or_else(|| {
            settings
                .app
                .incomplete_dir
                .as_ref()
                .filter(|_| update.incomplete_dir_enabled == Some(true))
        })
        .map(|dir| check_save_path(settings, dir))
        .transpose()
        .map_err(|error| error.to_string())?;
    if let Some(dir) = update.download_dir {
        // The API checked the input before queueing the edit. Recheck against current policy.
        let dir = check_save_path(settings, &dir).map_err(|error| error.to_string())?;
        dir.scope
            .create_directory()
            .map_err(|e| format!("Cannot create download directory: {e}"))?;
        if dir.path != settings.app.download_dir {
            settings
                .implicit_remote_root
                .get_or_insert_with(|| settings.app.download_dir.clone());
        }
        settings.app.download_dir = dir.path;
    }
    let app = &mut settings.app;
    if let Some(dir) = incomplete_dir {
        dir.scope
            .create_directory()
            .map_err(|e| format!("Cannot create incomplete download directory: {e}"))?;
        app.incomplete_dir = Some(dir.path);
    }
    if let Some(enabled) = update.incomplete_dir_enabled {
        app.incomplete_dir_enabled = enabled;
    }
    if let Some(network_interface) = update.network_interface {
        app.engine.network_interface = network_interface;
    }
    if let Some(proxy_update) = update.proxy_update {
        // Merge after the interface above so the final pair is checked.
        let engine = &mut app.engine;
        engine.proxy = apply_proxy_update(&engine.proxy, proxy_update, &engine.network_interface)?;
    }
    if let Some(enabled) = update.announce_to_all_tiers {
        app.engine.announce_to_all_tiers = enabled;
    }
    if let Some(enabled) = update.announce_to_all_trackers {
        app.engine.announce_to_all_trackers = enabled;
    }
    app.limits.download_kib = update_goal(
        app.limits.download_kib,
        update.speed_limit_down,
        update.speed_limit_down_enabled,
        100,
        kib_to_kb,
        kb_to_kib,
    );
    app.limits.upload_kib = update_goal(
        app.limits.upload_kib,
        update.speed_limit_up,
        update.speed_limit_up_enabled,
        100,
        kib_to_kb,
        kb_to_kib,
    );
    app.speed_schedule = schedule;
    if let Some(value) = update.alt_speed_down
        && value != kib_to_kb(app.alternative_limits.download_kib)
    {
        app.alternative_limits.download_kib = kb_to_kib(value).min(u64::MAX / 1024);
    }
    if let Some(value) = update.alt_speed_up
        && value != kib_to_kb(app.alternative_limits.upload_kib)
    {
        app.alternative_limits.upload_kib = kb_to_kib(value).min(u64::MAX / 1024);
    }
    app.queue.active_downloads = update_queue(
        app.queue.active_downloads,
        update.download_queue_size,
        update.download_queue_enabled,
        QueueSettings::default().active_downloads,
    );
    app.queue.active_seeds = update_queue(
        app.queue.active_seeds,
        update.seed_queue_size,
        update.seed_queue_enabled,
        QueueSettings::default().active_seeds,
    );
    app.seeding.ratio_milli = update_goal(
        app.seeding.ratio_milli,
        update.seed_ratio_limit,
        update.seed_ratio_limited,
        2.0,
        |milli| f64::from(milli) / 1000.0,
        |ratio| (ratio * 1000.0).round() as u32,
    );
    app.seeding.seed_time_secs = update_goal(
        app.seeding.seed_time_secs,
        update.idle_seeding_limit,
        update.idle_seeding_limit_enabled,
        30,
        |seconds| seconds / 60,
        |minutes| minutes.saturating_mul(60),
    );
    Ok(())
}

fn update_queue(slots: u32, size: Option<u32>, enabled: Option<bool>, default: u32) -> u32 {
    if enabled.unwrap_or(slots != u32::MAX) {
        size.unwrap_or_else(|| queue_size(slots, default))
    } else {
        u32::MAX
    }
}

/// Map the browser's enabled flag and value onto the native optional setting. If a
/// sheet sends back the displayed value, preserve any finer native precision.
fn update_goal<T: Copy, U: PartialEq>(
    old: Option<T>,
    value: Option<U>,
    enabled: Option<bool>,
    default: U,
    display: impl Fn(T) -> U,
    convert: impl FnOnce(U) -> T,
) -> Option<T> {
    if !enabled.unwrap_or(old.is_some()) {
        return None;
    }
    match (old, value) {
        (Some(old), Some(value)) if display(old) != value => Some(convert(value)),
        (Some(old), _) => Some(old),
        (None, value) => Some(convert(value.unwrap_or(default))),
    }
}

fn kib_to_kb(kib: u64) -> u64 {
    u64::try_from((u128::from(kib) * 1024 + 500) / 1000).unwrap_or(u64::MAX)
}

fn kb_to_kib(kb: u64) -> u64 {
    // Round to the nearest native unit. A nonzero web limit stays nonzero.
    ((u128::from(kb) * 1000 + 512) / 1024) as u64
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
