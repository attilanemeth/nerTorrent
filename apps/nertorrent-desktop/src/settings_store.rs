//! Serialized persistence, live engine settings, and the desktop watch folder task.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nt_api::command::{Command, Limits, Preallocation, SeedingGoals, SessionSettings};
use nt_engine::{Engine, EngineSettings, NetworkInterface, ProxyKind};
use ntops::speed::{SpeedDriver, SpeedPolicy, SpeedState, SpeedStatus, system_time};
use ntops::watch::{self as folders, WatchDefaults};
use ntops::{ProxyUpdate, apply_proxy_update};
use tokio::sync::{Semaphore, oneshot, watch};
use tokio::task::JoinHandle;

use crate::settings::{self, AppSettings, SavedSettings};
use crate::{Res, lock};

pub(crate) struct AddDefaults {
    pub(crate) save_path: PathBuf,
    pub(crate) incomplete_path: Option<PathBuf>,
    pub(crate) preallocation: Preallocation,
    pub(crate) labels: Vec<String>,
}

/// Owns settings persistence and serializes edits with their live engine updates.
pub(crate) struct SettingsStore {
    current: Mutex<SavedSettings>,
    path: PathBuf,
    state_dir: PathBuf,
    load_error: Option<String>,
    watcher: Mutex<Option<WatchTask>>,
    applied_session: Mutex<Option<SessionSettings>>,
    speed: Mutex<SpeedState>,
    speed_status: watch::Sender<SpeedStatus>,
    speed_scheduler: Mutex<Option<SpeedScheduler>>,
    pub(crate) edits: Arc<Semaphore>,
}

struct SpeedScheduler {
    driver: SpeedDriver,
    owner: JoinHandle<()>,
}

struct WatchTask {
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

/// The speed state and effective global limits for starting an engine now. The time zone is
/// only read, on a blocking thread, when a schedule is enabled.
pub(crate) async fn startup_speed(app: &AppSettings) -> (SpeedState, Limits) {
    let policy = app.speed_policy();
    let now = system_time(policy.schedule.enabled).await;
    startup_speed_at(app, now.as_ref())
}

/// [`startup_speed`] with the local time supplied; `None` when the time zone is unknown.
fn startup_speed_at(
    app: &AppSettings,
    now: Option<&ntops::speed::ZonedDateTime>,
) -> (SpeedState, Limits) {
    SpeedState::at_startup(app.speed_policy(), now)
}

impl SettingsStore {
    pub(crate) fn new(path: PathBuf, loaded: Res<SavedSettings>) -> Self {
        let (current, load_error) = match loaded {
            Ok(settings) => (settings, None),
            Err(error) => (SavedSettings::default(), Some(error)),
        };
        let state_dir =
            nt_engine::default_state_dir().unwrap_or_else(|| path.with_file_name("state"));
        let speed = SpeedState::default();
        let speed_status = watch::channel(speed.status(current.app.speed_policy())).0;
        Self {
            current: Mutex::new(current),
            path,
            state_dir,
            load_error,
            watcher: Mutex::new(None),
            applied_session: Mutex::new(None),
            speed: Mutex::new(speed),
            speed_status,
            speed_scheduler: Mutex::new(None),
            edits: Arc::new(Semaphore::new(1)),
        }
    }

    pub(crate) fn speed_status(&self) -> SpeedStatus {
        *self.speed_status.borrow()
    }

    pub(crate) fn speed_updates(&self) -> watch::Receiver<SpeedStatus> {
        self.speed_status.subscribe()
    }

    fn publish_speed(&self, status: SpeedStatus) {
        self.speed_status.send_if_modified(|current| {
            let changed = *current != status;
            *current = status;
            changed
        });
    }

    /// Applies saved settings to a new engine at startup or under the edit permit.
    pub(crate) async fn start_live_settings(
        self: &Arc<Self>,
        engine: Arc<Engine>,
        app: &AppSettings,
        speed: SpeedState,
    ) {
        *lock(&self.applied_session) = None;
        if let Err(error) = self.apply_session_settings(&engine, app).await {
            tracing::warn!(%error, "cannot apply saved session settings");
        }
        self.start_speed_scheduler(engine, app, speed).await;
    }

    /// Called only at startup or with the edit permit held, after the old scheduler is drained.
    ///
    /// `speed` is the state [`startup_speed`] returned for the engine's startup limits, so
    /// the first reconcile sends nothing unless the effective pair has changed since.
    async fn start_speed_scheduler(
        self: &Arc<Self>,
        engine: Arc<Engine>,
        app: &AppSettings,
        mut speed: SpeedState,
    ) {
        let policy = app.speed_policy();
        let now = system_time(policy.schedule.enabled).await;
        speed.reconcile(policy, false, now.as_ref());
        if let Err(error) = speed.apply_limits_if_changed(&engine, policy).await {
            tracing::warn!(%error, "cannot apply saved speed limits");
        } else {
            self.publish_speed(speed.status(policy));
        }
        *lock(&self.speed) = speed;

        let (driver, mut requests) = SpeedDriver::start(policy.schedule.enabled);
        let store = Arc::downgrade(self);
        let owner = tokio::spawn(async move {
            while requests.changed().await.is_ok() {
                let Some(store) = store.upgrade() else { break };
                let Ok(_permit) = store.edits.acquire().await else {
                    break;
                };
                requests.borrow_and_update();
                let policy = store.app().speed_policy();
                if policy.schedule.enabled {
                    let mut speed = *lock(&store.speed);
                    let now = system_time(true).await;
                    speed.reconcile(policy, false, now.as_ref());
                    if let Err(error) = speed.apply_limits_if_changed(&engine, policy).await {
                        tracing::warn!(%error, "cannot apply scheduled speed limits");
                    } else {
                        *lock(&store.speed) = speed;
                        store.publish_speed(speed.status(policy));
                    }
                }
            }
        });
        *lock(&self.speed_scheduler) = Some(SpeedScheduler { driver, owner });
    }

    /// The caller holds the edit permit, so the owner can only be idle or waiting for it.
    pub(crate) async fn stop_speed_scheduler(&self) {
        let scheduler = lock(&self.speed_scheduler).take();
        if let Some(SpeedScheduler { driver, owner }) = scheduler {
            owner.abort();
            if let Err(error) = owner.await
                && !error.is_cancelled()
            {
                tracing::warn!(%error, "speed scheduler task failed");
            }
            driver.stop().await;
        }
    }

    pub(crate) fn state_dir(&self) -> &Path {
        &self.state_dir
    }

    /// Validate settings loaded from disk before launching the watcher for a new engine.
    /// Called during startup or while holding the edit permit.
    pub(crate) fn start_watcher(&self, engine: Arc<Engine>, app: &AppSettings) {
        self.spawn_watcher(engine, app, true);
    }

    /// Called while holding the edit permit before replacing the watcher or draining the engine.
    pub(crate) async fn stop_watcher(&self) {
        let watcher = lock(&self.watcher).take();
        if let Some(WatchTask { stop, task }) = watcher {
            let _ = stop.send(());
            if let Err(error) = task.await {
                tracing::warn!(%error, "watch folder task failed");
            }
        }
    }

    fn spawn_watcher(&self, engine: Arc<Engine>, app: &AppSettings, validate_on_start: bool) {
        if app.watch_folders.is_empty() {
            return;
        }
        let folders = app.watch_folders.iter().cloned().map(Into::into).collect();
        let defaults = WatchDefaults {
            download_dir: app.download_dir.clone(),
            incomplete_dir: app.active_incomplete_dir().map(Path::to_owned),
            start_paused: app.start_paused,
        };
        let interval = Duration::from_secs(app.watch_interval_secs);
        let validation = validate_on_start.then(|| (self.state_dir.clone(), app.clone()));
        let (stop, mut shutdown) = oneshot::channel();
        let task = tokio::spawn(async move {
            if let Some((state_dir, app)) = validation {
                // A drive can be offline at launch. Keep filesystem checks off the startup path.
                let validate =
                    tokio::task::spawn_blocking(move || app.validate_watch_settings(&state_dir));
                let result = tokio::select! {
                    _ = &mut shutdown => return,
                    result = validate => result.map_err(|error| error.to_string()).flatten(),
                };
                if let Err(error) = result {
                    tracing::warn!(%error, "cannot start watch folders");
                    return;
                }
            }
            if let Err(error) = folders::run(&engine, folders, defaults, interval, shutdown).await {
                tracing::warn!(%error, "watch folder task failed");
            }
        });
        *lock(&self.watcher) = Some(WatchTask { stop, task });
    }

    /// Block engine starts and writes for the lifetime of an app that could not load its settings.
    pub(crate) fn require_loaded(&self) -> Res<()> {
        self.load_error.clone().map_or(Ok(()), Err)
    }

    pub(crate) fn skip_suspicious_files(&self) -> bool {
        lock(&self.current).app.skip_suspicious_files
    }

    pub(crate) fn snapshot(&self) -> SavedSettings {
        lock(&self.current).clone()
    }

    pub(crate) fn app(&self) -> AppSettings {
        lock(&self.current).app.clone()
    }

    pub(crate) fn player_path(&self) -> Option<PathBuf> {
        lock(&self.current).player_path.clone()
    }

    pub(crate) fn resolve_add_defaults(
        &self,
        explicit: Option<PathBuf>,
        labels: Option<Vec<String>>,
    ) -> Res<AddDefaults> {
        let current = lock(&self.current);
        let app = &current.app;
        let destination = ntops::resolve_add_destination(
            explicit,
            labels.unwrap_or_default(),
            &app.label_definitions,
            &app.download_dir,
        )
        .map_err(|error| error.message)?;
        Ok(AddDefaults {
            incomplete_path: ntops::incomplete_path_for(
                &destination.save_path,
                app.active_incomplete_dir(),
            ),
            save_path: destination.save_path,
            preallocation: app.preallocation,
            labels: destination.labels,
        })
    }

    pub(crate) fn notify_download_finished(&self) -> bool {
        lock(&self.current).app.notify_download_finished
    }

    pub(crate) fn warn_suspicious_files(&self) -> bool {
        lock(&self.current).app.warn_suspicious_files
    }

    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    pub(crate) fn auto_check_updates(&self) -> bool {
        lock(&self.current).app.auto_check_updates
    }

    /// Called on a blocking worker while holding the edit permit.
    pub(crate) fn persist(&self, next: SavedSettings) -> Res<()> {
        self.require_loaded()?;
        settings::save(&self.path, &next).map_err(|e| e.to_string())?;
        *lock(&self.current) = next;
        Ok(())
    }

    pub(crate) async fn update_app(
        self: &Arc<Self>,
        engine: impl FnOnce() -> Option<Arc<Engine>> + Send,
        baseline: AppSettings,
        draft: AppSettings,
        proxy_update: Option<ProxyUpdate>,
    ) -> Res<Option<String>> {
        let explicit = (draft.manual_alt_enabled != baseline.manual_alt_enabled)
            .then_some(draft.manual_alt_enabled);
        self.update_live(engine, explicit, move |next| {
            if draft.download_dir != baseline.download_dir {
                next.implicit_remote_root = None;
            }
            next.app.apply_edits(&baseline, draft);
            if let Some(update) = proxy_update {
                // The interface edit is already merged, so this checks the final pair.
                let engine = &mut next.app.engine;
                engine.proxy =
                    apply_proxy_update(&engine.proxy, update, &engine.network_interface)?;
            }
            Ok(())
        })
        .await
    }

    pub(crate) async fn set_alt_speed_enabled(
        self: &Arc<Self>,
        engine: impl FnOnce() -> Option<Arc<Engine>> + Send,
        enabled: bool,
    ) -> Res<SpeedStatus> {
        let warning = self.update_live(engine, Some(enabled), |_| Ok(())).await?;
        warning.map_or_else(|| Ok(self.speed_status()), Err)
    }

    pub(crate) async fn update_live(
        self: &Arc<Self>,
        engine: impl FnOnce() -> Option<Arc<Engine>> + Send,
        explicit: Option<bool>,
        update: impl FnOnce(&mut SavedSettings) -> Res<()> + Send + 'static,
    ) -> Res<Option<String>> {
        self.require_loaded()?;
        let permit = Arc::clone(&self.edits)
            .acquire_owned()
            .await
            .map_err(|e| e.to_string())?;
        let engine = engine();
        let store = Arc::clone(self);
        // Keep the edit and live application ordered even if an HTTP client disconnects.
        tokio::spawn(async move {
            let _permit = permit;
            let editor = Arc::clone(&store);
            let (mut next, previous, watch_changed, defaults_changed) =
                tokio::task::spawn_blocking(move || {
                    let mut next = editor.snapshot();
                    let previous = next.clone();
                    update(&mut next)?;
                    let before = &previous.app;
                    if before.label_definitions != next.app.label_definitions {
                        next.app.validate_label_folders()?;
                    }
                    next.app.validate_speed_settings()?;
                    validate_binding_edit(&before.engine.network_interface, &next.app.engine)?;
                    if (before.incomplete_dir != next.app.incomplete_dir
                        || before.incomplete_dir_enabled != next.app.incomplete_dir_enabled)
                        && next.app.incomplete_dir_enabled
                        && !next
                            .app
                            .incomplete_dir
                            .as_deref()
                            .is_some_and(Path::is_absolute)
                    {
                        return Err(
                            "Choose an absolute path for the incomplete download folder.".into(),
                        );
                    }
                    let watch_changed = before.watch_folders != next.app.watch_folders
                        || before.watch_interval_secs != next.app.watch_interval_secs;
                    if watch_changed {
                        next.app.validate_watch_settings(editor.state_dir())?;
                    }
                    let defaults_changed = before.download_dir != next.app.download_dir
                        || before.active_incomplete_dir() != next.app.active_incomplete_dir()
                        || before.start_paused != next.app.start_paused;
                    Ok::<_, String>((next, previous, watch_changed, defaults_changed))
                })
                .await
                .map_err(|e| e.to_string())??;
            let previous_policy = previous.app.speed_policy();
            let mut policy = next.app.speed_policy();
            let mut speed = *lock(&store.speed);
            let explicit = explicit.filter(|enabled| *enabled != store.speed_status().enabled);
            let speed_changed = policy != previous_policy || explicit.is_some();
            if speed_changed {
                let now = system_time(policy.schedule.enabled).await;
                speed.edit_policy(previous_policy, &mut policy, explicit, now.as_ref())?;
                next.app.manual_alt_enabled = policy.manual_enabled;
            }
            let app = next.app.clone();
            if next != previous {
                let editor = Arc::clone(&store);
                tokio::task::spawn_blocking(move || editor.persist(next))
                    .await
                    .map_err(|e| e.to_string())??;
            }
            let refresh_watcher =
                watch_changed || (defaults_changed && lock(&store.watcher).is_some());
            if refresh_watcher {
                store.stop_watcher().await;
            }
            let warning = store
                .apply_speed_edit(engine.as_deref(), &mut speed, policy, speed_changed)
                .await
                .err();
            let Some(engine) = engine else {
                return Ok(warning);
            };
            let session_warning = store.apply_session_settings(&engine, &app).await.err();
            let warning = match (warning, session_warning) {
                (Some(speed), Some(session)) => Some(format!("{speed}; {session}")),
                (speed, session) => speed.or(session),
            };
            if let Some(error) = &warning {
                tracing::warn!("cannot apply live settings: {error}");
            }
            if refresh_watcher {
                store.spawn_watcher(engine, &app, !watch_changed);
            }
            Ok(warning)
        })
        .await
        .map_err(|e| e.to_string())?
    }

    /// Keeps retries possible after a live apply warning, without resending the
    /// queue and seeding settings on subsequent speed-only edits.
    async fn apply_session_settings(&self, engine: &Engine, app: &AppSettings) -> Res<()> {
        let settings = session_settings(app);
        if *lock(&self.applied_session) == Some(settings) {
            return Ok(());
        }
        engine
            .command(Command::SetSessionSettings { settings })
            .await
            .map_err(|error| error.message)?;
        *lock(&self.applied_session) = Some(settings);
        Ok(())
    }

    async fn apply_speed_edit(
        &self,
        engine: Option<&Engine>,
        speed: &mut SpeedState,
        policy: SpeedPolicy,
        changed: bool,
    ) -> Res<()> {
        if !changed {
            return Ok(());
        }
        let result = if let Some(engine) = engine {
            speed.apply_limits_if_changed(engine, policy).await
        } else {
            Ok(())
        };
        // The policy is already saved. Keep the candidate for the next tick, and
        // publish only after the engine has acknowledged the pair.
        *lock(&self.speed) = *speed;
        if result.is_ok() {
            self.publish_speed(speed.status(policy));
        }
        if let Some(scheduler) = lock(&self.speed_scheduler).as_ref() {
            scheduler.driver.set_enabled(policy.schedule.enabled);
        }
        result
    }
}

fn validate_binding_edit(previous: &NetworkInterface, engine: &EngineSettings) -> Res<()> {
    let binding = &engine.network_interface;
    // Keep an imported restriction on unsupported platforms without blocking unrelated edits.
    if !NetworkInterface::is_supported() && binding == previous {
        return Ok(());
    }
    binding.validate().map_err(|error| error.to_string())?;
    if binding != previous {
        binding
            .validate_address()
            .map_err(|error| error.to_string())?;
    }
    // Match the session's startup constraint on restricted networking.
    if *binding != NetworkInterface::Any
        && (engine.proxy.kind != ProxyKind::None || engine.proxy.force_proxy)
    {
        return Err(
            "Network interface binding and proxy settings cannot be combined. Choose Any interface or disable the proxy.".into(),
        );
    }
    Ok(())
}

fn default_goals(settings: &AppSettings) -> SeedingGoals {
    SeedingGoals {
        ratio_milli: settings.seeding.ratio_milli,
        seed_time_secs: settings.seeding.seed_time_secs,
        ..SeedingGoals::default()
    }
}

fn session_settings(settings: &AppSettings) -> SessionSettings {
    let q = settings.queue;
    SessionSettings {
        active_downloads: Some(q.active_downloads),
        active_seeds: Some(q.active_seeds),
        active_checking: Some(q.active_checking),
        active_limit: Some(q.active_limit),
        seeding_goals: Some(default_goals(settings)),
        announce_to_all_tiers: Some(settings.engine.announce_to_all_tiers),
        announce_to_all_trackers: Some(settings.engine.announce_to_all_trackers),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nt_engine::EngineConfig;
    use ntops::watch::{AfterAdd, MAX_FOLDERS};

    use crate::settings::WatchFolderSetting;

    #[test]
    fn legacy_settings_default_to_normal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        std::fs::write(&path, br#"{"limits":{"download_kib":25}}"#).unwrap();
        let store = SettingsStore::new(
            path.clone(),
            settings::load(&path).map_err(|error| error.to_string()),
        );
        assert_eq!(store.speed_status(), SpeedStatus::default());
        let app = store.app();
        assert_eq!(app.limits.download_kib, Some(25));
        assert_eq!(app.alternative_limits.download_kib, 49);
        assert_eq!(app.speed_schedule.begin_minute, 540);
        assert_eq!(app.speed_schedule.end_minute, 1020);
        assert_eq!(app.speed_schedule.days, 127);
    }

    #[tokio::test]
    async fn startup_limits_are_the_effective_pair() {
        let mut app = AppSettings::default();
        app.limits.download_kib = Some(100);
        app.alternative_limits.download_kib = 10;
        app.alternative_limits.upload_kib = 5;
        let normal = app.limits.bytes_per_second();
        let alternative = Limits {
            download: Some(10 * 1024),
            upload: Some(5 * 1024),
        };

        // No schedule: the saved manual mode, without reading a time zone.
        let (state, limits) = startup_speed(&app).await;
        assert_eq!(limits, normal);
        assert_eq!(state.status(app.speed_policy()), SpeedStatus::default());
        app.manual_alt_enabled = true;
        let (state, limits) = startup_speed(&app).await;
        assert_eq!(limits, alternative);
        assert!(state.status(app.speed_policy()).enabled);

        // An enabled schedule decides (Monday 2026-03-30, default window 09:00-17:00 UTC).
        app.speed_schedule.enabled = true;
        let inside = ntops::speed::zoned_at(1_774_864_800, "UTC").unwrap();
        let outside = ntops::speed::zoned_at(1_774_900_800, "UTC").unwrap();
        app.manual_alt_enabled = false;
        assert_eq!(startup_speed_at(&app, Some(&inside)).1, alternative);
        app.manual_alt_enabled = true;
        assert_eq!(startup_speed_at(&app, Some(&outside)).1, normal);
        // An unreadable zone falls back to the saved manual mode.
        assert_eq!(startup_speed_at(&app, None).1, alternative);
    }

    #[tokio::test]
    async fn stale_sheet_preserves_remote_speed_mode() {
        let dir = tempfile::tempdir().unwrap();
        let store = watch_store(dir.path());
        let baseline = store.app();
        let mut draft = baseline.clone();
        draft.alternative_limits.download_kib = 70;
        draft.speed_schedule.begin_minute = 480;

        store
            .update_live(|| None, Some(true), |_| Ok(()))
            .await
            .unwrap();
        store
            .update_live(
                || None,
                None,
                |next| {
                    next.app.alternative_limits.upload_kib = 75;
                    next.app.speed_schedule.end_minute = 960;
                    Ok(())
                },
            )
            .await
            .unwrap();
        store
            .update_app(|| None, baseline, draft, None)
            .await
            .unwrap();
        let app = store.app();
        assert!(store.speed_status().enabled);
        assert!(app.manual_alt_enabled);
        assert_eq!(app.alternative_limits.download_kib, 70);
        assert_eq!(app.alternative_limits.upload_kib, 75);
        assert_eq!(app.speed_schedule.begin_minute, 480);
        assert_eq!(app.speed_schedule.end_minute, 960);
    }

    #[tokio::test(start_paused = true)]
    async fn restart_drains_previous_scheduler() {
        let dir = tempfile::tempdir().unwrap();
        let store = watch_store(dir.path());
        let mut app = store.app();
        app.speed_schedule.enabled = true;
        app.speed_schedule.end_minute = app.speed_schedule.begin_minute;
        let config = EngineConfig {
            state_dir: store.state_dir().to_path_buf(),
            settings: EngineSettings {
                enable_trackers: false,
                worker_threads: Some(2),
                proxy: nt_engine::ProxySettings {
                    kind: ProxyKind::Socks5,
                    host: "127.0.0.1".into(),
                    port: 1,
                    force_proxy: true,
                    ..Default::default()
                },
                ..EngineSettings::default()
            },
        };
        let old = Arc::new(Engine::start(config.clone()).unwrap());
        let permit = store.edits.acquire().await.unwrap();
        store
            .start_speed_scheduler(Arc::clone(&old), &app, SpeedState::default())
            .await;
        assert_eq!(Arc::strong_count(&old), 2);
        // Give the old timer an entire minute to request the permit currently held by restart.
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(60)).await;
        tokio::task::yield_now().await;
        tokio::time::timeout(Duration::from_secs(1), store.stop_speed_scheduler())
            .await
            .unwrap();
        assert_eq!(Arc::strong_count(&old), 1);
        assert!(lock(&store.speed_scheduler).is_none());
        assert!(!store.path.exists());
        old.shutdown().await;

        let new = Arc::new(Engine::start(config).unwrap());
        store
            .start_speed_scheduler(Arc::clone(&new), &app, SpeedState::default())
            .await;
        assert_eq!(Arc::strong_count(&new), 2);
        assert!(!store.path.exists());
        store.stop_speed_scheduler().await;
        drop(permit);
        new.shutdown().await;
    }

    fn watch_folder(dir: PathBuf) -> WatchFolderSetting {
        WatchFolderSetting {
            dir,
            download_dir: None,
            start_paused: None,
            after_add: AfterAdd::Rename,
        }
    }

    fn watch_store(dir: &Path) -> Arc<SettingsStore> {
        Arc::new(SettingsStore {
            state_dir: dir.join("state"),
            ..SettingsStore::new(dir.join("settings.json"), Ok(SavedSettings::default()))
        })
    }

    #[tokio::test]
    async fn unrelated_settings_edit_preserves_label_definitions() {
        let dir = tempfile::tempdir().unwrap();
        let store = watch_store(dir.path());
        let original = store.app();
        let folder = dir.path().join("tv");
        let definitions = vec![ntops::LabelDefinition {
            name: "TV".into(),
            download_dir: Some(folder.clone()),
        }];
        let current = AppSettings {
            label_definitions: definitions.clone(),
            ..original.clone()
        };
        store
            .update_app(|| None, original.clone(), current, None)
            .await
            .unwrap();
        assert!(!folder.exists());

        let stale_draft = AppSettings {
            start_paused: !original.start_paused,
            ..original.clone()
        };
        store
            .update_app(|| None, original, stale_draft, None)
            .await
            .unwrap();
        assert_eq!(
            settings::load(&store.path).unwrap().app.label_definitions,
            definitions
        );
        let defaults = store
            .resolve_add_defaults(None, Some(vec!["tv".into()]))
            .unwrap();
        assert_eq!(defaults.save_path, folder);
        assert_eq!(defaults.labels, ["tv"]);
    }

    #[tokio::test]
    async fn failed_save_keeps_previous_label_definitions() {
        let dir = tempfile::tempdir().unwrap();
        let store = watch_store(dir.path());
        let baseline = store.app();
        let draft = AppSettings {
            label_definitions: vec![ntops::LabelDefinition {
                name: "TV".into(),
                download_dir: Some(dir.path().join("tv")),
            }],
            ..baseline.clone()
        };
        std::fs::create_dir(&store.path).unwrap();
        assert!(
            store
                .update_app(|| None, baseline.clone(), draft, None)
                .await
                .is_err()
        );
        assert_eq!(store.app(), baseline);
    }

    #[tokio::test]
    async fn save_rejects_invalid_watch_settings_before_persisting() {
        let dir = tempfile::tempdir().unwrap();
        let store = watch_store(dir.path());
        let baseline = store.app();
        let (stop, shutdown) = oneshot::channel();
        let (stopped, mut drained) = oneshot::channel();
        let task = tokio::spawn(async move {
            shutdown.await.unwrap();
            stopped.send(()).unwrap();
        });
        *lock(&store.watcher) = Some(WatchTask { stop, task });
        let folder = watch_folder(dir.path().join("watch"));
        let relative = PathBuf::from("relative");
        let nested = store.state_dir().join("nested");
        std::fs::create_dir(&folder.dir).unwrap();
        let file = dir.path().join("file");
        std::fs::write(&file, b"").unwrap();
        let cases = [
            (vec![], 0, "between 1 and 3600"),
            (vec![], 3601, "between 1 and 3600"),
            (vec![folder.clone(); MAX_FOLDERS + 1], 5, "At most 16"),
            (vec![watch_folder(relative.clone())], 5, "absolute path"),
            (
                vec![folder.clone(), folder.clone()],
                5,
                "already in the list",
            ),
            (
                vec![watch_folder(store.state_dir().to_path_buf())],
                5,
                "outside the app state directory",
            ),
            (
                vec![watch_folder(nested.clone())],
                5,
                "outside the app state directory",
            ),
            (
                vec![WatchFolderSetting {
                    download_dir: Some(relative),
                    ..folder.clone()
                }],
                5,
                "absolute path",
            ),
            (
                vec![WatchFolderSetting {
                    download_dir: Some(nested),
                    ..folder.clone()
                }],
                5,
                "outside the app state directory",
            ),
            (
                vec![watch_folder(folder.dir.join("../state"))],
                5,
                "outside the app state directory",
            ),
            (vec![watch_folder(file)], 5, "Cannot use Watch folder"),
        ];
        for (watch_folders, watch_interval_secs, expected) in cases {
            let draft = AppSettings {
                watch_folders,
                watch_interval_secs,
                ..baseline.clone()
            };
            let error = store
                .update_app(|| None, baseline.clone(), draft, None)
                .await
                .unwrap_err();
            assert!(error.contains(expected), "{error}");
            assert_eq!(store.app(), baseline);
            assert!(!store.path.exists());
            assert!(lock(&store.watcher).is_some());
        }

        let draft = AppSettings {
            watch_folders: vec![folder],
            watch_interval_secs: 3600,
            ..baseline.clone()
        };
        store
            .update_app(|| None, baseline, draft.clone(), None)
            .await
            .unwrap();
        assert_eq!(settings::load(&store.path).unwrap().app, draft);
        assert!(lock(&store.watcher).is_none());
        drained
            .try_recv()
            .expect("save waits for the old watcher to stop");
    }

    #[cfg(unix)]
    #[test]
    fn watch_validation_resolves_symlink_aliases_and_missing_children() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let watch = dir.path().join("watch");
        for path in [&watch, &state] {
            std::fs::create_dir(path).unwrap();
        }
        let watch_alias = dir.path().join("watch-alias");
        let state_alias = dir.path().join("state-alias");
        std::os::unix::fs::symlink(&watch, &watch_alias).unwrap();
        std::os::unix::fs::symlink(&state, &state_alias).unwrap();
        let mut settings = AppSettings {
            watch_folders: vec![watch_folder(watch), watch_folder(watch_alias)],
            ..AppSettings::default()
        };
        assert!(
            settings
                .validate_watch_settings(&state)
                .unwrap_err()
                .contains("already in the list")
        );
        settings.watch_folders = vec![watch_folder(state_alias.join("missing"))];
        assert!(
            settings
                .validate_watch_settings(&state)
                .unwrap_err()
                .contains("outside the app state directory")
        );
    }

    #[tokio::test]
    async fn changing_watch_settings_restarts_the_task_and_removing_all_folders_stops_it() {
        let dir = tempfile::tempdir().unwrap();
        let store = watch_store(dir.path());
        let engine = Arc::new(
            Engine::start(EngineConfig {
                state_dir: store.state_dir().to_path_buf(),
                settings: EngineSettings {
                    listen_port: 0,
                    enable_portmap: false,
                    enable_dht: false,
                    enable_lsd: false,
                    enable_trackers: false,
                    worker_threads: Some(2),
                    ..EngineSettings::default()
                },
            })
            .expect("start in-process engine"),
        );
        let mut baseline = store.app();
        let first = AppSettings {
            watch_folders: vec![watch_folder(dir.path().join("first"))],
            ..baseline.clone()
        };
        let second = AppSettings {
            watch_folders: vec![watch_folder(dir.path().join("second"))],
            ..first.clone()
        };
        let faster = AppSettings {
            watch_interval_secs: 1,
            ..second.clone()
        };
        let change_defaults = AppSettings {
            start_paused: true,
            ..faster.clone()
        };
        let label_edit = AppSettings {
            label_definitions: vec![ntops::LabelDefinition {
                name: "TV".into(),
                download_dir: None,
            }],
            ..change_defaults.clone()
        };
        let unrelated = AppSettings {
            notify_download_finished: false,
            ..label_edit.clone()
        };
        let empty = AppSettings {
            watch_folders: vec![],
            ..unrelated.clone()
        };
        let mut prior_task = None;
        for (draft, expected_restart) in [
            (first, true),
            (second, true),
            (faster, true),
            (change_defaults, true),
            (label_edit, false),
            (unrelated, false),
        ] {
            store
                .update_app(|| Some(Arc::clone(&engine)), baseline, draft.clone(), None)
                .await
                .unwrap();
            baseline = draft.clone();
            let task = lock(&store.watcher).as_ref().map(|watch| watch.task.id());
            assert!(task.is_some());
            assert_eq!(task != prior_task, expected_restart);
            prior_task = task;
        }
        store
            .update_app(|| Some(Arc::clone(&engine)), baseline, empty, None)
            .await
            .unwrap();
        assert!(lock(&store.watcher).is_none());
        engine.shutdown().await;
    }

    #[test]
    fn remote_session_settings_reject_watch_fields() {
        let session = serde_json::to_value(ntweb::SessionSettings::default()).unwrap();
        for (field, value) in [
            ("watch_folders", serde_json::json!([])),
            ("watch_interval_secs", serde_json::json!(5)),
        ] {
            assert!(session.get(field).is_none());
            let mut payload = serde_json::json!({"speed_limit_down": 100});
            payload[field] = value;
            let error = serde_json::from_value::<ntweb::SessionSettings>(payload).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains(&format!("unknown field `{field}`"))
            );
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn save_rejects_restricted_binding_with_the_current_proxy() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let mut current = SavedSettings::default();
        let baseline = current.app.clone();
        let mut draft = baseline.clone();
        draft.engine.network_interface = NetworkInterface::Interface("wg0".into());

        for (kind, force_proxy) in [(ProxyKind::Socks5, false), (ProxyKind::None, true)] {
            // A stale draft leaves the current proxy in place when its changes are merged.
            current.app.engine.proxy.kind = kind;
            current.app.engine.proxy.force_proxy = force_proxy;
            settings::save(&path, &current).unwrap();
            let store = Arc::new(SettingsStore::new(path.clone(), Ok(current.clone())));
            let error = store
                .update_app(|| None, baseline.clone(), draft.clone(), None)
                .await
                .unwrap_err();
            assert!(
                error.contains("Network interface binding and proxy settings cannot be combined")
            );
            assert_eq!(store.snapshot(), current);
            assert_eq!(settings::load(&path).unwrap(), current);
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn save_rejects_an_unusable_address_but_accepts_a_missing_unicast_address() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let current = SavedSettings::default();
        let store = Arc::new(SettingsStore::new(path.clone(), Ok(current.clone())));
        let error = store
            .update_live(
                || None,
                None,
                |next| {
                    next.app.engine.network_interface =
                        NetworkInterface::Address("::ffff:192.0.2.1".parse().unwrap());
                    Ok(())
                },
            )
            .await
            .unwrap_err();
        assert!(error.contains("Choose a local unicast IP address"));
        assert_eq!(store.snapshot(), current);
        assert!(!path.exists());

        let mut draft = current.app.clone();
        draft.engine.network_interface = NetworkInterface::Address("2001:db8::1".parse().unwrap());
        store
            .update_app(|| None, current.app, draft.clone(), None)
            .await
            .unwrap();
        assert_eq!(settings::load(&path).unwrap().app, draft);
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    #[tokio::test]
    async fn unrelated_save_preserves_the_imported_restriction_on_an_unsupported_platform() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let mut imported = SavedSettings::default();
        imported.app.engine.network_interface = NetworkInterface::Interface("wg0".into());
        settings::save(&path, &imported).unwrap();
        let baseline = settings::load(&path).unwrap().app;
        let store = Arc::new(SettingsStore::new(path.clone(), Ok(imported)));
        let mut draft = baseline.clone();
        draft.start_paused = !draft.start_paused;
        store
            .update_app(|| None, baseline, draft.clone(), None)
            .await
            .unwrap();
        assert_eq!(store.app(), draft);
        assert_eq!(settings::load(&path).unwrap().app, draft);
    }

    const PROXY_PASSWORD: &str = "sentinel-pw-7f3a";

    fn proxied() -> SavedSettings {
        let mut saved = SavedSettings::default();
        saved.app.engine.proxy = nt_engine::ProxySettings {
            kind: ProxyKind::Socks5,
            host: "proxy.example".into(),
            port: 1080,
            username: Some("alice".into()),
            password: Some(PROXY_PASSWORD.into()),
            ..nt_engine::ProxySettings::default()
        };
        saved
    }

    fn proxy_update(json: &str) -> ntops::ProxyUpdate {
        serde_json::from_str(json).unwrap()
    }

    #[tokio::test]
    async fn stale_desktop_save_preserves_remote_proxy_password() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let current = proxied();
        let store = Arc::new(SettingsStore::new(path.clone(), Ok(current.clone())));
        // The UI never holds the password: its baseline and draft carry a redacted proxy that
        // may be stale, because a remote client changed the proxy after the sheet opened.
        let mut baseline = current.app.clone();
        baseline.engine.proxy = nt_engine::ProxySettings::default();
        let mut draft = baseline.clone();
        draft.start_paused = !draft.start_paused;
        store
            .update_app(|| None, baseline, draft, None)
            .await
            .unwrap();
        assert!(store.app().start_paused);
        assert_eq!(store.app().engine.proxy, current.app.engine.proxy);
        let saved = settings::load(&path).unwrap();
        assert_eq!(saved.app.engine.proxy, current.app.engine.proxy);
        assert_eq!(
            saved.app.engine.proxy.password.as_deref(),
            Some(PROXY_PASSWORD)
        );
    }

    #[tokio::test]
    async fn proxy_edit_requires_restart_and_keeps_the_password() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let current = proxied();
        let active = current.app.engine.clone();
        let store = Arc::new(SettingsStore::new(path.clone(), Ok(current)));
        let app = store.app();
        assert!(!AppSettings::engine_restart_needed(&app.engine, &active));
        store
            .update_app(
                || None,
                app.clone(),
                app,
                Some(proxy_update(r#"{"peers":false,"force_proxy":true}"#)),
            )
            .await
            .unwrap();
        let saved = settings::load(&path).unwrap().app.engine;
        assert!(!saved.proxy.peers && saved.proxy.force_proxy);
        assert_eq!(saved.proxy.password.as_deref(), Some(PROXY_PASSWORD));
        assert!(AppSettings::engine_restart_needed(&saved, &active));
        // A password change is also a restart-needed change.
        let app = store.app();
        store
            .update_app(
                || None,
                app.clone(),
                app,
                Some(proxy_update(r#"{"password":"other"}"#)),
            )
            .await
            .unwrap();
        assert_eq!(
            settings::load(&path)
                .unwrap()
                .app
                .engine
                .proxy
                .password
                .as_deref(),
            Some("other")
        );
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn proxy_binding_conflict_is_atomic() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let mut restricted = SavedSettings::default();
        restricted.app.engine.network_interface = NetworkInterface::Interface("wg0".into());
        let store = Arc::new(SettingsStore::new(path.clone(), Ok(restricted.clone())));
        let baseline = restricted.app.clone();
        // Proxy edit while an interface is selected.
        let error = store
            .update_app(
                || None,
                baseline.clone(),
                baseline.clone(),
                Some(proxy_update(
                    r#"{"kind":"http","host":"proxy.example","port":8080}"#,
                )),
            )
            .await
            .unwrap_err();
        assert!(error.contains("cannot be combined"), "{error}");
        assert_eq!(store.snapshot(), restricted);
        assert!(!path.exists());

        // Both in one save: the interface is merged first, so the final pair is rejected.
        let open = Arc::new(SettingsStore::new(
            path.clone(),
            Ok(SavedSettings::default()),
        ));
        let plain = open.app();
        let mut draft = plain.clone();
        draft.engine.network_interface = NetworkInterface::Interface("wg0".into());
        let error = open
            .update_app(
                || None,
                plain.clone(),
                draft,
                Some(proxy_update(
                    r#"{"kind":"socks5","host":"proxy.example","port":1080}"#,
                )),
            )
            .await
            .unwrap_err();
        assert!(error.contains("cannot be combined"), "{error}");
        assert_eq!(open.snapshot(), SavedSettings::default());
        assert!(!path.exists());

        // Switching the proxy off together with selecting an interface is fine.
        let proxied = Arc::new(SettingsStore::new(path.clone(), Ok(proxied())));
        let before = proxied.app();
        let mut draft = before.clone();
        draft.engine.network_interface = NetworkInterface::Interface("wg0".into());
        proxied
            .update_app(
                || None,
                before,
                draft,
                Some(proxy_update(r#"{"kind":"none"}"#)),
            )
            .await
            .unwrap();
        assert_eq!(proxied.app().engine.proxy.kind, ProxyKind::None);
        assert_eq!(
            proxied.app().engine.network_interface,
            NetworkInterface::Interface("wg0".into())
        );
    }

    #[test]
    fn failed_load_blocks_engine_start_and_preserves_settings_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let contents = br#"{"engine":{"network_interface":{"interface":"wg0"}}"#;
        std::fs::write(&path, contents).unwrap();

        let loaded = settings::load(&path).map_err(|error| error.to_string());
        let store = SettingsStore::new(path.clone(), loaded);
        assert!(store.require_loaded().is_err());
        assert!(store.persist(SavedSettings::default()).is_err());
        assert_eq!(std::fs::read(path).unwrap(), contents);
    }
}
