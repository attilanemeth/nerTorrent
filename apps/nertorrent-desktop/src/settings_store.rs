//! Serialized persistence, live engine settings, and the desktop watch folder task.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nt_api::command::{Command, LimitScope, Limits, Preallocation, SeedingGoals, SessionSettings};
use nt_engine::{Engine, EngineSettings, NetworkInterface, ProxyKind};
use ntops::kib_to_bytes;
use ntops::watch::{self, WatchDefaults};
use tokio::sync::{Semaphore, oneshot};
use tokio::task::JoinHandle;

use crate::settings::{self, AppSettings, SavedSettings};
use crate::{Res, lock};

/// Owns settings persistence and serializes edits with their live engine updates.
pub(crate) struct SettingsStore {
    current: Mutex<SavedSettings>,
    path: PathBuf,
    state_dir: PathBuf,
    load_error: Option<String>,
    watcher: Mutex<Option<WatchTask>>,
    pub(crate) edits: Arc<Semaphore>,
}

struct WatchTask {
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl SettingsStore {
    pub(crate) fn new(path: PathBuf, loaded: Res<SavedSettings>) -> Self {
        let (current, load_error) = match loaded {
            Ok(settings) => (settings, None),
            Err(error) => (SavedSettings::default(), Some(error)),
        };
        let state_dir =
            nt_engine::default_state_dir().unwrap_or_else(|| path.with_file_name("state"));
        Self {
            current: Mutex::new(current),
            path,
            state_dir,
            load_error,
            watcher: Mutex::new(None),
            edits: Arc::new(Semaphore::new(1)),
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
            if let Err(error) = watch::run(&engine, folders, defaults, interval, shutdown).await {
                tracing::warn!(%error, "watch folder task failed");
            }
        });
        *lock(&self.watcher) = Some(WatchTask { stop, task });
    }

    /// Block engine starts and writes for the lifetime of an app that could not load its settings.
    pub(crate) fn require_loaded(&self) -> Res<()> {
        self.load_error.clone().map_or(Ok(()), Err)
    }

    pub(crate) fn snapshot(&self) -> SavedSettings {
        lock(&self.current).clone()
    }

    pub(crate) fn app(&self) -> AppSettings {
        lock(&self.current).app.clone()
    }

    pub(crate) fn add_defaults(&self, save_path: &Path) -> (Preallocation, Option<PathBuf>) {
        let current = lock(&self.current);
        let app = &current.app;
        (
            app.preallocation,
            ntops::incomplete_path_for(save_path, app.active_incomplete_dir()),
        )
    }

    pub(crate) fn notify_download_finished(&self) -> bool {
        lock(&self.current).app.notify_download_finished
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
    ) -> Res<Option<String>> {
        self.update_live(engine, move |next| {
            if draft.download_dir != baseline.download_dir {
                next.implicit_remote_root = None;
            }
            next.app.apply_edits(&baseline, draft);
            Ok(())
        })
        .await
    }

    pub(crate) async fn update_live(
        self: &Arc<Self>,
        engine: impl FnOnce() -> Option<Arc<Engine>> + Send,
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
            let (app, watch_changed, defaults_changed) = tokio::task::spawn_blocking(move || {
                let mut next = editor.snapshot();
                let previous = next.app.clone();
                update(&mut next)?;
                validate_binding_edit(&previous.engine.network_interface, &next.app.engine)?;
                if (previous.incomplete_dir != next.app.incomplete_dir
                    || previous.incomplete_dir_enabled != next.app.incomplete_dir_enabled)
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
                let watch_changed = previous.watch_folders != next.app.watch_folders
                    || previous.watch_interval_secs != next.app.watch_interval_secs;
                if watch_changed {
                    next.app.validate_watch_settings(editor.state_dir())?;
                }
                let defaults_changed = previous.download_dir != next.app.download_dir
                    || previous.active_incomplete_dir() != next.app.active_incomplete_dir()
                    || previous.start_paused != next.app.start_paused;
                let app = next.app.clone();
                editor.persist(next)?;
                Ok::<_, String>((app, watch_changed, defaults_changed))
            })
            .await
            .map_err(|e| e.to_string())??;
            let refresh_watcher =
                watch_changed || (defaults_changed && lock(&store.watcher).is_some());
            if refresh_watcher {
                store.stop_watcher().await;
            }
            let Some(engine) = engine else {
                return Ok(None);
            };
            let warning = apply_live(&engine, &app).await.err();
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

/// Applies the settings that take effect without a restart: the global rate limits, the queue
/// slots, default seeding goals and public tracker announce policy.
pub(crate) async fn apply_live(engine: &Engine, settings: &AppSettings) -> Res<()> {
    let limits = Limits {
        upload: kib_to_bytes(settings.limits.upload_kib),
        download: kib_to_bytes(settings.limits.download_kib),
    };
    engine
        .command(Command::SetLimits {
            scope: LimitScope::Global,
            limits,
        })
        .await
        .map_err(|e| e.message)?;
    let q = settings.queue;
    engine
        .command(Command::SetSessionSettings {
            settings: SessionSettings {
                active_downloads: Some(q.active_downloads),
                active_seeds: Some(q.active_seeds),
                active_checking: Some(q.active_checking),
                active_limit: Some(q.active_limit),
                seeding_goals: Some(default_goals(settings)),
                announce_to_all_tiers: Some(settings.engine.announce_to_all_tiers),
                announce_to_all_trackers: Some(settings.engine.announce_to_all_trackers),
            },
        })
        .await
        .map(|_| ())
        .map_err(|e| e.message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nt_engine::EngineConfig;
    use ntops::watch::{AfterAdd, MAX_FOLDERS};

    use crate::settings::WatchFolderSetting;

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
                .update_app(|| None, baseline.clone(), draft)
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
            .update_app(|| None, baseline, draft.clone())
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
        let unrelated = AppSettings {
            notify_download_finished: false,
            ..change_defaults.clone()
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
            (unrelated, false),
        ] {
            store
                .update_app(|| Some(Arc::clone(&engine)), baseline, draft.clone())
                .await
                .unwrap();
            baseline = draft.clone();
            let task = lock(&store.watcher).as_ref().map(|watch| watch.task.id());
            assert!(task.is_some());
            assert_eq!(task != prior_task, expected_restart);
            prior_task = task;
        }
        store
            .update_app(|| Some(Arc::clone(&engine)), baseline, empty)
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
                .update_app(|| None, baseline.clone(), draft.clone())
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
            .update_app(|| None, current.app, draft.clone())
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
            .update_app(|| None, baseline, draft.clone())
            .await
            .unwrap();
        assert_eq!(store.app(), draft);
        assert_eq!(settings::load(&path).unwrap().app, draft);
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
