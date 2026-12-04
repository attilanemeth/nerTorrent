//! Serialized persistence and live engine updates shared by desktop IPC and the web API.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use nt_api::command::{Command, LimitScope, Limits, Preallocation, SeedingGoals, SessionSettings};
use nt_engine::{Engine, EngineSettings, NetworkInterface, ProxyKind};
use ntops::kib_to_bytes;
use tokio::sync::Semaphore;

use crate::settings::{self, AppSettings, SavedSettings};
use crate::{Res, lock};

/// Owns settings persistence and serializes edits with their live engine updates.
pub(crate) struct SettingsStore {
    current: Mutex<SavedSettings>,
    path: PathBuf,
    load_error: Option<String>,
    pub(crate) edits: Arc<Semaphore>,
}

impl SettingsStore {
    pub(crate) fn new(path: PathBuf, loaded: Res<SavedSettings>) -> Self {
        let (current, load_error) = match loaded {
            Ok(settings) => (settings, None),
            Err(error) => (SavedSettings::default(), Some(error)),
        };
        Self {
            current: Mutex::new(current),
            path,
            load_error,
            edits: Arc::new(Semaphore::new(1)),
        }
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

    pub(crate) fn preallocation(&self) -> Preallocation {
        lock(&self.current).app.preallocation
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
            let app = tokio::task::spawn_blocking(move || {
                let mut next = store.snapshot();
                let previous_binding = next.app.engine.network_interface.clone();
                update(&mut next)?;
                validate_binding_edit(&previous_binding, &next.app.engine)?;
                let app = next.app.clone();
                store.persist(next)?;
                Ok::<_, String>(app)
            })
            .await
            .map_err(|e| e.to_string())??;
            if let Some(engine) = engine
                && let Err(e) = apply_live(&engine, &app).await
            {
                tracing::warn!("cannot apply live settings: {e}");
                return Ok(Some(e));
            }
            Ok(None)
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
