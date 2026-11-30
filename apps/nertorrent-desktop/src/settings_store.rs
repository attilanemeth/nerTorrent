//! Serialized persistence and live engine updates shared by desktop IPC and the web API.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use nt_api::command::{Command, LimitScope, Limits, Preallocation, SeedingGoals, SessionSettings};
use nt_engine::Engine;
use ntops::kib_to_bytes;
use tokio::sync::Semaphore;

use crate::settings::{self, AppSettings, SavedSettings};
use crate::{Res, lock};

/// Owns settings persistence and serializes edits with their live engine updates.
pub(crate) struct SettingsStore {
    current: Mutex<SavedSettings>,
    path: PathBuf,
    pub(crate) edits: Arc<Semaphore>,
}

impl SettingsStore {
    pub(crate) fn new(path: PathBuf, current: SavedSettings) -> Self {
        Self {
            current: Mutex::new(current),
            path,
            edits: Arc::new(Semaphore::new(1)),
        }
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

    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    pub(crate) fn auto_check_updates(&self) -> bool {
        lock(&self.current).app.auto_check_updates
    }

    /// Called on a blocking worker while holding the edit permit.
    pub(crate) fn persist(&self, next: SavedSettings) -> Res<()> {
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
                update(&mut next)?;
                let app = next.app.clone();
                store.persist(next)?;
                Ok::<_, String>(app)
            })
            .await
            .map_err(|e| e.to_string())??;
            if let Some(engine) = engine
                && let Err(e) = apply_live(&engine, &app).await
            {
                tracing::warn!("cannot apply the limits and queue settings: {e}");
                return Ok(Some(e));
            }
            Ok(None)
        })
        .await
        .map_err(|e| e.to_string())?
    }
}

fn default_goals(settings: &AppSettings) -> SeedingGoals {
    SeedingGoals {
        ratio_milli: settings.seeding.ratio_milli,
        seed_time_secs: settings.seeding.seed_time_secs,
        ..SeedingGoals::default()
    }
}

/// Applies the settings that take effect without a restart: the global rate limits, the queue
/// slots and the default seeding goals.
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
            },
        })
        .await
        .map(|_| ())
        .map_err(|e| e.message)
}
