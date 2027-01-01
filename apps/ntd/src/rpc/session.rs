//! `session-get`, `session-set` and `session-stats`.

use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use nt_engine::Encryption;
use ntops::speed::system_time;
use ntops::{
    LabelDefinition, LabelDefinitionsError, LabelFolderError, ProxyUpdate,
    validate_label_definitions_detailed,
};
use ntweb::{SessionSettings, SessionSettingsError};
use serde_json::{Map, Value, json};
use tokio::sync::{mpsc, oneshot, watch};

use super::arguments::{invalid, opt_bool, opt_f64, opt_str, opt_u64};
use super::{Context, RPC_VERSION, RPC_VERSION_MINIMUM, disk_space, version_string};
use crate::paths::{AuthorizedPath, PathError, authorize_path};
use crate::state;

mod speed;
pub(super) use speed::{SpeedScheduler, start_speed_scheduler};

/// `session-get` fields whose values come from the engine's live network-status
/// query. A request that projects all of them away never performs that query.
const NETWORK_STATUS_FIELDS: [&str; 7] = [
    "blocklist-size",
    "dht-enabled",
    "lpd-enabled",
    "peer-limit-global",
    "peer-limit-per-torrent",
    "port-forwarding-enabled",
    "utp-enabled",
];

/// Whether the projection keeps a field backed by the engine's network-status query.
fn includes_network_status(includes: &impl Fn(&str) -> bool) -> bool {
    NETWORK_STATUS_FIELDS.iter().any(|field| includes(field))
}

/// `session-get`. An optional `fields` array limits the keys, as in Transmission 4.
/// Projection happens before expensive lookups: a request without a
/// network-status-backed key never queries the engine for network status.
///
/// # Errors
/// The engine has stopped.
pub async fn get(ctx: &Context, arguments: &Map<String, Value>) -> Result<Value, String> {
    let fields = arguments.get("fields").and_then(Value::as_array);
    values(ctx, |key| {
        fields.is_none_or(|fields| fields.iter().any(|field| field.as_str() == Some(key)))
    })
    .await
}

async fn values(ctx: &Context, includes: impl Fn(&str) -> bool) -> Result<Value, String> {
    let (live, speed) = ctx.live_with_speed();
    let settings = &ctx.engine_settings;
    let download_dir = live
        .download_dir
        .as_ref()
        .unwrap_or(&ctx.default_download_dir);
    let mut download_dir_free_space = json!(-1);
    if includes("download-dir-free-space")
        && let Ok(space) = disk_space::query(ctx, download_dir.clone()).await
    {
        download_dir_free_space = json!(space.available);
    }
    // The network status is a live engine query, so only request it when a kept
    // field needs it. An omitted `fields` array answers `true` for every key, so a
    // full `session-get` still reports live values.
    let network = if includes_network_status(&includes) {
        Some(
            ctx.engine
                .session_network_status()
                .await
                .map_err(|error| error.message)?,
        )
    } else {
        None
    };
    let (snapshot, status) = ctx.engine.snapshot_with_status();
    let encryption = match settings.encryption {
        Encryption::Required => "required",
        Encryption::Enabled => "preferred",
        Encryption::Disabled => "tolerated",
    };
    let mut all = json!({
        "alt-speed-down": live.alt_speed_down,
        "alt-speed-enabled": speed.enabled,
        "alt-speed-time-begin": live.speed_schedule.begin_minute,
        "alt-speed-time-day": live.speed_schedule.days,
        "alt-speed-time-enabled": live.speed_schedule.enabled,
        "alt-speed-time-end": live.speed_schedule.end_minute,
        "alt-speed-up": live.alt_speed_up,
        "blocklist-enabled": settings.ip_filter_path.is_some(),
        "blocklist-url": "",
        "cache-size-mb": snapshot.session.memory.store_limit_bytes / (1024 * 1024),
        "config-dir": ctx.state_dir.to_string_lossy(),
        "default-trackers": "",
        "download-dir": download_dir.to_string_lossy(),
        "download-dir-free-space": download_dir_free_space,
        "download-queue-enabled": live.download_queue_enabled,
        "download-queue-size": live.download_queue_size,
        "encryption": encryption,
        "idle-seeding-limit": live.idle_seeding_limit,
        "idle-seeding-limit-enabled": live.idle_seeding_limit_enabled,
        "incomplete-dir": live.incomplete_dir().to_string_lossy(),
        "incomplete-dir-enabled": live.incomplete_dir_enabled(),
        "peer-port": status.listen_port.unwrap_or_default(),
        "peer-port-random-on-start": status.listen_port.is_some() && settings.listen_port == 0,
        "pex-enabled": settings.enable_pex,
        "queue-stalled-enabled": false,
        "queue-stalled-minutes": 0,
        "rename-partial-files": true,
        "rpc-version": RPC_VERSION,
        "nt-root-name-supported": true,
        "nt-seed-only-supported": true,
        "nt-path-mappings-supported": true,
        "rpc-version-minimum": RPC_VERSION_MINIMUM,
        "rpc-version-semver": "5.3.0",
        "script-torrent-added-enabled": false,
        "script-torrent-added-filename": "",
        "script-torrent-done-enabled": false,
        "script-torrent-done-filename": "",
        "script-torrent-done-seeding-enabled": false,
        "script-torrent-done-seeding-filename": "",
        "seed-queue-enabled": live.seed_queue_enabled,
        "seed-queue-size": live.seed_queue_size,
        "seedRatioLimit": live.seed_ratio_limit,
        "seedRatioLimited": live.seed_ratio_limited,
        "speed-limit-down": live.speed_limit_down,
        "speed-limit-down-enabled": live.speed_limit_down_enabled,
        "speed-limit-up": live.speed_limit_up,
        "speed-limit-up-enabled": live.speed_limit_up_enabled,
        "start-added-torrents": true,
        "trash-original-torrent-files": false,
        "units": {
            "memory-bytes": 1024,
            "memory-units": ["KiB", "MiB", "GiB", "TiB"],
            "size-bytes": 1000,
            "size-units": ["kB", "MB", "GB", "TB"],
            "speed-bytes": 1000,
            "speed-units": ["kB/s", "MB/s", "GB/s", "TB/s"],
        },
        "version": version_string(),
    });
    if let Some(network) = network {
        let map = all.as_object_mut().expect("session values are an object");
        map.insert("blocklist-size".into(), json!(network.blocked_ip_ranges));
        map.insert("dht-enabled".into(), json!(network.dht_enabled));
        map.insert("lpd-enabled".into(), json!(network.lsd_enabled));
        map.insert("peer-limit-global".into(), json!(network.peer_limit_global));
        map.insert(
            "peer-limit-per-torrent".into(),
            json!(network.peer_limit_per_torrent),
        );
        map.insert(
            "port-forwarding-enabled".into(),
            json!(network.port_forwarding_enabled),
        );
        map.insert("utp-enabled".into(), json!(network.utp_enabled));
    }
    if let Some(map) = all.as_object_mut() {
        map.retain(|key, _| includes(key));
    }
    Ok(all)
}

/// `session-stats`.
#[must_use]
pub fn stats(ctx: &Context) -> Value {
    let snapshot = ctx.engine.snapshot();
    let s = &snapshot.session;
    // Totals are not persisted yet, so cumulative equals the current session.
    let counters = json!({
        "uploadedBytes": s.uploaded,
        "downloadedBytes": s.downloaded,
        "filesAdded": 0,
        "sessionCount": 1,
        "secondsActive": ctx.uptime_secs(),
    });
    json!({
        "activeTorrentCount": s.active_torrents,
        "downloadSpeed": s.download_rate,
        "pausedTorrentCount": s.paused_torrents,
        "torrentCount": s.torrent_count,
        "uploadSpeed": s.upload_rate,
        "cumulative-stats": counters,
        "current-stats": counters,
    })
}

fn opt_u32(args: &Map<String, Value>, key: &str) -> Result<Option<u32>, String> {
    Ok(opt_u64(args, key)?.map(|n| u32::try_from(n).unwrap_or(u32::MAX)))
}

#[derive(Default)]
struct IncompleteUpdate {
    dir: Option<PathBuf>,
    enabled: Option<bool>,
}

struct SessionUpdate<'a> {
    settings: SessionSettings,
    incomplete: IncompleteUpdate,
    unsupported: Vec<&'a str>,
    has_update: bool,
}

fn parse_update(args: &Map<String, Value>) -> Result<SessionUpdate<'_>, String> {
    let mut update = SessionSettings::default();
    let mut incomplete = IncompleteUpdate::default();
    let mut unsupported = Vec::new();
    let mut has_update = false;
    for (key, value) in args {
        let key = key.as_str();
        match key {
            "download-dir" => update.download_dir = opt_str(args, key)?.map(PathBuf::from),
            "incomplete-dir" => {
                incomplete.dir = opt_str(args, key)?.map(PathBuf::from);
                continue;
            }
            "incomplete-dir-enabled" => {
                incomplete.enabled = opt_bool(args, key)?;
                continue;
            }
            "alt-speed-enabled" => update.alt_speed_enabled = opt_bool(args, key)?,
            "alt-speed-down" => update.alt_speed_down = opt_u64(args, key)?,
            "alt-speed-up" => update.alt_speed_up = opt_u64(args, key)?,
            "alt-speed-time-enabled" => update.alt_speed_time_enabled = opt_bool(args, key)?,
            "alt-speed-time-begin" => update.alt_speed_time_begin = opt_speed_integer(args, key)?,
            "alt-speed-time-end" => update.alt_speed_time_end = opt_speed_integer(args, key)?,
            "alt-speed-time-day" => update.alt_speed_time_day = opt_speed_integer(args, key)?,
            "speed-limit-down" => update.speed_limit_down = opt_u64(args, key)?,
            "speed-limit-down-enabled" => update.speed_limit_down_enabled = opt_bool(args, key)?,
            "speed-limit-up" => update.speed_limit_up = opt_u64(args, key)?,
            "speed-limit-up-enabled" => update.speed_limit_up_enabled = opt_bool(args, key)?,
            "download-queue-size" => update.download_queue_size = opt_u32(args, key)?,
            "download-queue-enabled" => update.download_queue_enabled = opt_bool(args, key)?,
            "seed-queue-size" => update.seed_queue_size = opt_u32(args, key)?,
            "seed-queue-enabled" => update.seed_queue_enabled = opt_bool(args, key)?,
            "seedRatioLimit" => update.seed_ratio_limit = opt_f64(args, key)?,
            "seedRatioLimited" => update.seed_ratio_limited = opt_bool(args, key)?,
            "idle-seeding-limit" => update.idle_seeding_limit = opt_u64(args, key)?,
            "idle-seeding-limit-enabled" => {
                update.idle_seeding_limit_enabled = opt_bool(args, key)?
            }
            _ => {
                unsupported.push(key);
                continue;
            }
        }
        has_update |= !value.is_null();
    }

    update.validate_speed_fields()?;
    Ok(SessionUpdate {
        settings: update,
        incomplete,
        unsupported,
        has_update,
    })
}

fn opt_speed_integer<T: TryFrom<u64>>(
    args: &Map<String, Value>,
    key: &str,
) -> Result<Option<T>, String> {
    opt_u64(args, key)?
        .map(|value| T::try_from(value).map_err(|_| invalid(key)))
        .transpose()
}

pub(super) fn parse_untrusted_arguments(arguments: &Value) {
    if let Some(args) = arguments.as_object()
        && let Ok(update) = parse_update(args)
    {
        let _ = update
            .settings
            .merge_speed_schedule(Default::default())
            .validate();
    }
}

/// `session-set`: download directories, speed limits, queue sizes and seeding limits.
/// Engine settings take effect immediately. Writable settings are saved to `ntd.json`.
///
/// # Errors
/// Changes to read-only values and unknown keys are reported after applying supported
/// changes. Clients can echo the original read-only values on a preferences save.
/// Invalid values, a disallowed directory, or engine and persistence failures also return an error.
pub async fn set(ctx: &Arc<Context>, args: &Map<String, Value>) -> Result<Value, String> {
    let SessionUpdate {
        settings: update,
        incomplete,
        mut unsupported,
        has_update,
    } = parse_update(args)?;
    if !unsupported.is_empty() {
        let current = values(ctx, |key| unsupported.contains(&key)).await?;
        retain_unsupported(&mut unsupported, args, &current);
    }

    let applied = if has_update || incomplete.dir.is_some() || incomplete.enabled.is_some() {
        apply_settings(ctx, update, incomplete, None, None)
            .await
            .map_err(|error| error.to_string())
    } else {
        Ok(())
    };
    if unsupported.is_empty() {
        applied?;
        return Ok(json!({}));
    }
    unsupported.sort_unstable();
    let unsupported = format!("unsupported arguments: {}", unsupported.join(", "));
    Err(match applied {
        Ok(()) => unsupported,
        Err(error) => format!("{error} ({unsupported})"),
    })
}

fn retain_unsupported(keys: &mut Vec<&str>, submitted: &Map<String, Value>, current: &Value) {
    // Remote GUI's minute control displays 1 when the disabled timer reports 0.
    let unchanged_disabled_timer = current["queue-stalled-minutes"] == 0
        && submitted
            .get("queue-stalled-enabled")
            .and_then(Value::as_bool)
            == Some(false)
        && submitted
            .get("queue-stalled-minutes")
            .and_then(Value::as_u64)
            == Some(1);
    keys.retain(|&key| {
        current.get(key) != submitted.get(key)
            && !(key == "queue-stalled-minutes" && unchanged_disabled_timer)
    });
}

/// Applies settings from either transport after the supplied directory has been checked.
/// Applies a web API update. Its incomplete folder fields take the same path as
/// `session-set` `incomplete-dir` and `incomplete-dir-enabled`. A proxy update is merged into
/// the saved proxy and takes effect when ntd restarts.
pub(crate) async fn apply(
    ctx: &Arc<Context>,
    mut update: SessionSettings,
) -> Result<(), SessionSettingsError> {
    let incomplete = IncompleteUpdate {
        dir: update.incomplete_dir.take(),
        enabled: update.incomplete_dir_enabled.take(),
    };
    let proxy = update.proxy_update.take();
    let definitions = update.label_definitions.take();
    update.label_definitions_editable = None;
    update.proxy = None;
    update.validate_speed_fields()?;
    apply_settings(ctx, update, incomplete, proxy, definitions).await
}

async fn apply_settings(
    ctx: &Arc<Context>,
    update: SessionSettings,
    incomplete: IncompleteUpdate,
    proxy: Option<ProxyUpdate>,
    definitions: Option<Vec<LabelDefinition>>,
) -> Result<(), SessionSettingsError> {
    let context = Arc::clone(ctx);
    ctx.settings_writes()
        .run(async move { apply_update(&context, update, incomplete, proxy, definitions).await })
        .await
}

const SETTINGS_WRITES_CLOSED: &str = "live settings writes are closed for shutdown";

struct SettingsWrite {
    update: Pin<Box<dyn Future<Output = Result<(), SessionSettingsError>> + Send>>,
    reply: oneshot::Sender<Result<(), SessionSettingsError>>,
}

/// Serializes updates and keeps admitted updates alive through an HTTP disconnect.
pub(super) struct SettingsWrites {
    tx: mpsc::Sender<SettingsWrite>,
    shutdown: watch::Sender<bool>,
}

impl SettingsWrites {
    pub(super) fn start() -> Self {
        // One waiting update, bounded by the HTTP request body limit. Further requests
        // wait on their connection and can be cancelled before admission.
        let (tx, mut rx) = mpsc::channel::<SettingsWrite>(1);
        let (shutdown, mut stop) = watch::channel(false);
        tokio::spawn(async move {
            while let Some(write) = tokio::select! {
                biased;
                _ = stop.changed(), if !rx.is_closed() => {
                    rx.close();
                    rx.recv().await
                }
                write = rx.recv() => write,
            } {
                let _ = write.reply.send(write.update.await);
            }
            // Keep the receiver until all writes have completed so drain can await its drop.
            drop(stop);
        });
        Self { tx, shutdown }
    }

    async fn run(
        &self,
        update: impl Future<Output = Result<(), SessionSettingsError>> + Send + 'static,
    ) -> Result<(), SessionSettingsError> {
        if *self.shutdown.borrow() {
            return Err(SETTINGS_WRITES_CLOSED.to_owned().into());
        }
        let (reply, result) = oneshot::channel();
        self.tx
            .send(SettingsWrite {
                update: Box::pin(update),
                reply,
            })
            .await
            .map_err(|_| SETTINGS_WRITES_CLOSED.to_owned())?;
        result
            .await
            .map_err(|_| SessionSettingsError::Other(SETTINGS_WRITES_CLOSED.to_owned()))?
    }

    pub(super) async fn drain(&self) {
        self.shutdown.send_replace(true);
        self.shutdown.closed().await;
    }
}

async fn create_directory(
    ctx: &Context,
    checked: AuthorizedPath,
    key: &'static str,
) -> Result<PathBuf, String> {
    ctx.engine
        .create_save_directory(checked.scope)
        .await
        .map_err(|error| format!("cannot create {key}: {}", error.message))?;
    Ok(checked.path)
}

async fn apply_update(
    ctx: &Context,
    update: SessionSettings,
    incomplete: IncompleteUpdate,
    proxy: Option<ProxyUpdate>,
    definitions: Option<Vec<LabelDefinition>>,
) -> Result<(), SessionSettingsError> {
    apply_update_with_saver(ctx, update, incomplete, proxy, definitions, state::save).await
}

async fn apply_update_with_saver(
    ctx: &Context,
    update: SessionSettings,
    incomplete: IncompleteUpdate,
    proxy: Option<ProxyUpdate>,
    definitions: Option<Vec<LabelDefinition>>,
    save: impl Fn(&Path, &state::LiveSettings) -> std::io::Result<state::SaveOutcome> + Send + 'static,
) -> Result<(), SessionSettingsError> {
    let (previous, mut speed, dirty) = {
        let live = ctx.live_guard();
        (live.settings.clone(), live.speed, live.dirty)
    };
    let mut next = previous.clone();
    if let Some(definitions) = definitions {
        validate_label_definitions_detailed(&definitions).map_err(|error| match error {
            LabelDefinitionsError::Folder { label, reason } => SessionSettingsError::LabelPath {
                label,
                source: match reason {
                    LabelFolderError::NotAbsolute => PathError::NotAbsolute,
                    LabelFolderError::Empty | LabelFolderError::ContainsNul => {
                        PathError::InvalidComponent
                    }
                },
            },
            LabelDefinitionsError::Other(error) => SessionSettingsError::Other(error.message),
        })?;
        let allowed_dirs = Arc::clone(&ctx.allowed_dirs);
        next.label_definitions = tokio::task::spawn_blocking(move || {
            for definition in &definitions {
                if let Some(dir) = &definition.download_dir {
                    authorize_path(&allowed_dirs, dir).map_err(|source| {
                        SessionSettingsError::LabelPath {
                            label: definition.name.clone(),
                            source,
                        }
                    })?;
                }
            }
            Ok::<_, SessionSettingsError>(definitions)
        })
        .await
        .map_err(|error| error.to_string())??;
    }
    merge_engine_settings(&mut next, &update);
    next.speed_schedule = update.merge_speed_schedule(previous.speed_schedule);
    next.speed_schedule.validate()?;
    let explicit = update
        .alt_speed_enabled
        .filter(|enabled| *enabled != ctx.speed_status.borrow().enabled);
    let previous_policy = previous.speed_policy();
    let mut policy = next.speed_policy();
    let speed_changed = policy != previous_policy || explicit.is_some();
    if speed_changed {
        let now = system_time(policy.schedule.enabled).await;
        speed.edit_policy(previous_policy, &mut policy, explicit, now.as_ref())?;
        next.manual_alt_enabled = policy.manual_enabled;
    }

    if let Some(proxy) = proxy {
        let current = previous.effective_proxy(&ctx.engine_settings);
        let merged =
            ntops::apply_proxy_update(&current, proxy, &ctx.engine_settings.network_interface)?;
        // An update that changes nothing keeps inheriting the configuration file.
        if merged != current {
            next.proxy = Some(merged);
        }
    }
    if let Some(dir) = update.download_dir {
        let checked = ctx.checked_save_path(dir, "download-dir").await?;
        let dir = create_directory(ctx, checked, "download-dir").await?;
        if dir != ctx.download_dir() {
            next.download_dir = Some(dir);
        }
    }
    if let Some(dir) = incomplete.dir {
        if dir.as_os_str().is_empty() {
            if !next.incomplete_dir().as_os_str().is_empty() {
                next.incomplete_dir = Some(dir);
            }
        } else {
            let checked = ctx.checked_save_path(dir, "incomplete-dir").await?;
            if checked.path != next.incomplete_dir() {
                next.incomplete_dir = Some(create_directory(ctx, checked, "incomplete-dir").await?);
            }
        }
    }
    if let Some(enabled) = incomplete.enabled
        && enabled != next.incomplete_dir_enabled()
    {
        next.incomplete_dir_enabled = Some(enabled);
    }

    let before_session = previous.session_settings(&ctx.engine_settings);
    let after_session = next.session_settings(&ctx.engine_settings);
    let session_changed = before_session != after_session;
    if session_changed {
        state::apply_session_settings(&ctx.engine, after_session).await?;
    }
    if speed_changed && let Err(error) = speed.apply_limits_if_changed(&ctx.engine, policy).await {
        if session_changed
            && let Err(restore) = state::apply_session_settings(&ctx.engine, before_session).await
        {
            tracing::warn!(%restore, "cannot restore the previous settings after a failed session-set");
        }
        return Err(error.into());
    }

    let (next, dirty, result) = if next != previous || dirty {
        // Keep live changes on a pre-publication failure. Incomplete directory, proxy, and
        // label changes take effect once the new file is published. A later directory-sync
        // error is returned but deliberately keeps those published values for a durable retry.
        let mut applied = next.clone();
        applied.incomplete_dir.clone_from(&previous.incomplete_dir);
        applied.incomplete_dir_enabled = previous.incomplete_dir_enabled;
        applied.proxy.clone_from(&previous.proxy);
        // On pre-publication failure, label folders remain at their previous published values.
        applied
            .label_definitions
            .clone_from(&previous.label_definitions);
        let path = ctx.state_file();
        let saved =
            tokio::task::spawn_blocking(move || save(&path, &next).map(|outcome| (next, outcome)))
                .await
                .map_err(|error| error.to_string())
                .and_then(|saved| saved.map_err(|error| error.to_string()));
        match saved {
            Ok((saved, state::SaveOutcome::Durable)) => (saved, false, Ok(())),
            Ok((saved, state::SaveOutcome::Published(error))) => (
                saved,
                true,
                Err(format!(
                    "settings were published but durability is unconfirmed: {error}; retry saving"
                )),
            ),
            Err(error) if applied != previous || dirty => (
                applied,
                true,
                Err(format!("settings applied but not saved: {error}")),
            ),
            Err(error) => (
                previous,
                false,
                Err(format!("cannot save settings: {error}")),
            ),
        }
    } else {
        (next, dirty, Ok(()))
    };
    {
        let mut live = ctx.live_guard();
        live.settings = next;
        live.speed = speed;
        live.dirty = dirty;
    }
    if speed_changed {
        speed::publish_speed(ctx, speed, policy);
    }
    if let Some(scheduler) = ctx
        .speed_scheduler
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .as_ref()
    {
        scheduler.set_enabled(policy.schedule.enabled);
    }
    result.map_err(Into::into)
}

fn merge_engine_settings(next: &mut state::LiveSettings, update: &SessionSettings) {
    macro_rules! assign {
        ($($field:ident),* $(,)?) => {
            $(if let Some(v) = update.$field { next.$field = v; })*
        };
    }
    assign! {
        speed_limit_down,
        speed_limit_down_enabled,
        speed_limit_up,
        speed_limit_up_enabled,
        alt_speed_down,
        alt_speed_up,
        download_queue_size,
        download_queue_enabled,
        seed_queue_size,
        seed_queue_enabled,
        seed_ratio_limit,
        seed_ratio_limited,
        idle_seeding_limit,
        idle_seeding_limit_enabled,
    }
    next.announce_to_all_tiers = update.announce_to_all_tiers.or(next.announce_to_all_tiers);
    next.announce_to_all_trackers = update
        .announce_to_all_trackers
        .or(next.announce_to_all_trackers);
}

#[cfg(test)]
mod speed_tests;

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::{
        IncompleteUpdate, NETWORK_STATUS_FIELDS, SETTINGS_WRITES_CLOSED, SettingsWrites,
        apply_update_with_saver, includes_network_status, retain_unsupported, state,
    };
    use crate::rpc::version_string;
    use crate::state::LiveSettings;
    use crate::testutil::{TestDaemon, offline_settings};

    #[tokio::test]
    async fn post_publication_sync_failure_keeps_live_and_disk_aligned_for_retry() {
        let d = TestDaemon::start_without_sockets();
        let ctx = d.context();
        let result = apply_update_with_saver(
            ctx,
            ntweb::SessionSettings {
                seed_queue_size: Some(17),
                ..ntweb::SessionSettings::default()
            },
            IncompleteUpdate::default(),
            None,
            None,
            |path, settings| {
                state::save_synced(path, settings, |_| {
                    Err(std::io::Error::other(
                        "injected post-publication sync failure",
                    ))
                })
            },
        )
        .await;
        let error = result.unwrap_err().to_string();
        assert!(error.contains("published"), "{error}");
        assert!(error.contains("durability is unconfirmed"), "{error}");
        assert_eq!(ctx.live().seed_queue_size, 17);
        assert_eq!(
            state::load(&ctx.state_file())
                .unwrap()
                .unwrap()
                .seed_queue_size,
            17,
            "the error must not roll back the published file"
        );

        // A no-change retry still saves because the published state is dirty.
        apply_update_with_saver(
            ctx,
            ntweb::SessionSettings::default(),
            IncompleteUpdate::default(),
            None,
            None,
            state::save,
        )
        .await
        .unwrap();
        // Once that retry is durable, another no-change edit does not invoke the saver.
        apply_update_with_saver(
            ctx,
            ntweb::SessionSettings::default(),
            IncompleteUpdate::default(),
            None,
            None,
            |_, _| -> std::io::Result<state::SaveOutcome> {
                panic!("clean settings invoked the saver")
            },
        )
        .await
        .unwrap();
        d.stop().await;
    }

    #[tokio::test]
    async fn failed_save_keeps_previous_label_definitions() {
        let d = TestDaemon::start_without_sockets();
        let ctx = d.context();
        let definitions = vec![ntops::LabelDefinition {
            name: "TV".into(),
            download_dir: Some(d.download_dir().join("tv")),
        }];
        super::apply(
            ctx,
            ntweb::SessionSettings {
                label_definitions: Some(definitions.clone()),
                ..ntweb::SessionSettings::default()
            },
        )
        .await
        .unwrap();
        let path = ctx.state_file();
        let backup = path.with_extension("previous");
        std::fs::rename(&path, &backup).unwrap();
        std::fs::create_dir(&path).unwrap();

        for rate in [None, Some(250)] {
            let result = super::apply(
                ctx,
                ntweb::SessionSettings {
                    label_definitions: Some(Vec::new()),
                    speed_limit_down: rate,
                    speed_limit_down_enabled: rate.map(|_| true),
                    ..ntweb::SessionSettings::default()
                },
            )
            .await;
            assert!(result.unwrap_err().to_string().contains("save"));
            assert_eq!(ctx.live().label_definitions, definitions);
            assert_eq!(
                state::load(&backup).unwrap().unwrap().label_definitions,
                definitions
            );
        }
        assert_eq!(ctx.live().speed_limit_down, 250);
        d.stop().await;
    }

    #[tokio::test]
    async fn shutdown_closes_admission_and_drains_cancelled_requests_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let path = state::path(dir.path());
        let destination = path.clone();
        let settings = LiveSettings {
            download_queue_size: 42,
            ..LiveSettings::default()
        };
        let writes = Arc::new(SettingsWrites::start());
        let (writing, started) = tokio::sync::oneshot::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let request = tokio::spawn({
            let writes = Arc::clone(&writes);
            async move {
                writes
                    .run(async move {
                        tokio::task::spawn_blocking(move || {
                            writing.send(()).unwrap();
                            if gate.recv().is_ok() {
                                state::save(&destination, &settings).unwrap();
                            }
                        })
                        .await
                        .unwrap();
                        Ok(())
                    })
                    .await
            }
        });
        started.await.unwrap();
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());

        let expected = LiveSettings {
            download_queue_size: 43,
            ..LiveSettings::default()
        };
        {
            let path = path.clone();
            let next = expected.clone();
            let queued = writes.run(async move {
                tokio::task::spawn_blocking(move || {
                    assert_eq!(state::load(&path).unwrap().unwrap().download_queue_size, 42);
                    state::save(&path, &next).unwrap();
                })
                .await
                .unwrap();
                Ok(())
            });
            tokio::pin!(queued);
            tokio::select! {
                biased;
                _ = &mut queued => panic!("queued write ran ahead of the active write"),
                () = std::future::ready(()) => {}
            }
            // Drop this request after polling it into the single waiting slot.
        }

        let drain = writes.drain();
        tokio::pin!(drain);
        tokio::select! {
            biased;
            () = &mut drain => panic!("drain returned with a settings save still running"),
            () = std::future::ready(()) => {}
        }
        assert!(!path.exists());
        tokio::select! {
            biased;
            result = writes.run(async { panic!("admission reopened during shutdown") }) => {
                assert_eq!(result.unwrap_err().to_string(), SETTINGS_WRITES_CLOSED);
            }
            () = std::future::ready(()) => panic!("new request waited on the active write"),
        }
        release.send(()).unwrap();
        drain.await;
        assert_eq!(state::load(&path).unwrap(), Some(expected));
        assert!(writes.run(async { Ok(()) }).await.is_err());
    }

    #[test]
    fn version_string_has_the_shape_sonarr_parses() {
        let v = version_string();
        assert_eq!(
            v,
            format!("4.0.6 (nertorrent {})", env!("CARGO_PKG_VERSION"))
        );
    }

    #[test]
    fn read_only_echoes_are_accepted_but_changes_and_unknown_keys_are_reported() {
        let current = json!({"cache-size-mb": 64, "peer-port": 51413, "alt-speed-enabled": false});
        let submitted = json!({
            "cache-size-mb": 64, "peer-port": 51413, "alt-speed-enabled": 0, "unknown": null
        });
        let submitted = submitted.as_object().unwrap();
        let mut keys = vec!["cache-size-mb", "peer-port", "alt-speed-enabled", "unknown"];
        retain_unsupported(&mut keys, submitted, &current);
        assert_eq!(keys, ["alt-speed-enabled", "unknown"]);
    }

    #[test]
    fn remote_gui_can_echo_the_minimum_of_its_disabled_stall_timer_control() {
        let current = json!({"queue-stalled-enabled": false, "queue-stalled-minutes": 0});
        for (enabled, minutes, expected) in [
            (false, 0, vec![]),
            (false, 1, vec![]),
            (false, 2, vec!["queue-stalled-minutes"]),
            (
                true,
                1,
                vec!["queue-stalled-enabled", "queue-stalled-minutes"],
            ),
        ] {
            let submitted =
                json!({"queue-stalled-enabled": enabled, "queue-stalled-minutes": minutes});
            let mut keys = vec!["queue-stalled-enabled", "queue-stalled-minutes"];
            retain_unsupported(&mut keys, submitted.as_object().unwrap(), &current);
            assert_eq!(keys, expected, "{submitted}");
        }
    }

    #[tokio::test]
    async fn session_get_values() {
        let d = TestDaemon::start();
        let r = d.rpc().handle(json!({"method": "session-get"})).await;
        assert_eq!(r["result"], "success");
        let a = &r["arguments"];
        assert_eq!(a["version"], version_string());
        assert_eq!(a["rpc-version"], 17);
        assert_eq!(a["rpc-version-minimum"], 14);
        assert_eq!(
            a["download-dir"],
            d.download_dir().to_string_lossy().as_ref()
        );
        assert_eq!(a["config-dir"], d.state_dir().to_string_lossy().as_ref());
        assert_eq!(a["seedRatioLimit"], 2.0);
        assert_eq!(a["seedRatioLimited"], false);
        assert_eq!(a["idle-seeding-limit"], 30);
        assert_eq!(a["idle-seeding-limit-enabled"], false);
        assert_eq!(a["speed-limit-down"], 100);
        assert_eq!(a["speed-limit-down-enabled"], false);
        assert_eq!(a["download-queue-size"], 3);
        assert_eq!(a["seed-queue-size"], 5);
        assert_eq!(a["dht-enabled"], false);
        assert_eq!(a["lpd-enabled"], false);
        assert_eq!(a["encryption"], "preferred");
        assert_eq!(a["utp-enabled"], true);
        assert_eq!(a["start-added-torrents"], true);
        assert_eq!(a["alt-speed-enabled"], false);
        assert_eq!(a["alt-speed-down"], 50);
        assert_eq!(a["alt-speed-up"], 50);
        assert_eq!(a["alt-speed-time-begin"], 540);
        assert_eq!(a["alt-speed-time-end"], 1020);
        assert_eq!(a["alt-speed-time-enabled"], false);
        assert_eq!(a["alt-speed-time-day"], 127);
        assert_eq!(a["queue-stalled-enabled"], false);
        assert_eq!(a["queue-stalled-minutes"], 0);
        assert_eq!(a["incomplete-dir-enabled"], false);
        assert_eq!(a["incomplete-dir"], "");
        assert_eq!(a["units"]["speed-bytes"], 1000);
        let engine = &d.context().engine;
        let network = engine.session_network_status().await.unwrap();
        assert_eq!(a["peer-limit-global"], network.peer_limit_global);
        assert_eq!(a["peer-limit-per-torrent"], network.peer_limit_per_torrent);
        assert_eq!(
            a["cache-size-mb"],
            engine.snapshot().session.memory.store_limit_bytes / (1024 * 1024)
        );
        assert_eq!(a["blocklist-enabled"], false);
        assert_eq!(a["blocklist-size"], 0);
        assert_eq!(a["port-forwarding-enabled"], false);
        for key in ["announce_to_all_tiers", "announce_to_all_trackers"] {
            assert!(!a.as_object().unwrap().contains_key(key), "{key}");
        }
        // A real engine on port 0 reports the port it bound.
        assert!(a["peer-port"].as_u64().is_some_and(|p| p > 0));
        assert_eq!(a["peer-port-random-on-start"], true);

        let r = d
            .rpc()
            .handle(json!({"method": "session-get", "arguments": {"fields": [
                "version", "rpc-version", "default-trackers",
                "announce_to_all_tiers", "announce_to_all_trackers"
            ]}}))
            .await;
        assert_eq!(
            r["arguments"],
            json!({
                "version": version_string(), "rpc-version": 17, "default-trackers": ""
            })
        );
        d.stop().await;
    }

    #[tokio::test]
    async fn session_stats_counts_an_empty_session() {
        let d = TestDaemon::start();
        let r = d.rpc().handle(json!({"method": "session-stats"})).await;
        assert_eq!(r["result"], "success");
        let a = &r["arguments"];
        assert_eq!(a["torrentCount"], 0);
        assert_eq!(a["activeTorrentCount"], 0);
        assert_eq!(a["pausedTorrentCount"], 0);
        assert_eq!(a["downloadSpeed"], 0);
        assert_eq!(a["uploadSpeed"], 0);
        assert_eq!(a["current-stats"]["uploadedBytes"], 0);
        assert_eq!(a["cumulative-stats"]["sessionCount"], 1);
        d.stop().await;
    }

    #[tokio::test]
    async fn configured_blocklist_stays_enabled_with_no_valid_ranges() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ipfilter.dat");
        std::fs::write(&path, "# no ranges\ninvalid range\n").unwrap();
        let d = TestDaemon::start_with_settings(
            dir,
            nt_engine::EngineSettings {
                ip_filter_path: Some(path),
                ..offline_settings()
            },
        );
        let reply = d
            .rpc()
            .handle(json!({"method": "session-get", "arguments": {
                "fields": ["blocklist-enabled", "blocklist-size"]
            }}))
            .await;
        assert_eq!(reply["result"], "success", "{reply}");
        assert_eq!(
            reply["arguments"],
            json!({"blocklist-enabled": true, "blocklist-size": 0})
        );
        d.stop().await;
    }

    #[tokio::test]
    async fn web_settings_update_the_incomplete_folder() {
        use ntweb::ApiHost as _;
        let d = TestDaemon::start();
        let ctx = Arc::clone(d.context());
        let host = crate::web::Host(Arc::clone(&ctx));
        assert_eq!(host.get_session_settings().incomplete_dir, None);
        assert_eq!(
            host.get_session_settings().incomplete_dir_enabled,
            Some(false)
        );
        let staging = d.download_dir().join("staging");
        let update = ntweb::SessionSettings {
            incomplete_dir: Some(staging.clone()),
            incomplete_dir_enabled: Some(true),
            ..ntweb::SessionSettings::default()
        };
        super::apply(&ctx, update).await.unwrap();
        assert!(staging.is_dir(), "incomplete-dir is created");
        let read = host.get_session_settings();
        assert_eq!(read.incomplete_dir.as_deref(), Some(staging.as_path()));
        assert_eq!(read.incomplete_dir_enabled, Some(true));
        let r = d
            .rpc()
            .handle(json!({"method": "session-get", "arguments": {"fields": ["incomplete-dir", "incomplete-dir-enabled"]}}))
            .await;
        assert_eq!(
            r["arguments"]["incomplete-dir"],
            staging.to_string_lossy().as_ref()
        );
        assert_eq!(r["arguments"]["incomplete-dir-enabled"], true);

        let outside = ntweb::SessionSettings {
            incomplete_dir: Some("/definitely/not/allowed".into()),
            ..ntweb::SessionSettings::default()
        };
        assert!(super::apply(&ctx, outside).await.is_err());
        d.stop().await;
    }

    #[tokio::test]
    async fn session_set_applies_saves_and_reads_back() {
        let d = TestDaemon::start();
        let rpc = d.rpc();
        let new_dir = d.download_dir().join("elsewhere");
        let expected = json!({
            "download-dir": new_dir.to_string_lossy(),
            "speed-limit-down": 250,
            "speed-limit-down-enabled": true,
            "speed-limit-up": 125,
            "speed-limit-up-enabled": true,
            "download-queue-size": 4,
            "download-queue-enabled": false,
            "seed-queue-size": 9,
            "seed-queue-enabled": false,
            "seedRatioLimit": 1.5,
            "seedRatioLimited": true,
            "idle-seeding-limit": 10,
            "idle-seeding-limit-enabled": true,
        });
        let mut arguments = expected.clone();
        arguments["seed-queue-size"] = json!(9.0);
        let r = rpc
            .handle(json!({"method": "session-set", "arguments": arguments}))
            .await;
        assert_eq!(r["result"], "success", "{r}");
        assert!(new_dir.is_dir(), "download-dir is created");

        let fields: Vec<_> = expected.as_object().unwrap().keys().collect();
        let r = rpc
            .handle(json!({"method": "session-get", "arguments": {"fields": fields}}))
            .await;
        assert_eq!(r["result"], "success", "{r}");
        assert_eq!(r["arguments"], expected);

        // Persisted for the next start.
        let saved = crate::state::load(&crate::state::path(&d.state_dir()))
            .unwrap()
            .unwrap();
        assert_eq!(saved.speed_limit_down, 250);
        assert_eq!(saved.download_dir, Some(new_dir));
        assert_eq!(saved, d.context().live());
        assert_ne!(saved, LiveSettings::default());
        d.stop().await;
    }

    #[tokio::test]
    async fn session_set_reports_unsupported_keys_and_applies_supported_edits() {
        let d = TestDaemon::start_without_sockets();
        let rpc = d.rpc();
        let before = rpc.handle(json!({"method": "session-get"})).await;
        let global_peers = before["arguments"]["peer-limit-global"].as_u64().unwrap();
        let cache = before["arguments"]["cache-size-mb"].as_u64().unwrap();
        let r = rpc
            .handle(json!({"method": "session-set", "arguments": {
                "peer-limit-global": global_peers + 1, "alt-speed-up": 20,
                "script-torrent-done-enabled": true,
                "announce_to_all_tiers": false, "announce_to_all_trackers": true,
            }}))
            .await;
        assert_eq!(
            r["result"],
            concat!(
                "unsupported arguments: announce_to_all_tiers, ",
                "announce_to_all_trackers, peer-limit-global, script-torrent-done-enabled"
            )
        );
        assert_eq!(d.context().live().alt_speed_up, 20);

        let r = rpc
            .handle(json!({"method": "session-set", "arguments": {
                "speed-limit-up": 125, "cache-size-mb": cache + 1,
            }}))
            .await;
        assert_eq!(r["result"], "unsupported arguments: cache-size-mb");
        let r = rpc.handle(json!({"method": "session-get"})).await;
        assert_eq!(r["arguments"]["speed-limit-up"], 125);
        assert_eq!(r["arguments"]["alt-speed-up"], 20);
        d.stop().await;
    }

    #[tokio::test]
    async fn partial_file_policy_is_reported_and_cannot_be_disabled() {
        let d = TestDaemon::start_without_sockets();
        let rpc = d.rpc();
        let current = rpc
            .handle(json!({"method": "session-get", "arguments": {
                "fields": ["rename-partial-files"]
            }}))
            .await;
        assert_eq!(current["arguments"]["rename-partial-files"], true);
        for (enabled, expected) in [
            (true, "success"),
            (false, "unsupported arguments: rename-partial-files"),
        ] {
            let reply = rpc
                .handle(json!({"method": "session-set", "arguments": {
                    "rename-partial-files": enabled
                }}))
                .await;
            assert_eq!(reply["result"], expected, "{reply}");
        }
        assert!(!d.context().state_file().exists());
        d.stop().await;
    }

    #[tokio::test]
    async fn remote_gui_can_save_a_speed_limit_with_read_only_preferences() {
        let d = TestDaemon::start_without_sockets();
        let rpc = d.rpc();
        let fields = [
            "encryption",
            "port-forwarding-enabled",
            "peer-limit-global",
            "peer-port",
            "pex-enabled",
            "peer-port-random-on-start",
            "dht-enabled",
            "blocklist-enabled",
            "alt-speed-enabled",
            "alt-speed-down",
            "alt-speed-up",
            "alt-speed-time-enabled",
            "incomplete-dir-enabled",
            "rename-partial-files",
            "lpd-enabled",
            "cache-size-mb",
            "utp-enabled",
            "queue-stalled-enabled",
            "queue-stalled-minutes",
        ];
        let initial = rpc
            .handle(json!({"method": "session-get", "arguments": {"fields": fields}}))
            .await;
        assert_eq!(initial["result"], "success", "{initial}");
        assert_eq!(
            initial["arguments"].as_object().unwrap().len(),
            fields.len()
        );

        let mut args = initial["arguments"].clone();
        args["queue-stalled-minutes"] = json!(1);
        let echo = rpc
            .handle(json!({"method": "session-set", "arguments": args}))
            .await;
        assert_eq!(echo["result"], "success", "{echo}");
        assert!(!d.context().state_file().exists());

        args["speed-limit-down"] = json!(240);
        args["speed-limit-down-enabled"] = json!(true);
        let saved = rpc
            .handle(json!({"method": "session-set", "arguments": args}))
            .await;
        assert_eq!(saved["result"], "success", "{saved}");
        let current = rpc.handle(json!({"method": "session-get"})).await;
        args["queue-stalled-minutes"] = json!(0);
        for key in args.as_object().unwrap().keys() {
            assert_eq!(current["arguments"][key], args[key], "{key}");
        }
        d.stop().await;
    }

    #[tokio::test]
    async fn session_set_rejects_bad_arguments_without_changing_anything() {
        let d = TestDaemon::start();
        let rpc = d.rpc();
        for bad in [
            json!({"speed-limit-down": "fast"}),
            json!({"speed-limit-down": -1}),
            json!({"seedRatioLimited": 1}),
            json!({"download-dir": "relative/dir"}),
            json!({"download-dir": 5}),
            json!({"seedRatioLimit": -0.5}),
        ] {
            let r = rpc
                .handle(json!({"method": "session-set", "arguments": bad}))
                .await;
            assert_ne!(r["result"], "success", "{bad}");
        }
        assert_eq!(d.context().live(), LiveSettings::default());
        assert!(!crate::state::path(&d.state_dir()).exists());
        d.stop().await;
    }

    #[test]
    fn network_status_projection_matches_the_live_query_dependents() {
        let everything = |_: &str| true;
        let nothing = |_: &str| false;
        // Omitted `fields` keeps every key, so it still queries the engine.
        assert!(includes_network_status(&everything));
        assert!(!includes_network_status(&nothing));
        for key in NETWORK_STATUS_FIELDS {
            let only = |kept: &str| kept == key;
            assert!(includes_network_status(&only), "{key} depends on the query");
        }
        // Fields answered from live settings, the published snapshot/status or the
        // disk-space lookup must not trigger the network query on their own.
        for key in [
            "version",
            "rpc-version",
            "download-dir",
            "download-dir-free-space",
            "units",
            "peer-port",
            "peer-port-random-on-start",
            "cache-size-mb",
            "blocklist-enabled",
            "encryption",
            "pex-enabled",
            "alt-speed-enabled",
            "unknown-field",
        ] {
            let only = |kept: &str| kept == key;
            assert!(!includes_network_status(&only), "{key} needs no query");
        }
    }

    #[tokio::test]
    async fn session_get_projections_without_network_fields_need_no_engine_query() {
        let d = TestDaemon::start_without_sockets();
        let ctx = Arc::clone(d.context());
        // With the engine stopped, any engine query fails. Projections that do not
        // need the network-status query must still answer, from live settings and
        // the last publication.
        ctx.engine.shutdown().await;
        let rpc = d.rpc();

        let r = rpc
            .handle(json!({"method": "session-get", "arguments": {"fields": [
                "version", "rpc-version", "download-dir", "units", "peer-port",
                "cache-size-mb", "download-dir-free-space",
            ]}}))
            .await;
        assert_eq!(r["result"], "success", "{r}");
        assert_eq!(r["arguments"]["version"], version_string());
        let args = r["arguments"].as_object().unwrap();
        assert_eq!(args.len(), 7, "{r}");
        assert!(args.contains_key("download-dir-free-space"));

        // Empty and unknown-only projections answer {} without querying.
        for fields in [json!([]), json!(["no-such-field"])] {
            let r = rpc
                .handle(json!({"method": "session-get", "arguments": {"fields": fields}}))
                .await;
            assert_eq!(r["result"], "success", "{r}");
            assert_eq!(r["arguments"], json!({}), "{r}");
        }

        // Every network-dependent field still performs the live query, whose
        // failure now propagates instead of being replaced by a default.
        for key in NETWORK_STATUS_FIELDS {
            let r = rpc
                .handle(json!({"method": "session-get", "arguments": {"fields": [key]}}))
                .await;
            assert_ne!(
                r["result"], "success",
                "{key} must query the stopped engine: {r}"
            );
        }
        // Omitted `fields` means the full response, which still needs the query.
        let r = rpc.handle(json!({"method": "session-get"})).await;
        assert_ne!(r["result"], "success", "{r}");
        d.stop().await;
    }

    #[tokio::test]
    async fn session_get_non_network_fields_answer_while_a_list_save_is_held() {
        use std::time::Duration;

        use nt_api::TorrentId;

        const WATCHDOG: Duration = Duration::from_secs(5);

        let d = TestDaemon::start_without_sockets();
        let rpc = d.rpc();
        let ctx = Arc::clone(d.context());

        let added = rpc
            .handle(json!({"method": "torrent-add", "arguments": {
                "filename": "magnet:?xt=urn:btih:1111111111111111111111111111111111111111",
                "paused": true,
            }}))
            .await;
        assert_eq!(added["result"], "success", "{added}");
        let id = TorrentId(added["arguments"]["torrent-added"]["id"].as_u64().unwrap());

        // Hold the actor inside the label save: once entered, it cannot answer
        // engine queries until released.
        let (entered, release) = ctx.engine.gate_label_save(id, vec!["gated".into()]);
        let mut set = std::pin::pin!(rpc.handle(json!({
            "method": "torrent-set",
            "arguments": {"ids": [id.0], "labels": ["gated"]},
        })));
        tokio::select! {
            result = &mut set => panic!("label set completed before gate release: {result}"),
            result = tokio::time::timeout(WATCHDOG, entered) => {
                result.expect("label save entered the gate").unwrap();
            }
        }

        // Non-network projections must not wait on the actor.
        let r = tokio::time::timeout(
            WATCHDOG,
            rpc.handle(json!({"method": "session-get", "arguments": {"fields": [
                "version", "download-dir", "units", "peer-port",
            ]}})),
        )
        .await
        .expect("non-network session-get answered during a held save");
        assert_eq!(r["result"], "success", "{r}");
        assert_eq!(r["arguments"]["version"], version_string());
        assert_eq!(r["arguments"].as_object().unwrap().len(), 4, "{r}");

        // Empty and unknown-only projections also answer {} while the actor is busy.
        for fields in [json!([]), json!(["no-such-field"])] {
            let r = tokio::time::timeout(
                WATCHDOG,
                rpc.handle(json!({"method": "session-get", "arguments": {"fields": fields}})),
            )
            .await
            .expect("empty projection answered during a held save");
            assert_eq!(r["result"], "success", "{r}");
            assert_eq!(r["arguments"], json!({}), "{r}");
        }

        release.send(Ok(())).unwrap();
        let r = tokio::time::timeout(WATCHDOG, &mut set)
            .await
            .expect("label set completed after the gate was released");
        assert_eq!(r["result"], "success", "{r}");

        // Network-dependent fields still report the live engine values, not defaults.
        let network = ctx.engine.session_network_status().await.unwrap();
        let r = rpc
            .handle(
                json!({"method": "session-get", "arguments": {"fields": NETWORK_STATUS_FIELDS}}),
            )
            .await;
        assert_eq!(r["result"], "success", "{r}");
        let a = &r["arguments"];
        assert_eq!(
            a.as_object().unwrap().len(),
            NETWORK_STATUS_FIELDS.len(),
            "{r}"
        );
        assert_eq!(a["blocklist-size"], network.blocked_ip_ranges);
        assert_eq!(a["dht-enabled"], network.dht_enabled);
        assert_eq!(a["lpd-enabled"], network.lsd_enabled);
        assert_eq!(a["peer-limit-global"], network.peer_limit_global);
        assert_eq!(a["peer-limit-per-torrent"], network.peer_limit_per_torrent);
        assert_eq!(
            a["port-forwarding-enabled"],
            network.port_forwarding_enabled
        );
        assert_eq!(a["utp-enabled"], network.utp_enabled);
        d.stop().await;
    }
}
