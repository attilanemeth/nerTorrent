//! `session-get`, `session-set` and `session-stats`.

use std::path::PathBuf;
use std::sync::Arc;

use nt_engine::{Encryption, Utp};
use ntweb::SessionSettings;
use serde_json::{Map, Value, json};

use super::arguments::{invalid, opt_bool, opt_f64, opt_u64};
use super::{Context, RPC_VERSION, RPC_VERSION_MINIMUM, version_string};
use crate::state;

/// `session-get`. An optional `fields` array limits the keys, as in Transmission 4.
#[must_use]
pub fn get(ctx: &Context, arguments: &Value) -> Value {
    let live = ctx.live();
    let settings = &ctx.engine_settings;
    let peer_port = ctx
        .engine
        .status()
        .listen_port
        .unwrap_or(settings.listen_port);
    let encryption = match settings.encryption {
        Encryption::Required => "required",
        Encryption::Enabled => "preferred",
        Encryption::Disabled => "tolerated",
    };
    let mut all = json!({
        "alt-speed-down": 50,
        "alt-speed-enabled": false,
        "alt-speed-time-begin": 540,
        "alt-speed-time-day": 127,
        "alt-speed-time-enabled": false,
        "alt-speed-time-end": 1020,
        "alt-speed-up": 50,
        "blocklist-enabled": false,
        "blocklist-size": 0,
        "blocklist-url": "",
        "cache-size-mb": 4,
        "config-dir": ctx.state_dir.to_string_lossy(),
        "default-trackers": "",
        "dht-enabled": settings.enable_dht,
        "download-dir": ctx.download_dir().to_string_lossy(),
        "download-dir-free-space": -1,
        "download-queue-enabled": live.download_queue_enabled,
        "download-queue-size": live.download_queue_size,
        "encryption": encryption,
        "idle-seeding-limit": live.idle_seeding_limit,
        "idle-seeding-limit-enabled": live.idle_seeding_limit_enabled,
        "incomplete-dir": "",
        "incomplete-dir-enabled": false,
        "lpd-enabled": settings.enable_lsd,
        "peer-limit-global": 200,
        "peer-limit-per-torrent": settings.max_peers_per_torrent,
        "peer-port": peer_port,
        "peer-port-random-on-start": false,
        "pex-enabled": settings.enable_pex,
        "port-forwarding-enabled": settings.enable_portmap,
        "queue-stalled-enabled": false,
        "queue-stalled-minutes": 30,
        "rename-partial-files": false,
        "rpc-version": RPC_VERSION,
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
            "memory-units": ["B", "KiB", "MiB", "GiB", "TiB"],
            "size-bytes": 1000,
            "size-units": ["B", "kB", "MB", "GB", "TB"],
            "speed-bytes": 1000,
            "speed-units": ["B/s", "kB/s", "MB/s", "GB/s", "TB/s"],
        },
        "utp-enabled": settings.utp != Utp::Disabled,
        "version": version_string(),
    });
    if let (Some(fields), Some(map)) = (
        arguments.get("fields").and_then(Value::as_array),
        all.as_object_mut(),
    ) {
        map.retain(|key, _| fields.iter().any(|f| f.as_str() == Some(key)));
    }
    all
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

/// `session-set`: the download directory, speed limits, queue sizes and seeding limits.
/// Other keys are ignored. The change is applied to the engine and then saved to `ntd.json`.
///
/// # Errors
/// An argument of the wrong type, a disallowed or uncreatable `download-dir`, the engine
/// rejecting the limits, or `ntd.json` not being writable (the change is then in effect but
/// will not survive a restart).
pub async fn set(ctx: &Arc<Context>, arguments: &Value) -> Result<Value, String> {
    let empty = Map::new();
    let args = arguments.as_object().unwrap_or(&empty);

    // Validate everything before changing anything.
    let download_dir = match args.get("download-dir") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(PathBuf::from(s)),
        Some(_) => return Err(invalid("download-dir")),
    };
    let mut update = SessionSettings {
        download_dir,
        speed_limit_down: opt_u64(args, "speed-limit-down")?,
        speed_limit_down_enabled: opt_bool(args, "speed-limit-down-enabled")?,
        speed_limit_up: opt_u64(args, "speed-limit-up")?,
        speed_limit_up_enabled: opt_bool(args, "speed-limit-up-enabled")?,
        download_queue_size: opt_u32(args, "download-queue-size")?,
        download_queue_enabled: opt_bool(args, "download-queue-enabled")?,
        seed_queue_size: opt_u32(args, "seed-queue-size")?,
        seed_queue_enabled: opt_bool(args, "seed-queue-enabled")?,
        seed_ratio_limit: opt_f64(args, "seedRatioLimit")?,
        seed_ratio_limited: opt_bool(args, "seedRatioLimited")?,
        idle_seeding_limit: opt_u64(args, "idle-seeding-limit")?,
        idle_seeding_limit_enabled: opt_bool(args, "idle-seeding-limit-enabled")?,
        allowed_dirs: None,
    };
    if let Some(dir) = update.download_dir.take() {
        update.download_dir = Some(ctx.checked_save_path(dir, "download-dir").await?.path);
    }
    apply(ctx, update).await?;
    Ok(json!({}))
}

/// Applies settings from either transport after the supplied directory has been checked.
pub(crate) async fn apply(ctx: &Arc<Context>, update: SessionSettings) -> Result<(), String> {
    // Acquire before spawning so only one update can survive a disconnect at a time.
    let guard = Arc::clone(&ctx.set_lock).lock_owned().await;
    let ctx = Arc::clone(ctx);
    tokio::spawn(async move {
        let _guard = guard;
        apply_update(&ctx, update).await
    })
    .await
    .map_err(|e| e.to_string())?
}

async fn apply_update(ctx: &Context, update: SessionSettings) -> Result<(), String> {
    let mut next = ctx.live();
    if let Some(dir) = update.download_dir {
        let checked = ctx.checked_save_path(dir, "download-dir").await?;
        let dir = tokio::task::spawn_blocking(move || {
            checked.scope.create_directory().map(|()| checked.path)
        })
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| format!("cannot create download-dir: {e}"))?;
        next.download_dir = Some(dir);
    }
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
        download_queue_size,
        download_queue_enabled,
        seed_queue_size,
        seed_queue_enabled,
        seed_ratio_limit,
        seed_ratio_limited,
        idle_seeding_limit,
        idle_seeding_limit_enabled,
    }

    if let Err(e) = state::apply(&ctx.engine, &next, &ctx.engine_settings).await {
        // `apply` is two engine commands; if the second failed the first is already in
        // effect. Put the previous values back so engine, memory and file keep agreeing.
        let previous = ctx.live();
        if let Err(restore) = state::apply(&ctx.engine, &previous, &ctx.engine_settings).await {
            tracing::warn!(
                "cannot restore the previous settings after a failed session-set: {restore}"
            );
        }
        return Err(e);
    }
    *ctx.live_guard() = next.clone();
    let path = ctx.state_file();
    tokio::task::spawn_blocking(move || state::save(&path, &next))
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| format!("settings applied but not saved: {e}"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::rpc::version_string;
    use crate::state::LiveSettings;
    use crate::testutil::TestDaemon;

    #[test]
    fn version_string_has_the_shape_sonarr_parses() {
        let v = version_string();
        assert_eq!(
            v,
            format!("4.0.6 (nertorrent {})", env!("CARGO_PKG_VERSION"))
        );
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
        assert_eq!(a["units"]["speed-bytes"], 1000);
        // A real engine on port 0 reports the port it bound.
        assert!(a["peer-port"].as_u64().is_some_and(|p| p > 0));

        let r = d
            .rpc()
            .handle(json!({"method": "session-get", "arguments": {"fields": ["version", "rpc-version"]}}))
            .await;
        assert_eq!(r["arguments"].as_object().unwrap().len(), 2);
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
    async fn session_set_applies_saves_and_reads_back() {
        let d = TestDaemon::start();
        let rpc = d.rpc();
        let new_dir = d.download_dir().join("elsewhere");
        let r = rpc
            .handle(json!({"method": "session-set", "arguments": {
                "download-dir": new_dir.to_string_lossy(),
                "speed-limit-down": 250,
                "speed-limit-down-enabled": true,
                "seed-queue-size": 9.0,
                "seedRatioLimit": 1.5,
                "seedRatioLimited": true,
                "idle-seeding-limit": 10,
                "idle-seeding-limit-enabled": true,
                "unknown-key": "ignored",
            }}))
            .await;
        assert_eq!(r["result"], "success", "{r}");
        assert!(new_dir.is_dir(), "download-dir is created");

        let a = rpc.handle(json!({"method": "session-get"})).await["arguments"].clone();
        assert_eq!(a["download-dir"], new_dir.to_string_lossy().as_ref());
        assert_eq!(a["speed-limit-down"], 250);
        assert_eq!(a["speed-limit-down-enabled"], true);
        assert_eq!(a["seed-queue-size"], 9);
        assert_eq!(a["seedRatioLimit"], 1.5);
        assert_eq!(a["idle-seeding-limit"], 10);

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
}
