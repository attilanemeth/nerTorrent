use nt_engine::{Engine, EngineConfig};
use serde_json::{Value, json};

use super::speed::{publish_speed, reconcile_speed};
use super::*;
use crate::testutil::TestDaemon;

const ALT_FIELDS: [&str; 7] = [
    "alt-speed-enabled",
    "alt-speed-down",
    "alt-speed-up",
    "alt-speed-time-enabled",
    "alt-speed-time-begin",
    "alt-speed-time-end",
    "alt-speed-time-day",
];

async fn set_speed(d: &TestDaemon, arguments: Value) -> Value {
    d.rpc()
        .handle(json!({"method": "session-set", "arguments": arguments}))
        .await
}

async fn get_speed(d: &TestDaemon) -> Value {
    let reply = d
        .rpc()
        .handle(json!({
            "method": "session-get", "arguments": {"fields": ALT_FIELDS}
        }))
        .await;
    assert_eq!(reply["result"], "success", "{reply}");
    reply["arguments"].clone()
}

#[tokio::test]
async fn alt_speed_fields_round_trip() {
    let d = TestDaemon::start_without_sockets();
    assert_eq!(
        get_speed(&d).await,
        json!({
            "alt-speed-enabled": false,
            "alt-speed-down": 50,
            "alt-speed-up": 50,
            "alt-speed-time-enabled": false,
            "alt-speed-time-begin": 540,
            "alt-speed-time-end": 1020,
            "alt-speed-time-day": 127,
        })
    );
    let expected = json!({
        "alt-speed-enabled": true,
        "alt-speed-down": 0,
        "alt-speed-up": 75,
        "alt-speed-time-enabled": false,
        "alt-speed-time-begin": 1320,
        "alt-speed-time-end": 360,
        "alt-speed-time-day": 32,
    });
    let reply = set_speed(&d, expected.clone()).await;
    assert_eq!(reply["result"], "success", "{reply}");
    assert_eq!(get_speed(&d).await, expected);
    let saved = state::load(&d.context().state_file()).unwrap().unwrap();
    assert!(saved.manual_alt_enabled);
    assert_eq!(saved.alt_speed_down, 0);
    assert_eq!(saved.alt_speed_up, 75);
    assert_eq!(saved.speed_schedule.days, 32);
    d.stop().await;
}

#[tokio::test]
async fn alt_speed_invalid_patch_is_atomic() {
    let d = TestDaemon::start_without_sockets();
    let destination = d.download_dir().join("would-create");
    let before = get_speed(&d).await;
    for invalid in [
        json!({"alt-speed-time-enabled": true, "alt-speed-time-day": 0}),
        json!({"alt-speed-time-begin": 1440}),
        json!({"alt-speed-time-end": 65_536}),
        json!({"alt-speed-time-day": 128}),
        json!({"alt-speed-up": -1}),
        json!({"alt-speed-up": u64::MAX}),
        json!({"alt-speed-enabled": "true"}),
    ] {
        let mut arguments = json!({"alt-speed-down": 80, "download-dir": destination});
        arguments
            .as_object_mut()
            .unwrap()
            .extend(invalid.as_object().unwrap().clone());
        let reply = set_speed(&d, arguments).await;
        assert_ne!(reply["result"], "success", "{reply}");
        assert_eq!(get_speed(&d).await, before);
        assert!(!d.context().state_file().exists());
        assert!(!destination.exists());
    }
    d.stop().await;
}

#[tokio::test]
async fn unchanged_alt_echo_does_not_save_or_override() {
    let d = TestDaemon::start_without_sockets();
    let ctx = d.context();
    ctx.live_guard().settings.speed_schedule.enabled = true;
    let now = "2026-03-29T12:00:00+00:00[UTC]".parse().unwrap();
    reconcile_speed(ctx, Some(&now)).await.unwrap();
    let echo = get_speed(&d).await;
    assert_eq!(echo["alt-speed-enabled"], true);
    let reply = set_speed(&d, echo.clone()).await;
    assert_eq!(reply["result"], "success", "{reply}");
    assert_eq!(get_speed(&d).await, echo);
    assert!(!ctx.speed_updates().borrow().overridden);
    assert!(!ctx.state_file().exists());
    d.stop().await;
}

#[tokio::test]
async fn normal_limits_survive_alt_mode() {
    let d = TestDaemon::start_without_sockets();
    let ctx = d.context();
    let reply = set_speed(
        &d,
        json!({
            "speed-limit-up-enabled": true,
            "speed-limit-up": 320,
            "alt-speed-enabled": true,
            "alt-speed-up": 0,
        }),
    )
    .await;
    assert_eq!(reply["result"], "success", "{reply}");
    {
        let live = ctx.live_guard();
        assert_eq!(
            live.speed
                .effective_limits(live.settings.speed_policy())
                .upload,
            Some(0)
        );
    }
    let reply = d.rpc().handle(json!({"method": "session-get"})).await;
    assert_eq!(reply["arguments"]["speed-limit-up"], 320);
    assert_eq!(reply["arguments"]["speed-limit-up-enabled"], true);
    let reply = set_speed(&d, json!({"alt-speed-enabled": false})).await;
    assert_eq!(reply["result"], "success", "{reply}");
    {
        let live = ctx.live_guard();
        assert_eq!(
            live.speed
                .effective_limits(live.settings.speed_policy())
                .upload,
            Some(320_000)
        );
    }
    d.stop().await;
}

#[tokio::test]
async fn scheduled_mode_recomputed_after_restart() {
    let d = TestDaemon::start_without_sockets();
    let ctx = d.context();
    let mut live = ctx.live();
    live.manual_alt_enabled = true;
    live.speed_schedule.enabled = true;
    state::save(&ctx.state_file(), &live).unwrap();

    let reloaded = |engine| {
        Context::new(
            engine,
            ctx.engine_settings.clone(),
            ctx.state_dir.clone(),
            ctx.default_download_dir.clone(),
            Vec::new(),
            state::load(&ctx.state_file()).unwrap().unwrap(),
        )
    };
    let before = reloaded(Arc::clone(&ctx.engine));
    let noon = "2026-03-29T12:00:00+00:00[UTC]".parse().unwrap();
    reconcile_speed(&before, Some(&noon)).await.unwrap();
    assert!(before.speed_updates().borrow().enabled);
    let mut policy = live.speed_policy();
    let mut speed = before.live_guard().speed;
    speed.set_enabled(&mut policy, false, Some(&noon)).unwrap();
    speed
        .apply_limits_if_changed(&before.engine, policy)
        .await
        .unwrap();
    before.live_guard().speed = speed;
    publish_speed(&before, speed, policy);
    assert!(before.speed_updates().borrow().overridden);
    ctx.engine.shutdown().await;

    let start = || {
        Arc::new(
            Engine::start(EngineConfig {
                state_dir: ctx.state_dir.clone(),
                settings: ctx.engine_settings.clone(),
            })
            .unwrap(),
        )
    };
    let after = reloaded(start());
    reconcile_speed(&after, Some(&noon)).await.unwrap();
    assert!(after.speed_updates().borrow().enabled);
    assert!(!after.speed_updates().borrow().overridden);
    let evening = "2026-03-29T20:00:00+00:00[UTC]".parse().unwrap();
    after.engine.shutdown().await;
    let evening_restart = reloaded(start());
    reconcile_speed(&evening_restart, Some(&evening))
        .await
        .unwrap();
    assert!(!evening_restart.speed_updates().borrow().enabled);
    assert!(evening_restart.live().manual_alt_enabled);
    assert_eq!(state::load(&ctx.state_file()).unwrap(), Some(live));
    evening_restart.engine.shutdown().await;
}
