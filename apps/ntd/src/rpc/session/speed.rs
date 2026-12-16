//! Schedules re-evaluation through the daemon's serialized settings writes.

use std::sync::{Arc, PoisonError};

use ntops::speed::{SpeedDriver, SpeedPolicy, SpeedState, ZonedDateTime, system_time};
use tokio::task::JoinHandle;

use super::Context;

pub(in crate::rpc) struct SpeedScheduler {
    driver: SpeedDriver,
    owner: JoinHandle<()>,
}

impl SpeedScheduler {
    pub(in crate::rpc) fn set_enabled(&self, enabled: bool) {
        self.driver.set_enabled(enabled);
    }

    pub(in crate::rpc) async fn stop(self) {
        self.driver.stop().await;
        if let Err(error) = self.owner.await {
            tracing::warn!(%error, "speed scheduler task failed");
        }
    }
}

pub(in crate::rpc) async fn start_speed_scheduler(ctx: &Arc<Context>) {
    let context = Arc::clone(ctx);
    let result = ctx
        .settings_writes()
        .run(async move {
            let policy = context.live().speed_policy();
            let now = system_time(policy.schedule.enabled).await;
            reconcile_speed(&context, now.as_ref())
                .await
                .map_err(Into::into)
        })
        .await;
    if let Err(error) = result {
        tracing::warn!(%error, "cannot apply saved speed limits");
    }

    let (driver, mut requests) = SpeedDriver::start(ctx.live().speed_schedule.enabled);
    let context = Arc::downgrade(ctx);
    let owner = tokio::spawn(async move {
        while requests.changed().await.is_ok() {
            let Some(ctx) = context.upgrade() else { break };
            let context = Arc::clone(&ctx);
            let result = ctx
                .settings_writes()
                .run(async move {
                    let enabled = context.live().speed_schedule.enabled;
                    if enabled {
                        let now = system_time(true).await;
                        reconcile_speed(&context, now.as_ref()).await?;
                    }
                    Ok(())
                })
                .await;
            if let Err(error) = result {
                tracing::warn!(%error, "cannot apply scheduled speed limits");
            }
        }
    });
    *ctx.speed_scheduler
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(SpeedScheduler { driver, owner });
}

pub(super) async fn reconcile_speed(
    ctx: &Context,
    now: Option<&ZonedDateTime>,
) -> Result<(), String> {
    let (mut speed, policy) = {
        let live = ctx.live_guard();
        (live.speed, live.settings.speed_policy())
    };
    speed.reconcile(policy, false, now);
    speed.apply_limits_if_changed(&ctx.engine, policy).await?;
    ctx.live_guard().speed = speed;
    publish_speed(ctx, speed, policy);
    Ok(())
}

pub(super) fn publish_speed(ctx: &Context, speed: SpeedState, policy: SpeedPolicy) {
    let status = speed.status(policy);
    ctx.speed_status.send_if_modified(|current| {
        let changed = *current != status;
        *current = status;
        changed
    });
}
