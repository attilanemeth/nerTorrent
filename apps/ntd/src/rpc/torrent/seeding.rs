use nt_api::command::SeedingGoals;
use nt_api::snapshot::{SeedingGoalsSource, SeedingGoalsView};
use serde_json::{Map, Value};

use super::super::arguments::{invalid, opt_f64, opt_u64};
use super::super::fields::{idle_mode, ratio_mode};

#[derive(Debug, Clone)]
pub(super) struct Update {
    ratio: Option<u32>,
    ratio_mode: Option<u8>,
    idle: Option<u64>,
    idle_mode: Option<u8>,
}

impl Update {
    pub fn parse(args: &Map<String, Value>) -> Result<Option<Self>, String> {
        let mode = |key| match opt_u64(args, key)? {
            Some(n @ 0..=2) => Ok(Some(n as u8)),
            Some(_) => Err(invalid(key)),
            None => Ok(None),
        };
        let update = Self {
            ratio: opt_f64(args, "seedRatioLimit")?.map(|n| (n * 1000.0).round() as u32),
            ratio_mode: mode("seedRatioMode")?,
            idle: opt_u64(args, "seedIdleLimit")?.map(|n| n.saturating_mul(60)),
            idle_mode: mode("seedIdleMode")?,
        };
        Ok((update.ratio.is_some()
            || update.ratio_mode.is_some()
            || update.idle.is_some()
            || update.idle_mode.is_some())
        .then_some(update))
    }

    pub fn merge(
        &self,
        current: SeedingGoalsView,
        live: &crate::state::LiveSettings,
    ) -> Option<SeedingGoals> {
        let ratio_mode = self.ratio_mode.unwrap_or_else(|| ratio_mode(current));
        let idle_mode = self.idle_mode.unwrap_or_else(|| idle_mode(current));
        if ratio_mode == 0 && idle_mode == 0 {
            return None;
        }

        let ratio_milli = match ratio_mode {
            1 => Some(
                self.ratio
                    .or_else(|| {
                        current
                            .ratio_milli
                            .map(|n| u32::try_from(n).unwrap_or(u32::MAX))
                    })
                    .unwrap_or_else(|| (live.seed_ratio_limit * 1000.0).round() as u32),
            ),
            _ => None,
        };
        let seed_time_secs = match idle_mode {
            1 => Some(
                self.idle
                    .or(current.seed_time_secs)
                    .unwrap_or_else(|| live.idle_seeding_limit.saturating_mul(60)),
            ),
            _ => None,
        };
        Some(SeedingGoals {
            ratio_milli,
            seed_time_secs,
            inherit_ratio: ratio_mode == 0,
            inherit_time: idle_mode == 0,
            action_on_reach: current.action_on_reach,
        })
    }
}

pub(super) fn view(goals: SeedingGoals, source: SeedingGoalsSource) -> SeedingGoalsView {
    SeedingGoalsView {
        ratio_milli: goals.ratio_milli.map(u64::from),
        seed_time_secs: goals.seed_time_secs,
        action_on_reach: goals.action_on_reach,
        source,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::state::LiveSettings;

    #[test]
    fn partial_seeding_updates_merge_with_custom_and_session_values() {
        let live = LiveSettings {
            seed_ratio_limit: 3.0,
            seed_ratio_limited: true,
            idle_seeding_limit: 15,
            idle_seeding_limit_enabled: true,
            ..LiveSettings::default()
        };
        let global = view(live.seeding_goals(), SeedingGoalsSource::Inherited);
        let merge = |patch: Value, current| {
            Update::parse(patch.as_object().expect("arguments"))
                .expect("valid")
                .expect("some updates")
                .merge(current, &live)
        };
        let mixed = merge(json!({"seedRatioLimit": 1.25, "seedRatioMode": 1}), global)
            .expect("mixed override");
        assert_eq!(mixed.ratio_milli, Some(1250));
        assert_eq!(mixed.seed_time_secs, None);
        assert!(mixed.inherit_time);

        let current = SeedingGoalsView {
            seed_time_secs: Some(900),
            ..view(mixed, SeedingGoalsSource::TimeInherited)
        };
        let idle_unlimited = merge(json!({"seedIdleMode": 2}), current).expect("override");
        assert_eq!(idle_unlimited.ratio_milli, Some(1250));
        assert_eq!(idle_unlimited.seed_time_secs, None);
        assert!(!idle_unlimited.inherit_time);

        let changed = merge(
            json!({"seedRatioLimit": 2.75, "seedIdleMode": 1, "seedIdleLimit": 10}),
            current,
        )
        .expect("override");
        assert_eq!(changed.ratio_milli, Some(2750));
        assert_eq!(changed.seed_time_secs, Some(600));

        let ratio_inherited = merge(
            json!({"seedRatioMode": 0}),
            view(changed, SeedingGoalsSource::Custom),
        )
        .expect("mixed override");
        assert!(ratio_inherited.inherit_ratio);
        assert_eq!(ratio_inherited.ratio_milli, None);
        assert_eq!(ratio_inherited.seed_time_secs, Some(600));
        assert_eq!(
            merge(json!({"seedRatioMode": 0, "seedIdleMode": 0}), current),
            None
        );
        assert_eq!(merge(json!({"seedRatioLimit": 2.0}), global), None);

        let unlimited = merge(json!({"seedRatioMode": 2, "seedIdleMode": 2}), global)
            .expect("unlimited override");
        assert_eq!(unlimited, SeedingGoals::default());
    }

    #[test]
    fn conversions_saturate_and_invalid_modes_fail() {
        let live = LiveSettings::default();
        let args = json!({"seedRatioMode": 1, "seedRatioLimit": 1e200, "seedIdleMode": 1, "seedIdleLimit": u64::MAX});
        let result = Update::parse(args.as_object().expect("args"))
            .expect("valid")
            .expect("update")
            .merge(SeedingGoalsView::default(), &live)
            .expect("override");
        assert_eq!(result.ratio_milli, Some(u32::MAX));
        assert_eq!(result.seed_time_secs, Some(u64::MAX));

        let invalid = json!({"seedIdleMode": 3});
        assert!(Update::parse(invalid.as_object().expect("args")).is_err());
    }
}
