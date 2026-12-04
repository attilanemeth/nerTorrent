use std::collections::{BTreeMap, HashMap, VecDeque, hash_map::RandomState};
use std::hash::BuildHasher as _;
use std::time::{Duration, Instant};

use nt_core::Id20;
use nt_tracker::{TrackerError, tracker_log_origin};
use tokio::sync::watch;
use url::Url;

use crate::detail::{MAX_ERROR_LEN, clean_label};

const USER_ACTION_REASONS: &[&str] = &[
    "client not allowed",
    "banned client",
    "unregistered torrent",
    "torrent not found",
    "passkey invalid",
    "not authorized",
];

fn action_reason(raw: &str) -> Option<&'static str> {
    let lower = raw.to_ascii_lowercase();
    USER_ACTION_REASONS
        .iter()
        .copied()
        .find(|reason| lower.contains(reason))
}

/// A current tracker rejection that calls for user action.
///
/// It remains current while the latest result for any swarm and request type reports it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TrackerIssue {
    /// Opaque identity assigned from the tracker URL and rejection text for this engine run.
    pub key: u64,
    /// Configured tracker origin (scheme, host and port) at the time of the rejection.
    pub origin: String,
    /// Normalized reason set when the tracker reports a recognized rejection.
    pub reason: &'static str,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum Operation {
    Announce,
    Scrape,
}

impl Operation {
    fn label(self) -> &'static str {
        match self {
            Self::Announce => "announce",
            Self::Scrape => "scrape",
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct Issues(BTreeMap<(Id20, u64, Operation), Vec<TrackerIssue>>);

impl Issues {
    pub(crate) fn current(&self) -> Vec<TrackerIssue> {
        let mut result: Vec<_> = self.0.values().flatten().cloned().collect();
        result.sort_unstable_by_key(|issue| issue.key);
        result.dedup_by_key(|issue| issue.key);
        result
    }
}

const LOG_INTERVAL: Duration = Duration::from_secs(5 * 60);
const LOG_CAPACITY: usize = 4096;

type LogKey = (u64, Operation, u64);

#[derive(Default)]
pub(super) struct FailureReporter {
    hasher: RandomState,
    logs: HashMap<LogKey, (Instant, u64)>,
    insertion_order: VecDeque<LogKey>,
}

impl FailureReporter {
    pub(super) fn remove_issues(
        &self,
        issues: &watch::Sender<Issues>,
        urls: &[std::sync::Arc<Url>],
    ) {
        if urls.is_empty() {
            return;
        }
        let removed: Vec<_> = urls
            .iter()
            .map(|url| self.hasher.hash_one(url.as_ref()))
            .collect();
        issues.send_if_modified(|issues| {
            let before = issues.0.len();
            issues.0.retain(|(_, url, _), _| !removed.contains(url));
            issues.0.len() != before
        });
    }

    pub(super) fn update_issues<'a>(
        &self,
        issues: &watch::Sender<Issues>,
        operation: Operation,
        url: &Url,
        hash: Id20,
        failures: impl IntoIterator<Item = &'a TrackerError>,
    ) {
        let key = (hash, self.hasher.hash_one(url), operation);
        let next: Vec<_> = failures
            .into_iter()
            .filter_map(|error| {
                let raw = error.failure_reason()?;
                let reason = action_reason(raw)?;
                Some(TrackerIssue {
                    key: self.hasher.hash_one((url, raw)),
                    origin: tracker_log_origin(url.as_str())?,
                    reason,
                })
            })
            .collect();

        issues.send_if_modified(|issues| {
            if next.is_empty() {
                issues.0.remove(&key).is_some()
            } else if issues.0.get(&key) == Some(&next) {
                false
            } else {
                issues.0.insert(key, next);
                true
            }
        });
    }

    pub(super) fn log(
        &mut self,
        operation: Operation,
        url: &Url,
        hashes: &[Id20],
        error: &TrackerError,
        now: Instant,
    ) {
        let reason = logged_failure_message(error);
        let key = (
            self.hasher.hash_one(url),
            operation,
            self.hasher.hash_one(&reason),
        );
        let Some(repeats) = self.log_repeats(key, now) else {
            return;
        };
        let origin = tracker_log_origin(url.as_str()).unwrap_or_default();
        let hashes: Vec<_> = hashes.iter().map(|h| h.to_hex()[..8].to_owned()).collect();
        tracing::warn!(
            parent: None,
            tracker = %origin,
            info_hashes = %hashes.join(","),
            operation = operation.label(),
            %reason,
            repeats,
            "tracker request failed"
        );
    }

    fn log_repeats(&mut self, key: LogKey, now: Instant) -> Option<u64> {
        if let Some((last, repeats)) = self.logs.get_mut(&key) {
            *repeats = repeats.saturating_add(1);
            if now.duration_since(*last) < LOG_INTERVAL {
                return None;
            }
            *last = now;
            return Some(std::mem::take(repeats));
        }
        if self.logs.len() == LOG_CAPACITY
            && let Some(oldest) = self.insertion_order.pop_front()
        {
            self.logs.remove(&oldest);
        }
        self.logs.insert(key, (now, 0));
        self.insertion_order.push_back(key);
        Some(0)
    }
}

fn logged_failure_message(error: &TrackerError) -> String {
    // Trackers may echo credentials from a redirect or reformat them in the response.
    // Only emit a fixed label derived from the tracker-supplied failure text.
    match (error, error.failure_reason().and_then(action_reason)) {
        (TrackerError::HttpStatus { .. }, Some(reason)) => format!("{error}: {reason}"),
        (_, Some(reason)) => reason.to_owned(),
        (_, None) => error.to_string(),
    }
}

pub(super) fn failure_message(url: &Url, error: &TrackerError) -> String {
    let Some(raw) = error.failure_reason() else {
        return error.to_string();
    };
    let cleaned = clean_label(raw, MAX_ERROR_LEN);
    // Trackers can echo secrets in the response body. Keep plain text, drop URL-like
    // messages and fall back to the recognized phrase when a configured secret appears.
    let safe = cleaned.as_deref().filter(|text| {
        !raw.contains(['/', '\\', '?', '@', '=', '%', '#'])
            && ![url.username(), url.password().unwrap_or_default()]
                .into_iter()
                .chain(url.path_segments().into_iter().flatten())
                .any(|part| {
                    !part.is_empty()
                        && (part.contains('%') || raw.contains(part) || text.contains(part))
                })
            && !url.query_pairs().any(|(name, value)| {
                [name, value].iter().any(|part| {
                    !part.is_empty()
                        && (raw.contains(part.as_ref()) || text.contains(part.as_ref()))
                })
            })
    });
    let Some(reason) = safe.or_else(|| action_reason(raw)) else {
        return error.to_string();
    };
    match error {
        TrackerError::HttpStatus { .. } => format!("{error}: {reason}"),
        _ => reason.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_only_actionable_substrings_case_insensitively() {
        for reason in USER_ACTION_REASONS {
            let message = format!(
                "Private tracker: {}; contact staff",
                reason.to_ascii_uppercase()
            );
            assert_eq!(action_reason(&message), Some(*reason));
        }
        for reason in [
            "",
            "tracker busy",
            "not found",
            "client allowed",
            "HTTP status 401",
        ] {
            assert_eq!(action_reason(reason), None);
        }
    }

    #[test]
    fn keeps_plain_text_but_redacts_url_and_echoed_values() {
        let url =
            Url::parse("https://username:password@tracker.example/pathkey/announce?key=querykey")
                .unwrap();
        for raw in [
            "Passkey invalid: pathkey",
            "Passkey invalid: querykey",
            "Passkey invalid: password",
            "Passkey invalid: https://other.example/secret",
        ] {
            assert_eq!(
                failure_message(&url, &TrackerError::Failure(raw.into())),
                "passkey invalid"
            );
        }
        assert_eq!(
            failure_message(&url, &TrackerError::Failure("Tracker is overloaded".into())),
            "Tracker is overloaded"
        );
    }

    #[test]
    fn log_reasons_use_fixed_labels_even_when_a_tracker_echoes_credentials() {
        let error = TrackerError::Failure("Contact support with redirect-token".into());
        assert_eq!(logged_failure_message(&error), "tracker reported a failure");
        let error = TrackerError::HttpStatus {
            status: 403,
            failure_reason: Some(
                "Passkey invalid: https://tracker.example/announce?passkey=redirect-token".into(),
            ),
        };
        assert_eq!(
            logged_failure_message(&error),
            "HTTP status 403: passkey invalid"
        );
    }

    #[test]
    fn current_issues_merge_matching_announce_and_scrape_rejections_until_they_clear() {
        let reporter = FailureReporter::default();
        let url = Url::parse("https://tracker.example/announce").unwrap();
        let hash = Id20::from([1; 20]);
        let (tx, rx) = watch::channel(Issues::default());
        let rejected = TrackerError::Failure("Client not allowed".into());
        let update = |operation, error| reporter.update_issues(&tx, operation, &url, hash, error);
        update(Operation::Announce, Some(&rejected));
        update(Operation::Scrape, Some(&rejected));
        let first = rx.borrow().current();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].reason, "client not allowed");
        update(Operation::Announce, None);
        assert_eq!(rx.borrow().current(), first);
        update(Operation::Scrape, Some(&TrackerError::Timeout));
        assert!(rx.borrow().current().is_empty());
        update(Operation::Announce, Some(&rejected));
        assert_eq!(rx.borrow().current(), first);
    }

    #[test]
    fn logs_first_failure_and_counts_repeats_per_tracker_operation_and_reason() {
        let mut reporter = FailureReporter::default();
        let now = Instant::now();
        let key = (1, Operation::Announce, 1);
        assert_eq!(reporter.log_repeats(key, now), Some(0));
        assert_eq!(reporter.log_repeats(key, now), None);
        assert_eq!(
            reporter.log_repeats((key.0, Operation::Scrape, 1), now),
            Some(0)
        );
        assert_eq!(
            reporter.log_repeats((key.0, Operation::Announce, 2), now),
            Some(0)
        );
        assert_eq!(
            reporter.log_repeats((2, Operation::Announce, 1), now),
            Some(0)
        );
        assert_eq!(reporter.log_repeats(key, now + LOG_INTERVAL), Some(2));
        assert_eq!(reporter.log_repeats(key, now + LOG_INTERVAL * 2), Some(1));
    }
}
