//! Periodic GitHub release notifications on the daemon's HTTP runtime.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::error::Error;
use std::io;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ntweb::AvailableUpdate;
use reqwest::header::ACCEPT;
use reqwest::{Client, Url, redirect};
use serde::Deserialize;
use tokio::sync::watch;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at};

const REPO: &str = "attilanemeth/nerTorrent";
const API_BASE: &str = "https://api.github.com";
const CURRENT_VERSION: &str = env!("CARGO_PKG_VERSION");
const BODY_LIMIT: usize = 256 * 1024;
const TIMEOUT: Duration = Duration::from_secs(10);

type CheckError = Box<dyn Error + Send + Sync>;

/// Runs until the daemon cancels the task. The interval must be nonzero.
pub async fn run(period: Duration, updates: watch::Sender<Option<AvailableUpdate>>) {
    let mut ticks = schedule(Instant::now(), startup_delay(SystemTime::now()), period);
    let mut announced = HashSet::new();
    let mut client = None;
    loop {
        ticks.tick().await;
        let update = match check(&mut client).await {
            Ok(update) => update,
            Err(error) => {
                // Keep the last answer: a network hiccup must not hide a known release.
                tracing::debug!(%error, "release check failed");
                continue;
            }
        };
        // Keep the announcement history even when a later check finds no release.
        if let Some(update) = &update
            && announced.insert(update.version.clone())
        {
            tracing::info!(
                "nertorrent v{} is available: {}",
                update.version,
                update.url
            );
        }
        updates.send_if_modified(|current| {
            if *current == update {
                return false;
            }
            *current = update;
            true
        });
    }
}

fn startup_delay(now: SystemTime) -> Duration {
    let nanos = now
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    Duration::from_secs(60 + u64::from(nanos % 541))
}

fn schedule(now: Instant, delay: Duration, period: Duration) -> Interval {
    let mut ticks = interval_at(now + delay, period);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    ticks
}

async fn check(
    client: &mut Option<ReleaseClient<'static>>,
) -> Result<Option<AvailableUpdate>, CheckError> {
    if let Some(client) = client {
        return client.fetch().await;
    }
    // Initializing platform TLS trust can read certificates from disk.
    let new_client = tokio::task::spawn_blocking(ReleaseClient::new).await??;
    // A failed client build is retried at the next scheduled check.
    client.insert(new_client).fetch().await
}

struct ReleaseClient<'a> {
    client: Client,
    api_base: &'a str,
    current_version: &'a str,
}

impl ReleaseClient<'static> {
    fn new() -> Result<Self, reqwest::Error> {
        Ok(Self {
            client: client_builder().build()?,
            api_base: API_BASE,
            current_version: CURRENT_VERSION,
        })
    }
}

fn client_builder() -> reqwest::ClientBuilder {
    Client::builder()
        .tls_backend_rustls()
        .timeout(TIMEOUT)
        .redirect(redirect::Policy::none())
}

impl<'a> ReleaseClient<'a> {
    #[cfg(test)]
    fn for_test(api_base: &'a str, current_version: &'a str) -> Self {
        Self {
            client: client_builder()
                .no_proxy()
                .build()
                .expect("mock HTTP client"),
            api_base,
            current_version,
        }
    }

    async fn fetch(&self) -> Result<Option<AvailableUpdate>, CheckError> {
        let current = Version::parse(self.current_version)
            .ok_or_else(|| io::Error::other("invalid daemon version"))?;
        let endpoint = if current.pre.is_some() {
            "releases?per_page=10"
        } else {
            "releases/latest"
        };
        let mut response = self
            .client
            .get(format!("{}/repos/{REPO}/{endpoint}", self.api_base))
            .header(ACCEPT, "application/vnd.github+json")
            .header(
                reqwest::header::USER_AGENT,
                format!("ntd/{}", self.current_version),
            )
            .send()
            .await?
            .error_for_status()?;
        if !response.status().is_success() {
            return Err(io::Error::other("unexpected release API status").into());
        }
        if response
            .content_length()
            .is_some_and(|len| len > BODY_LIMIT as u64)
        {
            return Err(body_too_large().into());
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if chunk.len() > BODY_LIMIT - body.len() {
                return Err(body_too_large().into());
            }
            body.extend_from_slice(&chunk);
        }
        parse_for_version(&current, &body)
    }
}

fn body_too_large() -> io::Error {
    io::Error::other("GitHub release response exceeds 256 KiB")
}

#[derive(Deserialize)]
struct Release {
    tag_name: String,
    html_url: String,
    prerelease: bool,
    draft: bool,
}

/// Parses a bounded GitHub response and selects the highest matching release.
/// Exposed for the release-response fuzz target.
#[doc(hidden)]
pub fn inspect_release_response(
    current_version: &str,
    body: &[u8],
) -> Result<Option<AvailableUpdate>, CheckError> {
    let current = Version::parse(current_version)
        .ok_or_else(|| io::Error::other("invalid daemon version"))?;
    parse_for_version(&current, body)
}

fn parse_for_version(
    current: &Version<'_>,
    body: &[u8],
) -> Result<Option<AvailableUpdate>, CheckError> {
    if body.len() > BODY_LIMIT {
        return Err(body_too_large().into());
    }
    let releases = if current.pre.is_some() {
        serde_json::from_slice(body)
    } else {
        serde_json::from_slice(body).map(|release| vec![release])
    }
    .map_err(|_| io::Error::other("invalid GitHub release response"))?;
    Ok(available_update(current, &releases))
}

fn available_update(current: &Version<'_>, releases: &[Release]) -> Option<AvailableUpdate> {
    releases
        .iter()
        .filter(|release| !release.draft)
        .filter_map(|release| {
            let tag = release
                .tag_name
                .strip_prefix('v')
                .unwrap_or(&release.tag_name);
            let version = Version::parse(tag)?;
            if !version.compare(current).is_gt()
                || (current.pre.is_none() && (release.prerelease || version.pre.is_some()))
            {
                return None;
            }
            let url = release_url(&release.html_url)?;
            Some((version, tag, url))
        })
        .max_by(|(a, _, _), (b, _, _)| a.compare(b))
        .map(|(_, tag, url)| AvailableUpdate {
            version: tag.to_owned(),
            url: url.into(),
        })
}

fn release_url(raw: &str) -> Option<Url> {
    let url = Url::parse(raw).ok()?;
    if url.scheme() != "https"
        || url.host_str() != Some("github.com")
        || url.port().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return None;
    }
    // GitHub owner and repository names are case-insensitive.
    let path = url.path().strip_prefix('/')?;
    let (repo, rest) = path.split_at_checked(REPO.len())?;
    if !repo.eq_ignore_ascii_case(REPO) {
        return None;
    }
    let tag = rest.strip_prefix("/releases/tag/")?;
    (!tag.is_empty()).then_some(url)
}

#[derive(Debug)]
struct Version<'a> {
    core: [u64; 3],
    pre: Option<&'a str>,
}

impl<'a> Version<'a> {
    fn parse(raw: &'a str) -> Option<Self> {
        let mut version = raw;
        if let Some((base, build)) = raw.split_once('+') {
            if !build.split('.').all(valid_identifier) {
                return None;
            }
            version = base;
        }
        let (core, pre) = match version.split_once('-') {
            Some((core, pre)) => {
                if !pre
                    .split('.')
                    .all(|id| valid_identifier(id) && (!digits(id) || !has_leading_zero(id)))
                {
                    return None;
                }
                (core, Some(pre))
            }
            None => (version, None),
        };
        let mut parts = core.split('.');
        let mut numbers = [0; 3];
        for number in &mut numbers {
            let part = parts.next()?;
            if !digits(part) || has_leading_zero(part) {
                return None;
            }
            *number = part.parse().ok()?;
        }
        parts
            .next()
            .is_none()
            .then_some(Self { core: numbers, pre })
    }

    fn compare(&self, other: &Self) -> Ordering {
        self.core
            .cmp(&other.core)
            .then_with(|| match (self.pre, other.pre) {
                (Some(a), Some(b)) => compare_pre(a, b),
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (None, None) => Ordering::Equal,
            })
    }
}

fn compare_pre(a: &str, b: &str) -> Ordering {
    let mut a = a.split('.');
    let mut b = b.split('.');
    loop {
        let order = match (a.next(), b.next()) {
            (Some(a), Some(b)) => match (digits(a), digits(b)) {
                (true, true) => a.len().cmp(&b.len()).then_with(|| a.cmp(b)),
                (true, false) => Ordering::Less,
                (false, true) => Ordering::Greater,
                (false, false) => a.cmp(b),
            },
            (None, Some(_)) => Ordering::Less,
            (Some(_), None) => Ordering::Greater,
            (None, None) => return Ordering::Equal,
        };
        if !order.is_eq() {
            return order;
        }
    }
}

fn valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}

fn digits(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit())
}

fn has_leading_zero(value: &str) -> bool {
    value.len() > 1 && value.starts_with('0')
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
