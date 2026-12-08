//! HTTPS transport for the desktop updater.

use std::{io, time::Duration};

use reqwest::{Client, ClientBuilder, Response, StatusCode, header::ACCEPT};
use serde_json::Value;
use tauri::utils::{config::BundleType, platform::bundle_type};
use tauri_plugin_updater::{Config, Error, Result, Update};
use url::Url;

use super::manifest;

const CHECK_TIMEOUT: Duration = Duration::from_secs(15);
const DOWNLOAD_TIMEOUT: Duration = Duration::from_mins(20);
pub(super) const ARTIFACT_LIMIT: usize = 256 * 1024 * 1024;
const USER_AGENT: &str = concat!(env!("CARGO_PKG_NAME"), "/", env!("CARGO_PKG_VERSION"));

fn client_builder() -> ClientBuilder {
    Client::builder().https_only(true).user_agent(USER_AGENT)
}

pub(super) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(io::Error::other)?
}

pub(super) async fn client(config: &Config) -> Result<Client> {
    let accept_invalid_certs = config.dangerous_accept_invalid_certs;
    let accept_invalid_hostnames = config.dangerous_accept_invalid_hostnames;
    blocking(move || {
        Ok(client_builder()
            .tls_danger_accept_invalid_certs(accept_invalid_certs)
            .tls_danger_accept_invalid_hostnames(accept_invalid_hostnames)
            .build()?)
    })
    .await
}

pub(super) fn manifest_request(
    client: &Client,
    url: Url,
) -> impl Future<Output = reqwest::Result<Response>> + use<> {
    client
        .get(url)
        .header(ACCEPT, "application/json")
        .timeout(CHECK_TIMEOUT)
        .send()
}

pub(super) async fn fetch_offer<R, F>(
    mut request: impl FnMut(Url) -> R,
    endpoints: &[Url],
    current_version: &str,
    limit: usize,
    appimage_target: Option<&str>,
    mut restore: impl FnMut(Value, Option<&str>) -> F,
) -> Result<Option<Update>>
where
    R: Future<Output = reqwest::Result<Response>> + Send,
    F: Future<Output = Result<Option<Update>>> + Send,
{
    if endpoints.is_empty() {
        return Err(Error::EmptyEndpoints);
    }

    let mut target = None;
    'check: loop {
        let mut last_error = Error::ReleaseNotFound;
        for endpoint in endpoints {
            let url = manifest_endpoint(endpoint, current_version, target)?;
            let response = match request(url.clone()).await {
                Ok(response) if response.status() == StatusCode::NO_CONTENT => return Ok(None),
                Ok(response) if response.status().is_success() => response,
                Ok(_) => continue,
                Err(error) => {
                    last_error = error.into();
                    continue;
                }
            };
            let manifest = read_manifest(response, limit).await?;
            let result = if let (None, Some(fallback)) = (target, appimage_target) {
                match restore(manifest.clone(), None).await {
                    Err(Error::TargetsNotFound(_)) => {
                        if manifest_endpoint(endpoint, current_version, Some(fallback))? == url {
                            return restore(manifest, Some(fallback)).await;
                        }
                        // Retry the configured endpoints with the AppImage URL substitutions.
                        target = Some(fallback);
                        continue 'check;
                    }
                    result => result,
                }
            } else {
                restore(manifest, target).await
            };
            // As with Updater::check, a schema error can fall back to another endpoint.
            // Once a valid manifest is found, the updater's selection result is final.
            match result {
                Err(error @ Error::Serialization(_)) => last_error = error,
                result => return result,
            }
        }
        return Err(last_error);
    }
}

fn manifest_endpoint(
    endpoint: &Url,
    current_version: &str,
    target_override: Option<&str>,
) -> Result<Url> {
    // The plugin exposes its default OS and architecture together, but substitutes them separately.
    let platform = tauri_plugin_updater::target().ok_or(Error::UnsupportedArch)?;
    let (target, arch) = platform.split_once('-').ok_or(Error::UnsupportedArch)?;
    let target = target_override.unwrap_or(target);
    let installer = match bundle_type() {
        Some(BundleType::AppImage) => "appimage",
        Some(BundleType::Deb) => "deb",
        Some(BundleType::Rpm) => "rpm",
        Some(BundleType::App) => "app",
        Some(BundleType::Msi) => "msi",
        Some(BundleType::Nsis) => "nsis",
        _ => "unknown",
    };

    // Match Updater::check: encode the SemVer build separator and expand both serialized forms.
    let version = current_version.replace('+', "%2B");
    Ok(endpoint
        .as_str()
        .replace("%7B%7Bcurrent_version%7D%7D", &version)
        .replace("%7B%7Btarget%7D%7D", target)
        .replace("%7B%7Barch%7D%7D", arch)
        .replace("%7B%7Bbundle_type%7D%7D", installer)
        .replace("{{current_version}}", &version)
        .replace("{{target}}", target)
        .replace("{{arch}}", arch)
        .replace("{{bundle_type}}", installer)
        .parse()?)
}

async fn read_manifest(response: Response, limit: usize) -> Result<Value> {
    let bytes = read_bounded(response, limit, |_, _| {}).await?;
    Ok(manifest::parse(&bytes)?)
}

pub(super) async fn download(
    client: &Client,
    update: &Update,
    limit: usize,
    progress: impl FnMut(u64, Option<u64>),
) -> Result<Vec<u8>> {
    let response = client
        .get(update.download_url.clone())
        .header(ACCEPT, "application/octet-stream")
        .timeout(DOWNLOAD_TIMEOUT)
        .send()
        .await?;
    if !response.status().is_success() {
        return Err(Error::Network(format!(
            "Update download returned HTTP {}",
            response.status()
        )));
    }
    read_verified_artifact(response, update, limit, progress).await
}

async fn read_verified_artifact(
    response: Response,
    update: &Update,
    limit: usize,
    progress: impl FnMut(u64, Option<u64>),
) -> Result<Vec<u8>> {
    let bytes = read_bounded(response, limit, progress).await?;
    let update = update.clone();
    blocking(move || {
        update.verify(&bytes)?;
        Ok(bytes)
    })
    .await
}

async fn read_bounded(
    mut response: Response,
    limit: usize,
    mut progress: impl FnMut(u64, Option<u64>),
) -> Result<Vec<u8>> {
    let too_large = || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("update response exceeds {limit} bytes"),
        )
    };
    let total = response.content_length();
    if total.is_some_and(|len| len > limit as u64) {
        return Err(too_large().into());
    }

    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if chunk.len() > limit - body.len() {
            return Err(too_large().into());
        }
        let needed = body.len() + chunk.len();
        if needed > body.capacity() {
            // Grow from accepted bytes only, with an explicit cap on the allocation request.
            let capacity = body.capacity().saturating_mul(2).max(needed).min(limit);
            body.try_reserve_exact(capacity - body.len())
                .map_err(io::Error::other)?;
        }
        body.extend_from_slice(&chunk);
        progress(body.len() as u64, total);
    }
    Ok(body)
}

#[cfg(test)]
mod tests;
