//! Verify the staged updater assets with the public key embedded in the desktop app.

#![forbid(unsafe_code)]

use std::fs::{self, File};
use std::io::Read;
use std::path::Path;

use anyhow::{Context, Result, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use minisign_verify::{PublicKey, Signature};
use serde::Deserialize;

#[derive(Deserialize)]
struct TauriConfig {
    plugins: Plugins,
}

#[derive(Deserialize)]
struct Plugins {
    updater: UpdaterConfig,
}

#[derive(Deserialize)]
struct UpdaterConfig {
    pubkey: String,
}

/// Verify every Tauri `.sig` sidecar in `directory` and return the number verified.
///
/// The pinned Tauri signer prehashes the payload and binds its basename and release
/// version in the authenticated comment.
///
/// # Errors
///
/// Returns an error if the config or directory cannot be read, there are no sidecars,
/// or any sidecar, payload, signature or required comment field fails validation.
pub fn verify_directory(config: &Path, version: &str, directory: &Path) -> Result<usize> {
    let public_key = read_public_key(config)
        .with_context(|| format!("read updater public key from {}", config.display()))?;
    let read_directory_error = || format!("read release directory {}", directory.display());
    let mut verified = 0;
    for entry in fs::read_dir(directory).with_context(read_directory_error)? {
        let entry = entry.with_context(read_directory_error)?;
        let name = entry.file_name();
        if !name.as_encoded_bytes().ends_with(b".sig") {
            continue;
        }
        let path = entry.path();
        verify_sidecar(&public_key, version, &path)
            .with_context(|| format!("verify updater sidecar {}", path.display()))?;
        verified += 1;
    }
    ensure!(verified > 0, "no .sig files in {}", directory.display());
    Ok(verified)
}

fn read_public_key(config: &Path) -> Result<PublicKey> {
    let config: TauriConfig = serde_json::from_slice(&fs::read(config)?)?;
    PublicKey::decode(&decode_tauri_base64(config.plugins.updater.pubkey)?)
        .context("invalid Minisign public key")
}

fn verify_sidecar(public_key: &PublicKey, version: &str, path: &Path) -> Result<()> {
    let basename = path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_suffix(".sig"))
        .filter(|name| !name.is_empty())
        .context("sidecar must name a UTF-8 payload basename")?;
    ensure!(
        fs::symlink_metadata(path)?.is_file(),
        "sidecar is not a regular file"
    );
    let signature = Signature::decode(&decode_tauri_base64(fs::read(path)?)?)
        .context("invalid Minisign signature")?;

    let payload = path.with_file_name(basename);
    ensure!(
        fs::symlink_metadata(&payload)
            .context("read payload metadata")?
            .is_file(),
        "payload is not a regular file"
    );
    let mut payload = File::open(payload).context("open payload")?;
    let mut verifier = public_key
        .verify_stream(&signature)
        .context("initialize Minisign verification")?;
    let mut buffer = [0; 16 * 1024];
    loop {
        let read = payload.read(&mut buffer).context("read payload")?;
        if read == 0 {
            break;
        }
        verifier.update(&buffer[..read]);
    }
    verifier.finalize().context("verify Minisign signature")?;

    let comment = signature.trusted_comment();
    check_comment_field(comment, "file", basename)?;
    check_comment_field(comment, "version", version)
}

fn decode_tauri_base64(encoded: impl AsRef<[u8]>) -> Result<String> {
    let decoded = STANDARD.decode(encoded).context("invalid outer Base64")?;
    String::from_utf8(decoded).context("decoded Minisign data is not UTF-8")
}

fn check_comment_field(comment: &str, field: &str, expected: &str) -> Result<()> {
    let mut values = comment
        .split('\t')
        .filter_map(|pair| pair.split_once(':'))
        .filter_map(|(name, value)| (name == field).then_some(value));
    let value = values
        .next()
        .with_context(|| format!("signed comment is missing {field}"))?;
    ensure!(values.next().is_none(), "signed comment repeats {field}");
    ensure!(
        value == expected,
        "signed {field} mismatch (expected {expected:?}, got {value:?})"
    );
    Ok(())
}

#[cfg(test)]
mod tests;
