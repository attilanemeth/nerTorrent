use std::path::PathBuf;

use serde_json::json;
use tempfile::TempDir;

use super::*;

// Fixtures were made with cargo tauri 2.12.6. Generate each test key with
// `cargo tauri signer generate --ci --password fixture --write-keys <key>`.
// Copy payload.txt to each release basename and run `cargo tauri signer sign
// --private-key-path <key> --password fixture --app-version <version> <basename>`.
// Key A signed both releases. The three invalid fixtures were signed under the
// stable MSI basename with key B, with version 1.2.2, and without --app-version,
// respectively. Only the public keys and detached signatures were kept.
const STABLE: &str = "1.2.3";
const PRERELEASE: &str = "1.2.4-rc.2";
const MSI: &str = "nertorrent_1.2.3_x64.msi";
const PAYLOAD: &[u8] = include_bytes!("../fixtures/payload.txt");

struct Release {
    temp: TempDir,
    config: PathBuf,
    version: &'static str,
}

impl Release {
    fn new(channel: &str, version: &'static str) -> Self {
        let temp = tempfile::tempdir().expect("create temporary release directory");
        let release = Self {
            config: temp.path().join("tauri.conf.json"),
            temp,
            version,
        };
        release.set_key(include_str!("../fixtures/key-a.pub"));
        let fixtures = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("fixtures")
            .join(channel);
        for sidecar in fs::read_dir(fixtures).expect("list signed bundle fixtures") {
            let sidecar = sidecar.expect("read signed bundle fixture entry").path();
            let basename = sidecar.file_stem().expect("fixture has a bundle basename");
            fs::write(release.temp.path().join(basename), PAYLOAD).expect("stage bundle");
            let name = sidecar.file_name().expect("fixture has a sidecar filename");
            fs::copy(&sidecar, release.temp.path().join(name)).expect("stage signature");
        }
        release
    }

    fn set_key(&self, public_key: &str) {
        let config = json!({"plugins": {"updater": {"pubkey": public_key}}});
        fs::write(&self.config, config.to_string()).expect("write fixture config");
    }

    fn replace_signature(&self, bundle: &str, signature: &[u8]) {
        fs::write(self.temp.path().join(format!("{bundle}.sig")), signature)
            .expect("replace staged signature");
    }

    fn verify(&self) -> Result<usize> {
        verify_directory(&self.config, self.version, self.temp.path())
    }

    fn assert_rejected(&self, bundle: &str, reason: &str) {
        let error = self.verify().expect_err("invalid updater bundle passed");
        let message = format!("{error:#}");
        assert!(message.contains(bundle), "{message}");
        assert!(message.contains(reason), "{message}");
    }
}

#[test]
fn verifies_all_stable_bundles() {
    let release = Release::new("stable", STABLE);
    assert_eq!(release.verify().expect("verify stable release"), 5);
}

#[test]
fn verifies_all_prerelease_bundles() {
    let release = Release::new("prerelease", PRERELEASE);
    assert_eq!(release.verify().expect("verify prerelease"), 4);
}

#[test]
fn rejects_one_bundle_signed_with_another_key() {
    let wrong_key_signature = include_bytes!("../fixtures/invalid/key-b.sig");
    let release = Release::new("stable", STABLE);
    release.replace_signature(MSI, wrong_key_signature);
    release.assert_rejected(MSI, "different key");

    // Prove key B signed the same bytes, basename and version.
    let key_b = include_str!("../fixtures/key-b.pub");
    release.set_key(key_b);
    let signature = release.temp.path().join(format!("{MSI}.sig"));
    let public_key = read_public_key(&release.config).expect("load key B");
    verify_sidecar(&public_key, STABLE, &signature).expect("verify key B's MSI");
}

#[test]
fn rejects_a_different_signed_version() {
    let release = Release::new("stable", STABLE);
    release.replace_signature(MSI, include_bytes!("../fixtures/invalid/wrong-version.sig"));
    release.assert_rejected(MSI, "signed version mismatch");
}

#[test]
fn rejects_a_missing_signed_version() {
    let release = Release::new("stable", STABLE);
    release.replace_signature(MSI, include_bytes!("../fixtures/invalid/no-version.sig"));
    release.assert_rejected(MSI, "signed comment is missing version");
}

#[test]
fn rejects_a_different_signed_basename() {
    let release = Release::new("stable", STABLE);
    // Both bundles share the same bytes and version, so only the signed name differs.
    release.replace_signature(
        MSI,
        include_bytes!("../fixtures/stable/nertorrent_1.2.3_x64-setup.exe.sig"),
    );
    release.assert_rejected(MSI, "signed file mismatch");
}

#[test]
fn rejects_a_modified_payload() {
    let release = Release::new("stable", STABLE);
    fs::write(release.temp.path().join(MSI), b"modified bundle").expect("modify bundle");
    release.assert_rejected(MSI, "signature verification failed");
}

#[test]
fn rejects_a_sidecar_without_its_payload() {
    let release = Release::new("stable", STABLE);
    fs::remove_file(release.temp.path().join(MSI)).expect("remove payload");
    release.assert_rejected(MSI, "read payload metadata");
}

#[test]
fn rejects_malformed_outer_base64() {
    let release = Release::new("stable", STABLE);
    release.replace_signature(MSI, b"not valid Base64!");
    release.assert_rejected(MSI, "invalid outer Base64");
}

#[test]
fn rejects_a_tampered_trusted_comment() {
    let release = Release::new("stable", STABLE);
    let wrong_version = include_bytes!("../fixtures/invalid/wrong-version.sig");
    let comment_tampered = decode_tauri_base64(wrong_version)
        .expect("decode signature fixture")
        .replace("version:1.2.2", "version:1.2.3");
    release.replace_signature(MSI, STANDARD.encode(comment_tampered).as_bytes());
    release.assert_rejected(MSI, "signature verification failed");
}

#[test]
fn rejects_a_directory_without_sidecars() {
    let release = Release::new("prerelease", PRERELEASE);
    for entry in fs::read_dir(release.temp.path()).expect("list staged release") {
        let path = entry.expect("read staged release entry").path();
        if path.extension().is_some_and(|ext| ext == "sig") {
            fs::remove_file(path).expect("remove signature");
        }
    }
    let error = release.verify().expect_err("accepted unsigned release");
    assert!(error.to_string().contains("no .sig files"), "{error:#}");
}
