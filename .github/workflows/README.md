# Public GitHub Actions

Copy the contents of `release/public/.github/` into `.github/` in `attilanemeth/nerTorrent`.

**CI (`ci.yml`)** runs on pull requests and pushes to `main`. Ubuntu 22.04 runs rustfmt, workspace Clippy and tests with all features, the UI tests with Node.js 22, and `cargo deny check --warn unmaintained`. The cargo-deny pin (`0.22.1`) matches the version used locally when the workflow was added.

**Release (`release.yml`)** starts when a `v*` tag is pushed. Tag a commit on `main` whose workspace version and `CHANGELOG.md` section match the tag. The workflow builds the universal macOS app and DMG plus amd64 and arm64 Linux desktop and daemon packages. A separate `macos-sign` job in the `release` environment signs the macOS app and DMG with the Developer ID (hardened runtime, secure timestamp), notarizes both with `notarytool` and staples the tickets. It restores no cache and runs no build tools, only Apple's `security`, `codesign`, `notarytool`, `stapler` and `hdiutil` through `scripts/sign-macos.sh`. The Intel smoke test checks that Gatekeeper accepts the app as notarized. After the smoke tests and digest checks pass, `sign-publish` signs the updater assets and verifies every staged `.sig` against its payload and the updater public key in the tagged Tauri config. The signed filename and version must match the staged asset and release version. On success, the job generates the updater manifest and checksums, attests the release assets, and creates a draft GitHub release for the maintainer to publish. Stable tags produce `latest.json` and prerelease tags produce `beta.json`. The daemon deb build requires the ntd packaging metadata.

**Publish release channels (`post-release.yml`)** starts when the maintainer publishes the draft. It verifies checksums and release attestations, rebuilds the Pages site, and publishes the multi-arch daemon image to GHCR. Stable releases also update `attilanemeth/homebrew-tap` and submit the MSIX, built from the tag, to the Microsoft Store. To retry, dispatch the workflow from `main` with a published `tag`; tick `store_only` to retry just the Microsoft Store submission.

The stable DMG must contain `nerTorrent.app`, matching the cask.

**Re-sign macOS DMG (`macos-resign.yml`)** is dispatched by hand from `main` with a published stable `tag` from before Developer ID signing (v1.0.0 and older). It verifies the released DMG and app archive, signs, notarizes and staples the app and DMG, replaces the DMG and `SHA256SUMS` on the release with attested copies, and updates the Homebrew cask. The updater archive and `latest.json` stay unchanged, because in-place updates don't need notarization. The release asset checks accept attestations from `release.yml` at the tag or from this workflow on `main`.

**Refresh the APT repository (`apt-refresh.yml`)** runs Mondays at 04:17 UTC and can be dispatched from `main`. It rebuilds the same site from published releases and renews the signed APT metadata, which is valid for 30 days.

**Nightly fuzz (`fuzz.yml`)** runs every night at 01:23 UTC and can be dispatched from `main` with a different number of seconds per target (default 600, at most 1200). Six shards split the cargo-fuzz targets in `fuzz/` and fuzz each one with the nightly toolchain and `cargo-fuzz`. The generated corpus is kept in the Actions cache between runs.

The logs and artifacts of this repository are public, so a finding is not disclosed in them. libFuzzer output stays on the runner, and the log shows only how many targets the shard fuzzed. A target that crashes, leaks, runs out of memory or times out leaves its inputs and log tail on the runner. These are encrypted with `age` to the maintainer's public key and uploaded as `fuzz-findings-shard-N` (kept 14 days). The shard then fails with a generic error, so GitHub notifies the maintainer about the failed run. That a shard had findings is public, but not which target or what input. Build failures fail the job as usual. Configure the repository variable:

- `FUZZ_AGE_RECIPIENT`: the `age1…` public key from `age-keygen -o fuzz-age.key`. Keep the key file offline. Without the variable, findings are discarded and the shard still fails.

To read a finding, download the artifact, then run `age -d -i fuzz-age.key findings-shard-N.tar.gz.age | tar xzf -`. Each target directory holds the libFuzzer artifacts and `fuzz.log`, and `build.txt` records the commit and toolchain. Reproduce from `fuzz/` with `cargo +nightly fuzz run -O -a <target> <input>`, and fix it privately before the next release. GitHub disables scheduled workflows after 60 days without repository activity, and each release export counts as activity.

## Linux AppImage build tools

The public release and private export gate use the same desktop build script. Its sibling `appimage-tools.lock` records the audited Tauri CLI and bundler versions and the SHA-256 of each original helper for amd64 and arm64. The script verifies the downloads into a per-build private cache, prefetches the locked Rust dependencies, and traces the packaging command in a fresh Linux network namespace. The lockfile uses tabs between columns. Each supported architecture requires one AppRun, linuxdeploy, AppImage output plugin and Type 2 runtime. An `UNREVIEWED` entry stops the build before downloads.

For a pin update, review the CLI's published `Cargo.lock` and the selected bundler's cache and download paths. Review the upstream source revision for each helper and record its release tag, asset identity and any verified signature or provenance in lockfile comments. Prefer immutable release assets when available. Check the exact output plugin on both architectures and confirm that it forwards `LDAI_RUNTIME_FILE` to its bundled appimagetool as `--runtime-file`. Compute the pinned SHA-256 from the reviewed original bytes before any Tauri patching. Submit the pin change for review before running a release build.

The build needs `util-linux` and `strace`, with user and network namespaces and child tracing enabled. After changing pins or updating Tauri, run the fixture below and the shared desktop build from cold tool caches on native Ubuntu 22.04 amd64 and arm64. The build performs the GLIBC, `.deb` and AppImage launch checks.

## GitHub Actions environments

Create `release` and allow deployments from the `main` branch and tags matching `v*`. If you enable a required reviewer, approve scheduled refreshes in time to keep the APT metadata valid. Automatic refreshes need an environment without a manual approval gate. Add these environment secrets.

- `TAURI_SIGNING_PRIVATE_KEY` is the Tauri updater signing key.
- `TAURI_SIGNING_PRIVATE_KEY_PASSWORD` is the password for that key.
- `APT_GPG_SUBKEY` is the armored export of the CI signing subkey, for example from `gpg --armor --export-secret-subkeys '<signing-subkey-fingerprint>!'`. Keep the primary secret key offline.
- `APT_GPG_PASSPHRASE` is the passphrase for the signing subkey. The workflow selects the subkey explicitly, verifies both signatures, and publishes the public keyring and primary fingerprint.
- `APPLE_DEVELOPER_ID_P12` is the base64 of the Developer ID Application certificate and its private key exported as `.p12` (`base64 -i developer-id.p12 | pbcopy`), and `APPLE_DEVELOPER_ID_P12_PASSWORD` is its export password.
- `APPLE_TEAM_ID` is the 10-character Apple Team ID shown in the certificate name. The signing step refuses a certificate of another team.
- `APPLE_NOTARY_KEY_P8`, `APPLE_NOTARY_KEY_ID` and `APPLE_NOTARY_ISSUER_ID` are an App Store Connect API team key with the Developer role (the contents of the `.p8` file, its Key ID, and the Issuer ID), used by `notarytool`. The Developer ID certificate is valid for five years; renew it and update both certificate secrets before then.
- `TAP_DEPLOY_KEY` is a dedicated SSH private key. Add its public key to `attilanemeth/homebrew-tap` as a deploy key with write access.
- `MS_STORE_TENANT_ID`, `MS_STORE_SELLER_ID`, `MS_STORE_CLIENT_ID` and `MS_STORE_CLIENT_SECRET` let `post-release.yml` submit to the Microsoft Store. Register a Microsoft Entra application, add it in Partner Center under Account settings → User management → Microsoft Entra applications with the Manager role, and copy the tenant ID, seller ID, client ID and a client secret. Client secrets expire (at most 24 months), so renew them before then. Without these secrets the job builds the MSIX and skips the submission.

Set **Settings → Pages → Build and deployment → Source** to **GitHub Actions**. Allow the `github-pages` environment to deploy from `main` and the `v*` release tags. The Pages deploy job needs no environment secrets.

Allow `attilanemeth/nerTorrent` to write to the `ghcr.io/attilanemeth/ntd` container package using `GITHUB_TOKEN`. For an existing package, grant the repository write access in the package's Actions settings. Set the package visibility to public for anonymous pulls. Stable releases publish their exact version and advance `X.Y` and `latest` when they are the highest published version in those channels. Prereleases get their exact version tag.

## APT and updater channels

`stable` contains the three highest published stable versions. `testing` includes those packages and up to two prereleases for versions beyond the latest stable. Desktop prerelease debs are eligible only when their Debian version sorts before their corresponding final release. The beta updater gets the highest eligible prerelease or the latest stable when the prerelease series has graduated. New release publications and weekly refreshes share a concurrency group.

## Local checks

From the source worktree root, run:

```sh
bash release/public/.github/scripts/test-appimage-tools.sh
bash release/public/.github/scripts/test-build-site.sh
bash release/public/.github/docker/test-entrypoint.sh
cargo test --locked -p nt-updater-sigcheck
```

The AppImage self-test sets `NT_APPIMAGE_SELFTEST=1`, so its expected failures print `selftest (expected failure): ...` instead of `::error::` and do not show as red annotations in the gate job. Real builds leave it unset and keep `::error::`.

In the public checkout, use `.github/` in place of `release/public/.github/`. The AppImage fixture needs Linux, `util-linux`, `strace` and Python 3. The APT check needs Linux APT tools and GnuPG. Set `NTD_BIN` to a built `ntd` binary to check the Docker fixture against the live `--print-default-config` output.

To check a locally staged and signed release from the workspace root, set `VERSION` to the release version without the leading `v` and run:

```sh
cargo run --locked --release -p nt-updater-sigcheck -- \
  --config apps/nertorrent-desktop/tauri.conf.json --version "$VERSION" dist/release
```
