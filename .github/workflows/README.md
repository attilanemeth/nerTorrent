# Public GitHub Actions

Copy the contents of `release/public/.github/` into `.github/` in `attilanemeth/nerTorrent`.

**CI (`ci.yml`)** runs on pull requests and pushes to `main`. Ubuntu 22.04 runs rustfmt, workspace Clippy and tests with all features, the UI tests with Node.js 22, and `cargo deny check --warn unmaintained`. The cargo-deny pin (`0.22.1`) matches the version used locally when the workflow was added.

**Release (`release.yml`)** starts when a `v*` tag is pushed. Tag a commit on `main` whose workspace version and `CHANGELOG.md` section match the tag. The workflow builds the universal macOS app and DMG plus amd64 and arm64 Linux desktop and daemon packages. After the smoke tests and digest checks pass, `sign-publish` signs the updater assets and verifies every staged `.sig` against its payload and the updater public key in the tagged Tauri config. The signed filename and version must match the staged asset and release version. On success, the job generates the updater manifest and checksums, attests the release assets, and creates a draft GitHub release for the maintainer to publish. Stable tags produce `latest.json` and prerelease tags produce `beta.json`. The daemon deb build requires the ntd packaging metadata.

**Publish release channels (`post-release.yml`)** starts when the maintainer publishes the draft. It verifies checksums and release attestations, rebuilds the Pages site, and publishes the multi-arch daemon image to GHCR. Stable releases also update `attilanemeth/homebrew-tap`. To retry, dispatch the workflow from `main` with a published `tag`.

The stable DMG must contain `nerTorrent.app`, matching the cask.

**Refresh the APT repository (`apt-refresh.yml`)** runs Mondays at 04:17 UTC and can be dispatched from `main`. It rebuilds the same site from published releases and renews the signed APT metadata, which is valid for 30 days.

## GitHub Actions environments

Create `release` and allow deployments from the `main` branch and tags matching `v*`. If you enable a required reviewer, approve scheduled refreshes in time to keep the APT metadata valid. Automatic refreshes need an environment without a manual approval gate. Add these environment secrets.

- `TAURI_SIGNING_PRIVATE_KEY` is the Tauri updater signing key.
- `TAURI_SIGNING_PRIVATE_KEY_PASSWORD` is the password for that key.
- `APT_GPG_SUBKEY` is the armored export of the CI signing subkey, for example from `gpg --armor --export-secret-subkeys '<signing-subkey-fingerprint>!'`. Keep the primary secret key offline.
- `APT_GPG_PASSPHRASE` is the passphrase for the signing subkey. The workflow selects the subkey explicitly, verifies both signatures, and publishes the public keyring and primary fingerprint.
- `TAP_DEPLOY_KEY` is a dedicated SSH private key. Add its public key to `attilanemeth/homebrew-tap` as a deploy key with write access.

Set **Settings → Pages → Build and deployment → Source** to **GitHub Actions**. Allow the `github-pages` environment to deploy from `main` and the `v*` release tags. The Pages deploy job needs no environment secrets.

Allow `attilanemeth/nerTorrent` to write to the `ghcr.io/attilanemeth/ntd` container package using `GITHUB_TOKEN`. For an existing package, grant the repository write access in the package's Actions settings. Set the package visibility to public for anonymous pulls. Stable releases publish their exact version and advance `X.Y` and `latest` when they are the highest published version in those channels. Prereleases get their exact version tag.

## APT and updater channels

`stable` contains the three highest published stable versions. `testing` includes those packages and up to two prereleases for versions beyond the latest stable. Desktop prerelease debs are eligible only when their Debian version sorts before their corresponding final release. The beta updater gets the highest eligible prerelease or the latest stable when the prerelease series has graduated. New release publications and weekly refreshes share a concurrency group.

## Local checks

From the source worktree root, run:

```sh
bash release/public/.github/scripts/test-build-site.sh
bash release/public/.github/docker/test-entrypoint.sh
cargo test --locked -p nt-updater-sigcheck
```

In the public checkout, use `.github/` in place of `release/public/.github/`. The APT check needs Linux APT tools and GnuPG. Set `NTD_BIN` to a built `ntd` binary to check the Docker fixture against the live `--print-default-config` output.

To check a locally staged and signed release from the workspace root, set `VERSION` to the release version without the leading `v` and run:

```sh
cargo run --locked --release -p nt-updater-sigcheck -- \
  --config apps/nertorrent-desktop/tauri.conf.json --version "$VERSION" dist/release
```
