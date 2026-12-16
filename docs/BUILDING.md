# Building nerTorrent

How to build the engine, the `nt` CLI, the `ntd` daemon and the desktop app from source. For installing a release, see the [README](../README.md#install).

## Prerequisites

- [rustup](https://rustup.rs). The toolchain is pinned in [`rust-toolchain.toml`](../rust-toolchain.toml); rustup installs it on the first `cargo` command.
- For the desktop app: the Tauri CLI v2, `cargo install tauri-cli --version "^2" --locked`.
- Platform dependencies:
  - **macOS:** Xcode Command Line Tools (`xcode-select --install`).
  - **Linux (Debian/Ubuntu):**
    ```sh
    sudo apt install build-essential pkg-config libssl-dev libwebkit2gtk-4.1-dev \
      libgtk-3-dev libayatana-appindicator3-dev librsvg2-dev
    ```
  - **Windows:** Visual Studio Build Tools with the "Desktop development with C++" workload, and the Microsoft Edge WebView2 runtime (preinstalled on Windows 11).

The workspace's default members are the engine crates and the CLI, so plain `cargo` commands don't need the desktop app's platform dependencies. `--workspace` includes the app.

## Engine and CLI

```sh
cargo build                          # debug build of the engine and the CLI
cargo run -p nt-cli -- --help        # the `nt` command-line client
cargo build --release -p nt-cli      # optimized CLI: target/release/nt
```

## Distribution profile

The `dist` profile uses fat LTO, one codegen unit, and symbol stripping for distribution builds. It inherits the panic strategy and package-specific overflow checks from `release`.

```sh
cargo build --profile dist -p nt-cli  # target/dist/nt
```

## Desktop app

```sh
cd apps/nertorrent-desktop
cargo tauri build --config '{"bundle":{"createUpdaterArtifacts":false}}'
cargo tauri build --config '{"bundle":{"createUpdaterArtifacts":false}}' -- --profile dist
```

| Platform | Output |
|---|---|
| macOS | `macos/nerTorrent.app`, `dmg/nerTorrent_<version>_aarch64.dmg` (or `_x64` on Intel) |
| Linux | `deb/`, `rpm/`, `appimage/` |
| Windows | `msi/`, `nsis/` |

`cargo tauri dev` (in the same directory) runs the app without bundling.

**Updates.** On macOS and Linux, the desktop app checks GitHub Releases for updates by default.
Use **Settings → General** to turn off automatic checks or select **Check now**. macOS and
AppImage installs can apply signed updates in the app. Other Linux installs use their package
manager. To build signed updater artifacts locally, generate a Tauri signing key pair, replace
`REPLACE_WITH_UPDATER_PUBLIC_KEY` in `tauri.conf.json`, set `TAURI_SIGNING_PRIVATE_KEY`, and run
`cargo tauri build`.

## macOS release builds

Run from the workspace root on macOS with the Xcode Command Line Tools installed. A universal build (the default) needs the Rust targets for Apple Silicon and Intel; `--arch arm64` builds for Apple Silicon only and needs just `aarch64-apple-darwin`. For the desktop build, install the Tauri CLI with `cargo install tauri-cli --version "^2.9" --locked` for `--no-sign` support.

```sh
rustup target add x86_64-apple-darwin aarch64-apple-darwin
./scripts/build-macos-release.sh                 # universal CLI and desktop app
./scripts/build-macos-release.sh --arch arm64    # Apple Silicon only
./scripts/build-macos-release.sh --cli-only      # CLI only
./scripts/build-macos-release.sh --app-only      # desktop app only
```

The script builds `nt` with `--profile dist` (for a universal build, for both targets, combined with `lipo`) into `dist/nt`. The desktop build forwards `-- --profile dist` to Cargo. Find the `.app` and `.dmg` in `target/<target>/dist/bundle/macos/` and `target/<target>/dist/bundle/dmg/`, where `<target>` is `universal-apple-darwin` or, with `--arch arm64`, `aarch64-apple-darwin`. [Tauri CLI reference](https://v2.tauri.app/reference/cli/#build)

With `CARGO_TARGET_DIR` set (for example to a build directory on an external volume), the script builds there instead: the bundles go to `$CARGO_TARGET_DIR/<target>/dist/bundle/` and the CLI to `$CARGO_TARGET_DIR/<arch>-cli/nt` (`universal-cli` or `arm64-cli`), so nothing is written inside the repository.

The app is unsigned unless `APPLE_SIGNING_IDENTITY` is set: with a Developer ID identity Tauri signs it, and `APPLE_SIGNING_IDENTITY=-` gives an ad-hoc signature.

Published releases are signed with the maintainer's Developer ID, notarized and stapled by the release workflow (`release/public/.github/scripts/sign-macos.sh`). To do the same with a local build, set `SIGN_IDENTITY` (see `security find-identity -v -p codesigning`), `APPLE_TEAM_ID`, `NOTARY_KEY_PATH` (an App Store Connect API key `.p8`), `NOTARY_KEY_ID` and `NOTARY_ISSUER_ID`, archive the app with `COPYFILE_DISABLE=1 tar -czf app.tar.gz -C <bundle>/macos nerTorrent.app`, and run `bash release/public/.github/scripts/sign-macos.sh app.tar.gz <bundle>/dmg/<name>.dmg <version> <out-dir>`.

**Unsigned local builds on macOS:** on macOS 15 and later, right-click → Open no longer bypasses Gatekeeper. Open the app once, then use **System Settings → Privacy & Security → Open Anyway**, or clear the quarantine flag:

```sh
xattr -dr com.apple.quarantine /path/to/nerTorrent.app
```

## Linux release builds

In GitHub, open **Actions → Linux release build → Run workflow** and select the branch to build. From the command line, run `gh workflow run linux-release.yml --ref <branch>`.

The manual workflow builds on `ubuntu-22.04` for x86_64. The workflow run lists two downloads under **Artifacts**.

- `nertorrent-linux-x86_64-installer` contains the unsigned `.AppImage` and `.deb` desktop bundles.
- `nt-cli-linux-x86_64` contains `nt-cli-linux-x86_64.tar.gz`, with the stripped `nt` executable, `README.md`, `LICENSE-APACHE`, and `LICENSE-MIT`. Extract the archive and run `./nt --help`.

## Tests and quality gates

See [`CONTRIBUTING.md`](../CONTRIBUTING.md#quality-gates) for the checks every pull request must pass.
