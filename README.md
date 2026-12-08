# nerTorrent

![nerTorrent: fast, cross-platform BitTorrent client written in Rust](docs/assets/nertorrent-banner.png)

Fast, simple, cross-platform (Linux, macOS, Windows) BitTorrent client with its own engine written in Rust and a Tauri 2 desktop app.

Status: the engine (v1, v2 and hybrid torrents, DHT, uTP, encryption, IPv6, resume), the desktop app, the `nt` command-line client, and the `ntd` daemon with its web UI and Transmission-compatible RPC are implemented. The first release is 0.1.0. Supported BEPs: [`docs/BEPS.md`](docs/BEPS.md). Design: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md); plan: [`docs/ROADMAP.md`](docs/ROADMAP.md). Contributing: [`CONTRIBUTING.md`](CONTRIBUTING.md). Changes: [`CHANGELOG.md`](CHANGELOG.md).

## Install

This section applies from v0.1.0, the first release.

### macOS (Homebrew)

The cask requires macOS 15 (Sequoia) or later.

```sh
brew tap attilanemeth/tap
brew trust attilanemeth/tap
brew install --cask nertorrent
```

The app is ad-hoc signed but not notarized, so macOS blocks the first launch. Open the app once (it is refused), then go to **System Settings → Privacy & Security**, scroll to the message about nertorrent and click **Open Anyway**. Or clear the quarantine flag instead:

```sh
xattr -dr com.apple.quarantine /Applications/nerTorrent.app
```

This repeats after a `brew upgrade`. The in-app updater is the normal way to update.

### Linux desktop

- **AppImage:** download it from the GitHub Releases page, `chmod +x` it and run it. On Ubuntu 24.04 AppImages need `libfuse2t64` (`sudo apt install libfuse2t64`).
- **.deb via the APT repository** (amd64 and arm64), see below, then `sudo apt install nertorrent`.

### APT repository (desktop app and daemon)

```sh
sudo curl -fsSL https://attilanemeth.github.io/nerTorrent/apt/nertorrent-archive-keyring.gpg \
  -o /usr/share/keyrings/nertorrent-archive-keyring.gpg
gpg --show-keys --with-fingerprint /usr/share/keyrings/nertorrent-archive-keyring.gpg
```

Compare the printed fingerprint with the one in the release notes before you continue. Then create `/etc/apt/sources.list.d/nertorrent.sources`:

```
Types: deb
URIs: https://attilanemeth.github.io/nerTorrent/apt
Suites: stable
Components: main
Signed-By: /usr/share/keyrings/nertorrent-archive-keyring.gpg
```

```sh
sudo apt update
sudo apt install nertorrent   # desktop app
sudo apt install ntd          # daemon and the `nt` CLI
```

The `ntd` package does not start the service. Start it with `sudo systemctl enable --now ntd`. A `.tar.gz` of the daemon is also on the Releases page.

Set `Suites: testing` to opt into eligible prereleases.

### Windows

Download `nertorrent_<version>_x64-setup.exe` (or the `.msi`) from the GitHub Releases page and run it.
The installer is not code-signed yet, so Windows SmartScreen shows "Windows protected your PC" on
the first run: click **More info**, then **Run anyway**. The app updates itself like on macOS (Settings: check for updates). The `nt` command-line client is in
`nt_<version>_windows_x64.zip`.

### Docker (ntd)

```sh
docker run -d --name ntd \
  -p 127.0.0.1:9091:9091 -p 6881:6881 -p 6881:6881/udp \
  -v ntd-config:/config -v /path/to/downloads:/downloads \
  -v /path/to/rpc_password.txt:/run/secrets/ntd_rpc_password:ro \
  ghcr.io/attilanemeth/ntd
```

On first start, the image configures the mounted secret as `rpc.password_file`. You can also set `NTD_RPC_PASSWORD` before first start. Remote access needs a reverse proxy that terminates TLS (see the Web UI section below). See [the daemon guide](apps/ntd/README.md#docker) for a Compose example and IPv6 setup.

Building your own UI on the engine? See the [engine API guide](docs/ENGINE_API.md): it shows how to embed `nt-engine` as a Rust library, with a complete example.

See the [M2 client comparison harness](scripts/compare/README.md) for same-machine benchmarks.

## Web UI

`ntd`, the headless daemon in `apps/ntd`, serves the same interface as the desktop app in a browser: the torrent table with filters and labels, the detail pane, add by file, magnet link or drop, settings, and live updates. It is meant for a NAS or a machine without a screen.

```sh
cargo run -p ntd -- --print-default-config > ntd.toml   # [web] is enabled by default
cargo run -p ntd -- --config ntd.toml
```

Open `http://127.0.0.1:9091/` (the `[rpc] bind` address). To reach it from another device, set `rpc.bind` to a LAN address and a password in `[rpc]`; the login page uses that user name and password.

Security notes:

- There is no built-in TLS. Use it on a LAN, over Tailscale or WireGuard, or behind a reverse proxy such as Caddy or nginx with `web.secure_cookie = true`. `ntd` logs a warning when it listens on a non-loopback address without `secure_cookie`.
- Save paths sent from the browser (and from Transmission RPC clients) must lie inside `web.allowed_dirs`; an empty list means the `download_dir`. The UI never lists server folders.
- The web UI and Transmission RPC share one port and one password. Set `web.enabled = false` or `rpc.enabled = false` to turn either off.

Setup, a Caddy and nginx proxy example and troubleshooting: [`apps/ntd/README.md`](apps/ntd/README.md#web-ui). Design: [`docs/WEBUI.md`](docs/WEBUI.md).

## Building

### Prerequisites

- [rustup](https://rustup.rs). The toolchain is pinned in [`rust-toolchain.toml`](rust-toolchain.toml); rustup installs it on the first `cargo` command.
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

### Engine and CLI

```sh
cargo build                          # debug build of the engine and the CLI
cargo run -p nt-cli -- --help        # the `nt` command-line client
cargo build --release -p nt-cli      # optimized CLI: target/release/nt
```

### Distribution profile

The `dist` profile uses fat LTO, one codegen unit, and symbol stripping for distribution builds. It inherits the panic strategy and package-specific overflow checks from `release`.

```sh
cargo build --profile dist -p nt-cli  # target/dist/nt
```

### Desktop app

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

### macOS release builds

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

**TODO** Notarization with `APPLE_API_ISSUER`, `APPLE_API_KEY`, and `APPLE_API_KEY_PATH` (needs an Apple Developer ID). See [Tauri’s macOS signing guide](https://v2.tauri.app/distribute/sign/macos/).

**Unsigned builds on macOS:** the app isn't notarized yet. On macOS 15 and later, right-click → Open no longer bypasses Gatekeeper. Open the app once, then use **System Settings → Privacy & Security → Open Anyway**, or clear the quarantine flag:

```sh
xattr -dr com.apple.quarantine /path/to/nerTorrent.app
```

### Linux release builds

In GitHub, open **Actions → Linux release build → Run workflow** and select the branch to build. From the command line, run `gh workflow run linux-release.yml --ref <branch>`.

The manual workflow builds on `ubuntu-22.04` for x86_64. The workflow run lists two downloads under **Artifacts**.

- `nertorrent-linux-x86_64-installer` contains the unsigned `.AppImage` and `.deb` desktop bundles.
- `nt-cli-linux-x86_64` contains `nt-cli-linux-x86_64.tar.gz`, with the stripped `nt` executable, `README.md`, `LICENSE-APACHE`, and `LICENSE-MIT`. Extract the archive and run `./nt --help`.

### Tests and quality gates

See [`CONTRIBUTING.md`](CONTRIBUTING.md#quality-gates) for the checks every pull request must pass.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.
Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this work, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
