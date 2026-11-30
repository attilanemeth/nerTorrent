# Changelog

All notable changes to this project are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.1.0-rc.5] - 2026-11-30

### Fixed

- The Windows desktop app did not compile with the updater enabled (rc.4 was stopped by the private release gate and not published).

### Added

- The Windows app updates itself from signed releases, like on macOS and the AppImage.

## [0.1.0-rc.4] - 2026-11-30

### Added

- Windows x64 builds: an NSIS installer (and an MSI for stable releases) and the `nt` CLI as a zip. Not code-signed yet; the app does not update itself on Windows yet.

## [0.1.0-rc.3] - 2026-11-30

### Fixed

- Release builds: the macOS universal binary check called `lipo` with its arguments in the wrong order.

## [0.1.0-rc.2] - 2026-11-30

### Fixed

- Release builds: the `ntd` Debian packages of release candidates failed to build because of their version string.

## [0.1.0-rc.1] - 2026-11-30

First release candidate of 0.1.0, to test the release pipeline, the installers and the
updaters end to end. The changes are listed under 0.1.0 below.

## [0.1.0] - unreleased

First release.

### Added

- Engine written from scratch in Rust: v1, v2 and hybrid torrents, magnet links (BEP 9), HTTP and UDP trackers, DHT (including BEP 33 and BEP 46), peer exchange, local service discovery, TCP and uTP transports, message stream encryption, IPv6 dual stack, Allowed Fast, web seeds (BEP 17/19), symlinks (BEP 47), UPnP and NAT-PMP port mapping, SOCKS5 proxy support, bandwidth limits, queueing and seeding goals, resume data, streaming-aware piece scheduling, and torrent creation (v1, v2 and hybrid).
- `nt`, a command-line client.
- Desktop app (Tauri 2) with a torrent list, adding by file, magnet link or drop, a detail pane, settings, torrent creation, a tray icon and `magnet:` link handling. Optional remote access serves the web UI from the running app (off by default, loopback, password required).
- `ntd`, a headless daemon with an embedded web UI (filters, labels, phone layout, live updates) and a Transmission-compatible RPC subset for Sonarr, Radarr and Transmission remote apps. Save paths are restricted to `web.allowed_dirs`.
- Packages for macOS (Homebrew cask in `attilanemeth/tap`) and Linux (AppImage and `.deb` for amd64 and arm64, an APT repository, the `ntd` `.deb` and `.tar.gz`, and a Docker image `ghcr.io/attilanemeth/ntd`).

### Notes

- The macOS app is ad-hoc signed but not notarized; see the README for the first-launch steps.
- The web/RPC listener limits connections to 16 per address (loopback is exempt). Incoming uTP allows 8 waiting and 16 total connections per address.
- `ntd` has no built-in TLS; use a reverse proxy for remote access.
- Windows builds are not part of this release.
