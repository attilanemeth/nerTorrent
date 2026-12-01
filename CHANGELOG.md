# Changelog

All notable changes to this project are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.1.0] - 2026-12-01

First stable release.

### Added

- Engine written from scratch in Rust: v1, v2 and hybrid torrents, magnet links (BEP 9), HTTP and UDP trackers, DHT (including BEP 33 and BEP 46), peer exchange, local service discovery, TCP and uTP transports, message stream encryption, IPv6 dual stack, Allowed Fast, web seeds (BEP 17/19), symlinks (BEP 47), UPnP and NAT-PMP port mapping, SOCKS5 proxy support, bandwidth limits, queueing and seeding goals, resume data, streaming-aware piece scheduling, and torrent creation (v1, v2 and hybrid).
- `nt`, a command-line client.
- Desktop app (Tauri 2) with a torrent list, adding by file, magnet link or drop, a detail pane, settings, torrent creation, a tray icon and `magnet:` link handling. Optional remote access serves the web UI from the running app (off by default, loopback, password required).
- The desktop app updates itself from signed releases on macOS, Windows and the Linux AppImage (Settings: check for updates automatically). The Linux `.deb` points to the package manager instead.
- `ntd`, a headless daemon with an embedded web UI (filters, labels, phone layout, live updates) and a Transmission-compatible RPC subset for Sonarr, Radarr and Transmission remote apps. Save paths are restricted to `web.allowed_dirs`. `ntd` shows when a new release is available and never replaces itself.
- Packages: macOS (Homebrew cask in `attilanemeth/tap`, universal DMG), Windows x64 (NSIS installer and MSI, `nt` CLI zip), Linux amd64 and arm64 (AppImage and `.deb`, the `ntd` `.deb` with a systemd unit and `.tar.gz`, an APT repository on GitHub Pages) and a multi-arch Docker image `ghcr.io/attilanemeth/ntd`.

### Changes since 0.1.0-rc.5

#### Changed

- Use a dedicated MSE worker pool for fewer threads during encrypted connection bursts. Workers start on demand and exit on session shutdown. The default limit is 4 and the maximum is 64.
- Lower memory use per v1 and hybrid torrent by sharing piece hashes with the original metadata. This is a source-breaking change for `nt-metainfo` callers. Replace field access `meta.piece_hashes_v1` with `meta.piece_hashes_v1()`. The `piece_hash_v1()` method now returns `Option<&[u8; 20]>`.
- Downloads written straight to disk verify in bounded ranges with one range of read-ahead when the store buffer is enabled. Clean pieces without a pending smart-ban investigation skip per-block fingerprints, reducing CPU work for large-piece downloads with a small store.
- Reduced memory use during high-speed downloads: received blocks waiting for hashing or disk no longer keep the much larger socket receive buffers alive, so peer payload memory now follows the store-buffer setting (stores smaller than one 16 KiB block excepted).
- TCP peer reads batch incoming Piece bodies on Linux and Android to reduce CPU wakeups. The startup setting `tcp_recv_lowat` can turn this off.
- Hash and disk workers sleep while idle and coalesce wakeups during bursts of queued jobs.
- Buffered v1 downloads with piece lengths up to 256 KiB can verify and write each piece in a single disk job, reducing thread wakeups.
- Tracker host name lookups are cached (60 s, failures 10 s) and concurrent lookups of the same host share one system call, so announce bursts to one tracker no longer spawn a thread per torrent.

#### Fixed

- Web-seed downloads can no longer stall on a very small store buffer.
- The Transmission RPC now reports `peersSendingToUs` and `peersGettingFromUs` (they were always 0).

### Notes

- The macOS app is ad-hoc signed but not notarized, and the Windows installers are not code-signed; see the README for the first-launch steps (Gatekeeper "Open Anyway", SmartScreen "Run anyway").
- The web/RPC listener limits connections to 16 per address (loopback is exempt). Incoming uTP allows 8 waiting and 16 total connections per address.
- `ntd` has no built-in TLS; use a reverse proxy for remote access.
- Known issue: removing a torrent can take several seconds on Linux ext4 while a slow disk has a lot of downloaded data waiting to be written, because the state file is synced to disk before the removal completes.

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
updaters end to end. The changes are listed under 0.1.0.
