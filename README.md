# nerTorrent

![nerTorrent: fast, cross-platform BitTorrent client written in Rust](docs/assets/nertorrent-banner.png)

[![Latest release](https://img.shields.io/github/v/release/attilanemeth/nerTorrent?label=release)](https://github.com/attilanemeth/nerTorrent/releases/latest)
[![Downloads](https://img.shields.io/github/downloads/attilanemeth/nerTorrent/total)](https://github.com/attilanemeth/nerTorrent/releases)
[![Platforms](https://img.shields.io/badge/platform-macOS%20%7C%20Windows%20%7C%20Linux-blue)](https://nertorrent.com)
[![Docker](https://img.shields.io/badge/docker-ghcr.io%2Fattilanemeth%2Fntd-2496ED?logo=docker&logoColor=white)](https://github.com/attilanemeth/nerTorrent/pkgs/container/ntd)
[![Written in Rust](https://img.shields.io/badge/written%20in-Rust-orange?logo=rust)](https://www.rust-lang.org)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-green)](#license)

**A fast, simple BitTorrent client for macOS, Windows and Linux.** Its own engine, written from scratch in Rust, handles thousands of peers and dozens of torrents with little memory and CPU. Use it as a desktop app, as the headless `ntd` daemon with a web UI (Sonarr and Radarr work with it), or as the `nt` command-line client.

**[Website](https://nertorrent.com)** · **[Download](https://github.com/attilanemeth/nerTorrent/releases/latest)** · **[Wiki](https://github.com/attilanemeth/nerTorrent/wiki)** · **[Changelog](CHANGELOG.md)**

## Install

**macOS** (15 or later):

```sh
brew tap attilanemeth/tap && brew trust attilanemeth/tap
brew install --cask nertorrent
```

The app is not notarized yet: on first launch, allow it in **System Settings → Privacy & Security → Open Anyway**.

**Windows:** download `nertorrent_<version>_x64-setup.exe` from [Releases](https://github.com/attilanemeth/nerTorrent/releases/latest) and run it. SmartScreen warns because the installer is not signed yet: click **More info → Run anyway**.

**Linux:** the [AppImage](https://github.com/attilanemeth/nerTorrent/releases/latest), or the APT repository (amd64 and arm64):

```sh
sudo curl -fsSL https://nertorrent.com/apt/nertorrent-archive-keyring.gpg -o /usr/share/keyrings/nertorrent-archive-keyring.gpg
echo "deb [signed-by=/usr/share/keyrings/nertorrent-archive-keyring.gpg] https://nertorrent.com/apt stable main" | sudo tee /etc/apt/sources.list.d/nertorrent.list
sudo apt update && sudo apt install nertorrent   # or: ntd (daemon + nt CLI)
```

Key fingerprint, prereleases and other options: [Installation](https://github.com/attilanemeth/nerTorrent/wiki/Installation).

## Docker (ntd daemon + web UI)

```yaml
services:
  ntd:
    image: ghcr.io/attilanemeth/ntd:latest
    restart: unless-stopped
    ports:
      - "127.0.0.1:9091:9091"   # web UI and Transmission RPC
      - "6881:6881/tcp"         # BitTorrent peers
      - "6881:6881/udp"
    volumes:
      - config:/config
      - ./downloads:/downloads
    secrets:
      - ntd_rpc_password
secrets:
  ntd_rpc_password:
    file: ./ntd_rpc_password.txt   # your web UI password
volumes:
  config:
```

Put your password in `ntd_rpc_password.txt`; the container runs as UID 1000, so it must be able to read that file and write `downloads/`. Run `docker compose up -d` and open <http://127.0.0.1:9091/>. Remote access, IPv6 and Sonarr/Radarr setup: [ntd daemon](https://github.com/attilanemeth/nerTorrent/wiki/ntd-Daemon).

## Learn more

- [Getting started](https://github.com/attilanemeth/nerTorrent/wiki/Getting-Started) · [FAQ and troubleshooting](https://github.com/attilanemeth/nerTorrent/wiki/FAQ-and-Troubleshooting)
- [Remote access and web UI](https://github.com/attilanemeth/nerTorrent/wiki/Remote-Access-and-Web-UI) · [Sonarr, Radarr and Transmission clients](https://github.com/attilanemeth/nerTorrent/wiki/Sonarr-and-Radarr)
- [Command-line client](https://github.com/attilanemeth/nerTorrent/wiki/Command-Line-Client) · [Configuration](https://github.com/attilanemeth/nerTorrent/wiki/Configuration) · [Supported BEPs](docs/BEPS.md)
- [Building from source](docs/BUILDING.md) · [Embedding the engine](docs/ENGINE_API.md) · [Architecture](docs/ARCHITECTURE.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)
- [Report a bug or request a feature](https://github.com/attilanemeth/nerTorrent/issues)

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.
Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this work, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
