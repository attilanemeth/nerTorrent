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

The app is signed with a Developer ID and notarized by Apple, so it opens without a Gatekeeper warning.

**Windows:** install it from the [Microsoft Store](https://apps.microsoft.com/detail/9N95QP33VJNS) (signed by Microsoft, updated by the Store). Or download `nertorrent_<version>_x64-setup.exe` from [Releases](https://github.com/attilanemeth/nerTorrent/releases/latest) and run it; SmartScreen warns because that installer is not signed yet: click **More info → Run anyway**.

**Linux:** the [AppImage](https://github.com/attilanemeth/nerTorrent/releases/latest), or the APT repository (amd64 and arm64):

```sh
sudo curl -fsSL https://nertorrent.com/apt/nertorrent-archive-keyring.gpg -o /usr/share/keyrings/nertorrent-archive-keyring.gpg
echo "deb [signed-by=/usr/share/keyrings/nertorrent-archive-keyring.gpg] https://nertorrent.com/apt stable main" | sudo tee /etc/apt/sources.list.d/nertorrent.list
sudo apt update && sudo apt install nertorrent   # or: ntd (daemon + nt CLI)
```

Key fingerprint, prereleases and other options: [Installation](https://github.com/attilanemeth/nerTorrent/wiki/Installation).

## Add multiple links

Open **Add Links…** or paste or drop a list of magnet links and HTTP(S) torrent URLs into
the desktop app or web UI. Use one link per line and choose a shared download folder, labels
and pause preference. Review the file warnings for URLs before adding them. By default,
magnets start when their file lists arrive and skip suspicious files according to your
settings. Turn off **Start magnets when their file list arrives** to choose files later
from the library. You can fix invalid links and retry failed ones in the same sheet.

## Import existing renamed files

The daemon and CLI can reuse files whose names or nested folders differ from the
torrent. Supply local path mappings at import, add paused, and verify the data
before starting. Mappings survive restart and preserve the original torrent
metadata. See [renamed files and folders](docs/DAEMON.md#importing-renamed-files-and-nested-folders)
for RPC and native API options.

## Play while downloading (desktop)

The desktop app can play audio and video files while they download, with seeking. It hands the file to an external media player, so a player has to be chosen once.

- **Play:** right-click a media file in the **Files** tab and choose **Play**. It works on a partly downloaded file. Right-click a torrent and choose **Play** to start its only media file. If the torrent has several, the Files tab opens so you can choose one; nothing starts by itself. Opening a file (double-click, Enter or **Open**) is unchanged and still needs a finished file.
- **Formats:** video `mkv mp4 avi mov wmv m4v ts m2ts webm mpg mpeg flv`, audio `mp3 flac m4a aac ogg opus wav`. What plays depends on your player. Anything else, and files with a hidden extension such as `movie.mkv.exe`, cannot be played.
- **Choosing a player:** the first **Play** asks for one. The picker preselects VLC, IINA or mpv when one is installed at its standard location. Change or clear it in **Settings → Player**. On macOS pick an app; on Windows and Linux pick an executable.
- **Confirmations:** you are asked first when the file is set to Skip (it is downloaded), when it was flagged as suspicious, and when the torrent is paused (it is resumed). The torrent keeps running after you stop playback.
- **Pausing:** pausing the torrent, from the app, the web UI or the RPC, stops the stream. Press **Play** again to continue. The status strip shows what is happening and offers **Retry** and **Stop**. Some players give up when the first data is slow to arrive; **Retry** starts a fresh stream.
- **Privacy:** the player receives a local `http://127.0.0.1` address with a random token that lasts for the playback session (at most 24 hours and revoked on Stop, Pause or removal). The player may keep that address in its own history or recent-files list. The address only works on this computer while the app is running and is useless afterwards.

The web UI has no Play.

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
