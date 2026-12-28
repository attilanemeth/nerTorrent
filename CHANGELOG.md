# Changelog

All notable changes to this project are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Fixed

- Keep torrent controls and Transmission Remote GUI refreshes responsive while another torrent's add preparation waits for disk or network I/O. Bound pending additions and filesystem-capacity probes.
- Show active verification and queued verification correctly in Transmission clients and the desktop/web UI, including rechecks of paused torrents. Completing a check preserves the torrent's pause setting.
- Fix Tremotesf's torrent-list decoding error and expand Transmission RPC read compatibility for torrent details, peers, trackers, web seeds, and session preferences (#5).
- Keep `transmission-remote`'s unauthenticated Basic-auth negotiation from consuming the failed-password budget.

### Added

- Recover existing `.part` payloads and keep new incomplete files under that suffix. Publish each file's normal name only after verified, durable completion, preserving existing files and refusing destination conflicts.
- Import torrents with renamed files or nested folders using persistent local path mappings. Use `nt-path-mappings` through Transmission RPC, `pathMappings` through native add commands, or `--path-map FROM=TO` in the CLI. Original metadata and hashes stay unchanged.
- Import multi-file torrents whose existing top-level folder has been renamed. Set `nt-root-name` through Transmission RPC or `rootName` through native add commands to preserve the local folder name across verification, restart, moves, and deletion without changing torrent metadata.

### Changed

- Read-only cross-seeding of existing complete payloads. Add with `nt-seed-only` through Transmission RPC or `seedOnly` through native uploads. Convert a paused file torrent in place to keep its ID, labels, and history. Shared torrents verify independently and never download, move, or delete payload.
- The torrent library now writes state version 4 and upgrades versions 1–3 on save. Deletion journals retain the exact normal or `.part` filename. Older binaries cannot read version 4; back up the state directory before upgrading if you need to downgrade.
- Invalid or unsupported library state fails startup without discarding ownership claims. Restored read-only claims are checked against writers and pending deletions before payload work begins.

## [1.1.0] - 2026-12-16

### Added

- Customize the torrent list in the desktop app and web UI. Resize and reorder columns, choose which ones to show, or restore the default layout. Your layout is saved between sessions.
- See when torrents were added in the new Added column. Enable Completed, Ratio, Seeds and Queue from the column header menu. The torrent list remembers your last sort column and direction.
- Add many magnet links and torrent URLs at once: paste or drop them, pick one download folder and labels for all, and retry only the ones that failed. Magnets start on their own once their file list arrives, with suspicious files skipped.
- Desktop: play audio and video files while they download, with seeking and a configurable external media player.
- Desktop and web: switch between normal and alternative speed limits from the status bar or schedule them by weekday and local time. The desktop tray menu and Transmission RPC also support alternative limits.
- Assign a default download folder to a label and select it when adding torrents in the desktop app, web UI or Transmission RPC. Changing labels later keeps existing files in place.
- Embedded applications can now read verified portions of a file while its torrent is still downloading, with optional playback prioritization and seeking.
- Desktop and web: browse all files in large torrents and change the download priority of an entire folder, including its subfolders.
- Configure SOCKS5 and HTTP CONNECT proxies in desktop and web Settings, including authentication, traffic selection and force-proxy mode. Changes take effect after restart.
- Desktop: double-click a finished file in the Files tab (or press Enter, or choose Open from its menu) to open it with its default app. Files flagged as suspicious ask before opening.
- Desktop, web and CLI warn about suspicious torrent files. The file selection sheet leaves the most concerning files unselected by default and lets you select them again.

### Changed

- The seed queue now gives priority to torrents with fewer seeders relative to leechers when recent tracker counts are available.
- Windows: the website and the README now link to nerTorrent in the Microsoft Store, next to the GitHub installers.
- macOS: the app and the DMG are signed with a Developer ID and notarized by Apple, so the first launch no longer needs Open Anyway in System Settings, and the Homebrew cask no longer asks to clear the quarantine flag.

### Fixed

- Selecting a skipped file after the other selected files finish now promptly retries seeders that were skipped while the torrent was finished, including after an automatic move.
- Selecting a skipped file after the torrent finished no longer waits about a minute when the seeder had already closed the connection to the finished torrent.
- The torrent list in the desktop app and web UI excludes padding files when displaying and sorting by Size, so the size matches the General tab.
- Web Settings keeps save errors visible and highlights the folder that needs correcting. Adding torrents and moving storage also show clearer instructions when a folder is rejected.
- Desktop and web: the Peers tab now counts known peer addresses waiting for a retry, so an empty connection queue no longer makes them disappear from the summary.
- Recheck now detects deleted files and downloads them again without requiring a restart.
- Adding several .torrent files at once no longer shows a stray "null" line under the file names.
- Settings: the Proxy type list is wide enough to show "HTTP CONNECT" in full.
- The Added and Completed columns are wide enough by default to show the full date and time.
- The Added column shows the add time for torrents added paused or still fetching metadata, instead of a dash.
- Global speed limits now apply from the moment the app starts, including to torrents resumed at startup.
- A slow drive (for example an exFAT USB stick preparing a large file) now logs one disk stall warning instead of repeating it every 20 seconds.
- The `nt` CLI now waits for an unavailable save location and resumes automatically when the drive or network share returns.
- Desktop: a proxy password saved in the settings file is no longer sent to the app window.
- Windows: no console window flashes on screen anymore right after the desktop app starts.
- Desktop and web: the Details and Settings buttons on the right of the toolbar stay visible when the window is at its minimum width.

## [1.0.0] - 2026-12-10

### Added

- Windows: nerTorrent is also published in the Microsoft Store. The Store version is updated by the Store, so it has no built-in update check; the installers on GitHub keep their own updater.

### Changed

- Version 1.0.0 is the first release in the Microsoft Store, whose package versions cannot start with 0. Apart from the Store package it has the same features as 0.3.0; settings, saved torrents and the ntd configuration carry over unchanged.

## [0.3.0] - 2026-12-10

### Added

- Add torrents from an HTTP(S) link in the desktop app, web UI and Transmission RPC (`torrent-add` `filename`, with optional `cookies`), and drop or paste magnet and torrent links onto the window. Links to private or local network addresses are refused unless allowed in the settings.
- Downloads can go to a separate incomplete folder and move to the download folder automatically once they are complete and safely on disk. Sonarr and Radarr see a torrent as complete only after the move. If the target drive is missing or full, the torrent keeps seeding and the move is retried. Set it in Settings, the web UI, ntd.toml (incomplete_dir) or through Transmission RPC incomplete-dir.
- Watch folders: ntd and the desktop app automatically add .torrent files placed in configured folders, each with its own download folder; files are added once fully written and renamed to .added (or deleted), duplicates are skipped and invalid files renamed to .invalid.
- The daemon's router port mapping (UPnP, NAT-PMP, PCP) is now documented and listed in the sample config as `[engine] enable_portmap`. It stays on for native installs and is off in the Docker image's default config, where a bridge network cannot reach the router. Set it to `true` for `--network host`.

### Fixed

- Interrupted moves between drives can finish after restart even when a copied file is only partially downloaded.
- On Windows, removing a USB drive during a download now reports the unavailable save location and waits for the drive to come back.
- On Windows, a network share that goes away during a download is now treated as an unavailable save location, not as a disk error: the torrent waits for the share to come back.

## [0.2.1] - 2026-12-08

### Fixed

- Release signing builds the Tauri CLI from source instead of running a downloaded binary next to the updater signing key, and release builds no longer fall back to third-party prebuilt tools.
- The web UI and Transmission RPC keep connection slots available for local clients when remote clients stay connected without logging in.
- Linux desktop releases verify AppImage build tools and stop packaging if it attempts a network connection.
- Release checks now verify uTP download buffering and TCP fallback with deterministic tests.
- Release checks verify that saved DHT contacts are read and damaged state files are replaced without relying on peer discovery.
- Large torrent and magnet file lists open in pages in the desktop app and web UI, with filtering and file choices preserved across pages.
- The desktop and web interfaces stay usable while a torrent removal is being saved. Transmission-compatible clients can keep polling during the save, and removal still reports success only after the updated list is published.
- On phones, use More to sort torrents or filter by label. Tap the active label beside More to clear it, even when no torrents match.
- New torrents added in the desktop app’s web UI use the desktop’s Start paused setting when the add dialog opens and its disk preallocation setting when you submit.
- Active torrents share the global download limit more fairly, even when one torrent consistently resumes first.
- The desktop updater stops oversized update checks and downloads and verifies that the installer was signed for the offered version.
- The desktop log now records why a save location was treated as disconnected.
- Transmission-compatible remote clients can keep reading torrent names and labels while a bulk edit is saving.
- Torrents removed with their data can now be added again as soon as cleanup finishes and is saved.
- A file error on an available drive no longer marks saved torrent progress for a full recheck on restart.
- Settings fields now use their visible captions as accessible labels on desktop and web, and the web UI lets the browser's New Window shortcut work.

## [0.2.0] - 2026-12-04

### Added

- Add, edit, or remove trackers on existing torrents in the desktop app, web UI, and Transmission-compatible remote clients. Changes are saved across restarts.

- On Linux and macOS, configure the engine to use a specific network interface or local IP address. Torrent networking stops if that binding becomes unavailable and resumes when it returns.
- On Linux and macOS, bind torrent traffic to a network interface or local IP in desktop Connection settings or the daemon configuration. The desktop and web status bars warn when the binding drops and torrent traffic pauses until it returns.
- View file lists and progress, choose files to download, and change their priorities in Transmission-compatible remote clients.
- The desktop app and web UI show a piece map in General and live download and upload graphs with 1-, 5-, and 30-minute ranges in the new Speed tab.
- Choose which files to download and set their priorities before starting a torrent file or magnet link in the desktop app and web UI.
- Choose which files to download and set their priorities when adding a torrent through the engine API, web API, or Transmission RPC.
- The desktop app sends a system notification when a download finishes, even while the window is hidden. You can turn these notifications off in Settings.

### Changed

- Public torrents now announce to one working tracker in every tier by default. You can change which trackers they contact in desktop and web Settings. Private torrents continue to use trackers as fallbacks.

### Fixed

- Importing a torrent skips tracker URLs longer than 4,096 bytes and keeps the remaining trackers in order. If none remain in the tracker list, the torrent can still use its primary tracker.
- Desktop releases now verify that every updater signature matches the download, release version, and signing key trusted by the app before the release can be published.
- UDP trackers configured with an IPv4 address now work without DNS when torrent traffic is bound to a network interface or local address.
- UDP tracker announces now send the path and query from their configured URLs, so trackers that require a passkey can authenticate requests. Distinct URLs on the same server stay separate when you edit the tracker list.
- On Windows, nerTorrent saves torrent progress before launching the update installer.

- When no allowed folders are configured, web downloads stay within the folder selected in desktop Settings, even after changing the default in the web UI and restarting the app.
- Queued torrents wait for a download slot after checking files, rechecking or resuming. Magnet downloads also wait for a slot before transferring data over existing peer connections.
- After a save drive is lost, a torrent that was still checking its files now closes them as soon as the check stops, so the drive can be ejected or replaced on Windows.

- An incoming peer whose handshake finishes after an IP filter reload that blocks its address is now disconnected instead of staying connected.

- Removing a tracker or torrent cancels pending tracker announces before the change finishes. Retrying a failed tracker edit waits for confirmation from the running torrent.
- A private magnet link no longer keeps being announced on the DHT when the metadata arrives while the DHT command queue is busy.
- Removing a torrent with its files preserves replacement folders, files and links. Other torrents stay responsive while the engine prepares the deletion. Pending deletions retry at startup once the original drive is available again. If the filesystem cannot confirm that a remaining file is the original, the file is kept and the deletion stays pending. Pending deletions can block conflicting adds until resolved.

- A private magnet torrent no longer announces its info hash to the DHT or the local network after restart when its saved metadata cannot be read. The private flag is now remembered separately.

- When moving a torrent, recheck copied files, files already at the destination, and renamed files that changed during the move. Pieces with missing or different data are marked for download. Moves preserve the sequential download setting and first completion time. If the initial check is deferred, the move reports an error if it cannot invalidate the old resume data.
- When a selected network interface changes, web seeds and HTTP trackers close their old connections before the client starts using the replacement, even if a torrent is busy. HTTPS trackers and web seeds on the selected interface honor the system's certificate trust settings. Web seeds and HTTP trackers also work with a selected interface on older Linux kernels that only support binding by device name.

- Torrents wait for their save location when an external drive disappears, even if it leaves an empty mount point or the resume data is damaged. This protects paused downloads and magnets before their first checkpoint, including when a magnet is moved to its current folder. Pausing during startup lets the initial file check finish, and file priority changes that fail with a storage error no longer block other torrents.
- When a save drive returns, torrents verify previously available pieces before serving them. Corruption is detected even if file sizes and modification times match, including after an app restart.
- Torrents wait for their save drive and recover automatically if it disconnects while allocating files, changing file selection, checking files, or saving progress. Recovery preserves the initial file selection and restores downloaded data shared with skipped files. Moving a torrent waits for completed files to be synced, even if the file selection changes.

- Protect files shared by torrents through aliases, including Windows short names. Conflicting adds and moves are rejected, and removing a torrent from an older library keeps files another torrent still uses. Offline drives and folders without listing permission no longer block unrelated adds or moves.
- Transmission-compatible clients can remove one occurrence of a tracker listed in multiple tiers. Tracker edits stay responsive when torrents contain very long tracker URLs, and direct session edits are validated before queueing.
- Tracker edits now update copied magnet links and saved torrent files, support clearing large lists in the web editor, and handle stale tracker IDs and peer replies safely.

- Trackers added to an existing torrent use the selected network binding. Edits made while the interface is down take effect when the torrent reconnects.
- The engine's embedding example accepts a tracker list alongside a network interface and rejects unusable local IP addresses before starting.
- Connection settings reject unusable IP addresses and combinations of a proxy and an interface restriction. On Windows, an imported restriction allows unrelated settings to be saved. The web UI marks connection status as unknown when it loses contact with the server.
- Transmission RPC reports actual daemon settings, names unsupported settings in save errors, and reads back per-torrent speed limits.
- Transmission-compatible clients can read file selection and per-torrent speed limits in the same request, including in table format.
- Tracker announces and scrapes follow the selected network binding. Public announce settings survive outages, and private torrents refresh their peers through the tracker when the connection returns.
- The daemon refuses to start with a broken configuration symlink. On Linux, torrent networking stops when the selected interface goes down, even if it still has its IP address.
- Magnets that turn out to be private drop earlier peer connections when the first tracker fails and a backup takes over, and use a successful reply from the selected tracker immediately.
- Private torrents dial only peers supplied by the active tracker and disconnect all existing peers when switching trackers. Magnet links apply the private discovery rules as soon as their metadata identifies them as private.

- Saved download progress is preserved when a save volume becomes unreadable. A newly added torrent with no data on disk can start without waiting behind other torrents' rechecks.
- Torrents whose save location is gone (such as an unplugged external drive, including at startup) show "Save location unavailable" and recover on their own when it returns.
- While a torrent waits for an unavailable save location, it closes the files there that it is not using. On Windows, a file in place of a torrent folder is now reported as "not a directory" instead of "already exists".
- Magnet links use tracker fallbacks until their metadata confirms they are public, and magnets restored with a pending file selection announce when resumed. The daemon reports an invalid or unreadable settings file before restoring torrents.
- Both swarms of a hybrid magnet share one tracker at a time until its metadata confirms it is public.
- The Speed graph shows new transfers before history loads and leaves a gap when the web UI loses its connection. Skipped pieces are easier to distinguish, and the Speed tab has clearer charts and larger range buttons on phones.
- Session speed history shows rates above 4 GiB/s and stays responsive when polling large torrent libraries. The engine API rejects malformed piece maps.
- Move and remove magnets added paused before their first check. Magnet confirmation keeps the published selection if a save fails and cannot be rolled back, priority batches are bounded, and the Add button appears disabled while the file list is loading.
- Restarting with a magnet awaiting file selection keeps its download paths available until you confirm the selection.
- Magnet file selection keeps priority edits across restarts, reports save errors, and rejects conflicting downloads before they can take over another torrent’s files.
- Torrent adds and library changes report a save error if they cannot be saved, so an acknowledged add survives a restart.
- Failed library saves preserve existing .torrent and download files when an add or storage move is rolled back.
- Changing file priorities during a storage move no longer stalls the client, and a failed move save keeps the files at the path recorded in the visible torrent list.
- Adding a torrent with initial file priorities rolls back if the library cannot be saved, including when the selection pushes the library over 64 MiB.
- Sonarr and Radarr now see the same seeding time as the daemon's goal timer, preventing premature removal after sleep or a process stall.
- The daemon can retry an interrupted seeding-time upgrade on restart even after the torrent library was changed or restored after a failed save.
- The desktop app and `ntd` now report when either already uses the same state directory, protecting the saved torrent list.
- Magnet links and `.torrent` files opened from the operating system now appear in order, one at a time, even while another dialog is open.
- Transmission RPC requests from older clients using `id` now target the specified torrents, and malformed selectors are rejected.
- The daemon’s Transmission RPC reports real disk space for allowed paths, including the default download directory, so remote clients can detect a full disk.
- Transmission RPC clients now see removed torrents in incremental updates and receive the existing torrent's identity when adding a duplicate.
- Web seed downloads now respect global and per-torrent download limits, including pausing at 0.
- Sonarr and Radarr now see downloads as complete when all selected files are ready, and see seeding as finished when a seeding goal stops the torrent.
- Sonarr and Radarr can now remove finished torrents after their seeding time goal is met, including after a daemon restart. Setting one seeding goal keeps the other linked to the daemon defaults when inherited.
- Torrents added with a file selection skip unnecessary checks and allocation, report completion for the selected files, and show the latest saved file priorities while paused after restart.
- Rechecking a torrent with a file selection checks every piece on disk and preserves the seeding time already earned.
- “Remove with data” now resumes deleting the torrent’s files after an unexpected restart.
- Paused torrents keep their selected files and verified progress after restart, even if an alias in the download path now points elsewhere.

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
