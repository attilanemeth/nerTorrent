# ntd: headless daemon with a web service and Transmission-compatible RPC

Status: design, 2026-11-27. Goal: Sonarr and Radarr (and Transmission remote apps) can drive
nertorrent. They only talk to clients with a known remote API, so `ntd` runs the engine without
a UI and speaks a subset of the Transmission RPC. Decision recorded in `docs/DECISIONS.md`.

Why Transmission and not the qBittorrent Web API: Sonarr's Transmission client uses 7 RPC
methods on one JSON endpoint; its qBittorrent client uses 16 endpoints, cookie login,
categories with their own save paths, about 20 torrent states and many preference fields.
The Transmission spec is public (`docs/rpc-spec.md` in the Transmission repository) and
remote apps (Transmission Remote GUI, mobile clients) work with it too. A qBittorrent facade
can be added to the same daemon later.

## 1. What Sonarr sends

Source: Sonarr `develop`, `src/NzbDrone.Core/Download/Clients/Transmission/`
(`TransmissionProxy.cs`, `TransmissionBase.cs`, `Transmission.cs`). Radarr is a fork with the
same client code.

| Method | Arguments sent | Fields read |
|---|---|---|
| `session-get` | none | `version` (must parse as ≥ 2.40; **≥ 4.0 turns on labels**), `rpc-version`, `download-dir`, `seedRatioLimit`, `seedRatioLimited`, `idle-seeding-limit`, `idle-seeding-limit-enabled` |
| `session-stats` | none | only success (connection test) |
| `torrent-add` | `filename` (magnet URI only) **or** `metainfo` (base64 .torrent); `paused`; `download-dir` (only without labels or with a configured directory); `labels: [category]` | result only |
| `torrent-set` | `ids: [hash]`; `seedRatioLimit` + `seedRatioMode: 1`; `seedIdleLimit` (minutes) + `seedIdleMode: 1`; or `labels` (after import: add imported category, maybe drop the original) | result only |
| `torrent-get` | `fields` (below); `ids` only when asking for specific hashes | `torrents[]` |
| `torrent-remove` | `ids: [hash]`, `delete-local-data` | result only |
| `queue-move-top` | `ids: [hash]` (when priority is "first") | result only |

`torrent-get` fields: `id, hashString, name, downloadDir, totalSize, leftUntilDone, isFinished,
eta, status, secondsDownloading, secondsSeeding, errorString, uploadedEver, downloadedEver,
seedRatioLimit, seedRatioMode, seedIdleLimit, seedIdleMode, fileCount, file-count, labels`.

Sonarr's logic on those fields (what our values must satisfy):

- Item id is `hashString.ToUpper()`; every later call addresses the torrent by lowercase hash.
- Output path is `downloadDir + name` (with `:` replaced by `_`).
- With labels: only torrents whose `labels` contain the category are Sonarr's. Torrents without
  labels match if a path component of `downloadDir` equals the category.
- Status: `errorString` non-empty → warning; `totalSize == 0` → queued;
  `leftUntilDone == 0` and status stopped/seed-wait/seed → **completed (import starts)**;
  `isFinished` and not checking → completed; status 3 → queued; else downloading.
- Ratio = `uploadedEver / downloadedEver` (must be all-time).
- Removal after import (if enabled) when stopped and ratio ≥ `seedRatioLimit` (mode 1), or
  stopped/seeding and `secondsSeeding > seedIdleLimit * 60` (mode 1). Sonarr uses the idle
  limit as a seed-time limit.
- Right after `torrent-add` it calls `torrent-set` **by hash**. The hash must resolve at once,
  not only after the next snapshot.
- Protocol: HTTP Basic auth; `X-Transmission-Session-Id` header. A request without the current
  id gets `409` with the id in that header and is retried once.

## 2. Crate layout

```
apps/ntd/
├─ Cargo.toml          bin "ntd"; deps: nt-api, nt-engine, tokio, hyper, hyper-util,
│                      http-body-util, serde, serde_json, base64, toml, clap, reqwest, tracing
└─ src/
   ├─ main.rs          args, config, logging, signals, engine start/stop, server start
   ├─ config.rs        TOML config, validation, defaults
   ├─ state.rs         ntd.json: live settings the engine does not persist
   ├─ http.rs          hyper listener and dispatch to nt-web or the Transmission RPC
   ├─ update.rs        async GitHub release check and version selection
   ├─ web.rs           save-path policy and live settings adapter for nt-web
   ├─ rpc/mod.rs       request/response envelope, method dispatch, error mapping
   ├─ rpc/ids.rs       `ids` parsing and hash → TorrentId index
   ├─ rpc/session.rs   session-get, session-set, session-stats
   ├─ rpc/torrent.rs   torrent-get, -add, -set, -remove, -start, -stop, -verify, -reannounce,
   │                   -set-location, queue-move-*
   ├─ rpc/fields.rs    TorrentRow (+ cache) → Transmission field values
   └─ cache.rs         file count and Transmission values for disabled rate limits
tests/
   ├─ sonarr.rs        replays recorded Sonarr requests against an in-process server
   ├─ web.rs           exercises the mounted native HTTP API with a local torrent
   └─ fixtures/        recorded request/response JSON, small .torrent files
```

Like the desktop app, `ntd` depends only on `nt-api` and `nt-engine` among engine crates.
It is a workspace member and a default member (it builds without system libraries).

Dependencies: `hyper` 1, `hyper-util`, `http-body-util` and `base64` are already in
`Cargo.lock` through other crates, as is `toml` 1.x. The daemon uses Hyper directly.
The reusable `nt-web` service dispatches native commands through `nt-ops`.

Runtime: `Engine::start` creates the engine's own runtime. `ntd` runs a second, small tokio
runtime (2 worker threads) for serving HTTP and checking GitHub for releases. HTTP handlers
send commands and read the snapshot `Arc`.

## 3. Configuration

`ntd --config <path>`; default `$XDG_CONFIG_HOME/ntd/ntd.toml` (Linux), the platform config
dir elsewhere. A missing file means defaults. `ntd --print-default-config` writes a commented
template.

On macOS, `ntd` re-execs at startup with `MallocSpaceEfficient=1` when the variable is unset.
Set `MallocSpaceEfficient=0` to opt out on direct launches.

```toml
state_dir = "~/.local/share/ntd"   # torrents.json, resume data, ntd.json; never shared with the app
download_dir = "~/Downloads"       # default for torrent-add without download-dir

[rpc]
enabled = true                    # false returns HTTP 404 on all Transmission RPC paths
bind = "127.0.0.1:9091"            # Transmission's default port
path = "/transmission/rpc"         # also served: /transmission/rpc/ and /rpc
username = ""
password = ""                      # or password_file = "/run/secrets/ntd"
allow_unauthenticated = false      # needed to run without a password on a non-loopback bind
host_whitelist = []                # extra Host names allowed without auth (DNS rebinding guard)

[web]
enabled = true                     # serve the embedded UI and native API on the RPC bind
allowed_dirs = []                  # empty uses the download_dir above
secure_cookie = false              # set true behind an HTTPS reverse proxy
session_idle_days = 7

[update]
check = true                       # NTD_UPDATE_CHECK=0 disables GitHub requests
interval_hours = 24                # 1 to 168 hours

[engine]                           # nt_engine::EngineSettings, every field optional (serde default)
listen_port = 6881
tcp_recv_lowat = true              # reduce TCP Piece read wakeups on Linux and Android
```

Validation at start (refuse to run with a clear message):
- Non-loopback `bind` without a password requires `allow_unauthenticated = true`.
- `download_dir` must be absolute after `~` expansion; it is created if missing.
- `web.allowed_dirs` entries must be absolute after `~` expansion.
- `update.interval_hours` must be an integer from 1 through 168, including when checks are off.
- `state_dir` must not be the desktop app's `nt_engine::default_state_dir()`.

`web.allowed_dirs` applies to `torrent-add` (including adds using the default directory),
`torrent-set-location`, and `session-set` changes to `download-dir`. It also applies to
native API uploads, magnet adds, storage moves, and `set_session_settings.download_dir`.
Paths must be absolute. The daemon resolves `.` and `..` lexically, then compares the
path with the configured directories and their canonical forms before opening the
requested path. It canonicalizes the longest existing prefix and checks containment
again to catch symlink escapes. Windows network and device paths require an explicit
allowed directory of that kind. Missing subdirectories are permitted.
The web API returns HTTP 403 for a rejected path.
Transmission RPC reports the rejection in `result`.
An empty list uses the top-level TOML `download_dir` as the sole allowed directory.
A `session-set` override only changes where subsequent torrents are saved by default.
To permit paths anywhere, use `allowed_dirs = ["/"]` on Unix or list the relevant drive roots
on Windows (for example, `allowed_dirs = ['C:\', 'D:\']` with TOML literal strings).

Remote adds and moves store the authorized canonical save path and matching allowed root
with the torrent, including when it starts paused or awaits magnet metadata. Storage
creates missing directories individually and refuses symlinks or reparse points when
binding that path. Payload opens use no-follow directory handles and verify the remote
parent against the recorded save path before opening or creating a file. Payload removal
rechecks the root and each parent before unlinking or pruning. Existing torrents saved by
older releases lack a recorded allowed root. An explicit remote move records its
new authorization.
Because the recorded path is canonical, turning a directory at or above it into a symlink
later (for example moving the downloads folder to another drive and linking it back) makes
that torrent's storage fail until it is moved again with a remote or local move.

A local process with write access to the downloads tree can still change it between a
pathname check and an open, unlink or prune. Handle-relative opens prevent redirection
through a substituted symlink once the directory handle is bound. A directory or file
can still be renamed away after verification, and an already open file remains usable
through its handle. Restrict write access to the download directories and their parents
on shared hosts.

`state_dir/ntd.json` keeps the live download directory override, global speed limits, queue
sizes, and default seeding goals from either API. The daemon applies it after every start
and writes it atomically on change.

### Release notifications

With `update.check = true`, the daemon checks the public GitHub releases API after a
random startup delay of 1–10 minutes and then every `update.interval_hours` hours.
Stable builds ask for the latest stable release. Pre-release builds select the highest
eligible version from the first 10 releases, including pre-releases. Requests use a
10-second timeout and a 256 KiB response limit. Failed checks are logged at debug level.
Newer versions are announced at info level. The daemon only fetches release metadata.

GitHub sees the request's source IP and the `ntd/<version>` User-Agent. Set
`update.check = false` or use `NTD_UPDATE_CHECK=0` (also `false`, `no` or `off`) to
disable the check. The daemon can report releases in its log when the web UI is disabled.

## 4. HTTP layer

The listener dispatches paths owned by the embedded web service before checking the
Transmission RPC paths. Both services share credentials, the host whitelist and the
per-IP failed-login throttle. `[web] enabled = false` disables web dispatch, and
`[rpc] enabled = false` disables Transmission RPC independently.

The shared HTTP listener allows at most 64 concurrent connections and up to 16 per
non-loopback IP (IPv6 clients are grouped by /64; loopback is exempt, so a same-host
reverse proxy is limited only by the global cap). The per-IP cap is sized for a browser
(up to ~6 connections plus the event stream) or Sonarr/Radarr behind one Docker bridge IP;
a reverse proxy on another host funnels all its clients through one IP, so many
simultaneous users behind it can hit the cap and get dropped connections. Request headers time out after 10 seconds. A response write that
cannot make progress for 15 seconds closes the connection.

### Native API and embedded web UI

The native API uses a login cookie or HTTP Basic auth. Send `X-NT-Request: 1` on
non-GET requests, and preserve the original `Host` through a reverse proxy so it matches
the browser's `Origin`. Set `web.secure_cookie = true` for an HTTPS reverse proxy.
An enabled web service on a non-loopback bind logs a TLS warning when secure cookies
are off.

`GET /api/v1/info` includes an authenticated `update` field with the version and release
page, or `null` when there is no update information. The web UI also receives changes
over its existing server-sent event stream.

Send command arguments as JSON objects with a 1 MiB body limit. Upload raw
`application/x-bittorrent` bytes with a 32 MiB body limit and a URL-encoded `save_path`.
Optional query parameters are `paused` (`true` or `false`, default `false`) and
`labels` (comma-separated). Downloads return the raw metainfo as an attachment.

`get_session_settings` returns current values. `set_session_settings` accepts a partial
object and returns JSON `null` on success. The fields are `download_dir`,
`speed_limit_{up,down}` in kB/s and their `_enabled` flags,
`{download,seed}_queue_size` and `{download,seed}_queue_enabled`,
`seed_ratio_limit` and `seed_ratio_limited`, and
`idle_seeding_limit` in minutes and `idle_seeding_limit_enabled`.
`get_session_settings` also returns the read-only `allowed_dirs` (absolute paths, the
effective list: `[download_dir]` when `web.allowed_dirs` is empty); `set_session_settings`
ignores it.
See [the web API design](WEBUI.md#3-http-api-apiv1) for the command list.

### Transmission RPC

- Only `POST` on the RPC paths; `GET` on the path returns 409 with the session id (what
  Transmission does; some remotes probe this way). Anything else: 404.
- Body limit 32 MiB (base64 .torrent files), checked before reading; larger → 413.
- Order of checks, as in Transmission: Host guard → auth → session id → JSON.
  - **Host guard:** only when auth is off: the `Host` header must be an IP literal,
    `localhost`, or in `host_whitelist`; else 421 with an explanation.
  - **Auth:** `Authorization: Basic`; username and password compared in constant time
    (fold over all bytes, no early exit; no new crate). Failure → 401 with
    `WWW-Authenticate: Basic realm="ntd"`. After 10 failures from one IP in a minute,
    answer 403 for a minute (bounded map, 1,024 entries).
  - **Session id:** 48 random alphanumeric chars from `rand`, fixed for the process lifetime.
    Missing or wrong `X-Transmission-Session-Id` → 409 with the header set. Every response
    carries the header.
- Request `{ "method", "arguments"?, "tag"? }` and response `{ "result", "arguments", "tag"? }`.
  If present, `arguments` must be an object. Method errors return HTTP 200 and carry the
  message in `result`. Unknown method → `"method name not recognized"`. Malformed JSON → 400.

## 5. Ids and the hash index

`ids` may be absent (all torrents), a number, a hash string, an array of those, or
`"recently-active"` (torrents whose row changed in the last 60 s; good enough for remotes).
Numbers are `TorrentId.0`. Hashes match case-insensitively against `TorrentRow::info_hash`
(40 hex for v1 and hybrid, the 40-hex truncated v2 wire id for v2-only, as BEP 52 trackers use).
Unknown ids are skipped silently (Transmission does the same).

The index is rebuilt from the latest snapshot on each request (a `HashMap` over the rows, cheap
at thousands of torrents) and merged with a small `pending` map filled by `torrent-add`: after
`Added { id }` the handler calls `engine.detail(id)` (served by the actor after the add, so it
is ordered) to get the info hash and name, and stores them until a snapshot contains the id.
That makes Sonarr's immediate `torrent-set` by hash reliable.

## 6. Method mapping

### session-get / session-set / session-stats

| Transmission field | Source |
|---|---|
| `version` | `"4.0.6 (nertorrent <crate version>)"`. Sonarr extracts the first number outside parentheses; 4.0.6 makes it use labels. |
| `rpc-version`, `rpc-version-minimum` | 17, 14 |
| `download-dir` | config / `ntd.json` |
| `seedRatioLimit`, `seedRatioLimited` | session seeding goals (`ratio_milli / 1000`) |
| `idle-seeding-limit`, `idle-seeding-limit-enabled` | session `seed_time_secs / 60` (we have seed time, not idle time; Sonarr treats it as seed time) |
| `speed-limit-down/up` (kB/s, 1 kB = 1000 B), `speed-limit-*-enabled` | global limits from `ntd.json` |
| `download-queue-size/-enabled`, `seed-queue-size/-enabled` | queue slots from `ntd.json` |
| `peer-port`, `dht-enabled`, `pex-enabled`, `lpd-enabled`, `utp-enabled`, `encryption` | `EngineSettings` (read only) |
| `config-dir`, `units`, `alt-speed-*` (disabled), `rename-partial-files` (false), `start-added-torrents` (true) | constants for remote apps |

`session-set` accepts `download-dir`, the speed-limit pair, queue sizes and the seeding limits
(→ `SetLimits { Global }`, `SetSessionSettings`), persists to `ntd.json`, ignores other keys.
`session-stats` maps `SessionSnapshot` (`downloadSpeed`, `uploadSpeed`, `torrentCount`,
`activeTorrentCount`, `pausedTorrentCount`, `cumulative-stats`/`current-stats` byte counters;
cumulative = current until totals are persisted).

### torrent-add

- `metainfo` (base64, standard alphabet, padding optional) → `AddTorrent { Bytes }`.
- `filename` starting with `magnet:` → `AddMagnet`. Other `filename` values (URL or path)
  → error `"unsupported filename"`: Sonarr downloads .torrent files itself, and reading
  local paths or fetching URLs on behalf of a remote caller is a risk we don't need.
- `download-dir` or the default; `paused`; `labels` (validated as in §7).
- Success: `{"torrent-added": {"id", "name", "hashString"}}` from the post-add detail.
- `Duplicate` → `result: "success"`, `{"torrent-duplicate": {...}}` with the existing torrent
  if the hash is known (magnet: `xt=urn:btih` parsed by the daemon; metainfo: the error has no
  id, so the field is `{}`). Sonarr ignores the body.
- Other errors: `result` = the engine message.

### torrent-get

Supports `format: "objects"` (default) and `"table"`. Unknown field names are omitted from
objects. Row = `TorrentRow`, cache = `cache.rs`.

| Field | Value |
|---|---|
| `id` | `row.id.0` |
| `hashString` | `row.info_hash` (lowercase) |
| `name`, `downloadDir` | `row.name`, `row.save_path` |
| `totalSize`, `sizeWhenDone` | `row.total_bytes` (0 before metadata) |
| `leftUntilDone` | `total_bytes - verified_bytes` (skipped files count as left; Sonarr never skips) |
| `haveValid`, `percentDone` | `verified_bytes`, `progress / 1e6` |
| `status` | see below |
| `isFinished` | `progress == complete && state == Paused` |
| `eta` | `eta_secs` or −1 |
| `rateDownload`, `rateUpload` | rates |
| `uploadedEver`, `downloadedEver` | `row.total_uploaded`, `row.total_downloaded` (all-time, new) |
| `uploadRatio` | from the totals, −1 when downloaded is 0 |
| `secondsSeeding`, `secondsDownloading` | `row.seeding_secs`, `active_secs − seeding_secs` (new) |
| `addedDate`, `doneDate` | `row.added_at`, `row.completed_at` or 0 (new) |
| `error`, `errorString` | 3 and the message when `row.error` is set, else 0 and `""` |
| `seedRatioLimit`, `seedRatioMode`, `seedIdleLimit`, `seedIdleMode` | current engine `SeedingGoalsView`: `Custom` → mode 1 for each set threshold, 2 for a missing one; `Inherited` → 0. Ratio = milli / 1000, idle = secs / 60 |
| `fileCount`, `file-count` | cache (from detail once metadata is known), 0 before |
| `labels` | `row.labels` (new) |
| `queuePosition` | `queue_position` or −1 |
| `peersConnected`, `peersSendingToUs`, `peersGettingFromUs` | `peers`, `peers_sending`, `peers_receiving` |
| `metadataPercentComplete` | 0 while `FetchingMetadata`, else 1 |
| `isPrivate`, `files`, `fileStats`, `peers`, `trackers`, `trackerStats` | phase 2 (remotes), from detail |

Status mapping (Transmission: 0 stopped, 1 check-wait, 2 check, 3 download-wait, 4 download,
5 seed-wait, 6 seed):

| `TorrentState` | status | Why |
|---|---|---|
| `Paused`, `Error` | 0 | |
| `Checking` | 2 | |
| `Moving` | 1 | Not stopped/seeding, so Sonarr does not import while files move |
| `Queued` | 5 if complete, else 3 | |
| `FetchingMetadata`, `Downloading` | 4 | |
| `Seeding` | 6 | |

The daemon caches file counts from torrent detail once metadata is available and drops
the entry on removal. When requested, seeding goal fields are read from the engine so
an edit through either API is visible on the next request.

### torrent-set

- `labels` → `SetLabels`.
- Seeding: start from the engine’s current goals, apply the given `seedRatioLimit/Mode` and
  `seedIdleLimit/Mode` (mode 0 = follow session, 1 = this value, 2 = unlimited). If both end up
  0 → `ClearSeedingGoals`; else `SetSeedingGoals` with the per-torrent values, and for a
  threshold still in mode 0 the session's current value (the engine override replaces both;
  documented limitation). Ratio → `ratio_milli` (×1000, clamp to `u32`), idle minutes → secs.
- `downloadLimit`/`uploadLimit` (kB/s) with `downloadLimited`/`uploadLimited` patch
  the supplied direction on the engine actor. The daemon remembers the last configured
  rates for disabled caps during its run.
- `queuePosition`, `files-wanted/-unwanted`, `priority-*`, `trackerAdd` etc.: phase 2.
- Several ids are processed in order and the first error ends the request.

### Lifecycle

| Method | Command |
|---|---|
| `torrent-remove` (`delete-local-data`) | `Remove { delete_files }` |
| `torrent-start`, `torrent-start-now` | `Resume` |
| `torrent-stop` | `Pause` |
| `torrent-verify` | `Recheck` |
| `torrent-reannounce` | `ForceReannounce` |
| `torrent-set-location` (`move: true`) | `MoveStorage`; `move: false` → error (not supported) |
| `queue-move-top/up/down/bottom` | `QueueMove` |
| `free-space` | `{path, size-bytes: -1}` in phase 1 |

## 7. Engine changes

Both change the public `nt-api`, so each PR updates `docs/ARCHITECTURE.md` and
`docs/ENGINE_API.md` in the same PR. New fields use `#[serde(default)]` so old JSON parses.

**E1: identity, totals and times in `TorrentRow`.**
- `info_hash: String`: the wire id in lowercase hex (what `actor.rs` already formats for
  names). Static, so no extra diff traffic.
- `total_uploaded`, `total_downloaded: u64`: all-time (`TorrentStats::total_*`). The existing
  `uploaded`/`downloaded` stay run-scoped.
- `active_secs`, `seeding_secs: u64`: all-time, from the resume base plus the current run
  (`Checkpoint::base`, `started`, `seeding_since` in `nt-session/src/torrent.rs`), exported
  through `TorrentStats`. **Rounded down to whole minutes** so that idle torrents do not produce
  a row patch every second (Sonarr's limit is in minutes anyway).
- `added_at`, `completed_at: Option<i64>` (Unix seconds), from the resume base.
- Paused or not-yet-started torrents show no live stats today (`Sample::idle` zeroes them).
  `StoredTorrent` remembers the last seen totals, times and timestamps (like `verified_bytes`)
  so a goal-paused torrent still reports its ratio and seed time after a restart.
  Otherwise Sonarr would never remove it.

**E2: labels.**
- `AddTorrent`/`AddMagnet` gain `labels: Vec<String>` (default empty).
- New `Command::SetLabels { id, labels }` replaces the set.
- `TorrentRow::labels: Vec<String>`; stored in `StoredTorrent`.
- Validation (`InvalidInput` on failure): at most 32 labels, each 1–128 bytes of UTF-8, no
  control characters, no `,` (Transmission 4 forbids it); duplicates removed by
  case-insensitive comparison, first spelling kept, order kept.
- The desktop app can show and filter by them later (not part of this work).

## 8. Shutdown, signals, logging

SIGINT/SIGTERM (Ctrl-C on Windows): stop accepting, finish in-flight requests (2 s), then
`engine.shutdown().await`. `tracing` to stderr, level from `RUST_LOG` or `--log-level`.
The Debian package includes an opt-in systemd service. See the
[package documentation](../apps/ntd/README.md#debian--ubuntu-package) for installation and configuration.

## 9. Tests

- **Unit:** config validation; Basic auth parsing and constant-time compare; session-id 409
  flow; `ids` parsing; status and field mapping for every `TorrentState`; seeding-mode merge;
  label validation (engine, plus proptest for dedup/order).
- **Recorded Sonarr requests:** `tests/fixtures/sonarr/*.json` hold request bodies in the exact
  shape Sonarr sends (taken from the source above: field order, `ids` as lowercase hash strings,
  `labels` as an array, `seedIdleMode: 1`). `tests/sonarr.rs` starts the engine with a temp
  state dir, DHT/LSD/UPnP off and no trackers (no real traffic), and an in-process server on
  `127.0.0.1:0`, then replays the flow: 409 handshake → `session-get` (version check) →
  `torrent-add` with `metainfo` → immediate `torrent-set` by hash → `torrent-get` with Sonarr's
  field list (asserts types and values) → `torrent-set` labels → `torrent-remove` with data.
  A complete torrent is made by creating the payload first and adding a .torrent made with
  `nt_engine::create`, so it checks to `Seeding` without peers.
- **Manual (Attila's Mac, optional):** point a local Sonarr at `ntd` and use "Test" in the
  download-client dialog. Real swarm traffic stays off cloud machines.

## 10. PR plan

1. `docs: design ntd` (this file + DECISIONS entry).
2. `nt-engine: add info hash, all-time totals and times to TorrentRow` (E1).
3. `nt-engine: add torrent labels` (E2).
4. `ntd: add daemon skeleton with config, HTTP auth and session RPC` (§2–4, session-*).
5. `ntd: add Transmission torrent methods and Sonarr replay tests` (§5–6, §9).
6. Phase 2, later: remote-app fields (files, peers, trackers), `free-space`, launchd plist,
   optional qBittorrent facade.

PR 4 can be built in parallel with 2–3; PR 5 needs all of them.
