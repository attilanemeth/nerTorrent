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
| `torrent-add` | `filename` (magnet URI or HTTP(S) URL), with optional `cookies` for HTTP(S), **or** `metainfo` (base64 .torrent); `paused`; `download-dir` (only without labels or with a configured directory); `labels: [category]` | result only |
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
- Sonarr and Radarr calculate the ratio from lifetime transfers as `uploadedEver / downloadedEver`.
  They use zero when `downloadedEver` is zero.
- Removal after import (if enabled) when stopped and ratio ≥ `seedRatioLimit` (mode 1), or
  stopped/seeding and `secondsSeeding > seedIdleLimit * 60` (mode 1). In mode 0, they compare
  the ratio with the enabled session ratio limit and accept a stopped torrent when the
  session idle limit is enabled.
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
runtime (2 worker threads) for serving HTTP, polling watch folders and checking GitHub for releases. HTTP handlers
send commands and read the snapshot `Arc`.

## 3. Configuration

`ntd --config <path>`; default `$XDG_CONFIG_HOME/ntd/ntd.toml` (Linux), the platform config
dir elsewhere. A missing default config file means defaults. An explicit `--config` path
must point to a readable config file. Startup also fails when the default path points to an
unreadable file or traverses a dangling symlink. `ntd --print-default-config` writes a
commented template.

On macOS, `ntd` re-execs at startup with `MallocSpaceEfficient=1` when the variable is unset.
Set `MallocSpaceEfficient=0` to opt out on direct launches.

```toml
state_dir = "~/.local/share/ntd"   # torrents.json, resume data, ntd.json; never shared with the app
download_dir = "~/Downloads"       # default for torrent-add without download-dir
incomplete_dir = ""
incomplete_dir_enabled = false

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

# Uncomment and repeat to watch up to 16 directories for .torrent files.
# [[watch]]
# dir = "~/Torrents/incoming"    # required and outside state_dir
# download_dir = "~/Downloads"   # optional; defaults to the top-level download_dir
# start_paused = true             # optional; defaults to false
# after_add = "rename"            # "rename" (append .added) or "delete"
#
# [watch_options]
# interval_secs = 5               # 1 to 3600 seconds between scans

[update]
check = true                       # NTD_UPDATE_CHECK=0 disables GitHub requests
interval_hours = 24                # 1 to 168 hours

[engine]                           # nt_engine::EngineSettings, every field optional (serde default)
# network_interface = "any"         # or { interface = "wg0" } or { address = "10.8.0.2" }
listen_port = 6881
enable_portmap = true              # ask the router to forward listen_port (UPnP, NAT-PMP, PCP)
tcp_recv_lowat = true              # reduce TCP Piece read wakeups on Linux and Android
announce_to_all_tiers = true       # public torrents announce to every tracker tier
announce_to_all_trackers = false   # one working tracker per selected tier for public torrents
metainfo_url_allow_local = false   # allow torrent URL downloads from private or local addresses
ownership_check_secs = 60          # staggered active path/identity checks; 0 disables periodic checks
```

Disable `announce_to_all_tiers` to use lower tracker tiers as fallbacks. Enable
`announce_to_all_trackers` to contact every tracker in each selected tier. Private
torrents always use BEP 12 fallback. Changes to these keys in the config file take
effect on daemon restart. Web settings apply live and save per-field overrides in
`ntd.json`, which take precedence over `[engine]` values on subsequent starts. If
`ntd.json` exists but cannot be read or parsed, the daemon exits before restoring torrents.

The proxy has its own table, `[engine.proxy]` (`kind = "none" | "socks5" | "http"`, `host`, `port`,
`username`, `password`, `peers`, `trackers`, `web_seeds`, `force_proxy`). The web Settings sheet edits
it too. The first web edit saves the whole proxy, with the password it inherited from the config
file, as a `proxy` override in `ntd.json`; from then on the override replaces `[engine.proxy]` at
start. Turning the proxy off in the sheet saves an override with `kind = "none"`; it does not fall
back to the config file. Saves that do not touch the proxy never copy it. A proxy change applies
after restarting `ntd`. An override that is not valid (for example half a credential pair) stops the
daemon at start, before any torrent is restored, instead of connecting directly. To inherit
`[engine.proxy]` again, stop `ntd` and remove the `proxy` key from `ntd.json`.

Validation at start (refuse to run with a clear message):
- Non-loopback `bind` without a password requires `allow_unauthenticated = true`.
- `download_dir` must be absolute after `~` expansion; it is created if missing.
- `web.allowed_dirs` entries must be absolute after `~` expansion.
- `update.interval_hours` must be an integer from 1 through 168, including when checks are off.
- `state_dir` must not be the desktop app's `nt_engine::default_state_dir()`.

`web.allowed_dirs` applies to `torrent-add` (including adds using a label or the default directory),
`torrent-set-location`, the configured `incomplete_dir`, and `session-set` changes to
`download-dir` and `incomplete-dir`. It also applies to
native API uploads, magnet adds, storage moves, and session settings for the download,
incomplete, and label folders.
It limits remote clients only.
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

`state_dir/ntd.json` keeps the live download and incomplete folder overrides, normal and alternative global speed limits, the weekly schedule, queue
sizes, default seeding goals, label definitions, and the web proxy override. The daemon applies it after
every start and writes it atomically on change. Because it can hold the proxy password, the file is
created with mode `0600` on Unix. It loads the file after the engine locks the state directory.
A single writer applies live updates and saves them in the order they enter its bounded queue.
If the new file is published but syncing its directory fails, the daemon keeps those
published settings active and reports unconfirmed durability. Resending the settings
retries the save, even when their values have not changed.

A saved torrent whose metainfo is missing or invalid, or whose saved magnet is invalid,
stops library startup. Repair the saved source before restarting; the daemon does not
silently omit the torrent and later overwrite the list without it.

### Label folders

`ntd.json` stores `label_definitions` as a list of objects such as
`{"name":"TV","download_dir":"/data/downloads/tv"}`. Use `"download_dir": null` for a
label without a folder. An older settings file defaults to an empty list. The native
settings API edits the list, including on an unauthenticated daemon. It checks each
configured directory against `web.allowed_dirs` before saving, and every new add rechecks
the chosen path. Missing subfolders can be created when storage uses them. Changes apply
to the next add after publication and take effect without restarting the daemon.

### Incomplete folder

Set `incomplete_dir` to an absolute path (after `~` expansion) and set
`incomplete_dir_enabled = true` in `ntd.toml`, or set `incomplete-dir` and
`incomplete-dir-enabled` through Transmission RPC. Use `[web] allowed_dirs` to permit
both the incomplete folder and the final download folder. An empty path or a path that
resolves to the final download folder uses the final folder directly. Saved RPC settings
override the corresponding TOML values and apply to subsequent adds.

A torrent added through Transmission RPC keeps the final folder chosen at add time.
Once the selected files are verified and safely on disk, the engine moves them there.
RPC reports the final `downloadDir` throughout and delays reporting seeding until the
move finishes, so Sonarr and Radarr import from the final folder. If a move rolls back,
the torrent can keep seeding from the incomplete folder while the engine retries.

Manual and completion moves journal payload ownership before removing source names.
After an interruption, a destination-only file needs matching journal evidence;
its name and length alone do not prove ownership. Legacy interrupted moves without
enough evidence remain unresolved. Delete-with-data refuses an unproven secondary
root; removing only the torrent record preserves the payload.

### Partial files

New incomplete payload files use an appended `.part` suffix, for example
`episode.mkv.part`. When importing existing data, the engine uses that file if
`episode.mkv` is absent. Existing files at their normal names keep those names.
Torrent metadata and RPC file names retain the logical name without the added suffix.

A writable file receives its normal name only after every piece covering it has
verified and its data has been synced. File length alone is not proof of completion.
This keeps incomplete videos out of media-library scans that ignore `.part` files.
Verification can recover existing partial data while the torrent remains paused;
missing or invalid pieces remain available for a later download.

Publication never overwrites an existing destination. If both names already exist,
the engine reports a conflict and preserves both files. Seed-only torrents can read
and verify `.part` files but never rename or modify them.

Transmission RPC reports `rename-partial-files: true`. This policy is always enabled;
clients may echo `true` when saving preferences, but setting it to `false` is unsupported.

### Watch folders

Create the incoming directories, add a `[[watch]]` entry for each one in `ntd.toml`, and
restart `ntd`. You can configure up to 16 distinct directories. Each `dir` and optional
`download_dir` must be absolute after `~` expansion. Keep watch directories outside `state_dir`.
Restrict write access to the incoming directories to users you trust to add torrents.
When `download_dir` is omitted, the watcher uses the top-level TOML `download_dir`.
When `start_paused` is omitted, torrents start automatically. Watch settings are configured
in `ntd.toml` only.

The daemon scans each directory without recursing, every five seconds by default.
Set `[watch_options] interval_secs` to an integer from 1 through 3600 to change the cadence.
It adds a `.torrent` file after its size and modification time stay unchanged across
scans for at least two seconds. Successfully added files and duplicates receive an `.added`
suffix by default, or are deleted with `after_add = "delete"`. Invalid files receive an
`.invalid` suffix. The watcher stops when the daemon receives its shutdown signal.

### Torrent network binding

On Linux and macOS, set `network_interface = { interface = "wg0" }` under
`[engine]` to select a VPN interface, or `network_interface = { address = "10.8.0.2" }`
to select its exact local IP. Restart `ntd` to apply the setting. Windows rejects both
restricted modes at startup because strict device pinning is unavailable. The default `"any"`
uses normal OS routing. With a selection configured, torrent traffic stops while the binding is unavailable
and resumes automatically when the interface or address returns. The RPC and web listeners
keep their own bind settings. The native web API exposes the configured value, platform
support, and the unavailable status. See [Engine API](ENGINE_API.md#torrent-network-binding)
for platform, proxy, port mapping, and DNS behavior.

### Router port mapping

With `[engine] enable_portmap = true` (the default for native installs), `ntd` asks the
router to forward the listen port so remote peers can connect in. It tries UPnP IGD,
NAT-PMP and PCP, maps TCP, and also UDP for uTP and DHT unless uTP is disabled, renews the
leases while it runs, and deletes the mappings on a clean shutdown (SIGINT/SIGTERM). If the
router reports another external port, `ntd` announces that port to trackers. Nothing is
mapped when the listener is loopback-only, and the mapper stays off while
`network_interface` selects a VPN binding (see below). The key is read at startup, so
restart `ntd` after changing it.

Turn it off (`enable_portmap = false`) where the router is not reachable or the traffic is
noise:

- Docker bridge networks. The image's default config (`/config/ntd.toml`, written on first
  start) sets `enable_portmap = false`. With `--network host` or `network_mode: host`,
  set it to `true` in `/config/ntd.toml`. An existing `ntd.toml` is never rewritten by the
  image, so edit it yourself after upgrading.
- Setups that forward the port by hand, or routers with UPnP disabled on purpose.
- VPN-bound mode (`network_interface = { interface = ... }` or `{ address = ... }`), where
  the engine already skips the mapper.

To check the mapping, look at the router's UPnP or port-forwarding page, or run
`upnpc -l` from `miniupnpc` on the same LAN and look for the listen port with `TCP` (and
`UDP`). NAT-PMP and PCP leases are not shown by `upnpc`. The log lines come from the
`nt_session::portmap` target at `debug` level, so start with
`--log-level nt_session::portmap=debug,info`: `portmap: starting` (gateway found),
`portmap: mapped` (protocol, internal port and external address), `portmap: no mapping`
(the router refused), `portmap: no usable gateway` (nothing answered; it retries with a
growing delay), `portmap: external address changed`, and `portmap: stopped` after the
mappings were removed at shutdown. Nothing is logged at `info`.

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

The shared HTTP listener allows 64 concurrent connections, up to 56 of them from
non-loopback clients. Loopback clients, including a same-host reverse proxy, can use any
free slot. Other clients share up to 16 connections per IPv4 address or IPv6 /64. This
leaves room for browser requests alongside the event stream and for Sonarr/Radarr
sharing a Docker bridge IP. Clients behind a reverse proxy on another host share its
connection limits. Connections that exceed a limit are closed immediately.

Non-loopback connections share 24 pre-login slots, with up to 8 per IPv4 address or
IPv6 /64. A connection releases its pre-login slot when a request passes the web or RPC
authentication checks. This includes page and asset requests with a valid session cookie (Basic credentials
count only on protected API and RPC requests) and requests accepted by the host guard when authentication is disabled. A connection still
in the pre-login pool after 30 seconds or 32 requests has up to 10 seconds to finish its
current response before closing. Request headers time out after 10 seconds. A response
write that cannot make progress for 15 seconds closes the connection.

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
`application/x-bittorrent` bytes with a 32 MiB body limit. Optional query parameters are
`save_path` (URL-encoded), `paused` (`true` or `false`, default `false`) and
`labels` (comma-separated). Downloads return the raw metainfo as an attachment.

`get_session_settings` returns current values. `set_session_settings` accepts a partial
object and returns JSON `null` on success. The fields are `download_dir`,
`speed_limit_{up,down}` in kB/s and their `_enabled` flags, the seven
[alternative speed fields](WEBUI.md#alternative-speed-settings),
`{download,seed}_queue_size` and `{download,seed}_queue_enabled`,
`seed_ratio_limit` and `seed_ratio_limited`,
`idle_seeding_limit` in minutes and `idle_seeding_limit_enabled`, and
`announce_to_all_tiers` and `announce_to_all_trackers` (booleans). Omit `label_definitions`
or pass `null` to keep the current list, or pass `[]` to clear it. The daemon returns
`label_definitions_editable: true` on reads. The proxy is read as `proxy` (without the
password) and written as `proxy_update`, see [Proxy settings](WEBUI.md#proxy-settings).
`get_session_settings` also returns the read-only `allowed_dirs` as absolute paths.
When `web.allowed_dirs` is empty this list contains the original TOML `download_dir`.
`set_session_settings` ignores the field.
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

`ids` may be a number, a hash string, an array of those, or `"recently-active"`
(torrents whose row changed in the last 60 s). `id` is an alias used when `ids` is absent.
Omitting both keys selects all torrents. A malformed selector, including `null`,
returns `"invalid ids"`.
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

The keys below are returned by `session-get`. Supplying `fields` selects a subset.
Writable settings take effect immediately. The daemon saves policy changes to `ntd.json`. Temporary scheduled mode overrides live in memory.

| Writable keys | Value |
|---|---|
| `download-dir` | Default directory for new torrents, from the config or its live override. |
| `incomplete-dir`, `incomplete-dir-enabled` | Separate folder for incomplete RPC downloads and its enable flag. Defaults to `""` and `false`. |
| `speed-limit-down`, `speed-limit-down-enabled`, `speed-limit-up`, `speed-limit-up-enabled` | Normal global speed caps in kB/s (1 kB = 1000 B) and their enabled flags, valid in either mode. |
| `alt-speed-enabled` | Effective alternative mode, `false` by default. A changed value requests a manual switch after the rest of the patch. |
| `alt-speed-down`, `alt-speed-up` | Alternative download and upload caps in kB/s. Each defaults to 50. Zero stops that direction. |
| `alt-speed-time-enabled` | Weekly schedule enable flag, `false` by default. |
| `alt-speed-time-begin`, `alt-speed-time-end` | Local minutes since midnight (0–1439). Defaults are 540 (09:00) and 1020 (17:00). The start is inclusive and the end is exclusive. |
| `alt-speed-time-day` | Start-day bitmask (0–127). Sunday is 1, Monday 2, Tuesday 4, Wednesday 8, Thursday 16, Friday 32, Saturday 64. Defaults to 127 (every day). An enabled schedule requires at least one day. |
| `download-queue-size`, `download-queue-enabled`, `seed-queue-size`, `seed-queue-enabled` | Download and seed-transfer slots and their enabled flags. Verified idle seeds remain available for discovery while waiting for transfer admission. |
| `seedRatioLimit`, `seedRatioLimited` | Default seeding ratio and its enabled flag. The engine applies the ratio in thousandths. |
| `idle-seeding-limit`, `idle-seeding-limit-enabled` | Default active seeding time limit in minutes and its enabled flag. |

| Read-only keys | Value |
|---|---|
| `version` | `"4.0.6 (nertorrent <crate version>)"`. Sonarr uses the Transmission compatibility version to enable labels. |
| `rpc-version`, `rpc-version-minimum`, `rpc-version-semver`, `units` | RPC compatibility identifiers (17, 14, 5.3.0) and unit conventions. |
| `config-dir`, `download-dir-free-space` | Daemon state directory and available bytes at the current download directory. |
| `peer-limit-global`, `peer-limit-per-torrent` | Engine connection ceilings. The global ceiling reflects the available file descriptors. |
| `cache-size-mb` | Engine download store-buffer budget in MiB, from `engine.store_buffer_mib` or automatic tuning. |
| `peer-port`, `peer-port-random-on-start` | Bound port (0 if no listener) and whether startup selected it dynamically. |
| `dht-enabled`, `lpd-enabled`, `utp-enabled`, `port-forwarding-enabled` | Network services active in the running engine. |
| `pex-enabled`, `encryption` | Startup peer-exchange and encryption policies. |
| `blocklist-enabled`, `blocklist-size` | Whether a local IP filter file is configured and the number of merged ranges it blocks. A configured file can have zero ranges. |
| `start-added-torrents`, `rename-partial-files` | New torrents start by default (an individual add can request `paused`). New incomplete payloads use `.part` until verified, durable completion. |
| `queue-stalled-enabled`, `queue-stalled-minutes` | No stalled-torrent exemption or timer (false, 0). |

`blocklist-url`, `default-trackers`, and the `script-torrent-*-filename` fields are empty
strings. The corresponding script enable flags and `trash-original-torrent-files` are
false. These are read-only descriptions of disabled features; echoing them is accepted,
but enabling them returns an unsupported-argument error. Transmission remote clients use
typed lookups for these preferences. `units` contains four labels per category, starting
at kB, kB/s, or KiB, as required by the Transmission protocol.
[Transmission Web preferences](https://github.com/transmission/transmission/blob/4.0.6/web/src/prefs-dialog.js#L102-L155) ·
[Transmission Remote GUI preferences](https://github.com/transmission-remote-gui/transgui/blob/master/main.pas#L3496-L3616)

The schedule follows the daemon's local time, including daylight saving changes. An end
before the start runs into the next day. Equal endpoints define a 24-hour window for
each selected start day. A manual switch during scheduling lasts until the next scheduled
mode change. Disabling the schedule preserves the current mode. After restart the schedule
decides the mode when enabled. Automatic switches leave the settings file untouched.

A Friday 22:00–Saturday 06:00 schedule with 100 kB/s download and 50 kB/s upload can
be set in one request.

```json
{"method":"session-set","arguments":{"alt-speed-down":100,"alt-speed-up":50,
 "alt-speed-time-enabled":true,"alt-speed-time-begin":1320,"alt-speed-time-end":360,
 "alt-speed-time-day":32}}
```

The daemon validates the merged alternative speed settings before applying any supported
changes. Echoing the current mode creates no manual override, and an unchanged settings
patch leaves the file untouched.

The public tracker announce policy is available in native settings. Transmission has no
equivalent for `announce_to_all_tiers` or `announce_to_all_trackers`, so `session-get`
omits both keys and `session-set` reports them as unsupported.

`session-set` applies the writable keys through the engine and saves them. Clients can echo
read-only values unchanged, as Transmission Remote GUI does on each preferences save.
Its stalled-queue timer control displays a minimum of one minute, so the daemon also accepts
`queue-stalled-minutes: 1` alongside `queue-stalled-enabled: false` as an echo of the disabled timer.
[Transmission Remote GUI timer control](https://github.com/transmission-remote-gui/transgui/blob/master/daemonoptions.lfm#L541-L551)

If a valid request also changes read-only values or includes unknown keys, the daemon applies
the supported changes and returns a non-success `result`, for example
`"unsupported arguments: cache-size-mb"`. Any request without writable changes
leaves the settings file untouched. Sonarr and Radarr
read session settings with `session-get` and write per-torrent goals with `torrent-set`,
so their regular workflow needs no exception.
[Sonarr Transmission proxy](https://github.com/Sonarr/Sonarr/blob/develop/src/NzbDrone.Core/Download/Clients/Transmission/TransmissionProxy.cs) ·
[Radarr Transmission proxy](https://github.com/Radarr/Radarr/blob/develop/src/NzbDrone.Core/Download/Clients/Transmission/TransmissionProxy.cs)

`session-stats` maps `SessionSnapshot` (`downloadSpeed`, `uploadSpeed`, `torrentCount`,
`activeTorrentCount`, `pausedTorrentCount`, `cumulative-stats`/`current-stats` byte counters;
cumulative = current until totals are persisted).

### torrent-add

Slow add preparation runs outside the engine's command loop. Other torrents'
controls and detail queries remain available while metainfo or payload-path
inspection is pending. Adds keep a bounded FIFO, and the engine revalidates the
current library before publishing each completed addition. An add reply follows
library and snapshot publication.

Filesystem-capacity queries have a one-second deadline and share two worker
slots. A timed-out filesystem call retains its slot until it returns, so repeated
GUI refreshes cannot accumulate unlimited blocked workers. Unavailable capacity
is reported as `-1`. Durable writes still depend on the filesystem completing
its operations.

#### Importing an existing renamed folder

The ntd extension `nt-root-name` supplies the existing top-level directory name
for a multi-file torrent. First call `session-get` and require
`"nt-root-name-supported": true`; older daemons may silently ignore unknown
`torrent-add` arguments. For example, if the torrent declares
`Published folder/episode.mkv` but the file is stored at
`/srv/downloads/Season 1/episode.mkv`, use `nt-root-name: "Season 1"`.

#### Read-only cross-seeding

Different torrent hashes can seed the same existing files in **seed-only** mode.
Each torrent retains its metadata, trackers, statistics, and independent verification.
Every owner of an overlapping path must be seed-only; ordinary writable torrents
still require exclusive payload paths, including hardlink aliases.

First request `session-get` with `fields: ["nt-seed-only-supported"]` and require
`true`. Older daemons may ignore unknown add arguments.

```json
{
  "method": "torrent-add",
  "arguments": {
    "metainfo": "<base64 .torrent bytes>",
    "download-dir": "/srv/downloads",
    "nt-root-name": "Season 1",
    "nt-seed-only": true,
    "paused": true
  }
}
```

Use the parent directory as `download-dir`. Disable the separate incomplete
directory when importing existing data. The parent must be an allowed save
directory, and the daemon account must have filesystem access.

The mapping survives restart and applies to checking, file lists, playback,
moves, output-path conflict checks, and payload deletion. List/RPC `name` reports
the local root, so clients resolving `downloadDir + name` find the existing
directory. The `torrent-added` and `torrent-duplicate` replies also report the
local name. The wire metadata name, info hashes, exported `.torrent` bytes, and
web-seed paths stay unchanged.
After adding, call `torrent-verify` while paused and inspect the completed bytes
before starting the torrent.

The name must be one portable directory component, up to 255 UTF-8 bytes.
Names needing sanitization are rejected. This option supports v1, v2, and
hybrid multi-file metainfo, including metainfo fetched from an HTTP(S) URL.
It rejects single-file torrents and magnets, including redirects to magnets.
Individual files and nested folders use `nt-path-mappings`, described below.
Changing the mapping of an already-added torrent is not supported. An existing
info hash still returns `torrent-duplicate`.

Native HTTP uploads use `rootName` in the JSON body or `root_name` in the raw
torrent upload query. Desktop commands `add_torrent_file` and `add_torrent_bytes`
accept `rootName`; embedded engine clients use `Command::AddTorrent::root_name`.
Omit the option for the original layout.
This is an ntd extension, not Transmission's `torrent-rename-path` operation.

The torrent library now uses state version 4 and reads versions 1–3.
Older binaries reject version 4 rather than use the wrong payload layout.
Keep a backup before upgrading; an older binary may move the unsupported list
to `torrents.json.corrupt`. Downgrading requires restoring the matching backup
with the daemon stopped.
For an existing imported owner, pause it, run `torrent-verify`, and wait until all
files verify successfully. Conversion requires a complete, flushed live check
in the current daemon run. Then send:

```json
{"method":"torrent-set","arguments":{"ids":[42],"nt-seed-only":true}}
```

Conversion keeps its ID, labels, counters, settings, and output claim. The daemon
stops its session handle, saves the new mode, then permits other seed-only
entries to claim the data. In-flight work retains the session's writer reservation
until drained. Finish or cancel pending storage moves and select all files before
converting. Query `torrent-get` field `nt-seed-only` to inspect the mode.

Add the other torrent paused, then run `torrent-verify` for each and inspect its
verified bytes and errors before starting. Verification remains paused. Starting
a seed-only session, including an active restore, checks its pieces again, even if a checkpoint
claims they are complete. Missing, short, oversized, or corrupt payload produces
an error; the daemon does not repair or redownload it.

Seed-only mode supports single-file and multi-file v1/v2/hybrid metainfo and
HTTP(S) metainfo sources. Magnets (including redirects), skipped-file selections,
and separate incomplete directories are unsupported. Preallocation and BEP 47
link creation are disabled. Files must remain available at their original paths.

The mode is permanent for that library entry. Moves, file-priority changes, and
delete-with-data requests are rejected even when only one seed remains. Remove
without deleting files to drop an entry. To regain write access, remove every
overlapping seed-only entry while keeping data, then add a normal torrent.
External changes to payload files and directories while `ntd` is running are
unsupported. This applies to normal torrents as well as read-only seeds, on local
disks, removable volumes, and network filesystems. Stop `ntd` before renaming,
replacing, linking, deleting, or otherwise modifying its payloads from another
program; the next startup reconciles ownership against the filesystem.

The engine maintains ownership in memory, including normal and `.part` paths.
`[engine] ownership_check_secs = 60` controls background structure checks of
active torrents; `0` disables them. These checks compare paths and file identities,
not file contents. They run in bounded, staggered chunks, so the interval is a
scheduling interval rather than a completion deadline. Paused torrents are not
scanned periodically unless they are actively verifying data.

A detected mismatch stops the affected torrent and reports an error. Resume or
Recheck explicitly retries ownership reconciliation after the old storage work
has stopped. Stop the daemon before repairing payloads externally. Periodic
checks aid detection and recovery; they do not make concurrent external changes
supported.

Runtime payload deletion observes the target's paths and checks them against the
maintained ownership indexes. It does not re-stat every unrelated torrent before
deleting a small target. Unknown ownership evidence still prevents deletion.
The explicit removal hold stops peer admissions and drains payload work before
identity-checked cleanup; an idle, available seed is not considered stopped.
The deletion journal remains until cleanup finishes. Network-filesystem latency
and the number of files being removed can still delay completion, but unrelated
library size does not determine the target's metadata scan.

Native uploads accept JSON `seedOnly` or raw-query `seed_only`. The native
`set_seed_only` command takes `{"id":"42"}`; desktop add commands also accept
`seedOnly`. Embedded clients use `Command::AddSeed` and `Command::SetSeedOnly`.

The library writes state version 4 and reads versions 1–3. This daemon refuses
invalid or unsupported library state without modifying it. Before upgrading,
stop the daemon and back up the **entire state directory**, including resume
checkpoints. Downgrading an upgraded state directory is unsupported: previous
binaries quarantine the entire library as `torrents.json.corrupt` and start
empty, losing every ownership claim, not just the shared seeds. They can then
accept writable adds. Resume checkpoints alone do not encode read-only access.
To roll back, stop the daemon and restore the complete pre-upgrade state backup
before running the previous binary.

A paused seed-only restore displays progress from a matching resume checkpoint.
Resume validates the checkpoint against the bound files and reuses unchanged
verified pieces, including read-only `.part` payloads. Missing or invalid
checkpoints and changed files require verification; an explicit Recheck always
reads the full payload. As with writable fast resume, external edits that preserve
file sizes and timestamps require an explicit Recheck. Send conversion in a
separate `torrent-set` request; combining it with other edits is rejected.
After repairing missing or corrupt seed-only data, Recheck retries verification
without downloading. The library rejects removal of payload symlinks in this mode.
The `nt verify` command also uses read-only verification and disables peer discovery
and web seeds; missing files remain missing, including zero-length files.

Startup checks the entire ownership graph before running torrents or pending
deletions. Inaccessible seed metadata or unresolvable ownership/alias checks
stop startup rather than allowing a writer to run against an unknown shared
path. Make the relevant mounts and directories accessible before starting.

#### Importing renamed files and nested folders

The `nt-path-mappings` extension maps original torrent-relative paths to existing
local paths. Require `"nt-path-mappings-supported": true` from `session-get`
before sending it. Each mapping is a two-element array, `[original, local]`.
Use `/` between components on every platform. Source names use the parsed,
sanitized torrent paths shown by the file preview.

For multi-file torrents, both paths are relative to the torrent's root folder;
use `nt-root-name` separately to change that root. For example:

```json
{
  "method": "torrent-add",
  "arguments": {
    "metainfo": "<base64 .torrent bytes>",
    "download-dir": "/srv/series",
    "nt-root-name": "My Series",
    "nt-path-mappings": [
      ["Published.Season.01", "Season 01"],
      ["Published.Season.01/Episode.01.mkv", "Season 01/S01E01.mkv"]
    ],
    "paused": true
  }
}
```

The first rule maps every file under `Published.Season.01` to `Season 01`.
The more specific second rule maps the first episode to
`/srv/series/My Series/Season 01/S01E01.mkv`. Rules match original paths;
their output is never fed into another rule. Unmatched files retain their
original relative paths.

For a single-file torrent, map its original filename to the desired local
relative path and omit `nt-root-name`.

Mappings select storage paths; importing does not rename, copy, or hardlink
existing files. Add paused, run `torrent-verify`, and check the result before
starting. File lists report local paths. Metadata exports, info hashes, file
indices, and web-seed requests retain the original torrent layout.

Mappings must use portable, relative path components and name an original file
or folder. Duplicate sources, colliding destinations, and file/directory
conflicts are rejected. Mappings require `.torrent` metadata; magnets, including
HTTP redirects to magnets, are rejected.
Mappings that include padding or BEP 47 symlink entries, move a symlink target,
or change files under a symlink target directory are rejected. Other files in
such a torrent can still be mapped. Limits are 4,096 rules and 1 MiB of combined
source/destination text; the expanded layout must also fit the metainfo path
budgets.

Native JSON uploads and desktop add commands accept `pathMappings`; raw uploads
accept a JSON-encoded `path_mappings` query parameter. Embedded clients use
`Command::AddTorrent::path_mappings`. The CLI accepts repeatable
`--path-map FROM=TO` options for download and verification. For example:

```sh
nt verify series.torrent -o /srv/series --root-name "My Series" \
  --path-map "Published.Season.01=Season 01" \
  --path-map "Published.Season.01/Episode.01.mkv=Season 01/S01E01.mkv"
```

Mappings are saved with the library and pending deletion records. Verification,
playback, moves, and deletion use the same local paths after restart. To change
an existing entry's mapping, remove the entry while keeping its files, then
re-add it paused with the new mappings and verify again.

#### Standard arguments

- `metainfo` (base64, standard alphabet, padding optional) → `AddTorrent { Bytes }`.
- `filename` starting with `magnet:` → `AddMagnet`. An HTTP(S) `filename` downloads the
  `.torrent` before the add enters the edit queue. A redirect to a magnet URI adds the magnet.
  Local paths and other URL schemes return `"unsupported filename"`.
- Optional `cookies` is a string sent as the `Cookie` header for HTTP(S) downloads. The engine
  drops the cookie when a redirect changes origin. The default address policy blocks private
  and local destinations. To allow them, set `[engine] metainfo_url_allow_local = true` and
  restart the daemon. The [fetch policy](DECISIONS.md) covers limits and proxy routing.
- Network failures return `"Could not download the torrent: …"` in `result`.
- An explicit `download-dir` takes precedence. If omitted or `null`, the first label
  with a configured folder wins, using the order in `labels` and a case-insensitive
  match. The general download directory is the fallback when no label supplies a folder.
  An empty or invalid path fails the add. This applies to metainfo, magnets, and
  HTTP(S) downloads, including magnet redirects. The chosen folder is the final
  destination when a separate incomplete directory is active.
- `paused`; `labels` (validated as in §7).
- `files-unwanted` and `files-wanted` take arrays of zero-based file indices. Files in
  both arrays are wanted. `priority-low`, `priority-normal` and `priority-high` use the
  same indices, with high winning over normal and normal over low. Priorities leave
  explicitly unwanted files skipped. Empty arrays make no changes. The engine
  rejects out-of-range indices when metainfo is available and applies the selection
  before checking or transferring payload. [Transmission 4 add constructor](https://github.com/transmission/transmission/blob/4.0.6/libtransmission/torrent-ctor.cc#L124-L157)
- Success: `{"torrent-added": {"id", "name", "hashString"}}` from the post-add detail.
- An existing info hash returns `result: "success"` and
  `{"torrent-duplicate": {"id", "name", "hashString"}}` for both metainfo and magnet adds.
  The daemon reads the identity from the snapshot using the engine's existing torrent ID.
- For output-path conflicts and other errors, `result` contains the engine's message.

### torrent-get

Supports `format: "objects"` (default) and `"table"`. Unknown field names are omitted from
objects. Row = `TorrentRow`, cache = `cache.rs`.
With `ids: "recently-active"`, `removed` next to `torrents` lists the numeric IDs removed
in the last 60 seconds. The RPC actor records confirmed removals from both Transmission
RPC and the native HTTP API. It keeps at most 1,024 removals, dropping the oldest first.

The supported fields include the required values used by Tremotesf's list, details,
limits, peer, tracker, and web-seed views and `transmission-remote`'s list and information
views. Tests replay their required field types in both formats, including paused torrents
and magnets awaiting metadata. The compatibility target remains Transmission 4.0.6
(RPC 17); this is not a claim that every Transmission method or setting is implemented.
Sources: [RPC specification](https://github.com/transmission/transmission/blob/4.0.6/docs/rpc-spec.md),
[transmission-remote](https://github.com/transmission/transmission/blob/4.0.6/utils/remote.cc),
and [Tremotesf request schemas](https://github.com/equeim/tremotesf-android/tree/6f8590ccb38c4948ef76a8cfcc806a94b07c66bd/rpc/src/main/kotlin/org/equeim/tremotesf/rpc/requests).

Additional detail fields:

| Field | Value |
|---|---|
| `magnetLink` | Engine-generated magnet URI with the current trackers and full v1/v2 identities, including both for hybrid torrents. |
| `comment`, `creator`, `dateCreated`, `isPrivate`, `pieceSize`, `pieceCount`, `webseeds` | Metainfo values, with empty strings/arrays, zero, or false before metadata arrives. |
| `recheckProgress` | Fraction of settled check decisions during active verification, including paused rechecks; queued verification reports zero. Failed/missing checks advance progress, trusted/skipped pieces count as settled, and in-flight checks remain outstanding. |
| `webseedsSendingToUs` | Web seeds with running download tasks in the latest engine sample; zero while paused or outside downloading. |
| `activityDate` | Unix seconds when the session last sampled an increase in either payload counter; unknown dates are zero. Polling, labels, rechecking, and counter resets alone do not update it. Unlike Transmission, ntd does not persist this date across restarts. |
| `startDate` | Unix seconds when this daemon observed a transition into running, or zero until known; not persisted across restarts. |
| `peers` | Typed connection rows with endpoint, client, choke/interest flags, transport, encryption, rates, and progress. |
| `peersFrom` | Source counts for the sampled connected peers; the engine does not expose Transmission's full retained peer pool. |
| `trackerStats` | Rows share IDs with `trackers`. Announce state, error, counts, and relative schedule come from the engine. `host` includes the port. Relative times are converted to Unix seconds at sampling. `lastAnnounceTime` approximates a completed attempt's reply time with its start time; it is zero for an in-flight or unknown attempt. `hasScraped` indicates a retained successful scrape. The latest scrape result, scrape dates, timeout flags, last announce peer counts, and backup selection are unavailable and use neutral values (false, zero, −1, or empty strings). A false `lastScrapeSucceeded` is not a measured failure. |
| `pieces` | Base64-encoded MSB-first verified-piece bitfield, or an empty string when no piece map is available. |
| `bandwidthPriority`, `group` | Normal priority (0) and no bandwidth group (`""`). Echoes are accepted; changes return an unsupported-argument error. |
| `etaIdle` | Unknown (−1); the engine uses active seeding time instead of Transmission's idle timer. |
| `haveUnchecked`, `corruptEver`, `editDate`, `manualAnnounceTime` | Zero: these separate counters or timestamps are not exposed by the engine. |
| `isStalled` | False, consistent with the disabled stalled-queue exemption. |
| `source`, `torrentFile` | Empty strings; no source tag or internal torrent-file path is exported. |

| Field | Value |
|---|---|
| `id` | `row.id.0` |
| `hashString` | `row.info_hash` (lowercase) |
| `name`, `downloadDir` | `row.name` and the final directory (`row.complete_path` when present, otherwise `row.save_path`). |
| `totalSize` | `row.total_bytes` (0 before metadata) |
| `sizeWhenDone` | Verified bytes plus the remaining wanted bytes. This includes already verified data in pieces that are now skipped. |
| `leftUntilDone` | `wanted_bytes - wanted_verified_bytes`, in whole pieces including those that cross a file boundary |
| `desiredAvailable` | Remaining wanted bytes offered by connected BitTorrent peers, from the latest session stats |
| `haveValid` | All verified bytes |
| `percentDone`, `percentComplete` | Verified bytes divided by `sizeWhenDone` and `totalSize`, respectively. Zero when the corresponding size is zero. |
| `status` | see below |
| `isFinished` | True when a seeding goal stopped the torrent, the current wanted selection is complete, and no completion move is pending. Resume clears the stop cause. |
| `eta` | `eta_secs` or −1 |
| `rateDownload`, `rateUpload` | rates |
| `downloadLimit`, `downloadLimited`, `uploadLimit`, `uploadLimited` | Rate caps in whole kB/s and their enabled flags. An enabled cap comes from the engine. A disabled cap shows the last configured RPC rate for this daemon run, or 100 kB/s if none was set. |
| `honorsSessionLimits` | Always true. The engine applies global caps to every torrent. |
| `peer-limit`, `maxConnectedPeers` | Read-only connection ceiling shared by every torrent. Per-torrent overrides are unsupported. |
| `uploadedEver`, `downloadedEver` | `row.total_uploaded`, `row.total_downloaded` (all-time, new) |
| `uploadRatio` | `uploadedEver / sizeWhenDone` as in Transmission 4.0.6. For zero size, −1 if nothing was uploaded or −2 if bytes were uploaded. |
| `secondsSeeding`, `secondsDownloading` | Exact lifetime seconds from `Engine::transfer_seconds`, including running transfer intervals |
| `addedDate`, `doneDate` | `row.added_at`, `row.completed_at` or 0 (new) |
| `error`, `errorString` | 3 and the message from `row.move_error` or `row.error` (in that order), else 0 and `""`. |
| `seedRatioLimit`, `seedRatioMode`, `seedIdleLimit`, `seedIdleMode` | Engine `SeedingGoalsView` with independent modes. 0 follows the session, 1 uses a torrent threshold and 2 is unlimited. Ratio = milli / 1000, time = secs / 60. |
| `fileCount`, `file-count` | Metainfo file count, cached once known, 0 before metadata |
| `labels` | `row.labels` (new) |
| `queuePosition` | `queue_position` or −1 |
| `peersConnected`, `peersSendingToUs`, `peersGettingFromUs` | `peers`, `peers_sending`, `peers_receiving` |
| `metadataPercentComplete` | 1 when metainfo is available, otherwise 0, including paused magnets |
| `files` | Objects with `name`, `length`, and `bytesCompleted`. Names are relative to the download directory and include the torrent's root directory for multi-file torrents. |
| `fileStats` | Objects with `bytesCompleted`, boolean `wanted`, and numeric `priority`. |
| `wanted`, `priorities` | Parallel arrays. `wanted` uses 0/1 in both row formats, as in Transmission 4.0.6. Priorities are −1, 0, and 1 for low, normal, and high. |
| `trackerList` | Announce URLs separated by newlines, with a blank line between tiers and a final newline for a nonempty list |
| `trackers` | Configured tracker rows containing `id`, `announce`, `scrape`, `sitename`, and zero-based `tier`. IDs are opaque, scoped to the daemon run and retired when their entry is removed or rebuilt. |
| `isPrivate`, `peers`, `trackerStats` | phase 2 (remotes), from detail |

File arrays use the same zero-based metainfo order as `torrent-add`, including explicit v1
padding entries. Zero-length entries keep their metainfo indices as well.
[Transmission 4.0.6 omits zero-length v1 entries](https://github.com/transmission/transmission/blob/4.0.6/libtransmission/torrent-metainfo.cc#L446-L464).
The arrays are empty until metadata is available. `bytesCompleted`
counts verified bytes and any received blocks within each file's byte range. Torrents
restored while paused report data recorded in the matching resume checkpoint. Skipped
files report unwanted with normal priority.
Wanting a skipped file invalidates its previous length and durability verdicts.
Materializing data from a sidecar also drains old I/O and performs a full recheck
before restoring verified progress. The priority reply acknowledges the edit,
not completion of that check. Paused torrents stay paused throughout.
During removal, the daemon omits an individual torrent from a file query if its actor
is held for payload deletion. Other selected torrents still return their file rows.

The daemon samples file rows only for these four fields and copies paths only for `files`.
The 32 MiB file projection budget covers all selected torrents, charging per-row
overhead and worst-case JSON path escaping. The maximum row count follows from this
byte budget; there is no separate 16,384-row cap. This supports clients such as
transmission-remote-gtk that request every torrent's file arrays on connection.
Requests exceeding the budget return `too many files requested`, never truncated
arrays. Narrow the torrent IDs if a combined request exceeds the budget.
[Transmission 4.0.6 file fields](https://github.com/transmission/transmission/blob/4.0.6/libtransmission/rpcimpl.cc#L293-L314)

Status mapping (Transmission: 0 stopped, 1 check-wait, 2 check, 3 download-wait, 4 download,
5 seed-wait, 6 seed):

| State or verification phase | status | Why |
|---|---|---|
| Verification queued | 1 | Waiting for verification to start, including a paused recheck |
| Verification checking | 2 | Actively checking existing data, including a paused recheck |
| `Paused`, `Error` | 0 | |
| `Checking` | 2 | |
| `Moving` | 1 | Not stopped/seeding, so Sonarr does not import while files move |
| `Queued` | 5 if all wanted pieces are verified, else 3 | |
| `FetchingMetadata`, `Downloading` | 4 | |
| `Seeding` | 6 | |

While a completion move is pending, a completed torrent reports 4 even if it is already
seeding from the incomplete folder. An active move reports 1.
Verification phase takes precedence over pause, transfer-queue, and pending
completion heuristics. Errors and storage moves retain their own status.
Verification never resumes a paused torrent's transfers; after the check,
its reported status returns to stopped. Zero verification progress does not
mean queued: the engine reports waiting and active checks separately.

An available seed does not need an upload slot merely to announce its presence.
Verified, resumed seeds remain discoverable and report seeding while idle. Incoming
peer demand triggers transfer admission immediately; an idle slot holder yields in
least-recently-used order. Actual uploads and brief admission negotiations retain
their slots. If demand exceeds capacity, peers can still time out while waiting:
the daemon logs the configured seed limit, effective capacity, current demand, and estimated required
capacity at most once per minute. A large seed library alone is not evidence that
the transfer limit needs to equal the library size.

The daemon caches metainfo file counts once metadata is available and drops
the entry on removal. When requested, rate caps and seeding goals are read from the
engine in one batch so an edit through either API is visible on the next request.

Transmission's idle limit measures minutes without seeding activity. Sonarr and Radarr
use a per-torrent `seedIdleLimit` as a total seeding time goal. The daemon maps both the
per-torrent and session idle fields to cumulative active seeding time. It excludes time
spent paused, moving storage, or shut down. Discoverable standby seeds count as available
seeding time; download queue holds and verification do not advance transfer clocks.
A time goal stops the torrent in the first whole seeding second beyond the limit.
On the first start after upgrading, completed legacy torrents stopped by a goal exactly at
their minute-aligned time limit receive the first second beyond the limit. A manual pause
keeps its original count. The stored count is available after restart.
[Transmission RPC specification](https://github.com/transmission/transmission/blob/main/docs/rpc-spec.md) ·
[Sonarr removal logic](https://github.com/Sonarr/Sonarr/blob/develop/src/NzbDrone.Core/Download/Clients/Transmission/TransmissionBase.cs#L130-L161) ·
[Radarr removal logic](https://github.com/Radarr/Radarr/blob/develop/src/NzbDrone.Core/Download/Clients/Transmission/TransmissionBase.cs#L130-L161)

For pre-existing payloads, `downloadedEver` remains zero until the torrent actually downloads
bytes. Sonarr and Radarr therefore cannot verify a positive ratio-only goal for a pure local
seed, even if `uploadRatio` shows it has been met. A per-torrent time-only goal gives them
an elapsed-time condition for these seeds.
[Transmission 4.0.6 statistics](https://github.com/transmission/transmission/blob/4.0.6/libtransmission/torrent.cc#L1404-L1413) ·
[Sonarr transfer ratio](https://github.com/Sonarr/Sonarr/blob/develop/src/NzbDrone.Core/Download/Clients/Transmission/TransmissionBase.cs#L78) ·
[Radarr transfer ratio](https://github.com/Radarr/Radarr/blob/develop/src/NzbDrone.Core/Download/Clients/Transmission/TransmissionBase.cs#L78)

### torrent-set

- `labels` → `SetLabels`. Relabeling preserves the download directory and the files in it.
- Seeding: start from the engine’s current goals, apply the given `seedRatioLimit/Mode` and
  `seedIdleLimit/Mode` (mode 0 = follow session, 1 = this value, 2 = unlimited). An omitted
  mode keeps its current setting. If both modes are 0, use `ClearSeedingGoals`. Otherwise
  use `SetSeedingGoals` with per-torrent thresholds and independent inheritance flags.
  A threshold in mode 0 follows later session changes. Ratio → `ratio_milli` (×1000, clamp
  to `u32`), idle minutes → seconds.
- `downloadLimit`/`uploadLimit` (kB/s) with `downloadLimited`/`uploadLimited` patch
  the supplied direction on the engine actor. The daemon remembers the last configured
  rates for disabled caps during its run.
- `peer-limit` can echo the engine's per-torrent peer ceiling and `honorsSessionLimits` can
  echo `true`. A request to change either value returns a non-success `result` before any
  edits take effect.
- `files-unwanted`, `files-wanted`, `priority-high`, `priority-low`, and
  `priority-normal` apply in the order shown. They take the same zero-based metainfo
  indices as `torrent-add`. An empty list applies to every file. An out-of-range index
  returns `file index out of range` after applying the valid indices in that list.
- The torrent actor resolves the lists against its current selection in one transaction
  per torrent. The engine stores unwanted files as `Skip`, which discards their previous
  priority. Re-selecting a skipped file uses normal priority unless the request also
  provides a priority. Priority edits to files that remain unwanted leave them skipped.
  A write can address every file in the metainfo.
- Tracker edits run in the Transmission 4.0.6 order. `trackerAdd` takes URL strings,
  `trackerRemove` takes tracker IDs, and `trackerReplace` takes a flat array of
  alternating tracker ID and URL. Addition starts a new tier unless a tracker at
  the same host and path supplies a tier. Replacement uses the removed tracker's
  tier by default and assigns a new ID. Each legacy operation skips invalid
  elements and returns `error setting announce list` if it made no change.
- `trackerList` replaces the full list and takes a newline-separated string.
  A blank line separates tiers, and the empty string clears the list. Rebuilding
  assigns fresh tracker IDs, including for URLs that were already configured.
  Invalid or duplicate URLs yield `Invalid tracker list`. All tracker edits are
  saved in the torrent library, including for magnets awaiting metadata.
  The engine accepts up to 32 distinct HTTP, HTTPS or UDP URLs of at most
  4,096 UTF-8 bytes each. UDP requires an explicit nonzero port.
  [Transmission 4.0.6 tracker RPC](https://github.com/transmission/transmission/blob/4.0.6/libtransmission/rpcimpl.cc#L1018-L1093)
- `queuePosition`: phase 2.
- The daemon selects up to 100,000 distinct torrents once before applying edits. It
  processes explicit IDs in request order and stops at the first error. Earlier edits
  remain applied. Torrents added after selection are outside the batch. If a selected
  torrent is removed before its turn, an edit that requires it returns the per-torrent
  error.
- A concurrent `torrent-get` requesting only snapshot fields such as `id`, `name`, and
  `labels` can see edits already published while a later edit is saving. ID resolution
  also remains available. Requests that need live engine details can wait for the
  current edit and get a turn between torrents.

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
| `free-space` | `{path, size-bytes, total_size}` for an allowed directory |

`free-space` reports bytes available to the daemon user and total filesystem bytes. For a
missing directory it uses the nearest existing ancestor within `web.allowed_dirs`. Disallowed
paths and failed queries return an RPC error. `session-get` reports the available bytes for the
current default download directory and returns `-1` for that field when the query fails.

## 7. Engine changes

Both change the public `nt-api`, so each PR updates `docs/ARCHITECTURE.md` and
`docs/ENGINE_API.md` in the same PR. New fields use `#[serde(default)]` so old JSON parses.

**E1: identity, totals and times in `TorrentRow`.**
- `info_hash: String`: the wire id in lowercase hex (what `actor.rs` already formats for
  names). Static, so no extra diff traffic.
- `total_uploaded`, `total_downloaded: u64`: all-time (`TorrentStats::total_*`). The existing
  `uploaded`/`downloaded` stay run-scoped.
- `active_secs`, `seeding_secs: u64`: whole lifetime seconds from completed transfer
  intervals. `torrent-get` reads the exact clocks separately, so a running clock alone
  does not publish a row change.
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

SIGINT/SIGTERM (Ctrl-C on Windows): stop accepting, give in-flight requests up to 2 s,
then drain admitted live settings writes before `engine.shutdown().await` releases the
state directory lock. `tracing` to stderr, level from `RUST_LOG` or `--log-level`.
The packaged service waits for shutdown without a systemd stop deadline. Slow filesystem
writes can outlast the engine's asynchronous task timeouts; killing the process after
60 seconds can interrupt its final checkpoints. A stuck filesystem can therefore leave
the service stopping indefinitely. An administrator can force termination, but the next
start must then use crash recovery rather than assume shutdown completed.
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
- **File selection replay:** `tests/sonarr/file_selection.rs` checks object and table
  file projections and file selection updates through the RPC HTTP handler.
- **Manual (Attila's Mac, optional):** point a local Sonarr at `ntd` and use "Test" in the
  download-client dialog. Real swarm traffic stays off cloud machines.

## 10. PR plan

1. `docs: design ntd` (this file + DECISIONS entry).
2. `nt-engine: add info hash, all-time totals and times to TorrentRow` (E1).
3. `nt-engine: add torrent labels` (E2).
4. `ntd: add daemon skeleton with config, HTTP auth and session RPC` (§2–4, session-*).
5. `ntd: add Transmission torrent methods and Sonarr replay tests` (§5–6, §9).
6. Phase 2, later: remote-app fields (files, peers, trackers), launchd plist,
   optional qBittorrent facade.

PR 4 can be built in parallel with 2–3; PR 5 needs all of them.
