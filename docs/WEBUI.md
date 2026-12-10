# Web UI

Status: Web UI implemented (W1–W10, §8). Desktop Remote access backend implemented (R1, §6).
Binding for implementers once approved; the coordinator amends it when a task finds a problem.

Goal: control nertorrent from a browser (another computer, a phone, a NAS without a screen).
It is the same app as the desktop UI, not a separate "dashboard": the same table, the same
detail pane, the same tokens (`apps/nertorrent-desktop/DESIGN.md`).

## 1. Decisions

| # | Decision | Why |
|---|---|---|
| D1 | The web UI is served by **`ntd`**, on the same port and with the same credentials as its Transmission RPC (`/transmission/rpc` stays as it is). | `ntd` already runs the engine headless and has the HTTP server, Basic auth, throttle and host guard. One port, one password, one firewall rule. |
| D2 | The HTTP part lives in a new library crate **`apps/nt-web`** (lib `ntweb`), not inside `ntd`. | The desktop Remote access switch mounts the same web service. Both hosts share the HTTP listener and save-path validation. |
| D3 | The web UI talks a **native JSON API** (`/api/v1`) built on the `nt-api` serde types, not Transmission RPC. | Transmission RPC has no sampled peer/file tables, peer flags, sequential mode, symlink counts or snapshot diffs; mapping our model into it and back loses data. Remote apps keep using the Transmission RPC. |
| D4 | The API mirrors the desktop app's Tauri commands **one to one** (same names, same arguments). Their bodies move into a shared crate **`apps/nt-ops`** that both the Tauri commands and the HTTP handlers call. | One implementation of every action; the front end only swaps its transport. |
| D5 | **One UI source tree** at `ui/` (moved from `apps/nertorrent-desktop/ui`). `ui/api.js` picks the transport at startup (Tauri IPC or HTTP), and `ctx.caps` hides what a browser cannot do. Still vanilla JS + CSS, no bundler, no npm runtime dependency. | No second front end to keep in sync; every UI feature lands in both apps. |
| D6 | Live updates over **Server-Sent Events**: one full `Snapshot` on connect, then `nt_api::diff::Changes` once a second. The diff is computed once per tick and shared by all clients. | `nt-api` was designed for this (`diff`/`apply`). SSE is plain HTTP, reconnects by itself and needs no extra crate; a full snapshot per second is roughly half a megabyte at 1,000 torrents (estimate), too much for a phone. |
| D7 | Static files are **embedded in the `ntd` binary** (`include_bytes!`), so a single binary is the whole deployment. | Same as the daemon's "one binary" goal; nothing to install next to it. |
| D8 | **No TLS in v1.** Use it on a LAN, over Tailscale/WireGuard, or behind a reverse proxy (Caddy, nginx) for TLS. Optional built-in TLS (rustls, user-provided certificate) is phase 2. | The RPC already has the same exposure; built-in TLS needs certificate handling we can add later without changing the API. |

## 2. Crates and files

```
ui/                         shared front end (moved from apps/nertorrent-desktop/ui)
├─ index.html, style.css    unchanged layout and tokens
├─ api.js                   transport: tauri | http; ctx.caps
├─ transport-http.js        fetch + SSE client, applyChanges (JS port of nt_api::diff::apply)
├─ login.html, login.js     web only
└─ …                        main.js, detail.js, sheets.js, menu.js, util.js, icons.js
apps/nt-ops/                lib: engine operations without a transport (deps: nt-api, nt-engine, serde)
apps/nt-web/                lib: HTTP API, SSE, sessions, embedded ui/ (deps: nt-ops, hyper, …)
apps/ntd/                   mounts nt-web next to the Transmission RPC
apps/nertorrent-desktop/    Tauri commands become thin wrappers over nt-ops; frontendDist = ../../ui
```

`nt-ops` and `nt-web` depend only on `nt-api` and `nt-engine` among engine crates, like the
apps. No engine change is planned. If a task needs one, the public-API docs rule in `CONTRIBUTING.md`
applies (rustdoc, `docs/ENGINE_API.md`, `examples/embed.rs`, `ARCHITECTURE.md`).

New dependencies: none expected (hyper, hyper-util, http-body-util, serde_json, base64, rand,
tokio are already in the workspace). SSE is written by hand (a `text/event-stream` body).

## 3. HTTP API (`/api/v1`)

All JSON, UTF-8. Errors: HTTP 4xx/5xx with `{"error": "<message>"}`; engine errors become 422
with the engine's message.

| Method, path | Body / query | Reply |
|---|---|---|
| `GET /api/v1/info` | | `{version, platform, caps, auth_required, logged_in, update}` |
| `POST /api/v1/login` | `{username, password}` | 204 + session cookie; 401 on failure (shares the RPC failure throttle) |
| `POST /api/v1/logout` | | 204, session dropped |
| `GET /api/v1/events` | | SSE stream, see §4 |
| `POST /api/v1/cmd/<name>` | the command's arguments, exactly as the desktop UI passes them to `invoke` | the command's result as JSON (`null` for `()`) |
| `POST /api/v1/torrents` | raw `.torrent` bytes (`application/x-bittorrent`) with query `save_path`, `paused`, `labels`, or a JSON upload body (see below) | `{id}`; metainfo limit 32 MiB |
| `POST /api/v1/torrents/preview` | raw `.torrent` bytes (`application/x-bittorrent`) | legacy preview or bounded page with `?paged=1`; metainfo limit 32 MiB |
| `POST /api/v1/torrents/preview/selection` | JSON with base64 `metainfo`, selection `rules`, and optional `folder` | `{selected, size}` across all pages, plus `folder` when requested |
| `GET /api/v1/torrents/<id>/torrent` | | the `.torrent` file (`Content-Disposition: attachment`), replaces the desktop "Save .torrent…" |
| `GET /`, `/login`, static files | | embedded `ui/` files |

`<name>` is a fixed allow-list (unknown → 404). v1 list, same names as today's Tauri commands:
`get_snapshot, get_detail, get_session_rate_history, get_torrent_settings, fetch_torrent_url, add_magnet, add_magnet_for_selection,
get_magnet_files, magnet_selection_summary, confirm_file_selection, cancel_file_selection, pause, resume, remove, recheck,
force_reannounce, replace_trackers, move_storage, set_sequential, set_auto_managed, queue_move,
set_torrent_limits, set_seeding_goals, clear_seeding_goals, set_file_priorities, magnet_uri`,
`set_labels, get_network_interfaces` plus web-only `get_session_settings, set_session_settings` (download dir, global
speed limits, queue sizes, default seeding goals and public tracker announce policy, persisted
in `ntd.json` for the daemon and `settings.json` for the desktop host. `get_session_settings` also returns the read-only effective `allowed_dirs`,
which the UI offers first in its folder suggestions). Desktop-only and not exposed: `reveal, save_torrent, create_torrent_cmd,
cancel_create, take_pending, restart_engine, get_settings, set_settings, add_torrent_file`
(a server path), `preview_torrent_bytes, torrent_selection_summary_bytes, add_torrent_bytes`,
`get_app_info, get_remote_access, set_remote_access`.

`get_detail` returns up to 2,000 rows in `parts.files` when the file table is requested.
The reply includes `files_total` so clients can report how many additional files the torrent contains.

**Editing trackers.** Read the current tiers and revision from `detail.trackers` and `detail.tracker_revision` in
`get_detail` with `general: true`. Send `{id, tiers, ifCurrent}` to
`POST /api/v1/cmd/replace_trackers` or to the Tauri command of the same name.
`tiers` is an ordered array of URL arrays. Use `[]` to clear the list. The
optional `ifCurrent` is the previously read revision string and protects concurrent edits.
The engine persists the new tiers and applies them to any running torrent.

**Piece map and speed history.** Send `{id, general: false, parts: {pieces: true, rateHistory: true}}`
to `POST /api/v1/cmd/get_detail` or the Tauri `get_detail` command. Select either part independently.
The responses use snake_case field names.

- `parts.pieces` has the shape `{"piece_count": 4, "packed": "5A=="}`. Decode `packed`
  with standard padded base64. Piece `i` is `(bytes[i >> 2] >> (2 * (i & 3))) & 3`.
  The codes are 0 missing, 1 verified, 2 downloading (requested or received blocks awaiting
  verification), and 3 skipped (the piece only touches skipped content files). A verified piece
  stays verified after its files are skipped. Unused high bits of the last byte are zero.
  The decoded length is exactly `Math.ceil(piece_count / 4)` bytes. The maximum is
  2,097,152 pieces, or 512 KiB before base64 encoding. The field is omitted when it was
  not requested or the torrent has no actor with an installed picker yet.
- `parts.rate_history` is an object with `sampled_through`, `one_second` and `ten_seconds`.
  Each array contains `{download, upload}` pairs in payload bytes per second, oldest first.
  `one_second` contains up to 300 consecutive samples. `ten_seconds` contains up to 180
  completed ten-second averages. `sampled_through` is the elapsed engine second at the end of
  the newest one-second sample. The newest ten-second bucket ends at
  `Math.floor(sampled_through / 10) * 10`. Rates are rounded down to a multiple of
  1,024 B/s after summing or averaging and capped at 4,398,046,510,080 B/s.
  Before the first nonzero sample, both arrays are empty and `sampled_through` is zero.
  Idle and missed ticks after history starts contribute zeros. History resets on engine restart.

`POST /api/v1/cmd/get_session_rate_history` with `{}` or the Tauri `get_session_rate_history`
command with no arguments returns the same history object at the top level, summed across
torrents at each tick. The snapshot and event stream contain neither piece maps nor rate histories.

**Fetching a torrent link.** Send `{"url":"https://example.com/file.torrent"}` with an optional
`cookie` string to `POST /api/v1/cmd/fetch_torrent_url` or the Tauri command of the same name.
The web command requires the usual authentication and `X-NT-Request: 1` header. The URL must
use HTTP or HTTPS, fit in 8 KiB and contain no embedded credentials. The cookie may contain up
to 4 KiB of printable ASCII and is dropped if a redirect changes origin. The engine allows
public destinations by default, applies its address policy at each hop and caps downloads
at 32 MiB. The host admits up to two concurrent fetch commands. The web settings API cannot
change the local-destination policy.

The reply is `{"kind":"torrent","metainfo":"…","name":"…"}` with the original torrent bytes
in standard padded base64, or `{"kind":"magnet","uri":"magnet:…"}` for a magnet redirect. The
command fetches metainfo without adding a torrent. Decode `metainfo` for raw web previews and
pass it as base64 to JSON selection previews or uploads. The three desktop bytes commands
accept base64 `metainfo` in place of `path`, with the same preview and add options as the
corresponding file commands. Network failures return HTTP 422 with an `error` message beginning
with `Could not download the torrent:`.

**Previewing a torrent.** Send the raw `.torrent` as `application/x-bittorrent`. The usual
authentication and request header apply. With no query parameters the legacy response is
`{name, total_size, info_hash, files}`. In that response paths are arrays relative to the download
directory and `info_hash` is the hexadecimal 20-byte wire ID.

Use `POST /api/v1/torrents/preview?paged=1` for a bounded preview. The response is
`{name, single_file, info_hash, total_size, files_total, files, next_cursor}`. Every file is
`{index, path, size}`. The index is a decimal string in original metainfo order. Padding is
omitted and can leave gaps. Paths are relative to the shared torrent name. A single-file torrent
has an empty path and uses `name` as its file label. `files_total` and `total_size` count selectable
files and bytes across the whole torrent, even with a filter. The hash is the full verified digest,
with hybrids using `<v1>/<v2>` in hexadecimal.

Pass `cursor=<next_cursor>&info_hash=<info_hash>` and resend the same upload for the next page.
A null cursor in the response marks the end. Use the same hash when going back or restarting the
cursor for a new filter. A different hash returns HTTP 422 and requires a fresh first page.
The optional `filter` is a case-insensitive substring of the slash-joined
relative path, or of `name` for a single-file torrent. Filters are limited to 1024 UTF-8 bytes.
Each preview returns up to 120 file rows and 256 KiB of JSON. Legacy requests whose complete
response exceeds the projection budget return HTTP 422 with a “Paged preview required” error.
Uploads are limited to 32 MiB of metainfo per request.

**Choosing files from a magnet.** `POST /api/v1/cmd/add_magnet_for_selection` accepts
`{uri, savePath, paused}` and an optional `preallocation` override. It returns `{id}` and
starts metadata discovery with all payload work on hold. The snapshot row's
`awaiting_file_selection` flag survives reloads and engine restarts. Subscribe to
`GET /api/v1/events` for snapshots or poll `POST /api/v1/cmd/get_detail` with
`{id, general: true, parts: {}}` for `detail.has_metadata` and `detail.stats.peers`.
Once metadata is available, `POST /api/v1/cmd/get_magnet_files` with `{id, page: {}}` returns
the same paged preview. Put `cursor`, `infoHash`, and `filter` in the `page` object for subsequent
requests. The legacy `{id}` request returns a bare array of complete detail rows when it fits the
same projection budget, or HTTP 422 with a “Paged preview required” error. Page reads require an
active hold. Before verification, a paged request returns a metadata-pending error.

Send `{id, files: [["1", "skip"], ["3", "high"]], paused}` to
`POST /api/v1/cmd/confirm_file_selection` to apply the initial selection and release the hold
in one request. Unlisted files use normal priority. An empty `files` list selects all files
and can be submitted before metadata arrives. Send `{id}` to
`POST /api/v1/cmd/cancel_file_selection` to remove the held entry and preserve any existing
files in the destination. Both commands require an active hold. The JSON body limit for
`confirm_file_selection`, `magnet_selection_summary` and `set_file_priorities` is 24 MiB.

**Defaults for new adds.** `get_session_settings` reports read-only `start_paused`
and `preallocation` fields. The desktop host reports its current preferences.
The daemon reports `false` and `null`, leaving allocation to the engine default.
`set_session_settings` ignores both fields. The browser refreshes settings before
showing a new file, batch, or magnet dialog and submits the checkbox as shown.
A reopened magnet selection uses the torrent's saved pause state.

An omitted `paused` in a raw or JSON upload inherits the host default when the
server accepts the add. An explicit `false` overrides that default, and supplied
values must be booleans. Both magnet add commands require `paused`.
Raw uploads always inherit the current host allocation policy. For JSON uploads
and both magnet add commands, omitting `preallocation` or sending `null` inherits
the current host policy. The explicit values are `"sparse"`, `"full"`, and
`"none"`, which selects no preallocation. The server resolves allocation when
accepting the add, so changes made while the dialog is open apply to the new torrent.

**Adding with a file selection.** Send `Content-Type: application/json` to
`POST /api/v1/torrents` with the base64-encoded `.torrent` in `metainfo` and the
upload options in the body.

The optional `previewInfoHash` checks that the uploaded metainfo still matches the preview.
For a Skip default, send `skipDefault: {infoHash, exceptions: [["121", "high"]]}` in place of
a nonempty `filePriorities` list. For magnet confirmation, send the same `skipDefault` option
with `files: []`. The exceptions contain only wanted non-padding files. The server verifies
the hash and expands the selection against the verified metainfo on submission.

For choices that include folders, use `selectionRules: {infoHash, defaultWanted, edits}`
instead. Use an empty `filePriorities` or `files` list and omit `skipDefault`. Each edit
identifies a selectable file by its string `index`. An optional `folderDepth` identifies an
ancestor by the number of leading components in its root-relative path, with zero selecting
the whole folder of a multi-file torrent.
An edit applies to that file or all selectable files in that folder, across pages
and filters. Include `wanted`, `priority` (low, normal or high), or both. Later matching
edits win independently for each property. The server verifies the preview hash, resolves
the indices and folders from metainfo and rejects a selection with no wanted files.

To count the current selection before submitting, send the same rules as `rules` to
`POST /api/v1/torrents/preview/selection` with the base64 `metainfo`, or to
`POST /api/v1/cmd/magnet_selection_summary` with the held magnet's `id`.
The reply gives the number of wanted files in `selected` and their combined payload bytes
in `size`, excluding padding. An empty selection returns zero for both fields.
Either request accepts an optional `folder: {index, folderDepth}`, using the same index and
depth as a folder edit. The reply then includes `folder: {selected, count}` across all pages
and filters, excluding padding.
The upload preview accepts the same 32 MiB metainfo limit and combined JSON body limit
as a JSON torrent upload.

```json
{
  "metainfo": "<standard base64 .torrent>",
  "savePath": "/data/downloads",
  "paused": true,
  "filePriorities": [["1", "skip"], ["3", "high"]]
}
```

`paused`, `labels`, `preallocation` and `filePriorities` are optional. The
request limit for JSON uploads is the base64 size of 32 MiB plus 24 MiB for upload options. The `add_magnet` command body also accepts `filePriorities`.
Each pair contains a zero-based metainfo file index as a decimal string and
one of `skip`, `low`, `normal` or `high`. Later pairs for the same index win.
For magnets, explicit pairs override `so=` at the named indices. An invalid
index returns an engine error (HTTP 422) if the metainfo is already available.
For a magnet without cached metadata, the engine reports it after fetching
the file list.

**Torrent settings.** `set_torrent_limits` changes a direction when `setDownload` or
`setUpload` is true. The corresponding value uses KiB/s, and null removes that cap.
`set_seeding_goals` applies the supplied fields from `goals`. Omitted fields keep their
effective values, and a null threshold disables that threshold. Use `clear_seeding_goals`
to follow the session defaults again.

**Paths.** Every save path a client sends (`add_magnet`, upload `save_path`, `move_storage`,
`set_session_settings.download_dir` and `set_session_settings.incomplete_dir`) must be
absolute. The normalized path must match a
configured allowed directory or its canonical form before the server resolves the requested
path and checks its longest existing prefix for symlink escapes. The daemon reads
`[web] allowed_dirs` and the desktop reads `remote_access.allowed_dirs` (default:
the download folder chosen in desktop Settings; a web edit of the default folder does not move it). A rejected path returns 403. The same validation applies to Transmission
RPC save paths. The web UI never lists server directories in v1. The
folder field is a text input with a datalist of the allowed dirs and recent save paths.

**Incomplete downloads.** In web Settings under Downloads, enable a separate incomplete
download folder and choose a path inside an allowed directory. In the desktop app the
same setting is under General. With `incomplete_dir_enabled` set and
`incomplete_dir` configured, new uploads and magnets use that folder when it differs from
their requested final directory. The server authorizes both paths at add time. Changes
apply to future adds. Disabling the setting retains the folder for later use.
While a completion move is pending, the torrent row reports the current `save_path` and
the final `complete_path`. The row shows `moving` during the move and can report
`move_error` if it fails. See [Completion moves](ENGINE_API.md#completion-moves).

The `update` field contains `{version, url}` when the daemon has found a newer release.
It is `null` before a check, after a check with no usable result, when checks are
disabled, and for unauthenticated clients. The desktop Remote access server supplies
`null`.

## 4. Event stream

```
event: snapshot   data: {"snapshot": Snapshot, "status": EngineStatus}     on connect / resync
event: changes    data: {"changes": Changes, "status": EngineStatus}       once a second, only when the version moved
event: toast      data: {"message": "...", "error": true}                  removal failures, tracker rejections (same rules as desktop)
event: release-update   data: {"version": "...", "url": "..."} or null     current state on connect and on change (ntd with checks enabled)
: ping                                                                      every 15 s
```

- One task in `nt-web` ticks once a second (like the desktop `push_snapshots`), drains alerts,
  diffs against the previous snapshot and publishes into a `tokio::sync::broadcast` of
  capacity 8. A client that lags (`RecvError::Lagged`) gets a fresh `snapshot` event: bounded
  memory per client, never an unbounded queue.
- The ticker and the alert drain run only while at least one client is connected; `ntd`
  remains the only alert consumer otherwise (the Transmission RPC does not read alerts).
- At most 16 event streams per process; more → 503.
- The release notice uses the daemon's latest result independently of torrent changes.
  Browser users can open the GitHub release page in a new tab or dismiss the version
  for the life of the page. The Tauri app has no release notice.
- Cookie-authenticated streams check the session before sending any update or ping and
  close after logout, expiry or eviction. Stream traffic does not refresh the idle deadline.
- The client keeps the last snapshot, applies `changes` with `applyChanges`; if
  `base_version` does not match it closes and reconnects (gets a full snapshot).
- `applyChanges` gets golden tests: a Rust test writes `(prev, changes, next)` triples from
  `nt_api::diff` into `ui/tests/fixtures/`, and a `node --test` script checks the JS result.

## 5. Security

Threat model: `ntd` may listen on the LAN (Attila's Mac does, for Sonarr in Docker). Anyone on
the network can reach the port; a malicious web page in the user's own browser can try CSRF or
DNS rebinding.

- **Login.** The daemon shares `[rpc]` credentials. The desktop uses its own username and a
  salted password verifier. The browser login form supports logout without a Basic-auth popup.
  Both hosts use constant-time credential checks and the per-IP failure throttle
  (10 per minute → 403 for a minute).
- **Session cookie.** `nt_session=<32 random bytes, base64url>`; `HttpOnly; SameSite=Strict;
  Path=/`; `Secure` when `[web] secure_cookie = true` (set it behind a TLS proxy). Sessions
  live in a bounded in-memory map (64 entries, oldest evicted), expire after
  `[web] session_idle_days` (default 7) without use, and all die on restart. Changing the
  password in the config and restarting logs everyone out.
- **Scripts.** `/api/v1` also accepts `Authorization: Basic` (curl, Home Assistant).
- **HTTP connections.** The desktop and daemon use the same
  [listener limits](DAEMON.md#4-http-layer). With authentication enabled, the listener
  allows up to eight pre-login connections per IPv4 address or IPv6 /64. A valid session
  cookie on a page or asset request releases its pre-login slot; Basic credentials do so
  only on protected API requests, where failures count toward the login throttle.
- **CSRF.** Every non-GET API request must carry `X-NT-Request: 1` (a custom header cannot be
  sent cross-origin without a CORS preflight, and we never answer preflights), and if an
  `Origin` header is present it must match the `Host`. Plus `SameSite=Strict`.
- **DNS rebinding.** When auth is off (loopback only by the existing rule), the existing host
  guard applies to every web path, not just the RPC.
- **Headers on every response:** `Content-Security-Policy: default-src 'none'; script-src
  'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; font-src 'self';
  frame-ancestors 'none'; base-uri 'none'; form-action 'self'`, `X-Content-Type-Options:
  nosniff`, `Referrer-Policy: no-referrer`, `Cache-Control: no-store` on API replies. The UI
  therefore uses no inline scripts and no `style="…"` attributes (the few in `detail.js` and
  `sheets.js` move to classes or `element.style`, which CSP allows).
- **Input.** Command arguments deserialize into typed structs (`deny_unknown_fields`), so a
  bad body is a 400, never a panic. Magnet and `.torrent` parsing is the engine's (already
  fuzzed targets). Raw metainfo is limited to 32 MiB. Command JSON is limited to 1 MiB,
  with a 24 MiB limit for file-priority batches. Login bodies are limited to 4 KiB and must arrive within 10 seconds. Native batches accept at most 10,000
  torrent IDs per request and process each distinct ID in order of first appearance.
- **Remote metainfo.** Upload a torrent, fetch it through `fetch_torrent_url` under the
  engine's address policy, or supply a magnet URI. The API does not expose server file paths
  for listing or reading metainfo.
- **Warning in the log** at start when the bind is not loopback and `secure_cookie` is off:
  "web UI on <addr> without TLS: use it only on a trusted network or behind a TLS proxy".

Config (`ntd.toml`):

```toml
[rpc]
enabled = true              # new: false turns the Transmission RPC off (web UI only)

[web]
enabled = true              # serve the web UI and /api/v1 on the [rpc] bind
allowed_dirs = []           # empty = [download_dir]; save paths must be inside one of these
secure_cookie = false       # true behind an HTTPS reverse proxy
session_idle_days = 7

[update]
check = true                # false or NTD_UPDATE_CHECK=0 disables checks
interval_hours = 24
```

## 6. v1 feature scope

In v1 (works in both apps unless noted):

- Torrent table: the desktop columns, plus **Labels**; sort, multi-select, keyboard, context
  menu, empty state. **Filter bar** above the table: state (All, Downloading, Seeding, Paused,
  Error) + label + name search. Filtering is new for the desktop app too.
- Toolbar: Add File (web: file picker, upload), Add Magnet, Pause, Resume, Remove (with
  "delete files"), Settings. Drop `.torrent` files on the page; paste a magnet link.
- Context menu: Recheck, Reannounce, Queue (top/up/down/bottom), Sequential, Limits…,
  Seeding Goals…, Move…, Labels…, Copy Magnet Link, Save .torrent (web: download).
- Detail pane: General, Peers, Trackers, Files (priorities), as on the desktop.
- Status bar: counts, totals, rates; web: a small "disconnected, retrying" state.
- Settings (web): download dir, global speed limits, queue sizes, default seeding goals, tracker announce policy,
  appearance (System/Light/Dark, stored in `localStorage`), Log out.
- Phone layout (≤ 640 px wide), see §7.

Not in v1: creating torrents, engine settings that need a restart (port, DHT, …), a server
folder browser, RSS, streaming / "watch while downloading", multiple users, built-in TLS,
a PWA manifest.

### Desktop Remote access

The desktop backend serves the embedded UI and native API on the desktop engine. The
`remote_access` block in `settings.json` defaults to disabled, port `9092`, username `admin`,
and loopback IPv4 (`127.0.0.1`). Enabling it requires a password. The file stores a salted
password verifier and is written with mode `0600` on Unix. An empty `allowed_dirs` list uses
the download folder selected in desktop Settings. Changing the default download folder in the
web UI preserves that allowed root across restarts. With `allow_lan` enabled, it listens on
`0.0.0.0` using plain HTTP and logs a warning. Port `0` requests an OS-assigned port.

Tauri `get_remote_access` reports `enabled`, `port`, `allowLan`, `username`, `passwordSet`,
`allowedDirs`, `running`, `urls`, and `error`. The URLs show the bound port while the server is
running and include each non-loopback IPv4 address in LAN mode. Tauri `set_remote_access`
takes a flat object with `enabled`, `port`, `allowLan`, `username`, optional `password`, and
`allowedDirs`, and returns the same status. Omitted or null passwords keep the current
verifier. The empty string clears it when disabling remote access. Bind failures are reported
in `error`, and saving again can retry the bind. Changes to the bind or credentials and engine
restarts recreate the listener and its browser sessions.

The embedded browser’s session settings use the same persistence and live engine commands as
desktop Settings. Browser speed limits use kB/s and are rounded to the nearest KiB/s for the
desktop settings. Seeding time is shown in whole minutes. Saving an unchanged displayed value
preserves the native setting.

## 7. Look

It must look like the desktop app, which looks like a native utility (Transmission-like), not
like a SaaS dashboard.

- Same tokens, font stack, sizes and Lucide icons as `DESIGN.md`. Light/dark follow the system,
  overridable. Favicon: the app icon (`32x32.png`, embedded).
- In a desktop browser the page **is** the window: toolbar at the top, table, detail pane,
  status bar; no header bar with a logo, no sidebar navigation, no cards, no gradients, no
  shadows except on menus and sheets, no emoji, no illustration in the empty state.
- **Login page:** the canvas colour, a 320 px panel centred near the top: app icon 32 px,
  "nertorrent" 15 px/600, Username, Password, one accent **Log in** button; an inline error
  under the field on failure. Nothing else.
- **Phone (≤ 640 px):** the toolbar keeps Add (one button, menu: File / Magnet), Pause,
  Resume, and More. Use **More → Sort by** to choose any column or reverse the current sort
  by choosing it again. Use **More → Filter by label** to choose a label or **All labels**.
  Tap the active label beside More to clear it, even while selecting torrents or when no
  torrents match. The table becomes a list: each row 56 px, two lines (name;
  state dot + state, progress bar, ↓/↑ rates), full-width hairlines, selection by long-press,
  tap opens the detail as a full-screen page with a back button and the same tabs. Sheets
  become full-width bottom-aligned panels. Touch targets ≥ 44 px. The status bar stays.
- Screenshots (light, dark, phone) are reviewed before the UI PRs merge.

## 8. Tasks

The work is split into small pull requests, one per crate or feature (W0 to W10), landed in dependency order. The web UI is complete; see `docs/ROADMAP.md` for current work.

## 9. Phase 2 (not planned yet)

Built-in TLS, a server folder browser restricted to `allowed_dirs`, a PWA manifest,
Transmission RPC phase 2 fields, and streaming.

## 10. Deviations from the design

Differences between the design above and what shipped:

- `get_session_settings` and `set_session_settings` use flat snake_case fields: `download_dir`,
  `incomplete_dir`, `incomplete_dir_enabled`,
  `speed_limit_down`, `speed_limit_down_enabled`, `speed_limit_up`, `speed_limit_up_enabled`,
  queue sizes with `*_enabled` flags, `seed_ratio_limit`, `seed_ratio_limited`,
  `idle_seeding_limit`, `idle_seeding_limit_enabled`, `announce_to_all_tiers`,
  `announce_to_all_trackers`. Speed limits are in kB/s (1000 bytes per
  second) and the idle seeding limit is in minutes. `get_session_settings` also returns the
  read-only `allowed_dirs`, `start_paused` and `preallocation`.
- The filter bar also has a Labels filter, next to state and name search.
- Label edits on a multi-selection are deltas: only the labels the user added or removed change,
  and a label that only some of the selected torrents have is shown as "label (n of m)".
- Save .torrent is a plain download link to `GET /api/v1/torrents/<id>/torrent`.
- The event stream sends at most 4 toasts per tick, followed by one "N more notices not shown."
  toast when more were pending.


### Torrent network binding data

`get_session_settings` includes `network_interface`. Its values are `"any"`,
`{"interface":"wg0"}`, or `{"address":"10.8.0.2"}`. The desktop host persists a value
supplied to `set_session_settings` and applies it on the next engine restart. Desktop IPC
also includes the field in `engine` in `get_settings` and `set_settings`. Edits merge by
field, so saving a changed listen port preserves a binding set by the web API. For `ntd`,
edit `[engine].network_interface` and restart the daemon. The running daemon rejects a
different value submitted through `set_session_settings`.

The read-only `network_interface_supported` field in `get_session_settings` and desktop
`get_settings` reports whether the engine host supports strict device pinning. Use it to
disable or hide Interface and Address mode on Windows and explain that strict binding is
unavailable there. The engine rejects those modes on unsupported hosts.

The read-only `network_interface_editable` field in `get_session_settings` is true on
the desktop remote-access host and false on `ntd`. The latter displays the configured
selection and its live status alongside the config-file instructions.

`POST /api/v1/cmd/get_network_interfaces` with `{}` or the desktop `get_network_interfaces`
command with no arguments returns a list such as
`[{"name":"wg0","addresses":["10.8.0.2","fd00::2"]}]`. Names and addresses are sorted,
with IPv4 addresses first. Interfaces can have an empty address list. The web endpoint
uses the native API's authentication and request header rules and lists the engine host's
interfaces. Unsupported platforms return an empty list. Presence in the list does not
establish that a binding is usable.

The session snapshot, snapshot changes, and engine status publish
`network_interface_unavailable` while a configured binding is unavailable. The status
object in snapshots and events also includes `network_binding` for restricted mode.
It contains `interface` and `address` (either can be null during an outage) and reflects
the running engine even when the saved setting is pending restart. Torrent networking
resumes automatically when the binding returns. An outage produces the engine
alert `"network_interface_unavailable"`. See [Engine API](ENGINE_API.md#torrent-network-binding)
for supported platforms and DNS behavior.
