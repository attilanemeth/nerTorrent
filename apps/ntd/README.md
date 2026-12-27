# ntd

Headless nertorrent daemon with an embedded web service and a Transmission-compatible
RPC for Sonarr, Radarr and Transmission remote apps. See [the daemon design](../../docs/DAEMON.md).

The daemon serves the Transmission session, torrent and queue methods described in the
design. Torrent adds accept base64 metainfo, magnet links and HTTP(S) links to `.torrent`
files. `free-space` and `download-dir-free-space` report the space available to the daemon.

## Run

```sh
cargo run -p ntd -- --print-default-config > ntd.toml   # commented template
cargo run -p ntd -- --config ntd.toml
```

Without `--config` it reads `$XDG_CONFIG_HOME/ntd/ntd.toml` (Linux), `~/Library/Application
Support/ntd/ntd.toml` (macOS) or `%APPDATA%\ntd\ntd.toml` (Windows); a missing default file
means the defaults. Stop it with Ctrl-C or SIGTERM: in-flight requests finish (2 s), then the
engine writes its resume data.

Log level: `--log-level info` (also `RUST_LOG`).

## Debian / Ubuntu package

Install `ntd` from the nerTorrent APT repository (amd64 and arm64; setup in the
[Installation](https://github.com/attilanemeth/nerTorrent/wiki/Installation) wiki page) with
`sudo apt install ntd`, or install a downloaded `.deb` with
`sudo apt install ./ntd_<version>-1_amd64.deb`. The package installs both `ntd` and `nt`. The
service requires explicit activation. Edit `/etc/ntd/ntd.toml` if needed, then run
`sudo systemctl enable --now ntd`. The stock config listens on `127.0.0.1:9091` and stores
state in `/var/lib/ntd` and downloads in `/var/lib/ntd/downloads`. Follow service logs with
`sudo journalctl -u ntd -f`.

### Directories outside /var/lib/ntd

These systemd instructions apply only to the packaged Linux service. `ntd` also runs
on macOS and Windows, where systemd settings do not apply.

The packaged systemd service makes the filesystem read-only with `ProtectSystem=strict`
and `ProtectHome=read-only`, except for `/var/lib/ntd`. Every additional download,
incomplete, or watch directory that the daemon writes to needs both filesystem permissions
and a `ReadWritePaths` entry. `web.allowed_dirs` controls API access; it does not grant
write access through the systemd sandbox.

1. Give `ntd` write access through the directory's group. If `/srv/media/downloads` is
   shared through the `media` group, run `sudo usermod -aG media ntd`. Ensure that `media`
   can traverse the parent directories and write to the download directory.
2. Run `sudo systemctl edit ntd` and add the drop-in below in the editable area, above
   the line saying that edits below it will be discarded.

   ```ini
   [Service]
   ReadWritePaths=/srv/media/downloads
   ```

3. In `/etc/ntd/ntd.toml`, set `allowed_dirs = ["/var/lib/ntd/downloads", "/srv/media/downloads"]`
   under `[web]`. Apply the config, drop-in and group membership with `sudo systemctl restart ntd`.

The drop-in is saved in `/etc/systemd/system/ntd.service.d/override.conf` and survives
package upgrades and reboots. `systemctl cat ntd` shows the packaged unit and local overrides.

`ReadWritePaths` can grant access to a directory under `/home` even with
`ProtectHome=read-only`. Keep the stock protections and allow only the directories needed.

#### Symlinked directories

For symlinked paths, use the resolved download directory in the override and
`web.allowed_dirs`. For example, if `/srv/downloads` points to `/srv/media/downloads`,
check the target with:

```sh
readlink -f /srv/downloads
```

An exception for `/srv/media/downloads` also covers access through that symlink, but
does not cover sibling directories such as `/srv/media/incomplete`. Add each directory
that needs write access.

#### "Read-only file system (os error 30)"

If another program can write to a directory but `ntd` reports this error, check the
service's effective settings:

```sh
systemctl cat ntd
systemctl show ntd -p ProtectSystem -p ProtectHome -p ReadWritePaths
```

Add the failing directory to `ReadWritePaths` as shown above and restart the service.
Changing `web.allowed_dirs`, file ownership, or mode bits alone does not remove a
read-only mount restriction. A write test with `sudo -u ntd` checks the account's
permissions on the host, but does not run inside the service's mount namespace.

If the directory is already allowed, compare the host mount with the service's view
(replace the example path with the failing directory):

```sh
findmnt -T /srv/media/downloads -o TARGET,SOURCE,FSTYPE,OPTIONS
pid=$(systemctl show ntd -p MainPID --value)
sudo nsenter --target "$pid" --mount -- findmnt -T /srv/media/downloads -o TARGET,SOURCE,FSTYPE,OPTIONS
```

Run these commands while `ntd` is running. If the host filesystem itself is read-only,
`ReadWritePaths` cannot make it writable.

#### Optional: start after required mounts

If a download directory is on a separate filesystem, you can also make `ntd` wait for
its mount before starting. `RequiresMountsFor` controls mount dependencies and startup
ordering; `ReadWritePaths` controls write access inside the service's sandbox.

Configure the filesystem in `/etc/fstab` or a systemd mount unit, then run
`sudo systemctl edit ntd` and add this section alongside the existing `[Service]` override:

```ini
[Unit]
RequiresMountsFor=/srv/media/downloads
```

Use the full resolved download path so systemd includes any mounts nested below its
parents. Systemd starts the required mounts before `ntd`; if a required mount fails,
the service will not start.

Apply the changes:

```sh
sudo systemctl daemon-reload
sudo systemctl restart ntd
```

### Removal and purge

`sudo apt remove ntd` keeps the conffile and service account. `sudo apt purge ntd` removes
the conffile and the package's `ntd` account. Both keep the entire `/var/lib/ntd` tree,
including the downloads, and any extra download directories. Retained files keep their
numeric ownership. If a later installation gets a different UID or GID, restore `ntd`'s
access to those files before starting the service.

### Building from source

To build the package from the workspace root on Debian or Ubuntu with `cargo-deb` available,
run `cargo deb -p ntd`. A release build using `--no-build` requires both binaries to be
built first.

```sh
cargo build -p ntd -p nt-cli --profile dist
cargo deb -p ntd --profile dist --no-build --deb-version 0.0.1-1
```

If specifying `--target`, pass the same target to both commands. Use `--deb-version X.Y.Z~rc.N-1`
for a release candidate tagged `X.Y.Z-rc.N` and `--deb-version X.Y.Z-1` for the final release.

## Docker

The daemon and the `nt` CLI are available for amd64 and arm64 at `ghcr.io/attilanemeth/ntd`.
Use `latest` for the current stable release or an exact version tag such as `1.0.0`.
The alternative speed schedule runs in the daemon's local time, regardless of the
client's time zone. The container includes `tzdata`. Set `TZ` to an IANA zone such
as `Europe/Budapest` to use that zone's local time and daylight saving rules.

For Docker Compose, save a password in `./ntd_rpc_password.txt` and make the file readable
by UID 1000 inside the container. With file-backed Compose secrets, file ownership and
mode come from the host file.

```yaml
services:
  ntd:
    image: ghcr.io/attilanemeth/ntd:latest
    restart: unless-stopped
    environment:
      TZ: Europe/Budapest
    ports:
      - "127.0.0.1:9091:9091"
      - "6881:6881/tcp"
      - "6881:6881/udp"
    volumes:
      - config:/config
      - downloads:/downloads
    secrets:
      - ntd_rpc_password

secrets:
  ntd_rpc_password:
    file: ./ntd_rpc_password.txt

volumes:
  config:
  downloads:
```

Run `docker compose up -d` and open `http://127.0.0.1:9091/`. The generated configuration
uses an empty username and reads the mounted password. It listens on `0.0.0.0:9091`
inside the container, saves state in `/config/state` and puts new downloads in `/downloads`.
Port 6881 serves incoming BitTorrent peers over TCP and UDP. Match the container-side
port mappings to `rpc.bind` and `engine.listen_port` if you change them. Host bind mounts
for configuration or downloads must be writable by UID and GID 1000.

`NTD_RPC_PASSWORD` is an alternative to a mounted secret. It writes
`/config/.rpc_password` with permissions `0600` and the generated TOML uses that path.
An existing `/config/ntd.toml` is used as supplied. To use the environment password with
an existing config, set `rpc.password_file` to `/config/.rpc_password` and leave
`rpc.password` empty. Set `NTD_UPDATE_CHECK=0` in the container environment to disable
release notifications.

- The `ca-certificates` package is optional, also in slim images. If the system trust store
  is unavailable, `ntd` logs a warning and verifies HTTPS trackers and web seeds with the
  bundled Mozilla roots. Install your private CA in the system store for trackers or web
  seeds that use it.
- Docker's default bridge network is IPv4-only. Many public swarms are mostly reachable over
  IPv6: in a 2026-11-29 test the Ubuntu tracker returned 1 IPv4 peer and 24 IPv6 peers, and
  the download stalled on the default network. Give the container IPv6, for example
  `docker network create --ipv6 --subnet fd42:7171:7171::/64 ntd-net` and
  `docker run --network ntd-net ...` (Docker NATs the ULA subnet), or use `--network host`
  on a host with IPv6.
- Thread counts and the store buffer follow the container's cgroup v2 CPU and memory limits
  (`--cpus`, `--memory`); the chosen values are logged at start (`machine-scaled defaults`).

## Config

```toml
state_dir = "~/.local/share/ntd"   # never the desktop app's directory
download_dir = "~/Downloads"

[rpc]
enabled = true
bind = "127.0.0.1:9091"
path = "/transmission/rpc"
username = "sonarr"
password = "change me"             # or password_file = "/run/secrets/ntd"
allow_unauthenticated = false
host_whitelist = []

[web]
enabled = true
allowed_dirs = []                  # empty uses the download_dir above
secure_cookie = false
session_idle_days = 7

[update]
check = true
interval_hours = 24                # 1 to 168 hours

[engine]                           # nt_engine::EngineSettings, all optional
listen_port = 6881
```

- A bind address that is not loopback needs a password, or `allow_unauthenticated = true`.
- Without a password only `Host` names that are IP addresses, `localhost` or in
  `host_whitelist` are served (DNS rebinding guard).
- Ten failed logins from one address block it for a minute.
- Set `rpc.enabled = false` to return HTTP 404 on all Transmission RPC paths.
- `web.allowed_dirs` restricts save paths sent through either API to absolute paths inside
  the listed directories, after resolving dot components and existing symlinks.
  An empty list uses the TOML
  `download_dir`. Include that directory in an explicit list if clients use it as their
  default. Use `["/"]` on Unix to allow paths anywhere, or list drive roots on Windows.
- Both APIs save changes to the default download directory, speed limits, queue sizes and
  seeding limits in `state_dir/ntd.json` and apply them again after every start.

## Release notifications

By default, `ntd` checks the public nertorrent GitHub releases 1–10 minutes after startup,
then every 24 hours. Stable builds look for stable releases. Pre-release builds also look
for newer pre-releases. The daemon announces a new version in the log and shows a
dismissible notice in its web UI. Installing a release is a manual step.

GitHub sees the outbound IP address and a User-Agent identifying the `ntd` version.
Set `check = false` in `[update]` or set `NTD_UPDATE_CHECK=0` to disable the requests.
The environment also accepts `false`, `no` and `off` and takes precedence over the file
when disabling the check.

## Web UI

The embedded web UI and native HTTP API (`/api/v1`) share the `[rpc]` bind and credentials.
Open `http://127.0.0.1:9091/` (or the address in `rpc.bind`) and log in with `rpc.username`
and `rpc.password`. Without a password the page opens without a login (a non-loopback bind then needs
`allow_unauthenticated = true`). Scripts can call `/api/v1` with HTTP Basic authentication and the `X-NT-Request: 1`
header on POST requests. See the [web API design](../../docs/WEBUI.md#3-http-api-apiv1).

Setup:

1. Set a password in `[rpc]` (or `password_file`) if the UI must be reachable from another machine,
   and set `rpc.bind` to a LAN address or `0.0.0.0:9091`.
2. Put the directories clients may save to in `web.allowed_dirs` (empty uses `download_dir`).
3. Set `web.enabled = false` to turn the pages and the API off, or `rpc.enabled = false` to run
   the web UI without the Transmission RPC.

Browser sessions expire after `web.session_idle_days` days without use and on daemon restart.
There is no built-in TLS. On a non-loopback bind with `web.secure_cookie = false` the daemon
logs a warning: use the UI on a trusted network (LAN, Tailscale, WireGuard) or behind a TLS
reverse proxy.

### Reverse proxy

Terminate TLS at the proxy, set `web.secure_cookie = true`, and keep `rpc.bind` on loopback
when the proxy runs on the same machine. The proxy must pass the browser's original `Host`
(the API requires `Origin` to match it) and must not buffer `/api/v1/events`, a
Server-Sent Events stream that sends a `: ping` line every 15 s.

Caddy (`Caddyfile`; Caddy keeps `Host` and streams responses by default):

```
nt.example.com {
    reverse_proxy 127.0.0.1:9091 {
        flush_interval -1
    }
}
```

```toml
[rpc]
bind = "127.0.0.1:9091"
password = "change me"

[web]
secure_cookie = true
```

nginx (inside the `server` block that has `listen 443 ssl`):

```
location / {
    proxy_pass http://127.0.0.1:9091;
    proxy_set_header Host $http_host;
    proxy_http_version 1.1;
    proxy_buffering off;
    proxy_read_timeout 1h;
    client_max_body_size 32m;
}
```

`proxy_buffering off` keeps the event stream live (`ntd` also sends `X-Accel-Buffering: no`).
`proxy_read_timeout` must be above the 15 s ping; the default 60 s also works, and a longer
value avoids needless reconnects. `client_max_body_size` must allow the 32 MiB upload limit
for `.torrent` files (nginx defaults to 1 MiB). `Host $http_host` keeps the port the browser
used; the default `$proxy_host` would break the `Origin` check.

### Troubleshooting

| Symptom | Cause and fix |
|---|---|
| 421 "Host not allowed." | Authentication is off and the `Host` name is not an IP address, `localhost` or in `rpc.host_whitelist`. Set a password, or add the name to `host_whitelist`. |
| 403 "Invalid request origin or header." | The `Origin` header does not equal `Host` (a proxy that rewrites `Host`, e.g. nginx `$proxy_host` or Caddy `header_up Host`), or a POST lacks `X-NT-Request: 1`. Forward the original `Host`. |
| 401 "Authentication required." | No valid session or Basic credentials. Log in again (sessions end on restart). The login page itself answers 401 for a wrong password. |
| 403 "Too many failed logins; try again in a minute." | Ten failed logins from one address in a minute block it for a minute. Behind a reverse proxy every client has the proxy's address, so failures from anyone count together (the RPC and the web UI share this throttle). |
| 403 on add, move or settings | The save path is not an absolute path inside `web.allowed_dirs`. Add the directory and restart `ntd`. |
| 503 "Too many event streams." | The daemon serves at most 16 live event streams. Close other browser tabs. |
| Connections dropped or refused while other clients work | The listener allows 64 connections in total and 16 per non-loopback IP (IPv6 grouped by /64; loopback is exempt). Behind a reverse proxy on another host every client shares the proxy's IP, so many simultaneous users, tabs or event streams can reach the 16-connection cap. Run the proxy on the same host as `ntd` (loopback is exempt), or reduce the number of concurrent clients. |
| Login works but the cookie is dropped | `secure_cookie = true` over plain HTTP. Use HTTPS, or set it to `false`. |
| "Disconnected, retrying…" in the status bar behind a proxy | The proxy buffers or times out the stream. See the proxy settings above. |

## Sonarr / Radarr

Settings, Download Clients, add **Transmission**:

| Field | Value |
|---|---|
| Host | the machine running `ntd` |
| Port | `9091` |
| Use SSL | off (put a TLS proxy in front if you need it) |
| URL Base | `/transmission/` |
| Username / Password | as in `[rpc]` (empty when authentication is off) |

The "Test" button calls `session-get` and `session-stats`. Sonarr can add and track
downloads, set seeding limits and labels, and remove imported torrents. When just one
torrent seeding threshold is customized, the engine captures the other threshold's
session value at that moment. Idle limits are measured as total time spent seeding.
Configured per-torrent speeds that are currently disabled are kept in memory for the
current daemon run.
