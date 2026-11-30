# Same-machine BitTorrent comparison

Measures the single-torrent client comparison in [M2](../../docs/ROADMAP.md) on one machine.
The matrix includes a supplied release build of `nt`, the libtorrent **2.1.3** Python binding,
**rqbit 9.1.0**, and `qbittorrent-nox` when it is on `PATH`. Each trial uses one torrent and writes
into a fresh directory on the filesystem selected by `--out`. Live loopback runs support macOS
and Linux with GNU time. Both live modes refuse detected CI, cloud and sandbox environments.

## Set up the clients

Run from the repository root on the test machine. Use Python 3.10+ with the pinned libtorrent
binding. The release provides macOS wheels for CPython 3.9–3.13 on macOS 15 and newer.
[libtorrent 2.1.3 packages](https://pypi.org/project/libtorrent/2.1.3/)

```sh
cargo build --locked --release -p nt-cli --bin nt
python3.13 -m venv .venv-compare
.venv-compare/bin/python -m pip install 'libtorrent==2.1.3'
export PYTHON="$PWD/.venv-compare/bin/python"
cargo install --locked rqbit --version 9.1.0
```

Set `RQBIT` to the rqbit executable if it is outside `PATH`.
[rqbit 9.1.0 CLI source](https://github.com/ikatson/rqbit/blob/v9.1.0/crates/rqbit/src/main.rs)

For qBittorrent, put **qBittorrent-nox 5.x** with WebUI support on `PATH` and check that
`qbittorrent-nox --version` works. Use your package manager where it supplies the headless build.
On macOS you can build the chosen release with CMake using `-DCMAKE_BUILD_TYPE=Release -DGUI=OFF`
and add the directory containing the resulting executable to `PATH`. For an app-bundle build,
the executable is under `qbittorrent-nox.app/Contents/MacOS/`. The upstream build instructions
list the Qt, libtorrent and other requirements for the selected release.
[qBittorrent build instructions](https://github.com/qbittorrent/qBittorrent/blob/master/INSTALL),
[qBittorrent CMake options](https://github.com/qbittorrent/qBittorrent/wiki/Compilation-with-CMake-common-information)

The harness launches the headless executable in the foreground with a fresh temporary
`--profile`, a unique `--configuration`, and `--confirm-legal-notice` for that disposable profile.
It binds the WebUI to an ephemeral port on `127.0.0.1` and provisions a random password as a
PBKDF2 hash in the profile. It authenticates with the WebUI, checks the applied preferences,
uploads the `.torrent`, polls progress, and requests graceful shutdown. The profile is removed
at the end of the trial. A missing executable produces a skip note. An installed executable
that cannot be driven through the WebUI produces a failed trial with logs.
[qBittorrent WebUI API](https://github.com/qbittorrent/qBittorrent/wiki/WebUI-API-(qBittorrent-5.0)),
[WebUI API changelog](https://github.com/qbittorrent/qBittorrent/blob/master/WebAPI_Changelog.md)

## Loopback

```sh
scripts/compare/run.sh --nt target/release/nt --out /path/on/test-disk/loopback
# Smaller smoke comparison on the test machine
scripts/compare/run.sh --nt target/release/nt --size-mib 64 --repetitions 1
```

Generates one file of **3.8 GiB** of random bytes by default, its SHA-256 manifest, and a
private v1 torrent with 256 KiB pieces. Each trial starts a fresh libtorrent seeder on IPv4
loopback, waits for it to check the source file, and passes its port to one leecher.
The free-space check includes the seed, one complete download, and 256 MiB of headroom.
Use `--size-mib` to change the payload and `--keep` to retain it. With `--keep`, the preflight
requires room for all trial copies in addition to the seed.

## Public Ubuntu swarm

```sh
scripts/compare/run.sh --nt target/release/nt --out /path/on/test-disk/ubuntu \
  --real-swarm --i-understand-this-uses-the-public-network
```

On a local Mac, both flags authorize fetching the official Desktop AMD64 torrent and
`SHA256SUMS` directly over HTTPS from `releases.ubuntu.com`. Canonical withdrew the
24.04.5 Desktop ISO and reissued it as **24.04.5.1**, so the input is
`ubuntu-24.04.5.1-desktop-amd64.iso.torrent`. If the metainfo includes web seeds, all
clients receive a copy with those entries removed after checking that the v1 info hash
matches the original. Peers and trackers can see the test machine's public IP.
The harness verifies the finished ISO against the exact Desktop entry in the official
`SHA256SUMS`. It deletes the ISO and any partial downloads after the trial unless
`--keep` was supplied. [Canonical release announcement](https://discourse.ubuntu.com/t/ubuntu-24-04-5-lts-released/87608/),
[official release index](https://releases.ubuntu.com/releases/24.04.5/)

## Client settings

Every trial uses plaintext BitTorrent over TCP, no configured rate limit, and a peer cap of 100
at the closest scope the client supports. Each client starts with fresh session state. Disk cache,
disk backend, choker, thread and buffer settings use the client's own defaults.

| Client | Loopback | Public Ubuntu |
| --- | --- | --- |
| `nt` | One-entry `download-batch` manifest with explicit peer, IPv4 `--listen 127.0.0.1:0`, `--no-trackers`, `--no-dht`. Private torrent prevents PEX. | `download --port 0` on all IPv4 interfaces, with torrent trackers, DHT and PEX available. |
| libtorrent Python | Seeder and leecher bind and send on `127.0.0.1` with an ephemeral listen port and a loopback-only IP filter. Zero session flags omit optional plugins. DHT, LSD and PEX are off. The leecher calls `connect_peer`. | Listens on all IPv4 interfaces at an ephemeral port, with torrent trackers, DHT and default plugins including PEX. LSD stays off. |
| rqbit | `--initial-peers`, IPv4 loopback and loopback interface binding (`lo0` or `lo`), loopback allowlist, TCP listener disabled. DHT, LSD and trackers are off. Private metainfo prevents PEX. | Default peer bind addresses and ephemeral port. Torrent trackers, DHT and PEX are available. DHT persistence and LSD are disabled. |
| qBittorrent-nox | Peer interface `lo0` or `lo`, peer address `127.0.0.1`. DHT, LSD and PEX are off. The WebUI injects the explicit peer through `torrents/addPeers`. | Default peer interfaces, with torrent trackers, DHT and PEX. LSD stays off. The WebUI remains on IPv4 loopback. |

- `nt` uses `--utp disabled --encryption disabled --no-portmap --no-state --max-peers 100 --json`.
  Its cap is per torrent. The CLI has no LSD discovery path. Its engine defaults include a 32 MiB
  store buffer.
- libtorrent uses disabled incoming and outgoing uTP and `pe_disabled` encryption policies in both
  directions. UPnP, NAT-PMP and the IP notifier are off. Its global cap is `connections_limit=100`.
  The interop driver disables auto-management and logs state changes and errors.
  [libtorrent settings](https://www.libtorrent.org/reference-Settings.html)
- rqbit uses plaintext and leaves experimental uTP off. `--peer-limit 100` is per torrent.
  UPnP port forwarding is disabled. Both scenarios use one-shot `download --disable-http-api
  --exit-on-finish` at info log level.
- qBittorrent uses TCP-only protocol `1` and encryption policy `2` (off), the global and per-torrent
  caps both at 100, and an ephemeral peer port. Peer UPnP/NAT-PMP and WebUI UPnP are off.
  Queueing is disabled. It uses the original layout and manual save path, with no temporary download
  path, preallocation or incomplete-file suffix. Torrent stats refresh every 100 ms. The trial
  records the bundled libtorrent version separately from the Python binding version.

## Read the results

The default is three repetitions. The harness shuffles clients within each round and waits
five seconds between trials. Set `--repetitions`, `--cooldown`, and `--random-seed` for repeatable
run order. The default stage timeout is 300 seconds for loopback and 1,800 seconds for Ubuntu.
`--timeout` sets the limit for seed readiness and for each client startup/transfer/shutdown.
The output directory must be new or empty. Omitting `--out` creates an `nt-compare-*` directory
under the system temporary directory.

- `runs.csv` contains one row per attempt, including the round, order, size, SHA-256 result,
  wall time, average MiB/s, user and system CPU, combined CPU and peak RSS in bytes.
- `summary.csv` and `results.md` show median, min and max by scenario and client, using runs
  that completed and passed SHA-256. Attempt counts include failures.
- `run.json` records the platform, settings, client paths, release binary hash and shuffle seed.
  Each trial directory contains process logs and raw timing when available.

On macOS the harness uses `/usr/bin/time -l`. Linux loopback uses GNU `/usr/bin/time -v`.
For the three one-shot clients, wall time includes startup and normal teardown. qBittorrent's
wall time ends when the WebUI first reports completion at a roughly 50 ms poll interval.
`process_wall_s` includes graceful shutdown for all clients. CPU and peak RSS cover each
leecher's process lifetime, including the Python binding process or qBittorrent WebUI as applicable.
Seeder startup, independent SHA-256 verification and cooldown are outside the metrics. Average
MiB/s is payload bytes divided by completion wall time and by 1,048,576.

Loopback measures a rechecked seeder and normal filesystem cache behavior. Public runs can
vary with swarm peers, trackers and internet conditions between trials. Use the range and
failed-attempt counts alongside the median when assessing the M2 criterion. The harness
exits nonzero on failed trials, and stops child processes and removes payloads on interruption
unless `--keep` was supplied. Logs and reports are retained.

## Offline verification

```sh
scripts/compare/run.sh --dry-run --random-seed 3248
scripts/compare/run.sh --dry-run --real-swarm --random-seed 3248
python3 -B -m unittest discover -s scripts/compare
bash -n scripts/compare/run.sh
```

Dry-run uses a 64 KiB fixture for the integrity check and synthetic timing for all four
clients. It runs without client binaries, libtorrent or sockets. Reports mark their data
as synthetic. Live runs are needed to evaluate M2.
