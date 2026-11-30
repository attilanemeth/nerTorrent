# Loopback interoperability

Run this on the maintainer's Mac from the repository root. The harness checks file integrity in
private, trackerless swarms on `127.0.0.1`, with one seeder and one leecher per case.

```sh
scripts/interop/setup.sh
scripts/interop/run.sh
```

The setup command checks Python 3, the libtorrent **2.1.x** binding, and **rqbit 9.1.0**. It prints
installation commands when prerequisites are missing. Set `PYTHON` to the Python executable that can
import libtorrent, and `RQBIT` to the rqbit executable if it is outside `PATH`. The standalone harness
compiles the Rust integration test with cached Cargo dependencies. If Cargo reports missing cached
dependencies, populate the cache on your Mac with `cargo test -p nt-session --test interop --no-run`.

The same matrix is available as an ignored integration test. The test requires `NT_INTEROP=1` and
returns early in CI. The standalone matrix also rejects CI.

```sh
NT_INTEROP=1 cargo test -p nt-session --test interop -- --ignored --nocapture
```

For fixture generation and hashing alone, run `scripts/interop/run.sh --dry-run`. This mode uses the
libtorrent binding to generate and parse metainfo, and needs neither rqbit, Cargo, nor any sockets.
The harness regression tests use only Python's standard library and run without network access.

```sh
python3 -B -m unittest discover -s scripts/interop
```

## Full matrix

Run the full matrix on the maintainer's Mac with the **libtorrent 2.1.3** Python binding and
**rqbit 9.1.0**. Set `PYTHON` and `RQBIT` as above when needed. The script builds the release `nt`
CLI using cached Cargo dependencies. Use `--nt /path/to/nt` (or `NT`) to reuse a build from this
checkout with `nt download --listen` support.

```sh
scripts/interop/matrix.sh --dry-run
scripts/interop/matrix.sh
scripts/interop/matrix.sh --size-mib 8 --timeout 60
```

The dry run lists the 48 planned cells and their payload sizes without building, generating
fixtures, or starting clients. The full run uses `nt create` to build six private, trackerless
torrents and verifies their hash versions and file layouts before using them. The default payloads
are 1 MiB + 103 bytes (single) and 1 MiB + 123 bytes (multi). The multi-file v1 and hybrid fixtures
include a nested payload and an empty file. The final piece has a 103-byte payload tail in single-file
torrents and a 123-byte tail in multi-file v1 torrents. In the aligned v2 layout the final file has a
103-byte tail. Hybrid multi-file metainfo includes BEP 47 padding after that tail.
The `--creator` template below also works here, with `v2` passed for v2-only torrents.

Each layout covers v1, hybrid, and v2-only over TCP and uTP with both clients, with `nt` as seeder
and as leecher. The leecher dials the seeder's `127.0.0.1` endpoint. The harness disables trackers,
DHT, local discovery, port mapping and encryption. In uTP cells `nt` uses `--utp prefer` with its
counterpart restricted to uTP for the connection, preventing a successful TCP fallback. rqbit 9.1.0
requires v1 piece hashes, so its eight v2-only cells are `UNSUPPORTED`. For rqbit uTP cells the
harness checks the installed CLI for the flags required by that role. Timeouts, client errors and
download mismatches count as `FAIL`.

The script rejects CI, including dry runs. A live run prints one Markdown table with elapsed wall
time per cell and returns nonzero on any `FAIL`. The 20-second default cell budget covers seeder
readiness, transfer and exact file-set and SHA-256 checks. `results.md`, each cell's logs and
download, source fixtures and their creation logs remain in the printed `nt-interop-matrix-*`
directory. Successful results require every payload file, including empty files, and no extra files.

## Matrix

Each direction runs against a **1 MiB** single-file torrent and a **64 MiB + 123 B** multi-file torrent.
The v1 multi-file fixture has three files, including nested paths. Its 256 KiB pieces cross file
boundaries and the final piece contains 123 bytes. Each case starts with a fresh download directory
and passes when the downloaded file set exactly matches the manifest and the files match their sizes
and SHA-256 hashes.

| Seeder | Leecher | What a pass exercises |
| --- | --- | --- |
| nertorrent | libtorrent | nertorrent's incoming TCP handshake and serving bytes that libtorrent accepts and verifies |
| libtorrent | nertorrent | nertorrent's outgoing TCP handshake, piece verification and writing libtorrent's payload to disk |
| nertorrent | rqbit | nertorrent serving data to rqbit's direct-peer downloader |
| rqbit | nertorrent | nertorrent downloading from rqbit's rechecked seed and writing the expected file layout |

Use `scripts/interop/run.sh --hybrid` to add the two libtorrent directions for both layouts with hybrid
metainfo, for a total of 12 cases. From Cargo, set `NT_INTEROP_HYBRID=1`. The hybrid cases exercise
nertorrent's v1 transfer path with hybrid metadata and padding. V2-only swarms and v2 wire negotiation
are outside this harness.

Use `scripts/interop/run.sh --created` to build both v1 and hybrid fixtures for both layouts
with the `nt-storage` creation driver. In each of the eight cases nertorrent seeds the source
and either libtorrent or rqbit downloads it. The harness checks the downloaded paths, sizes
and SHA-256 digests. These hybrid cases exercise the v1 transfer path with hybrid metadata.

To generate the nertorrent fixtures and validate their metadata with libtorrent without
opening sockets, run `scripts/interop/run.sh --created --dry-run`. The harness builds the
`nt-storage` example with cached Cargo dependencies. If the cache is missing dependencies, run
`cargo build -p nt-storage --example create_torrent` first.

Pass `--creator` with `--created` to use an existing executable, such as a local `nt` build with
`nt create` support. This also works with `--dry-run`.

```sh
scripts/interop/run.sh --created \
  --creator 'target/release/nt create {source} -o {output} --{version} --piece-size {piece_size} --private --no-date'
```

The command runs from the repository root. The harness splits the template using POSIX quoting,
expands placeholders within each argument and runs the command directly. `{source}` is the absolute
path to the fixture file or directory, `{output}` is the absolute path for the generated `.torrent`,
`{version}` is the requested format (`v1`, `v2` or `hybrid`), and `{piece_size}` is the fixture piece
size in bytes (262144). The created matrix requests `v1` and `hybrid`. The creator must write private,
trackerless metainfo with no DHT nodes or web seeds. The harness uses the supplied command for all
four fixtures and skips the creation example's Cargo build.

## Network settings and results

The Rust test uses the public `nt-session` API so the listener can bind specifically to loopback. The
leecher gets the seeder's ephemeral TCP port through `TorrentHandle::add_peers`, libtorrent's
`handle.connect_peer`, or rqbit's `download --initial-peers`. The rqbit seeder exposes a read-only
loopback HTTP endpoint so the harness can wait for the seed's recheck to finish.
[rqbit 9.1.0 CLI source](https://github.com/ikatson/rqbit/blob/v9.1.0/crates/rqbit/src/main.rs)

All peer traffic uses plaintext TCP. The generated torrents have no trackers, DHT nodes or web seeds, and
the seeding and downloading processes receive explicit loopback settings. Both foreign clients
disable DHT, LSD and UPnP. The libtorrent session disables NAT-PMP, uTP and PEX explicitly. rqbit
9.1.0 has no NAT-PMP client, leaves uTP opt-in, and rejects PEX for private torrents. Its peer filter
also allowlists just `127.0.0.1`. rqbit opens an idle UDP tracker socket even with trackers disabled.
The harness pins rqbit to the loopback interface so that socket is confined to loopback as well.
[libtorrent settings](https://libtorrent.org/reference-Settings.html)
[rqbit private-torrent handling](https://github.com/ikatson/rqbit/blob/v9.1.0/crates/librqbit/src/torrent_state/live/mod.rs)

The default deadline is 90 seconds per case, covering seeder readiness, transfer and download
verification. Override it with `--timeout 120` or `NT_INTEROP_TIMEOUT=120` for the Cargo invocation.
The script prints a PASS/FAIL table with elapsed wall time and exits nonzero if any case fails. It
stops child processes on exit, timeout, Ctrl-C, SIGHUP and SIGTERM. Logs, `results.md`, fixtures and
downloaded files are retained under the printed `nt-interop-*` directory in `${TMPDIR:-/tmp}` for
diagnostics.
A successful v1 run retains about 325 MiB of payloads, or about 455 MiB with hybrid enabled.
