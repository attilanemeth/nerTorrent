#!/usr/bin/env bash
# Web UI end-to-end run: builds nothing, starts a closed loopback swarm (tracker + seeder ntd) and
# the ntd under test, then drives the shared ui/ with Playwright. See README.md.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
export NT_BIN=${NT_BIN:-$ROOT/target/release}
export E2E_WORK=${E2E_WORK:-$(mktemp -d "${TMPDIR:-/tmp}/nt-e2e.XXXXXX")}
export E2E_SHOTS=${E2E_SHOTS:-$E2E_WORK/shots}
R=$E2E_WORK
for b in ntd nt; do [ -x "$NT_BIN/$b" ] || { echo "missing $NT_BIN/$b (cargo build --release -p ntd -p nt-cli)" >&2; exit 2; }; done
[ -z "$(ls -A "$R" 2>/dev/null | grep -v '^shots$')" ] || { echo "E2E_WORK $R must be new or empty" >&2; exit 2; }

PIDS=()
cleanup() { for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }
trap cleanup EXIT

mkdir -p "$R"/{data,torrents,seed-state,test-state,downloads/movies,shots}
echo "e2e: work dir $R"
(
  cd "$R/data"
  mkdir -p "Ubuntu Test ISO Pack/extras" "Music Album FLAC"
  head -c 64M /dev/urandom > "Ubuntu Test ISO Pack/disk.iso"
  head -c 3M /dev/urandom > "Ubuntu Test ISO Pack/extras/readme.txt"
  head -c 1M /dev/urandom > "Ubuntu Test ISO Pack/extras/checksums.sha256"
  head -c 48M /dev/urandom > "Big Buck Sample (1080p).mkv"
  head -c 24M /dev/urandom > "Open Movie Trailer.mp4"
  head -c 200M /dev/urandom > "Large Dataset Archive.tar"
  for i in 01 02 03 04 05; do head -c 4M /dev/urandom > "Music Album FLAC/$i - Track.flac"; done
  for n in *; do
    "$NT_BIN/nt" create "$n" --tracker http://127.0.0.1:6969/announce -o "$R/torrents/$n.torrent" >/dev/null
  done
)

# Loopback only: no DHT, LSD, PEX, port mapping or update checks.
engine='enable_portmap = false
enable_dht = false
enable_lsd = false
enable_pex = false'
cat > "$R/seed.toml" <<T
state_dir = "$R/seed-state"
download_dir = "$R/data"
[rpc]
bind = "127.0.0.1:9191"
username = "admin"
password = "seedpw"
[web]
allowed_dirs = ["$R/data"]
[update]
check = false
[engine]
listen_port = 51001
$engine
T
cat > "$R/test.toml" <<T
state_dir = "$R/test-state"
download_dir = "$R/downloads"
[rpc]
bind = "127.0.0.1:9091"
username = "admin"
password = "testpw"
[web]
allowed_dirs = ["$R/downloads"]
[update]
check = false
[engine]
listen_port = 51002
metainfo_url_allow_local = true
$engine
T

python3 -I "$HERE/tracker.py" 6969 > "$R/tracker.log" 2>&1 & PIDS+=($!)
python3 -I -m http.server 8000 --bind 127.0.0.1 --directory "$R/torrents" > "$R/http.log" 2>&1 & PIDS+=($!)
"$NT_BIN/ntd" --config "$R/seed.toml" > "$R/seed.log" 2>&1 & PIDS+=($!)
for i in $(seq 50); do curl -s -o /dev/null http://127.0.0.1:9191/login && break; sleep 0.2; done

# The tests restart the ntd under test themselves (restart.sh), so it is not in PIDS.
"$HERE/restart.sh"
trap 'cleanup; pkill -f "ntd --config $R/test.toml" || true' EXIT

node "$HERE/seed.mjs"
cd "$HERE"
# One ntd is shared, so the files run one after another, in this order.
status=0
for f in core columns settings layout; do
  node --test --test-reporter=spec "$f.e2e.mjs" || status=1
done
echo "e2e: screenshots in $E2E_SHOTS"
exit $status
