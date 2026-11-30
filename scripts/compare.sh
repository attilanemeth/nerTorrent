#!/usr/bin/env bash
# Compare nt, rqbit and libtorrent as leechers against an `nt download --seed` seeder on
# loopback. Clients that are not installed are skipped. Nothing is installed.
#
# usage: scripts/compare.sh [-s single|small-files] [-m SIZE_MIB] [-n FILES] [-p PIECE_KIB]
#                           [-d WORKDIR] [-k]
#   -s  scenario: single (default; FILES files of SIZE_MIB MiB each) or small-files
#   -m  MiB per file for `single`            (default 1024)
#   -n  files: `single` default 1, `small-files` default 5000
#   -p  piece length in KiB                   (default 1024 / 256)
#   -d  work directory (default: fresh mktemp dir)
#   -k  keep the work directory
#
# Per leecher we report wall seconds, MiB/s, max RSS and user+sys CPU, all measured by
# /usr/bin/time (-l on macOS, -v on Linux) around the leecher process, so the numbers are
# comparable across clients and exclude the seeder. Download wall time is the one
# /usr/bin/time reports for the whole process (includes process start and, for nt,
# the empty-directory check; the same for every client).
set -u

scenario=single size_mib=1024 files="" piece_kib="" workdir="" keep=0
while getopts "s:m:n:p:d:k" o; do
  case $o in
    s) scenario=$OPTARG ;; m) size_mib=$OPTARG ;; n) files=$OPTARG ;;
    p) piece_kib=$OPTARG ;; d) workdir=$OPTARG ;; k) keep=1 ;;
    *) sed -n '2,20p' "$0"; exit 64 ;;
  esac
done

root=$(cd "$(dirname "$0")/.." && pwd)
nt="$root/target/release/nt"
harness="$root/target/release/nt-harness"
for b in "$nt" "$harness"; do
  [ -x "$b" ] || { echo "missing $b (cargo build --release -p nt-bench -p nt-cli)" >&2; exit 1; }
done

case $(uname -s) in
  Darwin) time_flavor=bsd; time_cmd=(/usr/bin/time -l) ;;
  *)      time_flavor=gnu; time_cmd=(/usr/bin/time -v) ;;
esac
[ -x /usr/bin/time ] || { echo "/usr/bin/time not found" >&2; exit 1; }

[ -n "$workdir" ] || workdir=$(mktemp -d "${TMPDIR:-/tmp}/nt-compare.XXXXXX")
mkdir -p "$workdir"
seed_pid=""
cleanup() {
  [ -n "$seed_pid" ] && kill "$seed_pid" 2>/dev/null
  [ "$keep" = 1 ] || rm -rf "$workdir"
}
trap cleanup EXIT

# --- data + torrent -------------------------------------------------------------------
case $scenario in
  single)
    : "${files:=1}"; : "${piece_kib:=1024}"
    "$harness" gen --out "$workdir/data" --files "$files" --size $((size_mib * 1048576)) \
      --piece-len $((piece_kib * 1024)) --name bench >/dev/null || exit 1
    total_mib=$((files * size_mib)) ;;
  small-files)
    : "${files:=5000}"; : "${piece_kib:=256}"
    "$harness" gen --out "$workdir/data" --files "$files" --small \
      --piece-len $((piece_kib * 1024)) --name bench >/dev/null || exit 1
    total_mib=$(du -sk "$workdir/data/bench" | awk '{printf "%d", $1/1024}') ;;
  *) echo "unknown scenario $scenario" >&2; exit 64 ;;
esac
torrent="$workdir/data/bench.torrent"
[ "$total_mib" -gt 0 ] || total_mib=1

# --- seeder ---------------------------------------------------------------------------
port=$((20000 + RANDOM % 20000))
"$nt" download "$torrent" -o "$workdir/data" --seed --no-trackers --port "$port" \
  >"$workdir/seeder.out" 2>"$workdir/seeder.log" &
seed_pid=$!
for _ in $(seq 1 600); do
  grep -aq "seeding" "$workdir/seeder.log" 2>/dev/null && break
  kill -0 "$seed_pid" 2>/dev/null || { echo "seeder died:" >&2; tail -5 "$workdir/seeder.log" >&2; exit 1; }
  sleep 0.2
done
grep -aq "seeding" "$workdir/seeder.log" || { echo "seeder never reached 'seeding'" >&2; exit 1; }
peer="127.0.0.1:$port"

# --- measure --------------------------------------------------------------------------
# Parse /usr/bin/time output file -> "secs rss_mib cpu_secs"
parse_time() {
  if [ "$time_flavor" = bsd ]; then
    awk '/ real / { secs=$1; user=$3; sys=$5 }
         /maximum resident set size/ { rss=$1/1048576 }
         END { printf "%.2f %.0f %.2f", secs, rss, user+sys }' "$1"
  else
    awk '/Elapsed \(wall clock\)/ { n=split($NF, a, ":"); s=0; for (i=1;i<=n;i++) s=s*60+a[i]; secs=s }
         /User time/ { user=$NF } /System time/ { sys=$NF }
         /Maximum resident set size/ { rss=$NF/1024 }
         END { printf "%.2f %.0f %.2f", secs, rss, user+sys }' "$1"
  fi
}

rows=()
skipped=()
measure() { # name, then the command to run
  local name=$1; shift
  local out="$workdir/$name.time"
  rm -rf "$workdir/dl-$name"; mkdir -p "$workdir/dl-$name"
  if "${time_cmd[@]}" -o "$out" "$@" >"$workdir/$name.out" 2>"$workdir/$name.err"; then
    read -r secs rss cpu < <(parse_time "$out")
    local mibs
    mibs=$(awk -v m="$total_mib" -v s="$secs" 'BEGIN { if (s > 0) printf "%.0f", m / s; else print "n/a" }')
    local ok=""
    diff -rq "$workdir/data/bench" "$workdir/dl-$name/bench" >/dev/null 2>&1 || ok=" (DATA MISMATCH)"
    rows+=("| $name$ok | $secs | $mibs | $rss | $cpu |")
  else
    rows+=("| $name | FAILED (see $workdir/$name.err) | | | |")
    keep=1
  fi
}

# nt leecher
measure nt "$nt" download "$torrent" -o "$workdir/dl-nt" --no-trackers --peer "$peer" --port 0

# rqbit: flags differ between versions, so probe `--help` for what we need.
if command -v rqbit >/dev/null 2>&1; then
  help=$(rqbit download --help 2>&1)
  args=(download -o "$workdir/dl-rqbit")
  grep -q -- '--initial-peers' <<<"$help" && args+=(--initial-peers "$peer")
  grep -q -- '--disable-dht' <<<"$help" && args+=(--disable-dht)
  grep -q -- '--exit-on-finish' <<<"$help" && args+=(--exit-on-finish)
  if grep -q -- '--initial-peers' <<<"$help"; then
    measure rqbit rqbit "${args[@]}" "$torrent"
  else
    skipped+=("rqbit: no --initial-peers in 'rqbit download --help'; cannot point it at the seeder")
  fi
else
  skipped+=("rqbit: not installed")
fi

# libtorrent via python
if command -v python3 >/dev/null 2>&1 && python3 -c 'import libtorrent' 2>/dev/null; then
  measure libtorrent python3 "$root/scripts/lt_download.py" "$torrent" "$workdir/dl-libtorrent" "$peer"
else
  skipped+=("libtorrent: python3 module 'libtorrent' not importable")
fi

# --- report ---------------------------------------------------------------------------
echo
echo "scenario: $scenario, $total_mib MiB, seeder: nt (127.0.0.1:$port), host: $(uname -sm)"
echo
echo "| client | seconds | MiB/s | max RSS (MiB) | user+sys CPU (s) |"
echo "|---|---:|---:|---:|---:|"
printf '%s\n' "${rows[@]}"
for s in "${skipped[@]+"${skipped[@]}"}"; do echo; echo "skipped - $s"; done
