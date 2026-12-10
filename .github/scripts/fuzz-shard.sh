#!/usr/bin/env bash
# Fuzz one shard of the cargo-fuzz targets for a fixed time each.
#
# Usage: fuzz-shard.sh <shard> <shards> <seconds-per-target> <findings-dir>
#
# The log of this repository's Actions runs is public, so nothing here may say which target
# found what. libFuzzer output goes to files under <findings-dir>/.work, and every target that
# exits non-zero (crash, leak, OOM or timeout) leaves its inputs and log tail in
# <findings-dir>/<target>/. The caller encrypts that directory before anything leaves the runner.
# The script prints only totals and writes `findings=<n>` to $GITHUB_OUTPUT when it is set.
set -euo pipefail

if [[ $# -ne 4 ]]; then
    printf 'usage: %s <shard> <shards> <seconds-per-target> <findings-dir>\n' "$0" >&2
    exit 2
fi
for value in "$1" "$2" "$3"; do
    [[ "$value" =~ ^(0|[1-9][0-9]{0,8})$ ]] || { printf 'expected a number, got %q\n' "$value" >&2; exit 2; }
done
shard="$1" shards="$2" seconds="$3" findings="$4"
(( shards > 0 && shard < shards && seconds > 0 )) || { printf 'invalid shard arguments\n' >&2; exit 2; }

repo_root="$(CDPATH='' cd -- "$(dirname -- "$0")/../.." && pwd -P)"
cd -- "$repo_root/fuzz"
mkdir -p -- "$findings"
findings="$(CDPATH='' cd -- "$findings" && pwd -P)"
work="$findings/.work"
mkdir -p -- "$work"

# Not a process substitution: a failing `cargo fuzz list` must fail the job.
list="$(cargo +nightly fuzz list)"
mapfile -t all <<<"$list"
if (( ${#all[@]} == 0 )) || [[ -z "${all[0]}" ]]; then
    printf 'No fuzz targets found.\n' >&2
    exit 1
fi
targets=()
for i in "${!all[@]}"; do
    if (( i % shards == shard )); then
        targets+=("${all[$i]}")
    fi
done
if (( ${#targets[@]} == 0 )); then
    printf 'Shard %d of %d has no targets.\n' "$shard" "$shards"
    exit 0
fi

# -O with -a: optimized, but keep debug assertions and overflow checks, which catch real bugs.
# A build failure is not sensitive: let it fail the job with the compiler output.
for target in "${targets[@]}"; do
    cargo +nightly fuzz build -O -a "$target"
done

found=0
report() {
    if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
        printf 'findings=%d\n' "$found" >>"$GITHUB_OUTPUT"
    fi
}
# Reported up front and after each finding, so a shard cut off by its timeout still hands over
# what it found (the last value wins).
report
for target in "${targets[@]}"; do
    corpus=("corpus/$target")
    mkdir -p -- "corpus/$target"
    if [[ -d "seeds/$target" ]]; then
        corpus+=("seeds/$target")
    fi
    rm -rf -- "artifacts/$target"
    log="$work/$target.log"
    if cargo +nightly fuzz run -O -a "$target" "${corpus[@]}" -- \
        -max_total_time="$seconds" -timeout=30 -rss_limit_mb=2560 -print_final_stats=1 \
        >"$log" 2>&1; then
        continue
    fi
    found=$((found + 1))
    # Errors here would name the target in the public log, so they are silenced.
    {
        dest="$findings/$target"
        mkdir -p -- "$dest"
        if [[ -d "artifacts/$target" ]]; then
            cp -R -- "artifacts/$target/." "$dest/"
        fi
        tail -n 400 -- "$log" >"$dest/fuzz.log"
    } 2>/dev/null || true
    report
done

printf 'Fuzzed %d targets for %d s each.\n' "${#targets[@]}" "$seconds"
