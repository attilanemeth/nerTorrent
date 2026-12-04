#!/usr/bin/env bash
# Runs the timing-sensitive tests that are left out of the required gate.
#
# These tests measure rates or durations against the wall clock on loopback. They are correct,
# but a busy machine (a full `cargo test --workspace`, a shared CI runner) can make them miss
# their tolerance now and then, so they carry `#[ignore = "timing: ..."]` and only run here:
# by hand, or in the opt-in `timing` job of the CI workflow, where a failure is a warning.
# The logic behind them is covered by deterministic tests with a paused clock in the gate.
#
# A failure here is worth a look: run the failing test alone on an idle machine before
# treating it as noise. A real regression fails every time.
#
# To add a test: mark it `#[ignore = "timing: <why>"]` and list its target below.
set -euo pipefail

usage() {
    printf 'Usage: %s [extra cargo test args]\n' "${0##*/}"
    printf 'Run the #[ignore]d timing tests one at a time (see the comment at the top).\n'
}

case "${1:-}" in
    -h|--help) usage; exit 0 ;;
esac

# package:test-target pairs whose `timing:` tests are ignored in the gate.
targets=(
    "nt-session:rate_limits"
)

status=0
for t in "${targets[@]}"; do
    pkg="${t%%:*}"
    target="${t#*:}"
    printf '==> %s --test %s (ignored timing tests)\n' "$pkg" "$target"
    # One test at a time: each test owns a 4-worker runtime and measures wall-clock rates.
    if ! cargo test -p "$pkg" --test "$target" "$@" -- --ignored --test-threads=1; then
        status=1
    fi
done
exit "$status"
