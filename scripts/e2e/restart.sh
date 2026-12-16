#!/usr/bin/env bash
# (Re)start the ntd under test from $E2E_WORK/test.toml and wait until it answers.
R=${E2E_WORK:?}; BIN=${NT_BIN:?}
pkill -f "ntd --config $R/test.toml" || true
for i in $(seq 100); do pgrep -f "ntd --config $R/test.toml" >/dev/null || break; sleep 0.2; done
nohup "$BIN/ntd" --config "$R/test.toml" >> "$R/test.log" 2>&1 &
for i in $(seq 100); do curl -s -o /dev/null http://127.0.0.1:9091/login && exit 0; sleep 0.2; done
echo "ntd under test did not start, see $R/test.log" >&2; exit 1
