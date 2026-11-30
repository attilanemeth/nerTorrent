#!/usr/bin/env bash
# Runs the macOS steps of the public release workflow on the maintainer's Mac before a tag is
# pushed: the private gate covers Linux, and macOS minutes are expensive in CI.
# Usage: scripts/release/preflight-macos.sh vX.Y.Z[-rc.N] [--quick]
#   --quick  debug build for the host architecture only (checks the steps, not the universal binary)
# Honors CARGO_TARGET_DIR. Signs ad hoc exactly like the release (no Apple certificate).
set -euo pipefail

fail() {
    printf 'preflight: %s\n' "$1" >&2
    exit 1
}

tag="${1:-}"
quick=false
[[ "${2:-}" == --quick ]] && quick=true
[[ -n "$tag" ]] || fail 'usage: preflight-macos.sh vX.Y.Z[-rc.N] [--quick]'
[[ "$(uname -s)" == Darwin ]] || fail 'run this on macOS'

repo_root="$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)"
cd -- "$repo_root"
bash scripts/release/check-version.sh "$tag"
version="${tag#v}"
prerelease=false
[[ "$tag" == *-* ]] && prerelease=true
target_dir="${CARGO_TARGET_DIR:-$repo_root/target}"

# The same Tauri config override as release.yml.
override="$(mktemp)"
work="$(mktemp -d)"
app_pid=
cleanup() {
    [[ -n "$app_pid" ]] && kill "$app_pid" 2>/dev/null || true
    rm -rf -- "$override" "$work"
}
trap cleanup EXIT
if [[ "$prerelease" == true ]]; then
    printf '{"bundle":{"createUpdaterArtifacts":false},"plugins":{"updater":{"endpoints":["%s"]}}}\n' \
        https://attilanemeth.github.io/nerTorrent/updates/beta.json > "$override"
else
    printf '{"bundle":{"createUpdaterArtifacts":false}}\n' > "$override"
fi

if $quick; then
    (cd apps/nertorrent-desktop && APPLE_SIGNING_IDENTITY=- cargo tauri build --debug \
        --bundles app,dmg --config "$override" -- --locked)
    bundle="$target_dir/debug/bundle"
else
    rustup target list --installed | grep -qx x86_64-apple-darwin \
        || fail 'run: rustup target add aarch64-apple-darwin x86_64-apple-darwin'
    (cd apps/nertorrent-desktop && APPLE_SIGNING_IDENTITY=- cargo tauri build \
        --target universal-apple-darwin --config "$override" -- --profile dist --locked)
    bundle="$target_dir/universal-apple-darwin/dist/bundle"
fi

app="$bundle/macos/nerTorrent.app"
binary="$app/Contents/MacOS/nertorrent"
[[ -x "$binary" ]] || fail "missing $binary"
lipo -info "$binary"
$quick || lipo "$binary" -verify_arch arm64 x86_64
codesign -dv "$app" 2>&1 | grep -E '^(Identifier|Format|Signature)='
codesign --verify --deep --strict "$app"

dmgs=("$bundle"/dmg/*.dmg)
[[ ${#dmgs[@]} -eq 1 && -f "${dmgs[0]}" ]] || fail "expected exactly one DMG in $bundle/dmg"
COPYFILE_DISABLE=1 tar -czf "$work/nertorrent_${version}_universal.app.tar.gz" -C "$bundle/macos" nerTorrent.app

# Like the Intel smoke job: mount the DMG, copy the app out and keep it running for 20 s.
mkdir "$work/volume"
hdiutil attach -nobrowse -readonly -mountpoint "$work/volume" "${dmgs[0]}" >/dev/null
ditto "$work/volume/nerTorrent.app" "$work/nerTorrent.app"
hdiutil detach "$work/volume" >/dev/null
if pgrep -x nertorrent >/dev/null; then
    # A second instance would hand over to the running app and exit at once.
    printf 'preflight: nerTorrent is running; skipping the launch test (quit it to include the test)\n'
else
    # A throwaway HOME keeps the test away from your settings, torrents and downloads.
    mkdir "$work/home"
    HOME="$work/home" "$work/nerTorrent.app/Contents/MacOS/nertorrent" >/dev/null 2>&1 &
    app_pid=$!
    sleep 20
    kill -0 "$app_pid" 2>/dev/null || fail 'the app exited during the 20 s launch test'
    kill "$app_pid"
    wait "$app_pid" 2>/dev/null || true
    app_pid=
fi

ls -lh "${dmgs[0]}" "$work"/*.app.tar.gz
printf 'preflight: macOS release steps passed for %s%s\n' "$tag" "$($quick && echo ' (quick)')"
