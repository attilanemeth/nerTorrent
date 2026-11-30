#!/usr/bin/env bash
# Checks that a release tag matches the workspace version and that the release is documented.
# Usage: scripts/release/check-version.sh [vX.Y.Z[-rc.N]]   (default: $GITHUB_REF_NAME)
# Used by the release workflows before anything is built or published.
set -euo pipefail

fail() {
    printf 'check-version: %s\n' "$1" >&2
    exit 1
}

tag="${1:-${GITHUB_REF_NAME:-}}"
[[ -n "$tag" ]] || fail 'no tag given (argument or GITHUB_REF_NAME)'

repo_root="$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)"
cd -- "$repo_root"

semver='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-(alpha|beta|rc)\.(0|[1-9][0-9]*))?$'
[[ "$tag" =~ $semver ]] || fail "tag '$tag' is not vMAJOR.MINOR.PATCH[-alpha|beta|rc.N]"
version="${tag#v}"

# The single version source: [workspace.package] version in the root Cargo.toml.
workspace_version="$(awk '
    /^\[/ { in_pkg = ($0 == "[workspace.package]") ; next }
    in_pkg && /^version[[:space:]]*=/ { gsub(/.*=[[:space:]]*"|".*/, ""); print; exit }
' Cargo.toml)"
[[ -n "$workspace_version" ]] || fail 'no version in [workspace.package] of Cargo.toml'
[[ "$workspace_version" == "$version" ]] \
    || fail "tag $tag does not match the workspace version $workspace_version"

# Every package must inherit the workspace version, so no binary reports another one.
while IFS= read -r manifest; do
    if grep -Eq '^version[[:space:]]*=[[:space:]]*"' "$manifest"; then
        fail "$manifest sets its own version; use version.workspace = true"
    fi
done < <(find crates apps -name Cargo.toml -not -path '*/target/*')

# Tauri reads the Cargo version when tauri.conf.json has none.
if grep -q '"version"' apps/nertorrent-desktop/tauri.conf.json; then
    fail 'apps/nertorrent-desktop/tauri.conf.json must not set "version" (it follows Cargo.toml)'
fi

# Cargo.lock must already carry the new version.
if [[ "${NT_CHECK_VERSION_SKIP_CARGO:-0}" != 1 ]] && command -v cargo >/dev/null; then
    cargo metadata --locked --format-version 1 --no-deps >/dev/null \
        || fail 'Cargo.lock is out of date; run cargo update --workspace and commit it'
fi

# The release must have its own CHANGELOG section ("## [X.Y.Z]" or "## [X.Y.Z-rc.N]").
if [[ -f CHANGELOG.md ]]; then
    grep -Fq "## [$version]" CHANGELOG.md || fail "CHANGELOG.md has no '## [$version]' section"
else
    fail 'CHANGELOG.md is missing'
fi

printf 'check-version: %s ok\n' "$tag"
