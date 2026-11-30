#!/usr/bin/env bash
# Prepares a release: sets the workspace version and turns the CHANGELOG's Unreleased
# section into the new version's section.
# Usage: scripts/release/bump.sh X.Y.Z[-rc.N]   (then review, commit and open the PR)
set -euo pipefail

fail() {
    printf 'bump: %s\n' "$1" >&2
    exit 1
}

version="${1:-}"
semver='^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-(alpha|beta|rc)\.(0|[1-9][0-9]*))?$'
[[ "$version" =~ $semver ]] || fail 'usage: bump.sh X.Y.Z[-alpha|beta|rc.N]'

repo_root="$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)"
cd -- "$repo_root"
grep -Fq "## [$version]" CHANGELOG.md && fail "CHANGELOG.md already has a section for $version"

today="$(date -u +%Y-%m-%d)"
python3 - "$version" "$today" <<'PY'
import re
import sys
from pathlib import Path

version, today = sys.argv[1], sys.argv[2]
path = Path("CHANGELOG.md")
text = path.read_text(encoding="utf-8")
match = re.search(r"^## \[Unreleased\][^\n]*\n(.*?)(?=^## \[|\Z)", text, re.M | re.S)
if match is None:
    sys.exit("bump: CHANGELOG.md has no '## [Unreleased]' section")
body = match.group(1).strip("\n")
if not body:
    sys.exit("bump: the Unreleased section is empty; add the release notes first")
replacement = f"## [Unreleased]\n\n## [{version}] - {today}\n\n{body}\n\n"
path.write_text(text[: match.start()] + replacement + text[match.end():], encoding="utf-8")

cargo = Path("Cargo.toml")
manifest = cargo.read_text(encoding="utf-8")
updated, count = re.subn(
    r'(\[workspace\.package\][^\[]*?^version\s*=\s*")[^"]*(")',
    rf"\g<1>{version}\g<2>",
    manifest,
    count=1,
    flags=re.M | re.S,
)
if count != 1:
    sys.exit("bump: no version in [workspace.package] of Cargo.toml")
cargo.write_text(updated, encoding="utf-8")
PY

cargo update --workspace --quiet
bash scripts/release/check-version.sh "v$version"
printf 'bump: prepared %s. Review the diff, then commit it as "release: prepare v%s".\n' "$version" "$version"
