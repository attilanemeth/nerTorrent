#!/usr/bin/env bash
# Builds the Microsoft Store package (MSIX) of the desktop app.
# Usage: build-windows-store.sh VERSION OUT_DIR   (Git Bash on a windows-latest runner)
# The Store build has the in-app updater compiled out (`store` feature): the Store updates it.
# The package is not signed here; the Store signs it on ingestion. For a local test install,
# unpack it and run `Add-AppxPackage -Register AppxManifest.xml` with Developer Mode on.
# Set ALLOW_PLACEHOLDER_IDENTITY=1 to build a test package before the Partner Center identity
# is in the manifest; such a package cannot be uploaded.
set -euo pipefail

version="$1" out="$2"
target=x86_64-pc-windows-msvc arch=x64
repo_root="$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)"
if [[ ! -f "$repo_root/Cargo.toml" ]]; then
    repo_root="$(CDPATH='' cd -- "$repo_root/../.." && pwd -P)"
fi
cd -- "$repo_root"

# The Store wants a four-part numeric version whose last part is 0.
if [[ ! "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    echo "::error::Store packages need a stable X.Y.Z version, got '$version'" >&2
    exit 1
fi
template=apps/nertorrent-desktop/msix/AppxManifest.xml.in
if grep -q PARTNER_CENTER_ "$template" && [[ "${ALLOW_PLACEHOLDER_IDENTITY:-}" != 1 ]]; then
    echo "::error::$template still has placeholder Partner Center identity values" >&2
    exit 1
fi

mkdir -p -- "$out"
out="$(CDPATH='' cd -- "$out" && pwd -P)"

(
    cd apps/nertorrent-desktop
    cargo tauri build --target "$target" --no-bundle --features store -- --profile dist --locked
)

layout="$(mktemp -d)"
trap 'rm -rf -- "$layout"' EXIT
cp "target/$target/dist/nertorrent.exe" LICENSE-CDLA-Permissive-2.0 "$layout/"
cp -R apps/nertorrent-desktop/msix/Assets "$layout/Assets"
# The package version is the app version plus ".0" (the Store owns the fourth part).
# The Store rejects versions that start with 0, so 0.x packages are test builds only.
msix_version="$version.0"
if [[ "$version" == 0.* ]]; then
    echo "::warning::$version.0 starts with 0: the Store will not accept this package (test build only)"
fi
sed -e "s/@VERSION@/$msix_version/" -e "s/@ARCH@/$arch/" "$template" > "$layout/AppxManifest.xml"

sdk_bin="/c/Program Files (x86)/Windows Kits/10/bin"
makeappx="$(find "$sdk_bin" -path '*/x64/makeappx.exe' 2>/dev/null | sort -V | tail -n 1)"
[[ -n "$makeappx" ]] || { echo "::error::makeappx.exe not found under $sdk_bin" >&2; exit 1; }

package="nertorrent_${version}_${arch}.msix"
# MSYS would rewrite the /-style switches into paths.
MSYS_NO_PATHCONV=1 "$makeappx" pack /o /d "$(cygpath -w "$layout")" /p "$(cygpath -w "$out/$package")"
(cd -- "$out" && sha256sum --text "$package" > SHA256SUMS.part-store)
printf 'Built %s\n' "$package"
