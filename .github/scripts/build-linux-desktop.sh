#!/usr/bin/env bash
# Builds the desktop AppImage and .deb for one Linux target and smoke-tests the AppImage.
# Usage: build-linux-desktop.sh TARGET ARCH VERSION IS_PRERELEASE OUT_DIR
# Used by the public release workflow and by the private export gate, so both build the same way.
# Needs the Tauri CLI, the WebKitGTK build dependencies, xvfb and the Rust target installed.
set -euo pipefail

target="$1" arch="$2" version="$3" prerelease="$4" out="$5"
beta_endpoint=https://attilanemeth.github.io/nerTorrent/updates/beta.json
repo_root="$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)"
if [[ ! -f "$repo_root/Cargo.toml" ]]; then
    repo_root="$(CDPATH='' cd -- "$repo_root/../.." && pwd -P)"
fi
cd -- "$repo_root"

override="$(mktemp)"
trap 'rm -f -- "$override"' EXIT
# Build jobs have no signing key: the signing job creates the updater signatures.
if [[ "$prerelease" == true ]]; then
    printf '{"bundle":{"createUpdaterArtifacts":false},"plugins":{"updater":{"endpoints":["%s"]}}}\n' \
        "$beta_endpoint" > "$override"
else
    printf '{"bundle":{"createUpdaterArtifacts":false}}\n' > "$override"
fi
(
    cd apps/nertorrent-desktop
    APPIMAGE_EXTRACT_AND_RUN=1 cargo tauri build --target "$target" --bundles appimage,deb \
        --config "$override" -- --profile dist --locked
)

bin_dir="target/$target/dist"
glibc="$(objdump -T "$bin_dir/nertorrent" | grep -oE 'GLIBC_[0-9]+(\.[0-9]+)+' | sort -V | tail -1)"
printf 'nertorrent requires up to %s\n' "$glibc"
if dpkg --compare-versions "${glibc#GLIBC_}" gt 2.35; then
    echo "::error::nertorrent requires a newer GLIBC than 2.35"
    exit 1
fi

mkdir -p -- "$out"
appimage="nertorrent_${version}_$arch.AppImage"
deb="nertorrent_${version}_$arch.deb"
cp "$bin_dir"/bundle/appimage/*.AppImage "$out/$appimage"
cp "$bin_dir"/bundle/deb/*.deb "$out/$deb"
deb_version="$(dpkg-deb -f "$out/$deb" Version)"
deb_package="$(dpkg-deb -f "$out/$deb" Package)"
printf 'Desktop deb: %s %s\n' "$deb_package" "$deb_version"
[[ "$deb_package" == nertorrent ]] || { echo "::error::desktop deb is named $deb_package"; exit 1; }
# The APT publication drops prerelease desktop debs that would sort after the final release.
if [[ "$prerelease" == true ]] && ! dpkg --compare-versions "$deb_version" lt "${version%%-*}"; then
    echo "::warning::Desktop deb version $deb_version does not sort before ${version%%-*}"
fi

status=0
(cd -- "$out" && WEBKIT_DISABLE_DMABUF_RENDERER=1 xvfb-run -a \
    timeout --kill-after=5s 20s "./$appimage") || status=$?
if [[ "$status" != 124 ]]; then
    echo "::error::AppImage smoke test expected timeout (124), got $status"
    exit 1
fi
(cd -- "$out" && sha256sum "$appimage" "$deb" > "SHA256SUMS.part-linux-desktop-$arch")
printf 'Built %s and %s\n' "$appimage" "$deb"
