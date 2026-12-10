#!/usr/bin/env bash
# Builds the desktop AppImage and .deb for one Linux target and smoke-tests the AppImage.
# Usage: build-linux-desktop.sh TARGET ARCH VERSION IS_PRERELEASE OUT_DIR
# Used by the public release workflow and by the private export gate, so both build the same way.
# Needs the Tauri CLI, WebKitGTK build dependencies, xvfb, the Rust target, util-linux and strace.
set -euo pipefail

target="$1" arch="$2" version="$3" prerelease="$4" out="$5"
beta_endpoint=https://nertorrent.com/updates/beta.json
script_dir="$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
repo_root="$(CDPATH='' cd -- "$script_dir/../.." && pwd -P)"
if [[ ! -f "$repo_root/Cargo.toml" ]]; then
    repo_root="$(CDPATH='' cd -- "$repo_root/../.." && pwd -P)"
fi
cd -- "$repo_root"

# Reports a fatal error. The self-test sets NT_APPIMAGE_SELFTEST=1 to trigger expected failures
# without creating red `::error::` annotations in CI. Real builds leave it unset.
die() {
    if [[ "${NT_APPIMAGE_SELFTEST:-}" == 1 ]]; then
        printf 'selftest (expected failure): %s\n' "$*" >&2
    else
        printf '::error::%s\n' "$*" >&2
    fi
    exit 1
}

case "$target:$arch" in
    x86_64-unknown-linux-gnu:amd64) tools_arch=x86_64 ;;
    aarch64-unknown-linux-gnu:arm64) tools_arch=aarch64 ;;
    *) die "Unsupported AppImage target/architecture pair: $target / $arch" ;;
esac

tmp_root="$(CDPATH='' cd -- "${TMPDIR:-/tmp}" && pwd -P)"
work_dir="$(mktemp -d "$tmp_root/nertorrent-appimage.XXXXXXXX")"
trap 'rm -rf -- "$work_dir"' EXIT
chmod 0700 "$work_dir"
cache_dir="$work_dir/cache"
runtime_file="$work_dir/runtime-$tools_arch"

prepare_appimage_tools() {
    local lock="$script_dir/appimage-tools.lock" tab=$'\t'
    local header line cli_version role asset_arch url basename digest expected location mode download actual
    local seen='' selected=() count=0
    local version_re='[0-9]+\.[0-9]+\.[0-9]+'
    local header_re="^tauri-cli${tab}($version_re)${tab}tauri-bundler${tab}$version_re$"
    local row_re="^([a-z]+)${tab}(x86_64|aarch64)${tab}(https://[^/[:space:]]+/[^[:space:]]+)${tab}([^[:space:]]+)${tab}([^[:space:]]*)$"

    [[ -r "$lock" ]] || die "Cannot read AppImage tool lockfile: $lock"
    {
        IFS= read -r header && [[ "$header" =~ $header_re ]] || die "Invalid AppImage tool lockfile header"
        expected="tauri-cli ${BASH_REMATCH[1]}"
        cli_version="$(cargo tauri --version)" || die "Cannot determine installed Tauri CLI version"
        [[ "$cli_version" == "$expected" ]] || die "AppImage tools require $expected; found $cli_version"

        # Validate both architectures before the first download.
        while IFS= read -r line || [[ -n "$line" ]]; do
            [[ -z "$line" || "$line" == \#* ]] && continue
            [[ "$line" =~ $row_re ]] || die "Invalid AppImage tool lockfile row: $line"
            role=${BASH_REMATCH[1]} asset_arch=${BASH_REMATCH[2]} basename=${BASH_REMATCH[4]} digest=${BASH_REMATCH[5]}
            case "$role" in
                apprun) expected="AppRun-$asset_arch" ;;
                linuxdeploy) expected="linuxdeploy-07333c6-$asset_arch.AppImage" ;;
                plugin) expected=linuxdeploy-plugin-appimage.AppImage ;;
                runtime) expected="runtime-$asset_arch" ;;
                *) die "Unknown AppImage tool: $role ($asset_arch)" ;;
            esac
            [[ "$basename" == "$expected" ]] || die "Invalid AppImage cache basename for $role ($asset_arch)"
            [[ "$digest" =~ ^[0-9a-f]{64}$ ]] || die "Invalid or unreviewed AppImage SHA-256 for $role ($asset_arch)"
            [[ "$seen" != *" $role/$asset_arch "* ]] || die "Duplicate AppImage tool: $role ($asset_arch)"
            seen+=" $role/$asset_arch "
            count=$((count + 1))
            if [[ "$asset_arch" == "$tools_arch" ]]; then
                selected+=("$line")
            fi
        done
    } < "$lock"
    [[ "$count" == 8 ]] || die "Missing AppImage tool lockfile entries for x86_64 or aarch64"

    mkdir -p -- "$cache_dir/tauri"
    for line in "${selected[@]}"; do
        IFS="$tab" read -r role asset_arch url basename digest <<< "$line"
        location="$cache_dir/tauri/$basename"
        mode=0755
        if [[ "$role" == runtime ]]; then
            location="$runtime_file"
            mode=0600
        fi
        download="$(mktemp "$work_dir/.download.XXXXXXXX")"
        curl --disable --fail --silent --show-error --location --proto '=https' --proto-redir '=https' \
            --output "$download" -- "$url" || die "Cannot download AppImage tool: $role ($asset_arch)"
        actual="$(sha256sum < "$download")"
        [[ "${actual%% *}" == "$digest" ]] || die "AppImage SHA-256 mismatch for $role ($asset_arch)"
        # Tauri patches linuxdeploy in place, so this verified copy lives only in this build's cache.
        chmod "$mode" "$download"
        mv -- "$download" "$location"
    done
}

run_offline_package() {
    local trace="$work_dir/packaging.trace" package_status=0 scan_status=0
    CARGO_NET_OFFLINE=true XDG_CACHE_HOME="$cache_dir" LDAI_RUNTIME_FILE="$runtime_file" \
        APPIMAGE_EXTRACT_AND_RUN=1 LC_ALL=C \
        unshare --map-current-user --net -- strace -f -q -s 0 \
            -e trace=connect,sendto,sendmsg,sendmmsg -o "$trace" -- "$@" || package_status=$?
    # Even a failed syscall matters because Tauri can swallow a download error and keep going.
    [[ -s "$trace" ]] || die "AppImage packaging did not produce a syscall trace (status $package_status)"
    grep -E '\{sa_family=AF_INET6?[,}]' "$trace" >/dev/null || scan_status=$?
    case "$scan_status" in
        0) die "AppImage packaging attempted an IPv4 or IPv6 connection or datagram" ;;
        1) ;;
        *) die "Cannot check AppImage packaging syscall trace" ;;
    esac
    [[ "$package_status" == 0 ]] || die "Offline AppImage packaging failed (status $package_status)"
}

override="$work_dir/tauri.json"
# Build jobs have no signing key: the signing job creates the updater signatures.
if [[ "$prerelease" == true ]]; then
    printf '{"bundle":{"createUpdaterArtifacts":false,"useLocalToolsDir":false},"plugins":{"updater":{"endpoints":["%s"]}}}\n' \
        "$beta_endpoint" > "$override"
else
    printf '{"bundle":{"createUpdaterArtifacts":false,"useLocalToolsDir":false}}\n' > "$override"
fi
(
    cd apps/nertorrent-desktop
    prepare_appimage_tools
    cargo fetch --locked --target "$target"
    run_offline_package cargo tauri build --target "$target" --bundles appimage,deb \
        --config "$override" -- --profile dist --locked
)

bin_dir="target/$target/dist"
glibc="$(objdump -T "$bin_dir/nertorrent" | grep -oE 'GLIBC_[0-9]+(\.[0-9]+)+' | sort -V | tail -1)"
printf 'nertorrent requires up to %s\n' "$glibc"
if dpkg --compare-versions "${glibc#GLIBC_}" gt 2.35; then
    die "nertorrent requires a newer GLIBC than 2.35"
fi

mkdir -p -- "$out"
appimage="nertorrent_${version}_$arch.AppImage"
deb="nertorrent_${version}_$arch.deb"
cp "$bin_dir"/bundle/appimage/*.AppImage "$out/$appimage"
cp "$bin_dir"/bundle/deb/*.deb "$out/$deb"
deb_version="$(dpkg-deb -f "$out/$deb" Version)"
deb_package="$(dpkg-deb -f "$out/$deb" Package)"
printf 'Desktop deb: %s %s\n' "$deb_package" "$deb_version"
[[ "$deb_package" == nertorrent ]] || die "desktop deb is named $deb_package"
# The APT publication drops prerelease desktop debs that would sort after the final release.
if [[ "$prerelease" == true ]] && ! dpkg --compare-versions "$deb_version" lt "${version%%-*}"; then
    echo "::warning::Desktop deb version $deb_version does not sort before ${version%%-*}"
fi

status=0
(cd -- "$out" && WEBKIT_DISABLE_DMABUF_RENDERER=1 xvfb-run -a \
    timeout --kill-after=5s 20s "./$appimage") || status=$?
if [[ "$status" != 124 ]]; then
    die "AppImage smoke test expected timeout (124), got $status"
fi
(cd -- "$out" && sha256sum "$appimage" "$deb" > "SHA256SUMS.part-linux-desktop-$arch")
printf 'Built %s and %s\n' "$appimage" "$deb"
