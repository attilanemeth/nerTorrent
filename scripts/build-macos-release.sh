#!/usr/bin/env bash
set -euo pipefail

usage() {
    printf 'Usage: %s [--cli-only | --app-only] [--arch universal|arm64]\n' "${0##*/}"
    printf 'Build the macOS CLI and desktop app with the dist profile.\n'
    printf '  --arch universal  Apple Silicon and Intel in one binary (default)\n'
    printf '  --arch arm64      Apple Silicon only\n'
    printf 'Set APPLE_SIGNING_IDENTITY to sign the app (\x27-\x27 for an ad-hoc signature);\n'
    printf 'without it the app is left unsigned.\n'
}

fail() {
    printf 'Error: %s\n' "$1" >&2
    exit 1
}

mode=all
arch=universal
while (( $# > 0 )); do
    case "$1" in
        -h|--help) usage; exit 0 ;;
        --cli-only|--app-only)
            [[ "$mode" == all ]] || { usage >&2; exit 2; }
            mode="$1" ;;
        --arch)
            (( $# > 1 )) || { usage >&2; exit 2; }
            arch="$2"
            shift ;;
        --arch=*) arch="${1#--arch=}" ;;
        *) usage >&2; exit 2 ;;
    esac
    shift
done
case "$arch" in
    universal) targets=(aarch64-apple-darwin x86_64-apple-darwin); app_target=universal-apple-darwin ;;
    arm64) targets=(aarch64-apple-darwin); app_target=aarch64-apple-darwin ;;
    *) usage >&2; exit 2 ;;
esac

[[ "$(uname -s)" == Darwin ]] || fail 'Run this script on macOS.'

repo_root="$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd -- "$repo_root"
# Build output follows CARGO_TARGET_DIR (e.g. an external build volume), else <repo>/target.
target_dir="${CARGO_TARGET_DIR:-$repo_root/target}"
# The CLI lands next to the build output, so nothing is written to the repo when
# CARGO_TARGET_DIR points elsewhere.
dist_dir="${CARGO_TARGET_DIR:+$CARGO_TARGET_DIR/$arch-cli}"
dist_dir="${dist_dir:-$repo_root/dist}"

if ! command -v rustup >/dev/null || ! command -v cargo >/dev/null; then
    fail 'Install Rust and Cargo with rustup (https://rustup.rs/).'
fi
if [[ "$arch" == universal ]]; then
    xcrun --sdk macosx --find lipo >/dev/null 2>&1 \
        || fail 'The macOS SDK and lipo are required. Install Xcode Command Line Tools with xcode-select --install.'
fi

installed_targets="$(rustup target list --installed)" \
    || fail 'Could not list installed targets. Check the Rust toolchain in rust-toolchain.toml.'
for target in "${targets[@]}"; do
    grep -Fxq -- "$target" <<< "$installed_targets" \
        || fail "Missing Rust target $target. Run from the workspace: rustup target add ${targets[*]}"
done

if [[ "$mode" != --cli-only ]]; then
    if ! tauri_version="$(cargo tauri --version 2>/dev/null)" \
        || [[ ! "$tauri_version" =~ ^tauri-cli\ 2\.(9|[1-9][0-9]+)\. ]]; then
        fail 'Install or update the Tauri CLI with cargo install tauri-cli --version "^2.9" --locked.'
    fi
fi

if [[ "$mode" != --app-only ]]; then
    cli_bin=nt # [[bin]].name in apps/nt-cli/Cargo.toml
    cli_slices=()
    for target in "${targets[@]}"; do
        cargo build --locked -p nt-cli --bin "$cli_bin" --profile dist \
            --target "$target" --target-dir "$target_dir"
        cli_slices+=("$target_dir/$target/dist/$cli_bin")
    done
    mkdir -p -- "$dist_dir"
    cp -- LICENSE-CDLA-Permissive-2.0 "$dist_dir/"
    if [[ "$arch" == universal ]]; then
        xcrun lipo -create "${cli_slices[@]}" -output "$dist_dir/$cli_bin"
    else
        cp -- "${cli_slices[0]}" "$dist_dir/$cli_bin"
    fi
    printf 'CLI (%s): %s\n' "$arch" "$dist_dir/$cli_bin"
fi

if [[ "$mode" != --cli-only ]]; then
    # Tauri signs with APPLE_SIGNING_IDENTITY when it is set ('-' = ad-hoc). TODO: Developer
    # ID notarization using APPLE_API_ISSUER, APPLE_API_KEY and APPLE_API_KEY_PATH.
    sign_args=()
    [[ -n "${APPLE_SIGNING_IDENTITY:-}" ]] || sign_args=(--no-sign)
    (
        cd -- "$repo_root/apps/nertorrent-desktop"
        cargo tauri build --target "$app_target" ${sign_args[@]+"${sign_args[@]}"} \
            --config '{"bundle":{"createUpdaterArtifacts":false}}' \
            -- --profile dist --locked --target-dir "$target_dir"
    )
    bundle_dir="$target_dir/$app_target/dist/bundle"
    printf 'App (%s): %s\n' "$arch" "$bundle_dir/macos/nerTorrent.app"
    printf 'DMG directory: %s\n' "$bundle_dir/dmg/"
fi
