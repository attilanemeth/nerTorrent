#!/usr/bin/env bash
# Builds the Windows x64 installers and the nt CLI, and smoke-tests the app.
# Usage: build-windows.sh VERSION IS_PRERELEASE OUT_DIR   (Git Bash on a windows-latest runner)
# Used by the public release workflow and by the private export gate, so both build the same way.
# The installers are not Authenticode-signed yet: Windows SmartScreen warns on first run.
set -euo pipefail

version="$1" prerelease="$2" out="$3"
target=x86_64-pc-windows-msvc
repo_root="$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)"
if [[ ! -f "$repo_root/Cargo.toml" ]]; then
    repo_root="$(CDPATH='' cd -- "$repo_root/../.." && pwd -P)"
fi
cd -- "$repo_root"
mkdir -p -- "$out"
out="$(CDPATH='' cd -- "$out" && pwd -P)"

cargo build --locked --profile dist -p nt-cli --bin nt --target "$target"

# MSI (WiX) only accepts numeric versions, so release candidates ship the NSIS installer only.
bundles=nsis
[[ "$prerelease" == true ]] || bundles=nsis,msi
override="$(mktemp)"
trap 'rm -f -- "$override"' EXIT
# Build jobs have no signing key: the signing job signs the installers for the updater.
printf '{"bundle":{"createUpdaterArtifacts":false}}\n' > "$override"
(
    cd apps/nertorrent-desktop
    cargo tauri build --target "$target" --bundles "$bundles" --config "$override" \
        -- --profile dist --locked
)

bin_dir="target/$target/dist"
setup="nertorrent_${version}_x64-setup.exe"
cp "$bin_dir"/bundle/nsis/*-setup.exe "$out/$setup"
files=("$setup")
if [[ "$bundles" == *msi* ]]; then
    msi="nertorrent_${version}_x64.msi"
    cp "$bin_dir"/bundle/msi/*.msi "$out/$msi"
    files+=("$msi")
fi
cli="nt_${version}_windows_x64.zip"
staging="$(mktemp -d)"
cp "$bin_dir/nt.exe" README.md LICENSE-APACHE LICENSE-MIT LICENSE-CDLA-Permissive-2.0 "$staging/"
(cd -- "$staging" && 7z a -tzip -bso0 -bsp0 "$out/$cli" ./*)
files+=("$cli")

# Smoke test: the app keeps running for 20 s, with throwaway profile directories.
exe="$(cygpath -w "$bin_dir/nertorrent.exe")"
profile="$(cygpath -w "$(mktemp -d)")"
powershell -NoProfile -Command "
    \$env:APPDATA = '$profile\\Roaming'; \$env:LOCALAPPDATA = '$profile\\Local'
    New-Item -ItemType Directory -Force \$env:APPDATA, \$env:LOCALAPPDATA | Out-Null
    \$p = Start-Process -PassThru -FilePath '$exe'
    Start-Sleep -Seconds 20
    if (\$p.HasExited) { Write-Output \"::error::nertorrent.exe exited during the smoke test (code \$(\$p.ExitCode))\"; exit 1 }
    Stop-Process -Id \$p.Id -Force
"

(cd -- "$out" && sha256sum --text "${files[@]}" > SHA256SUMS.part-windows)
printf 'Built %s\n' "${files[@]}"
