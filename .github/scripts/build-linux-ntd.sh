#!/usr/bin/env bash
# Builds the ntd Debian package and tarball for one Linux target.
# Usage: build-linux-ntd.sh TARGET ARCH VERSION OUT_DIR
# Used by the public release workflow and by the private export gate, so both build the same way.
# Needs cargo-deb on PATH and the Rust target installed.
set -euo pipefail

target="$1" arch="$2" version="$3" out="$4"
repo_root="$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)"
# In the private repository the script lives under release/public/.github/scripts.
if [[ ! -f "$repo_root/Cargo.toml" ]]; then
    repo_root="$(CDPATH='' cd -- "$repo_root/../.." && pwd -P)"
fi
cd -- "$repo_root"

cargo build --locked --profile dist -p ntd --bin ntd -p nt-cli --bin nt --target "$target"
bin_dir="target/$target/dist"

for binary in ntd nt; do
    glibc="$(objdump -T "$bin_dir/$binary" | grep -oE 'GLIBC_[0-9]+(\.[0-9]+)+' | sort -V | tail -1)"
    printf '%s requires up to %s\n' "$binary" "$glibc"
    if dpkg --compare-versions "${glibc#GLIBC_}" gt 2.35; then
        echo "::error::$binary requires a newer GLIBC than 2.35"
        exit 1
    fi
done

mkdir -p -- "$out"
deb="ntd_${version}_$arch.deb"
archive="ntd_${version}_linux_$arch.tar.gz"
# Debian sorts X.Y.Z~rc.N before X.Y.Z. A literal ~ in the replacement would be tilde-expanded.
tilde='~'
deb_version="${version/-/$tilde}-1"
cargo deb -p ntd --no-build --profile dist --target "$target" --deb-version "$deb_version" \
    --output "$out/$deb"
[[ "$(dpkg-deb -f "$out/$deb" Version)" == "$deb_version" ]]

files=(README.md LICENSE-APACHE LICENSE-MIT LICENSE-CDLA-Permissive-2.0
    apps/ntd/packaging/ntd.toml apps/ntd/packaging/ntd.service)
tar -czf "$out/$archive" -C "$bin_dir" ntd nt -C "$repo_root" "${files[@]}"
(cd -- "$out" && sha256sum "$deb" "$archive" > "SHA256SUMS.part-linux-ntd-$arch")
printf 'Built %s and %s (Debian version %s)\n' "$deb" "$archive" "$deb_version"
