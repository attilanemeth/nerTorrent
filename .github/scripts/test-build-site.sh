#!/usr/bin/env bash
set -euo pipefail

for tool in dpkg-deb apt-ftparchive gpg gpgv xz; do
  if ! command -v "$tool" > /dev/null; then
    echo "Skipping APT site test: $tool is unavailable."
    exit 0
  fi
done

scripts=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=build-site.sh
source "$scripts/build-site.sh"
work=$(mktemp -d)
cleanup() {
  gpgconf --homedir "$work/offline" --kill gpg-agent || true
  if [[ -d $work/ci ]]; then
    gpgconf --homedir "$work/ci" --kill gpg-agent || true
  fi
  rm -rf -- "$work"
}
trap cleanup EXIT

apt_root="$work/site/apt"
mkdir -p -- "$apt_root/pool/main/"{nertorrent,ntd} "$work/deb/DEBIAN"
make_deb() {
  local pkg=$1 version=$2 arch=$3 filename=$4
  cat > "$work/deb/DEBIAN/control" <<CONTROL
Package: $pkg
Version: $version
Architecture: $arch
Maintainer: APT Test <test@example.invalid>
Description: Local test package
CONTROL
  dpkg-deb --build "$work/deb" "$apt_root/pool/main/$pkg/$filename"
}

make_deb nertorrent 1.0.0 amd64 nertorrent_1.0.0_amd64.deb
write_apt_suite "$apt_root" stable
make_deb ntd 1.1.0~rc.1-1 arm64 ntd_1.1.0-rc.1_arm64.deb
write_apt_suite "$apt_root" testing

stable="$apt_root/dists/stable"
testing="$apt_root/dists/testing"
desktop='Filename: pool/main/nertorrent/nertorrent_1.0.0_amd64.deb'
daemon='Filename: pool/main/ntd/ntd_1.1.0-rc.1_arm64.deb'
grep -Fx "$desktop" "$stable/main/binary-amd64/Packages"
grep -Fx "$desktop" "$testing/main/binary-amd64/Packages"
grep -Fx "$daemon" "$testing/main/binary-arm64/Packages"
[[ ! -s $stable/main/binary-arm64/Packages ]]
[[ $(grep -c '^Package:' "$testing/main/binary-amd64/Packages") -eq 1 ]]
[[ $(grep -c '^Package:' "$testing/main/binary-arm64/Packages") -eq 1 ]]

for suite in stable testing; do
  dir="$apt_root/dists/$suite"
  for field in 'Origin: nerTorrent' 'Label: nerTorrent' "Suite: $suite" "Codename: $suite" \
    'Architectures: amd64 arm64' 'Components: main' 'SHA256:'; do
    grep -Fx "$field" "$dir/Release"
  done
  if grep -Eq '^(MD5Sum|SHA1|SHA512):' "$dir/Release"; then
    echo 'The Release file contains digests other than SHA256.' >&2
    exit 1
  fi
  date_header=$(sed -n 's/^Date: //p' "$dir/Release")
  expires=$(sed -n 's/^Valid-Until: //p' "$dir/Release")
  seconds=$(( $(date -ud "$expires" +%s) - $(date -ud "$date_header" +%s) ))
  (( seconds >= 30*86400 - 5 && seconds <= 30*86400 + 5 ))
  (
    cd -- "$dir"
    awk '/^SHA256:$/ { hashes = 1; next } hashes && NF == 3 { print $1 "  " $3; count++ } END { if (count != 6) exit 1 }' Release |
      sha256sum --strict -c -
    for arch in "${apt_arches[@]}"; do
      index="main/binary-$arch/Packages"
      gzip -dc "$index.gz" | cmp -- "$index" -
      xz -dc "$index.xz" | cmp -- "$index" -
    done
  )
done

export GNUPGHOME="$work/offline"
mkdir -m 0700 -- "$GNUPGHOME"
export APT_GPG_PASSPHRASE=throwaway
gpg_batch=(gpg --batch --pinentry-mode loopback --passphrase "$APT_GPG_PASSPHRASE")
"${gpg_batch[@]}" --quick-generate-key 'APT Test <test@example.invalid>' ed25519 cert 1d
fingerprint=$(gpg --batch --with-colons --fingerprint --list-keys | awk -F : '$1 == "fpr" { print $10 }')
"${gpg_batch[@]}" --quick-add-key "$fingerprint" ed25519 sign 1d
APT_GPG_SUBKEY=$("${gpg_batch[@]}" --armor --export-secret-subkeys "$fingerprint")
export APT_GPG_SUBKEY GNUPGHOME="$work/ci"
bash "$scripts/sign-apt.sh" "$apt_root"
grep -Fx "$fingerprint" "$apt_root/FINGERPRINT"
for dir in "$stable" "$testing"; do
  gpgv --homedir "$GNUPGHOME" --keyring "$apt_root/nertorrent-archive-keyring.gpg" "$dir/InRelease"
  gpgv --homedir "$GNUPGHOME" --keyring "$apt_root/nertorrent-archive-keyring.gpg" "$dir/Release.gpg" "$dir/Release"
done
echo 'APT site tests passed.'
