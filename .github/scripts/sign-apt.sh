#!/usr/bin/env bash
set -euo pipefail
apt_root=$(cd -- "$1" && pwd)
: "${GNUPGHOME:?Set GNUPGHOME to a temporary directory}"
: "${APT_GPG_SUBKEY:?Set the armored signing subkey}"
: "${APT_GPG_PASSPHRASE:?Set the signing subkey passphrase}"

mkdir -m 0700 -- "$GNUPGHOME"
umask 077
printf '%s\n' "$APT_GPG_SUBKEY" > "$GNUPGHOME/subkey.asc"
printf '%s\n' "$APT_GPG_PASSPHRASE" |
  gpg --batch --pinentry-mode loopback --passphrase-fd 0 --import "$GNUPGHOME/subkey.asc"
rm -- "$GNUPGHOME/subkey.asc"
unset APT_GPG_SUBKEY

keys=$(gpg --batch --with-colons --with-subkey-fingerprint --fingerprint --list-secret-keys)
primary=$(awk -F : '$1 == "sec" { record = 1; next } record && $1 == "fpr" { print $10; record = 0 }' <<< "$keys")
signing=$(awk -F : '$1 == "ssb" { record = ($12 ~ /s/ && $15 == "+"); next } record && $1 == "fpr" { print $10; record = 0 }' <<< "$keys")
if [[ ! $primary =~ ^[A-F0-9]{40}$ || ! $signing =~ ^[A-F0-9]{40}$ ]]; then
  echo '::error::Expected one primary key and one available secret signing subkey.' >&2
  exit 1
fi

# APT and Pages need publicly readable artifacts.
umask 022
keyring="$apt_root/nertorrent-archive-keyring.gpg"
gpg --batch --export "$primary" > "$keyring"
gpg --batch --armor --export "$primary" > "$apt_root/nertorrent-archive-keyring.asc"
printf '%s\n' "$primary" > "$apt_root/FINGERPRINT"
for suite in stable testing; do
  release="$apt_root/dists/$suite/Release"
  sign=(gpg --batch --pinentry-mode loopback --passphrase-fd 0 --digest-algo SHA512 --local-user "$signing!")
  printf '%s\n' "$APT_GPG_PASSPHRASE" | "${sign[@]}" --clearsign -o "${release%/*}/InRelease" "$release"
  printf '%s\n' "$APT_GPG_PASSPHRASE" | "${sign[@]}" --detach-sign --armor -o "$release.gpg" "$release"
  gpgv --homedir "$GNUPGHOME" --keyring "$keyring" "${release%/*}/InRelease"
  gpgv --homedir "$GNUPGHOME" --keyring "$keyring" "$release.gpg" "$release"
done
