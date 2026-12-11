#!/usr/bin/env bash
# Import the Developer ID certificate into a temporary keychain and write the notarization key to
# a private file, for sign-macos.sh. Exports SIGN_KEYCHAIN, SIGN_IDENTITY and NOTARY_KEY_PATH to
# later steps through $GITHUB_ENV. Remove both with remove-apple-signing.sh in an always() step.
#
# Environment: APPLE_DEVELOPER_ID_P12 (base64 of the .p12), APPLE_DEVELOPER_ID_P12_PASSWORD,
# APPLE_TEAM_ID, APPLE_NOTARY_KEY_P8 (contents of the .p8).
set -euo pipefail

for name in APPLE_DEVELOPER_ID_P12 APPLE_DEVELOPER_ID_P12_PASSWORD APPLE_TEAM_ID APPLE_NOTARY_KEY_P8; do
  if [[ -z ${!name:-} ]]; then
    echo "::error::Set the $name secret in the release environment"
    exit 1
  fi
done
[[ $APPLE_TEAM_ID =~ ^[A-Z0-9]{10}$ ]] || { echo "::error::APPLE_TEAM_ID is not a Team ID"; exit 1; }

secrets_dir="$RUNNER_TEMP/apple-signing"
mkdir -m 0700 -- "$secrets_dir"
keychain="$secrets_dir/signing.keychain-db"
keychain_password="$(openssl rand -hex 32)"
(
  umask 077
  printf '%s' "$APPLE_DEVELOPER_ID_P12" | base64 --decode > "$secrets_dir/developer-id.p12"
  printf '%s\n' "$APPLE_NOTARY_KEY_P8" > "$secrets_dir/notary-key.p8"
)
# Written before the keychain exists, so the cleanup step finds it even if the import fails.
printf 'SIGN_KEYCHAIN=%s\n' "$keychain" >> "$GITHUB_ENV"

security create-keychain -p "$keychain_password" "$keychain"
security set-keychain-settings -lut 21600 "$keychain"
security unlock-keychain -p "$keychain_password" "$keychain"
security import "$secrets_dir/developer-id.p12" -k "$keychain" -f pkcs12 \
  -P "$APPLE_DEVELOPER_ID_P12_PASSWORD" -T /usr/bin/codesign
rm -f -- "$secrets_dir/developer-id.p12"
security set-key-partition-list -S apple-tool:,apple:,codesign: -s -k "$keychain_password" "$keychain" > /dev/null

# codesign finds the identity's certificate chain only through the search list.
existing=()
while IFS= read -r line; do
  line="${line#"${line%%[![:space:]]*}"}"
  line="${line#\"}"
  existing+=("${line%\"}")
done < <(security list-keychains -d user)
security list-keychains -d user -s "$keychain" ${existing[@]+"${existing[@]}"}

identity="$(security find-identity -v -p codesigning "$keychain" |
  awk -v team="($APPLE_TEAM_ID)\"" '/"Developer ID Application: / && index($0, team) { print $2; exit }')"
if [[ ! $identity =~ ^[0-9A-F]{40}$ ]]; then
  echo "::error::APPLE_DEVELOPER_ID_P12 holds no Developer ID Application identity for team $APPLE_TEAM_ID"
  exit 1
fi
printf 'SIGN_IDENTITY=%s\nNOTARY_KEY_PATH=%s\n' "$identity" "$secrets_dir/notary-key.p8" >> "$GITHUB_ENV"
