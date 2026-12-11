#!/usr/bin/env bash
# Sign, notarize and staple the macOS release: the app bundle, the DMG built by Tauri, and the
# updater archive made from the stapled app.
#
#   sign-macos.sh <unsigned-app.tar.gz> <unsigned.dmg> <version> <out-dir>
#
# Environment:
#   SIGN_IDENTITY     SHA-1 hash or full name of the "Developer ID Application" identity
#   SIGN_KEYCHAIN     keychain holding it (optional; default search list)
#   APPLE_TEAM_ID     the Team ID the signature must carry
#   NOTARY_KEY_PATH   App Store Connect API key (.p8)
#   NOTARY_KEY_ID     its Key ID
#   NOTARY_ISSUER_ID  its Issuer ID
#
# Uses only Apple's own tools (codesign, notarytool, stapler, hdiutil, ditto), so it runs the
# same in the release job and on a maintainer's Mac.
set -euo pipefail
export LC_ALL=C

app_archive=$1
dmg_in=$2
version=$3
out=$4

: "${SIGN_IDENTITY:?Set SIGN_IDENTITY to the Developer ID Application identity}"
: "${APPLE_TEAM_ID:?Set APPLE_TEAM_ID}"
: "${NOTARY_KEY_PATH:?Set NOTARY_KEY_PATH to the App Store Connect API key (.p8)}"
: "${NOTARY_KEY_ID:?Set NOTARY_KEY_ID}"
: "${NOTARY_ISSUER_ID:?Set NOTARY_ISSUER_ID}"
[[ $APPLE_TEAM_ID =~ ^[A-Z0-9]{10}$ ]] || { echo "::error::APPLE_TEAM_ID is not a Team ID"; exit 1; }

app_name=nerTorrent.app
dmg_name="nertorrent_${version}_universal.dmg"
archive_name="nertorrent_${version}_universal.app.tar.gz"

work="$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/nt-macsign.XXXXXX")"
mountpoint="$work/volume"
mounted=false
cleanup() {
  if [[ $mounted == true ]]; then
    hdiutil detach "$mountpoint" >/dev/null || hdiutil detach -force "$mountpoint" >/dev/null || true
  fi
  rm -rf -- "$work"
}
trap cleanup EXIT

keychain_args=()
if [[ -n ${SIGN_KEYCHAIN:-} ]]; then
  keychain_args=(--keychain "$SIGN_KEYCHAIN")
fi

# ${a[@]+"${a[@]}"}: bash 3.2 (macOS /bin/bash) treats an empty array as unset under set -u.
sign() {
  codesign --force --timestamp --sign "$SIGN_IDENTITY" ${keychain_args[@]+"${keychain_args[@]}"} "$@"
}

# The signature must come from our Developer ID, for our team, with a secure timestamp and the
# hardened runtime. Anything else would pass codesign --verify but fail notarization or Gatekeeper.
check_signature() {
  local path=$1 info
  codesign --verify --strict --verbose=2 "$path"
  info="$(codesign -dvv "$path" 2>&1)"
  grep -q "^Authority=Developer ID Application: .*($APPLE_TEAM_ID)\$" <<< "$info" ||
    { echo "::error::$path is not signed by the Developer ID of team $APPLE_TEAM_ID"; exit 1; }
  grep -q "^TeamIdentifier=$APPLE_TEAM_ID\$" <<< "$info" ||
    { echo "::error::$path has the wrong TeamIdentifier"; exit 1; }
  grep -q '^Timestamp=' <<< "$info" ||
    { echo "::error::$path has no secure timestamp"; exit 1; }
}

notarize() {
  local file=$1 result status id
  result="$(xcrun notarytool submit "$file" \
    --key "$NOTARY_KEY_PATH" --key-id "$NOTARY_KEY_ID" --issuer "$NOTARY_ISSUER_ID" \
    --wait --timeout 45m --output-format json)" || true
  printf '%s\n' "$result"
  status="$(plutil -extract status raw -o - - <<< "$result" 2>/dev/null || true)"
  id="$(plutil -extract id raw -o - - <<< "$result" 2>/dev/null || true)"
  if [[ $status != Accepted ]]; then
    if [[ -n $id ]]; then
      xcrun notarytool log "$id" \
        --key "$NOTARY_KEY_PATH" --key-id "$NOTARY_KEY_ID" --issuer "$NOTARY_ISSUER_ID" || true
    fi
    echo "::error::Notarization of $(basename -- "$file") ended with status '${status:-unknown}'"
    exit 1
  fi
}

# 1. Unpack the app built (ad-hoc signed) by the build job.
mkdir -- "$work/app"
tar -xzf "$app_archive" -C "$work/app"
app="$work/app/$app_name"
[[ -d $app && ! -L $app ]] || { echo "::error::$app_name missing from $app_archive"; exit 1; }

# Tauri bundles one executable. A new helper or framework must be signed inside-out before the
# bundle, so stop here instead of shipping it with a broken signature.
main_exec="$(plutil -extract CFBundleExecutable raw -o - "$app/Contents/Info.plist")"
unexpected="$(find "$app" -type f -perm -u+x ! -path "$app/Contents/MacOS/$main_exec" -print)"
if [[ -n $unexpected ]] || [[ -e $app/Contents/Frameworks ]]; then
  printf '::error::Unexpected nested code; sign it before the bundle:\n%s\n' "$unexpected"
  exit 1
fi

# 2. Sign the bundle with the hardened runtime, then notarize and staple it.
sign --options runtime "$app"
check_signature "$app"
grep -q '^CodeDirectory .*flags=.*(runtime)' <<< "$(codesign -dvv "$app" 2>&1)" ||
  { echo "::error::$app_name lacks the hardened runtime"; exit 1; }
ditto -c -k --sequesterRsrc --keepParent "$app" "$work/app.zip"
notarize "$work/app.zip"
xcrun stapler staple "$app"
xcrun stapler validate "$app"
spctl --assess --type execute --verbose=2 "$app"

# 3. Put the stapled app into Tauri's DMG, keeping its window layout, then sign, notarize and
#    staple the DMG itself.
hdiutil convert "$dmg_in" -format UDRW -o "$work/rw.dmg" >/dev/null
# Tauri sizes the image to fit the ad-hoc app; leave 32 MiB room for the new signature.
sectors="$(hdiutil resize -limits "$work/rw.dmg" | awk 'END { print $2 }')"
[[ $sectors =~ ^[0-9]+$ ]] || { echo "::error::Could not read the DMG size"; exit 1; }
hdiutil resize -sectors "$(( sectors + 65536 ))" "$work/rw.dmg"
mkdir -- "$mountpoint"
hdiutil attach -nobrowse -noautoopen -readwrite -mountpoint "$mountpoint" "$work/rw.dmg" >/dev/null
mounted=true
[[ -d $mountpoint/$app_name ]] || { echo "::error::$app_name missing from the DMG"; exit 1; }
rm -rf -- "${mountpoint:?}/$app_name"
ditto "$app" "$mountpoint/$app_name"
codesign --verify --strict "$mountpoint/$app_name"
xcrun stapler validate "$mountpoint/$app_name"
sync
hdiutil detach "$mountpoint" >/dev/null
mounted=false

mkdir -p -- "$out"
dmg_out="$out/$dmg_name"
rm -f -- "$dmg_out"
hdiutil convert "$work/rw.dmg" -format UDZO -imagekey zlib-level=9 -o "$dmg_out" >/dev/null
sign "$dmg_out"
check_signature "$dmg_out"
notarize "$dmg_out"
xcrun stapler staple "$dmg_out"
xcrun stapler validate "$dmg_out"
spctl --assess --type open --context context:primary-signature --verbose=2 "$dmg_out"

# 4. The updater archive holds the same stapled app.
COPYFILE_DISABLE=1 tar -czf "$out/$archive_name" -C "$work/app" "$app_name"
(cd -- "$out" && shasum -a 256 "$dmg_name" "$archive_name" > SHA256SUMS.part-macos)
