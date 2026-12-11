#!/usr/bin/env bash
# Shared by the resolver and the Pages build. Callers enable errexit and pipefail.
release_repo=attilanemeth/nerTorrent
release_tag_pattern='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-rc\.(0|[1-9][0-9]*))?$'

list_releases() {
  local limit=100 releases count
  while true; do
    releases=$(gh release list --repo "$release_repo" --exclude-drafts --limit "$limit" \
      --json tagName,isPrerelease,isDraft,publishedAt)
    count=$(jq length <<< "$releases")
    if (( count < limit )); then
      printf '%s\n' "$releases"
      return
    fi
    limit=$((limit * 2))
  done
}

# Sort by version so republishing an older release cannot roll a channel back.
release_tags() {
  local prerelease=$1
  jq -r --argjson prerelease "$prerelease" --arg pattern "$release_tag_pattern" '
    .[] | select(.isDraft == false and (.publishedAt // "") != "" and .isPrerelease == $prerelease)
    | .tagName | select(test($pattern) and (contains("-rc.") == $prerelease))
  ' | LC_ALL=C sort -Vr
}

asset_sha256() {
  local manifest=$1 asset=$2
  awk -v asset="$asset" '
    $2 == asset || $2 == "*" asset { count++; hash = $1 }
    END {
      if (count != 1 || length(hash) != 64 || hash !~ /^[[:xdigit:]]+$/) exit 1
      print tolower(hash)
    }
  ' "$manifest"
}

# Release assets are attested by release.yml at the tag. macos-resign.yml, run from main, replaces
# the DMG and SHA256SUMS of a release published before Developer ID signing and attests those.
verify_release_attestation() {
  local file=$1 tag=$2
  gh attestation verify "$file" --repo "$release_repo" \
    --signer-workflow "$release_repo/.github/workflows/release.yml" --source-ref "refs/tags/$tag" ||
    gh attestation verify "$file" --repo "$release_repo" \
      --signer-workflow "$release_repo/.github/workflows/macos-resign.yml" --source-ref refs/heads/main
}

download_verified_release_assets() {
  local tag=$1 destination=$2
  shift 2
  local asset hash
  local -a patterns=(--pattern SHA256SUMS)
  for asset in "$@"; do
    patterns+=(--pattern "$asset")
  done
  mkdir -p -- "$destination"
  gh release download "$tag" --repo "$release_repo" --dir "$destination" "${patterns[@]}"

  (
    cd -- "$destination"
    verify_release_attestation SHA256SUMS "$tag"
    for asset in "$@"; do
      if ! hash=$(asset_sha256 SHA256SUMS "$asset"); then
        printf '::error::Missing or invalid SHA256SUMS entry for %s in %s\n' "$asset" "$tag" >&2
        exit 1
      fi
      printf '%s  %s\n' "$hash" "$asset" | sha256sum --strict -c -
      verify_release_attestation "$asset" "$tag"
    done
  )
}
