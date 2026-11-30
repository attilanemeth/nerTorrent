#!/usr/bin/env bash
set -euo pipefail
# shellcheck source=release-assets.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/release-assets.sh"

apt_arches=(amd64 arm64)
apt_packages=(nertorrent ntd)

write_apt_suite() (
  cd -- "$1"
  local suite=$2 distribution="dists/$2"
  local arch index release valid_until
  local -a hashes=(
    -o APT::FTPArchive::MD5=false -o APT::FTPArchive::SHA1=false
    -o APT::FTPArchive::SHA256=true -o APT::FTPArchive::SHA512=false
  )
  for arch in "${apt_arches[@]}"; do
    index="$distribution/main/binary-$arch/Packages"
    mkdir -p -- "$(dirname -- "$index")"
    apt-ftparchive "${hashes[@]}" --arch "$arch" packages pool > "$index"
    gzip -n -c -- "$index" > "$index.gz"
    xz -c -- "$index" > "$index.xz"
  done

  valid_until=$(LC_ALL=C date -u -d '+30 days' -R)
  release=$(LC_ALL=C apt-ftparchive "${hashes[@]}" \
    -o APT::FTPArchive::Release::Origin=nerTorrent \
    -o APT::FTPArchive::Release::Label=nerTorrent \
    -o "APT::FTPArchive::Release::Suite=$suite" \
    -o "APT::FTPArchive::Release::Codename=$suite" \
    -o "APT::FTPArchive::Release::Architectures=${apt_arches[*]}" \
    -o APT::FTPArchive::Release::Components=main \
    release "$distribution")
  # Supply Valid-Until independently of apt-ftparchive's version, and keep only SHA256.
  printf '%s\n' "$release" | awk -v expiry="$valid_until" '
    /^Valid-Until:/ { next }
    /^[^[:space:]]/ { omit = ($0 ~ /^(MD5Sum|SHA1|SHA512):$/) }
    !omit { print }
    /^Date:/ { print "Valid-Until: " expiry; dates++ }
    /^SHA256:$/ { hashes++ }
    END { if (dates != 1 || hashes != 1) exit 1 }
  ' > "$distribution/Release"
)

install_debs() {
  local apt_root=$1 downloads=$2 tag=$3 version=${3#v}
  local pkg arch filename input deb_version
  for pkg in "${apt_packages[@]}"; do
    mkdir -p -- "$apt_root/pool/main/$pkg"
    for arch in "${apt_arches[@]}"; do
      filename="${pkg}_${version}_$arch.deb"
      input="$downloads/$tag/$filename"
      if [[ $(dpkg-deb -f "$input" Package) != "$pkg" || $(dpkg-deb -f "$input" Architecture) != "$arch" ]]; then
        printf '::error::Unexpected package name or architecture in %s\n' "$filename" >&2
        return 1
      fi
      deb_version=$(dpkg-deb -f "$input" Version)
      dpkg --validate-version "$deb_version"
      if [[ $pkg == nertorrent && $version == *-rc.* ]] &&
         ! dpkg --compare-versions "$deb_version" lt "${version%%-*}"; then
        printf '::warning::Excluding %s from testing: Debian version %s does not sort before %s\n' \
          "$filename" "$deb_version" "${version%%-*}"
        continue
      fi
      cp -- "$input" "$apt_root/pool/main/$pkg/$filename"
    done
  done
}

build_site() {
  local site=$1 downloads=$2 newest_stable beta_tag beta_asset release_json
  local tag version pkg arch stable_tags prerelease_tags
  local -a stable=() testing=() assets=()
  release_json=$(list_releases)
  stable_tags=$(release_tags false <<< "$release_json")
  prerelease_tags=$(release_tags true <<< "$release_json")
  if [[ -n $stable_tags ]]; then
    mapfile -t stable <<< "$stable_tags"
    stable=("${stable[@]:0:3}")
  fi
  newest_stable=${stable[0]:-}
  while IFS= read -r tag; do
    [[ -n $tag ]] || continue
    version=${tag#v}
    if [[ -z $newest_stable ]] || dpkg --compare-versions "${version%%-*}" gt "${newest_stable#v}"; then
      testing+=("$tag")
      if (( ${#testing[@]} == 2 )); then
        break
      fi
    fi
  done <<< "$prerelease_tags"
  beta_tag=${testing[0]:-$newest_stable}
  if [[ -z $beta_tag ]]; then
    echo '::error::Publish a release before building the site.' >&2
    return 1
  fi
  beta_asset=latest.json
  if [[ $beta_tag != "$newest_stable" ]]; then
    beta_asset=beta.json
  fi

  mkdir -- "$site" "$downloads"
  mkdir -p -- "$site/apt/pool" "$site/updates"
  for tag in "${stable[@]}" "${testing[@]}"; do
    version=${tag#v}
    assets=()
    for pkg in "${apt_packages[@]}"; do
      for arch in "${apt_arches[@]}"; do
        assets+=("${pkg}_${version}_$arch.deb")
      done
    done
    if [[ $tag == "$beta_tag" ]]; then
      assets+=("$beta_asset")
    fi
    download_verified_release_assets "$tag" "$downloads/$tag" "${assets[@]}"
  done

  for tag in "${stable[@]}"; do
    install_debs "$site/apt" "$downloads" "$tag"
  done
  write_apt_suite "$site/apt" stable
  for tag in "${testing[@]}"; do
    install_debs "$site/apt" "$downloads" "$tag"
  done
  write_apt_suite "$site/apt" testing
  cp -- "$downloads/$beta_tag/$beta_asset" "$site/updates/beta.json"
  cat > "$site/index.html" <<'HTML'
<!doctype html>
<html lang="en">
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>nerTorrent downloads</title>
<h1>nerTorrent downloads</h1>
<ul>
  <li><a href="https://github.com/attilanemeth/nerTorrent/releases">GitHub releases</a></li>
  <li><a href="apt/dists/stable/Release">APT stable</a> and <a href="apt/dists/testing/Release">APT testing</a></li>
  <li>APT keyring <a href="apt/nertorrent-archive-keyring.gpg">binary</a>,
      <a href="apt/nertorrent-archive-keyring.asc">armored</a>, <a href="apt/FINGERPRINT">fingerprint</a></li>
  <li><a href="updates/beta.json">Beta updater manifest</a></li>
</ul>
</html>
HTML
}

if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
  build_site "$@"
fi
