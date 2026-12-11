#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C
version_pattern='^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'
[[ $VERSION =~ $version_pattern && $DMG_SHA256 =~ ^[a-f0-9]{64}$ ]]
: "${TAP_DEPLOY_KEY:?Configure the write-enabled tap deploy key}"

ssh_dir="$RUNNER_TEMP/nertorrent-tap-ssh"
mkdir -m 0700 -- "$ssh_dir"
(umask 077; printf '%s\n' "$TAP_DEPLOY_KEY" > "$ssh_dir/deploy_key")
unset TAP_DEPLOY_KEY
cat > "$ssh_dir/known_hosts" <<'KEY'
github.com ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl
KEY
export GIT_SSH_COMMAND="ssh -F /dev/null -i \"$ssh_dir/deploy_key\" -o IdentitiesOnly=yes -o BatchMode=yes -o StrictHostKeyChecking=yes -o HostKeyAlgorithms=ssh-ed25519 -o UserKnownHostsFile=\"$ssh_dir/known_hosts\" -o GlobalKnownHostsFile=/dev/null"

template="$(dirname -- "${BASH_SOURCE[0]}")/../homebrew/nertorrent.rb.in"
rendered="$RUNNER_TEMP/nertorrent.rb"
sed -e "s/@VERSION@/$VERSION/g" -e "s/@SHA256@/$DMG_SHA256/g" "$template" > "$rendered"
ruby -c "$rendered"

tap="$RUNNER_TEMP/nertorrent-homebrew-tap"
git clone --depth=1 git@github.com:attilanemeth/homebrew-tap.git "$tap"
cd -- "$tap"
cask=Casks/nertorrent.rb
if [[ -f $cask ]]; then
  current=$(sed -nE 's/^[[:blank:]]*version "([^"]+)"[[:blank:]]*$/\1/p' "$cask")
  if [[ ! $current =~ $version_pattern ]]; then
    echo '::error::Could not read the current tap cask version.'
    exit 1
  fi
  # The same version is rewritten only when the cask changed, e.g. after macos-resign.yml
  # replaced the DMG with a notarized one.
  if [[ $current == "$VERSION" ]] && cmp -s -- "$rendered" "$cask"; then
    printf 'The tap already has nertorrent %s.\n' "$VERSION"
    exit 0
  fi
  newest=$(printf '%s\n' "$current" "$VERSION" | sort -V | tail -n 1)
  if [[ $newest != "$VERSION" && ${CASK_SKIP_OLDER:-} == 1 ]]; then
    printf '::notice::The tap has the newer nertorrent %s; leaving it unchanged.\n' "$current"
    exit 0
  fi
  if [[ $newest != "$VERSION" ]]; then
    printf '::error::Refusing to downgrade the tap from %s to %s.\n' "$current" "$VERSION" >&2
    exit 1
  fi
fi
mkdir -p Casks
cp -- "$rendered" "$cask"
git add -- "$cask"
message="nertorrent $VERSION"
if [[ ${current:-} == "$VERSION" ]]; then
  message="nertorrent $VERSION: update cask"
fi
git -c user.name='Attila Nemeth' -c user.email='47851441+attilanemeth@users.noreply.github.com' \
  commit -m "$message"
git push origin HEAD
