#!/usr/bin/env bash
set -euo pipefail

docker_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
fixture="$docker_dir/fixtures/ntd-default.toml"
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
export NTD_DEFAULT_FIXTURE="$fixture"
# When the built daemon is available, exercise its real output and check the captured fixture.
if [[ -n ${NTD_BIN:-} ]]; then
  "$NTD_BIN" --print-default-config > "$work/default.toml"
  diff -u -- "$fixture" "$work/default.toml"
  export NTD_DEFAULT_FIXTURE="$work/default.toml"
fi

mkdir -p -- "$work/bin" "$work/config" "$work/secrets"
export PATH="$work/bin:$PATH"
export NTD_TEST_ARGS="$work/arguments"
cat > "$work/bin/ntd" <<'MOCK'
#!/bin/sh
set -eu
if [ "$1" = --print-default-config ]; then
    cat "$NTD_DEFAULT_FIXTURE"
else
    [ -z "${NTD_RPC_PASSWORD+x}" ]
    printf '%s\n' "$NTD_UPDATE_CHECK" "$@" > "$NTD_TEST_ARGS"
fi
MOCK
chmod +x "$work/bin/ntd"
# Redirect the container mounts so the test also runs without Docker or root.
sed -e "s|^config_dir=/config\$|config_dir=$work/config|" \
    -e "s|^secret_file=/run/secrets/ntd_rpc_password\$|secret_file=$work/secrets/password|" \
    "$docker_dir/entrypoint.sh" > "$work/entrypoint.sh"
export NTD_UPDATE_CHECK=0
unset NTD_RPC_PASSWORD

config="$work/config/ntd.toml"
if sh "$work/entrypoint.sh" 2> "$work/error"; then
  echo 'The default non-loopback bind started without credentials.' >&2
  exit 1
fi
grep -F 'RPC bind needs a password' "$work/error"
[[ ! -e $config ]]
if NTD_RPC_PASSWORD= sh "$work/entrypoint.sh" 2> "$work/error"; then
  echo 'The default non-loopback bind started with an empty password.' >&2
  exit 1
fi
[[ ! -e $config ]]

printf 'mounted-password\n' > "$work/secrets/password"
sh "$work/entrypoint.sh" --log-level warn
grep -Fx 'state_dir = "/config/state"' "$config"
grep -Fx 'download_dir = "/downloads"' "$config"
grep -Fx 'bind = "0.0.0.0:9091"' "$config"
grep -Fx 'listen_port = 6881' "$config"
grep -E '^enable_portmap = false([[:space:]]|$)' "$config"
[[ $(grep -c '^enable_portmap' "$config") == 1 ]]
grep -Fx "password_file = \"$work/secrets/password\"" "$config"
if grep -Eq '^password[[:space:]]*=|mounted-password' "$config"; then
  echo 'The mounted password leaked into the config.' >&2
  exit 1
fi
printf '0\n--config\n%s\n--log-level\nwarn\n' "$config" | diff - "$NTD_TEST_ARGS"

rm -- "$config"
password='supplied "# password'
NTD_RPC_PASSWORD=$password sh "$work/entrypoint.sh"
grep -Fx "password_file = \"$work/config/.rpc_password\"" "$config"
if grep -Fq -- "$password" "$config"; then
  echo 'The environment password leaked into the config.' >&2
  exit 1
fi
printf '%s\n' "$password" | diff - "$work/config/.rpc_password"
# -rw------- regardless of the caller's umask.
[[ $(find "$work/config" -name .rpc_password -perm 0600 -print) == "$work/config/.rpc_password" ]]
cp -- "$config" "$work/preserved.toml"
NTD_RPC_PASSWORD=rotated sh "$work/entrypoint.sh"
diff -u -- "$work/preserved.toml" "$config"
grep -Fx rotated "$work/config/.rpc_password"
if NTD_RPC_PASSWORD= sh "$work/entrypoint.sh" 2> "$work/error"; then
  echo 'An empty environment password replaced the current password.' >&2
  exit 1
fi
grep -Fx rotated "$work/config/.rpc_password"

rm -- "$work/secrets/password" "$work/config/.rpc_password"
cp -- "$NTD_DEFAULT_FIXTURE" "$config"
sh "$work/entrypoint.sh"
diff -u -- "$NTD_DEFAULT_FIXTURE" "$config"

echo 'Docker entrypoint tests passed.'
