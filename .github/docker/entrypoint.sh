#!/bin/sh
set -eu

config_dir=/config
secret_file=/run/secrets/ntd_rpc_password
config="$config_dir/ntd.toml"
password_file=
temp_config=
temp_password=
trap 'rm -f -- "$temp_config" "$temp_password"' EXIT
trap 'exit 1' HUP INT TERM

has_password() {
    # Match the daemon's treatment of trailing newlines and carriage returns.
    awk '{ sub(/\r+$/, ""); if (length) found = 1 } END { exit !found }' "$1"
}

if [ "${NTD_RPC_PASSWORD+x}" = x ]; then
    password_file="$config_dir/.rpc_password"
    temp_password=$(mktemp "$config_dir/.rpc_password.XXXXXX")
    printf '%s\n' "$NTD_RPC_PASSWORD" > "$temp_password"
    unset NTD_RPC_PASSWORD
    if ! has_password "$temp_password"; then
        echo 'ntd: NTD_RPC_PASSWORD must contain a password.' >&2
        exit 1
    fi
    mv -f -- "$temp_password" "$password_file"
    temp_password=
elif [ -f "$secret_file" ]; then
    password_file="$secret_file"
fi

if [ ! -e "$config" ]; then
    if [ -z "$password_file" ] || [ ! -f "$password_file" ] || [ ! -r "$password_file" ] ||
        ! has_password "$password_file"; then
        echo 'ntd: The default container RPC bind needs a password. Mount /run/secrets/ntd_rpc_password or set NTD_RPC_PASSWORD.' >&2
        exit 1
    fi

    temp_config=$(mktemp "$config_dir/.ntd.toml.XXXXXX")
    defaults=$(ntd --print-default-config)
    printf '%s\n' "$defaults" | awk -v password_file="$password_file" '
        /^[[:space:]]*\[/ { section = $0 }
        !section && /^state_dir[[:space:]]*=/ { print "state_dir = \"/config/state\""; state++; next }
        !section && /^download_dir[[:space:]]*=/ { print "download_dir = \"/downloads\""; download++; next }
        section == "[rpc]" && /^bind[[:space:]]*=/ { print "bind = \"0.0.0.0:9091\""; bind++; next }
        section == "[rpc]" && /^password[[:space:]]*=/ {
            print "password_file = \"" password_file "\""
            password++
            next
        }
        # UPnP and NAT-PMP cannot reach the router from a bridge network.
        section == "[engine]" && /^enable_portmap[[:space:]]*=/ {
            print "enable_portmap = false            # on a --network host container, set true"
            portmap++
            next
        }
        { print }
        END { if (state != 1 || download != 1 || bind != 1 || password != 1 || portmap != 1) exit 1 }
    ' > "$temp_config" || {
        echo 'ntd: Could not apply the container defaults to ntd --print-default-config.' >&2
        exit 1
    }
    mv -n -- "$temp_config" "$config"
    rm -f -- "$temp_config"
    temp_config=
fi

# The daemon parses custom TOML and enforces authentication for non-loopback binds.
exec ntd --config "$config" "$@"
