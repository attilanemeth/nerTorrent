#!/usr/bin/env bash
# Tests the shared desktop build with fixture tools and the real Linux packaging guard.
set -euo pipefail

script_dir="$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
fixture="$(mktemp -d "${TMPDIR:-/tmp}/appimage-tools-test.XXXXXXXX")"
fixture="$(CDPATH='' cd -- "$fixture" && pwd -P)"
trap 'rm -rf -- "$fixture"' EXIT
export FIXTURE="$fixture" XDG_CACHE_HOME="$fixture/ambient-cache"
unset CARGO_NET_OFFLINE
# The negative cases below fail on purpose. Keep them out of GitHub's red error annotations.
export NT_APPIMAGE_SELFTEST=1
mkdir -p "$fixture/bin" "$fixture/responses" "$XDG_CACHE_HOME/tauri"

make_checkout() {
    local root="$1" scripts="$1/$2"
    mkdir -p "$scripts" "$root/apps/nertorrent-desktop"
    touch "$root/Cargo.toml"
    cp "$script_dir/build-linux-desktop.sh" "$scripts/"
    cp "$fixture/reviewed.lock" "$scripts/appimage-tools.lock"
}

printf 'tauri-cli\t2.12.6\ttauri-bundler\t2.10.6\n' > "$fixture/reviewed.lock"
for tools_arch in x86_64 aarch64; do
    for role in apprun linuxdeploy plugin runtime; do
        case "$role" in
            apprun) basename="AppRun-$tools_arch" ;;
            linuxdeploy) basename="linuxdeploy-07333c6-$tools_arch.AppImage" ;;
            plugin) basename=linuxdeploy-plugin-appimage.AppImage ;;
            runtime) basename="runtime-$tools_arch" ;;
        esac
        printf 'reviewed %s for %s\n' "$role" "$tools_arch" > "$fixture/responses/$role-$tools_arch"
        digest="$(sha256sum < "$fixture/responses/$role-$tools_arch")"
        printf '%s\t%s\thttps://fixture.invalid/%s-%s\t%s\t%s\n' \
            "$role" "$tools_arch" "$role" "$tools_arch" "$basename" "${digest%% *}" >> "$fixture/reviewed.lock"
        printf 'untrusted ambient cache bytes\n' > "$XDG_CACHE_HOME/tauri/$basename"
    done
done

cat > "$fixture/bin/stub" <<'PY'
#!/usr/bin/env python3
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys

fixture = Path(os.environ["FIXTURE"])
args = sys.argv[1:]
command = Path(sys.argv[0]).name

if command == "curl":
    assert args[-1].startswith("https://fixture.invalid/"), args
    output = Path(args[args.index("--output") + 1])
    assert output.is_file() and not output.stat().st_mode & 0o111
    shutil.copyfile(fixture / "responses" / args[-1].rsplit("/", 1)[1], output)
    (fixture / "downloaded").touch()
elif command == "cargo":
    if args == ["tauri", "--version"]:
        print("tauri-cli " + os.environ.get("FIXTURE_CLI_VERSION", "2.12.6"))
        sys.exit(0)
    if args[0] == "fetch":
        assert args[1:3] == ["--locked", "--target"] and len(args) == 4, args
        assert "CARGO_NET_OFFLINE" not in os.environ
        (fixture / "fetched").touch()
        sys.exit(0)

    assert args[:3] == ["tauri", "build", "--target"], args
    assert args[4:7] == ["--bundles", "appimage,deb", "--config"], args
    assert args[8:] == ["--", "--profile", "dist", "--locked"], args
    (fixture / "package-started").touch()
    if os.environ.get("FIXTURE_CHECK_CACHE"):
        assert (fixture / "fetched").exists()
        assert os.environ["CARGO_NET_OFFLINE"] == "true"
        assert os.environ["APPIMAGE_EXTRACT_AND_RUN"] == "1"
        cache = Path(os.environ["XDG_CACHE_HOME"])
        assert cache.is_absolute() and cache != fixture / "ambient-cache"
        assert stat.S_IMODE(cache.parent.stat().st_mode) == 0o700
        (fixture / "cache-path").write_text(str(cache.parent))
        tools_arch = args[3].split("-", 1)[0]
        expected = {
            f"AppRun-{tools_arch}": "apprun",
            f"linuxdeploy-07333c6-{tools_arch}.AppImage": "linuxdeploy",
            "linuxdeploy-plugin-appimage.AppImage": "plugin",
        }
        assert {file.name for file in (cache / "tauri").iterdir()} == set(expected)
        for name, role in expected.items():
            file = cache / "tauri" / name
            assert os.access(file, os.X_OK), file
            assert file.read_bytes() == (fixture / "responses" / f"{role}-{tools_arch}").read_bytes(), file
        runtime = Path(os.environ["LDAI_RUNTIME_FILE"])
        assert runtime == cache.parent / f"runtime-{tools_arch}"
        assert runtime.read_bytes() == (fixture / "responses" / f"runtime-{tools_arch}").read_bytes()
        config = json.loads(Path(args[7]).read_text())
        assert config["bundle"] == {"createUpdaterArtifacts": False, "useLocalToolsDir": False}
        if os.environ.get("FIXTURE_PRERELEASE") == "true":
            assert config["plugins"]["updater"]["endpoints"] == [
                "https://nertorrent.com/updates/beta.json"
            ]
        else:
            assert "plugins" not in config
        # Tauri mutates its copy. A second run must get the original bytes again.
        (cache / "tauri" / f"linuxdeploy-07333c6-{tools_arch}.AppImage").write_bytes(b"patched")

    if "FIXTURE_PORT" in os.environ:
        subprocess.run([sys.executable, "-c", """
import os
import socket
with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as conn:
    try:
        conn.connect(('127.0.0.1', int(os.environ['FIXTURE_PORT'])))
    except OSError:
        print('child caught failed connection', flush=True)
"""], check=True)

    out = Path("../..") / "target" / args[3] / "dist" / "bundle"
    (out / "appimage").mkdir(parents=True, exist_ok=True)
    (out / "deb").mkdir(exist_ok=True)
    (out / "appimage" / "fixture.AppImage").write_bytes(b"fixture AppImage")
    (out / "deb" / "fixture.deb").write_bytes(b"fixture deb")
    (fixture / "package-finished").touch()
elif command == "objdump":
    print("GLIBC_2.35")
elif command == "dpkg":
    sys.exit(1 if args[2] == "gt" else 0)
elif command == "dpkg-deb":
    print("nertorrent" if args[-1] == "Package" else "0.2.1")
elif command == "xvfb-run":
    assert "CARGO_NET_OFFLINE" not in os.environ
    sys.exit(124)
else:
    raise AssertionError(command)
PY
chmod +x "$fixture/bin/stub"
for command in curl cargo objdump dpkg dpkg-deb xvfb-run; do
    ln -s stub "$fixture/bin/$command"
done
export PATH="$fixture/bin:$PATH"

public_scripts=.github/scripts
private_scripts=release/public/.github/scripts
make_checkout "$fixture/public" "$public_scripts"
make_checkout "$fixture/private" "$private_scripts"
public_build="$fixture/public/$public_scripts/build-linux-desktop.sh"
private_build="$fixture/private/$private_scripts/build-linux-desktop.sh"
lock="$fixture/public/$public_scripts/appimage-tools.lock"
out="$fixture/out"

reset_run() {
    rm -rf -- "$out"
    rm -f -- "$fixture/"{package-started,package-finished,downloaded,fetched,cache-path}
}

expect_rejected() {
    local error="$1" target="$2" arch="$3"
    reset_run
    if bash "$public_build" "$target" "$arch" 0.2.1 false "$out" > "$fixture/log" 2>&1; then
        printf 'Expected rejection with %s\n' "$error" >&2
        return 1
    fi
    cat "$fixture/log"
    grep -F -- "$error" "$fixture/log" > /dev/null
    [[ ! -e "$fixture/package-started" && ! -e "$fixture/fetched" && ! -e "$out" ]]
}

# Real builds (variable unset) must still emit ::error:: annotations. Capture, don't print.
arm_target_probe=aarch64-unknown-linux-gnu
reset_run
real_log="$(env -u NT_APPIMAGE_SELFTEST bash "$public_build" "$arm_target_probe" amd64 0.2.1 false "$out" 2>&1 || true)"
[[ "$real_log" == '::error::Unsupported AppImage target/architecture pair'* ]]
selftest_log="$(bash "$public_build" "$arm_target_probe" amd64 0.2.1 false "$out" 2>&1 || true)"
[[ "$selftest_log" != *'::error::'* && "$selftest_log" == 'selftest (expected failure): '* ]]

x86_target=x86_64-unknown-linux-gnu
arm_target=aarch64-unknown-linux-gnu
# A successful run stages artifacts. Each later invocation sees the same URLs and lockfile.
check_replacements() {
    local target="$1" arch="$2" tools_arch="$3" role response
    reset_run
    bash "$public_build" "$target" "$arch" 0.2.1 false "$out"
    [[ -f "$fixture/package-finished" && -f "$out/SHA256SUMS.part-linux-desktop-$arch" ]]
    for role in apprun linuxdeploy plugin runtime; do
        response="$fixture/responses/$role-$tools_arch"
        cp "$response" "$fixture/original"
        printf 'replacement %s\n' "$role" > "$response"
        expect_rejected "AppImage SHA-256 mismatch for $role ($tools_arch)" "$target" "$arch"
        mv "$fixture/original" "$response"
    done
}
check_replacements "$x86_target" amd64 x86_64
check_replacements "$arm_target" arm64 aarch64

# Exercise the exact case-sensitive cache names and both source checkout layouts.
check_cache() {
    local build="$1" target="$2" arch="$3" prerelease="$4"
    reset_run
    FIXTURE_CHECK_CACHE=1 FIXTURE_PRERELEASE="$prerelease" bash "$build" "$target" "$arch" 0.2.1 "$prerelease" "$out"
    [[ ! -e "$(cat "$fixture/cache-path")" ]]
    (cd -- "$out" && sha256sum "nertorrent_0.2.1_$arch.AppImage" "nertorrent_0.2.1_$arch.deb" \
        | cmp - "SHA256SUMS.part-linux-desktop-$arch")
}
check_cache "$public_build" "$x86_target" amd64 false
check_cache "$public_build" "$x86_target" amd64 false
check_cache "$private_build" "$arm_target" arm64 true

awk -F '\t' '$1 != "plugin" || $2 != "x86_64"' "$fixture/reviewed.lock" > "$lock"
expect_rejected 'Missing AppImage tool lockfile entries' "$x86_target" amd64
[[ ! -e "$fixture/downloaded" ]]
cp "$fixture/reviewed.lock" "$lock"
awk -F '\t' '$1 == "plugin" && $2 == "x86_64"' "$fixture/reviewed.lock" >> "$lock"
expect_rejected 'Duplicate AppImage tool: plugin (x86_64)' "$x86_target" amd64
[[ ! -e "$fixture/downloaded" ]]
awk 'BEGIN { FS = OFS = "\t" } $1 == "runtime" && $2 == "aarch64" { $5 = "invalid" } { print }' \
    "$fixture/reviewed.lock" > "$lock"
expect_rejected 'Invalid or unreviewed AppImage SHA-256 for runtime (aarch64)' "$x86_target" amd64
[[ ! -e "$fixture/downloaded" ]]
cp "$fixture/reviewed.lock" "$lock"
expect_rejected 'Unsupported AppImage target/architecture pair' "$arm_target" amd64
[[ ! -e "$fixture/downloaded" ]]
FIXTURE_CLI_VERSION=2.12.7 expect_rejected 'AppImage tools require tauri-cli 2.12.6' "$x86_target" amd64
[[ ! -e "$fixture/downloaded" ]]

# The listener is ready before the build starts. The child ignores the blocked connect,
# and the packaging stub succeeds. Only the syscall guard prevents staging.
reset_run
python3 - "$public_build" "$x86_target" "$out" <<'PY'
import os
from pathlib import Path
import socket
import subprocess
import sys

build, target, out = sys.argv[1:]
with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    result = subprocess.run(
        ["bash", build, target, "amd64", "0.2.1", "false", out],
        env=dict(os.environ, FIXTURE_PORT=str(listener.getsockname()[1])),
        capture_output=True, text=True, timeout=30,
    )
    print(result.stdout + result.stderr, end="")
    listener.setblocking(False)
    try:
        conn, _ = listener.accept()
    except BlockingIOError:
        pass
    else:
        conn.close()
        raise AssertionError("packaging child reached the parent listener")

assert result.returncode != 0
assert "child caught failed connection" in result.stdout
assert "AppImage packaging attempted an IPv4 or IPv6 connection or datagram" in result.stderr
assert (Path(os.environ["FIXTURE"]) / "package-finished").exists()
assert not Path(out).exists()
PY

echo 'AppImage tool and offline packaging regressions passed.'
