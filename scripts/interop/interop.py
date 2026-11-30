"""Run the opt-in nertorrent interoperability matrix on IPv4 loopback."""

import argparse
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
import http.client
import json
import math
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

from fixtures import LAYOUTS, PIECE_SIZE, make_fixture, validate_metadata

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT = SCRIPT_DIR.parent.parent
HOST = "127.0.0.1"
LOOPBACK_DEVICE = "lo0" if sys.platform == "darwin" else "lo"
RQBIT_VERSION = "9.1.0"
POLL_INTERVAL = 0.1
PORT = rb"(\d{1,5})"
READY = re.compile(rb"NT_INTEROP_READY 127\.0\.0\.1:" + PORT)
RQBIT_PEER = re.compile(rb"Listening on TCP 127\.0\.0\.1:" + PORT)
RQBIT_HTTP = re.compile(rb"started HTTP API at http://127\.0\.0\.1:" + PORT)
DIRECTIONS = (("nt", "libtorrent"), ("libtorrent", "nt"), ("nt", "rqbit"), ("rqbit", "nt"))
CREATED_DIRECTIONS = (("nt", "libtorrent"), ("nt", "rqbit"))
LIBTORRENT_INSTALL = """Install the libtorrent 2.1 Python binding with either
  python3 -m venv .venv-interop
  .venv-interop/bin/python -m pip install 'libtorrent>=2.1,<2.2'
  export PYTHON="$PWD/.venv-interop/bin/python"
or
  brew install libtorrent-rasterbar
  # Set PYTHON to the Homebrew Python used by libtorrent-rasterbar.
"""


class CaseError(Exception):
    pass


def child_env():
    # rqbit reads switches, proxies, external lists and socket activation from the environment.
    stripped = ("RQBIT_", "NT_INTEROP_PEER_", "LISTEN_", "SYSTEMD_")
    env = {key: value for key, value in os.environ.items() if not key.startswith(stripped)}
    env.update(NT_INTEROP="1", RUST_LOG="info", NO_COLOR="1")
    return env


def libtorrent_version(lt):
    return getattr(lt, "__version__", getattr(lt, "version", ""))


def load_libtorrent():
    try:
        import libtorrent as lt
    except ImportError as error:
        raise RuntimeError(f"{error}\n{LIBTORRENT_INSTALL}") from error
    version = libtorrent_version(lt)
    if not version.startswith("2.1."):
        raise RuntimeError(f"Found libtorrent {version or '(unknown version)'}.\n"
                           f"{LIBTORRENT_INSTALL}")
    return lt


def find_rqbit():
    rqbit = shutil.which(os.environ.get("RQBIT", "rqbit"))
    if rqbit:
        exe = Path(rqbit).resolve()
        version = subprocess.run(
            [exe, "--version"], capture_output=True, text=True, timeout=10, env=child_env(),
            check=False,
        )
        if version.returncode == 0 and version.stdout.strip() == f"rqbit {RQBIT_VERSION}":
            return exe
    raise RuntimeError(
        f"rqbit {RQBIT_VERSION} is required. Install it with\n"
        f"  cargo install --locked rqbit --version {RQBIT_VERSION}\n"
        f"or use brew install rqbit while Homebrew ships {RQBIT_VERSION}."
    )


def check_prerequisites():
    clients = []
    errors = []
    for check in (load_libtorrent, find_rqbit):
        try:
            clients.append(check())
        except (RuntimeError, OSError, subprocess.TimeoutExpired) as error:
            errors.append(str(error))
    if errors:
        raise RuntimeError("\n\n".join(errors))
    lt, rqbit = clients
    print(f"libtorrent {libtorrent_version(lt)} ({sys.executable})")
    print(f"rqbit {RQBIT_VERSION} ({rqbit})")
    return lt, rqbit


def stop_child(process):
    if process.poll() is not None:
        return
    try:
        os.killpg(process.pid, signal.SIGTERM)
        process.wait(timeout=2)
    except ProcessLookupError:
        process.wait()
    except subprocess.TimeoutExpired:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait()


@contextmanager
def child(command, log, env):
    with log.open("wb") as stream:
        stream.write(f"$ {shlex.join(map(str, command))}\n".encode())
        stream.flush()
        process = subprocess.Popen(
            command, stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT,
            cwd=ROOT, env=env, start_new_session=True,
        )
        try:
            yield process
        finally:
            stop_child(process)


def nt_test_exe(directory):
    supplied = os.environ.get("NT_INTEROP_TEST_EXE")
    if supplied:
        return Path(supplied).resolve()
    return cargo_exe(
        directory / "cargo.log",
        ["test", "-p", "nt-session", "--test", "interop", "--no-run"],
        "test", "interop",
    )


def cargo_exe(log, build_args, kind, name):
    if not shutil.which("cargo"):
        raise RuntimeError("Cargo is required. On macOS: brew install rustup")
    command = ["cargo", *build_args, "--offline", "--message-format=json"]
    print(f"Building {name} with cached Cargo dependencies")
    with child(command, log, os.environ.copy()) as process:
        if process.wait():
            raise RuntimeError(
                f"Cargo build failed, see {log}. To populate the dependency cache, run "
                f"{shlex.join(['cargo', *build_args])}."
            )
    for line in log.read_text(encoding="utf-8").splitlines():
        if line.startswith("{"):
            message = json.loads(line)
            if (message.get("reason") == "compiler-artifact"
                    and message["target"]["kind"] == [kind]
                    and message["target"]["name"] == name
                    and message.get("executable")):
                return Path(message["executable"])
    raise RuntimeError(f"Cargo did not report a {name} executable, see {log}")


@dataclass(frozen=True)
class Clients:
    nt: Path
    rqbit: Path
    allowlist: Path

    def command(self, name, torrent, directory, peer_port=None):
        env = child_env()
        if name == "nt":
            env.update(NT_INTEROP_PEER_TORRENT=str(torrent), NT_INTEROP_PEER_DIR=str(directory))
            if peer_port is not None:
                env["NT_INTEROP_PEER_ADDR"] = f"{HOST}:{peer_port}"
            return [self.nt, "--ignored", "--exact", "interop", "--nocapture"], env

        if name == "libtorrent":
            command = [
                sys.executable, "-B", "-u", SCRIPT_DIR / "libtorrent_peer.py", torrent, directory,
            ]
            if peer_port is not None:
                command += ["--peer-port", str(peer_port)]
            return command, env

        command = [
            self.rqbit, "-v", "info", "--ipv4-only", "--listen-ip", HOST, "--listen-port", "0",
            "--bind-device", LOOPBACK_DEVICE,
            "--disable-dht", "--disable-lsd", "--disable-trackers", "--disable-upnp-port-forward",
            "--allowlist-url", self.allowlist.as_uri(),
        ]
        if peer_port is None:
            command += [
                "--http-api-listen-addr", f"{HOST}:0",
                "download", "--overwrite",
            ]
        else:
            command += [
                "--disable-tcp-listen", "download", "--disable-http-api", "--exit-on-finish",
                "--initial-peers", f"{HOST}:{peer_port}",
            ]
        return command + ["--output-folder", directory, torrent], env


def rqbit_is_seeding(port, timeout):
    # HTTPConnection talks directly to the numeric loopback address and never follows redirects.
    connection = http.client.HTTPConnection(HOST, port, timeout=timeout)
    try:
        connection.request("GET", "/torrents/0/stats/v1")
        response = connection.getresponse()
        if response.status == 404:
            return False  # the API can come up before the torrent is registered
        if response.status != 200:
            raise CaseError(f"rqbit stats HTTP {response.status}")
        stats = json.load(response)
        if stats["state"] == "error":
            raise CaseError(f"rqbit seed error: {stats['error']}")
        return stats["state"] == "live" and stats["finished"]
    except OSError:
        return False
    finally:
        connection.close()


def logged_port(pattern, output):
    match = pattern.search(output)
    if match and 1 <= (port := int(match[1])) <= 65535:
        return port
    return None


def require_running(process, name, log):
    if process.poll() is not None:
        raise CaseError(f"{name} exited with status {process.returncode} (see {log})")


def remaining_time(deadline, stage):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise CaseError(f"timeout during {stage}")
    return remaining


def wait_for_seed(process, name, log, deadline, check_stop=None, *, rqbit_peer=RQBIT_PEER):
    while True:
        if check_stop:
            check_stop()
        remaining = remaining_time(deadline, f"{name} seed startup/checking")
        require_running(process, name, log.name)
        output = log.read_bytes()
        if name == "rqbit":
            peer = logged_port(rqbit_peer, output)
            api = logged_port(RQBIT_HTTP, output)
            if peer and api and rqbit_is_seeding(api, min(remaining, 0.5)):
                return peer
        else:
            port = logged_port(READY, output)
            if port:
                return port
        time.sleep(min(POLL_INTERVAL, remaining))


def run_case(clients, case_dir, fixture, torrent, seeder, leecher, deadline, *, seed_wait=wait_for_seed):
    download = case_dir / "download"
    download.mkdir(parents=True)
    seed_log = case_dir / f"{seeder}-seed.log"
    leech_log = case_dir / f"{leecher}-leech.log"
    command, env = clients.command(seeder, torrent, fixture.seed_dir)
    with child(command, seed_log, env) as seed:
        port = seed_wait(seed, seeder, seed_log, deadline)
        command, env = clients.command(leecher, torrent, download, port)
        with child(command, leech_log, env) as leech:
            while True:
                remaining = remaining_time(deadline, f"{leecher} download")
                require_running(seed, seeder, seed_log.name)
                status = leech.poll()
                if status == 0:
                    break
                if status is not None:
                    raise CaseError(f"{leecher} exited with status {status} (see {leech_log.name})")
                time.sleep(min(POLL_INTERVAL, remaining))
    fixture.verify(download, lambda: remaining_time(deadline, "download verification"))
    remaining_time(deadline, "download verification")


def run_matrix(clients, root, fixtures, timeout, created=False):
    results = []
    for name, fixture, torrent in fixtures:
        if created:
            directions = CREATED_DIRECTIONS
        else:
            directions = DIRECTIONS[:2] if torrent.stem == "hybrid" else DIRECTIONS
        for seeder, leecher in directions:
            label = f"{name}/{torrent.stem} {seeder} -> {leecher}"
            case_dir = root / "cases" / name / torrent.stem / f"{seeder}-to-{leecher}"
            print(f"Running {label}")
            start = time.monotonic()
            try:
                run_case(clients, case_dir, fixture, torrent, seeder, leecher, start + timeout)
            except (CaseError, OSError, ValueError) as error:
                result, details = "FAIL", str(error)
            else:
                result, details = "PASS", f"{len(fixture.files)} file(s) matched SHA-256"
            results.append((label, result, time.monotonic() - start, details))
            print(f"  {result}  {details}")

    rows = ["| Case | Result | Seconds | Details |", "| --- | --- | ---: | --- |"]
    for label, result, elapsed, details in results:
        rows.append(f"| {label} | {result} | {elapsed:.2f} | {details} |")
    report = "\n".join(rows) + "\n"
    (root / "results.md").write_text(report, encoding="utf-8")
    print(f"\n{report}\nLogs and payloads: {root}")
    return int(any(result == "FAIL" for _, result, _, _ in results))


def expand_creator(template, source, output, version, piece_size):
    values = {
        "source": str(source), "output": str(output), "version": version,
        "piece_size": str(piece_size),
    }
    try:
        command = [arg.format_map(values) for arg in shlex.split(template)]
    except (AttributeError, IndexError, KeyError, ValueError) as error:
        raise ValueError(f"invalid --creator template: {error}") from error
    if not command or not command[0]:
        raise ValueError("--creator template must name an executable")
    return command


def example_creator(root):
    executable = cargo_exe(
        root / "cargo-create.log",
        ["build", "-p", "nt-storage", "--example", "create_torrent"],
        "example", "create_torrent",
    )

    def command(source, output, version, piece_size):
        return [executable, source, output, version, str(piece_size)]

    return command


def make_fixtures(lt, root, hybrid, creator=None):
    for name in LAYOUTS:
        directory = root / "fixtures" / name
        fixture = make_fixture(directory, name)
        fixture.verify(fixture.seed_dir)
        for version in ("v1", "hybrid") if hybrid or creator else ("v1",):
            torrent = directory / f"{version}.torrent"
            if creator:
                source = fixture.seed_dir / Path(next(iter(fixture.files))).parts[0]
                log = directory / f"create-{version}.log"
                command = creator(source, torrent, version, PIECE_SIZE)
                with child(command, log, child_env()) as process:
                    if status := process.wait():
                        raise RuntimeError(f"Creator exited with status {status} for {torrent}, see {log}")
                validate_metadata(lt, torrent.read_bytes(), version == "hybrid")
            else:
                fixture.write_torrent(lt, torrent, version == "hybrid")
            print(f"Generated {name}/{version}: {fixture.size:,} bytes, {len(fixture.files)} file(s)")
            yield name, fixture, torrent


def require_loopback():
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.bind((HOST, 0))
    except OSError as error:
        raise RuntimeError(f"Cannot open a loopback port on {HOST}: {error}") from error


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true", help="check the foreign client prerequisites")
    mode.add_argument("--dry-run", action="store_true", help="generate and hash fixtures without networking")
    parser.add_argument(
        "--created", action="store_true",
        help="create v1 and hybrid fixtures with nertorrent and run both foreign leechers",
    )
    parser.add_argument(
        "--creator", metavar="CMD",
        help="override the --created command with a template using "
             "{source}, {output}, {version} and {piece_size}",
    )
    parser.add_argument(
        "--hybrid", action="store_true", default=os.environ.get("NT_INTEROP_HYBRID") == "1",
        help="add the hybrid metainfo cases with libtorrent",
    )
    parser.add_argument(
        "--timeout", type=float, default=os.environ.get("NT_INTEROP_TIMEOUT", "90"),
        metavar="SECONDS", help="time budget per case, default 90 seconds",
    )
    args = parser.parse_args()
    if not (math.isfinite(args.timeout) and args.timeout > 0):
        parser.error("--timeout must be a positive finite number of seconds")

    if args.created and args.check:
        parser.error("--created cannot be used with --check")
    if args.creator is not None and not args.created:
        parser.error("--creator requires --created")

    matrix = not (args.dry_run or args.check)
    if matrix and ("CI" in os.environ or "GITHUB_ACTIONS" in os.environ):
        raise RuntimeError("The interop matrix is disabled in CI.")
    if args.dry_run:
        lt = load_libtorrent()
        print(f"libtorrent {libtorrent_version(lt)} ({sys.executable})")
    else:
        lt, rqbit = check_prerequisites()
        if args.check:
            return 0
        require_loopback()

    root = Path(tempfile.mkdtemp(prefix="nt-interop-")).resolve()
    print(f"Work directory: {root}")
    creator = None
    if args.creator is not None:
        creator = partial(expand_creator, args.creator)
    elif args.created:
        creator = example_creator(root)
    fixtures = list(make_fixtures(lt, root, args.hybrid, creator))
    if args.dry_run:
        print("PASS: source SHA-256 and generated metainfo verified")
        return 0

    allowlist = root / "allowlist.txt"
    allowlist.write_text(f"loopback:{HOST}-{HOST}\n", encoding="ascii")
    return run_matrix(
        Clients(nt_test_exe(root), rqbit, allowlist), root, fixtures, args.timeout, args.created,
    )


def terminate(signum, _frame):
    raise SystemExit(128 + signum)


def cli():
    signal.signal(signal.SIGTERM, terminate)
    if hasattr(signal, "SIGHUP"):
        signal.signal(signal.SIGHUP, terminate)
    try:
        return main()
    except KeyboardInterrupt:
        return 130
    except (RuntimeError, OSError, ValueError, subprocess.TimeoutExpired) as error:
        return str(error)


if __name__ == "__main__":
    sys.exit(cli())
