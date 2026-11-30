"""Configure and measure one downloader and, for loopback, its libtorrent seeder."""

from contextlib import contextmanager
import http.client
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys
import tempfile
import time

from capture import (POLL_SECS, check_stop, pid_from_file, stop_download,
                     system_time_command, timed_command)
from interop import Clients, HOST, child, child_env, remaining_time, require_running, wait_for_seed
from report import read_text

from compare_qbit import ACTIVE_DOWNLOAD_STATES, COMPLETE_STATES, QBittorrent

SCRIPT_DIR = Path(__file__).resolve().parent
PEER_LIMIT = 100


def command_for(name, torrent, directory, peer_port, clients):
    download = directory / "download"
    if name == "nt":
        options = ["--output", download, "--max-peers", str(PEER_LIMIT), "--no-state",
                   "--no-portmap", "--utp", "disabled", "--encryption", "disabled", "--json"]
        if peer_port is None:
            return [clients.nt, "download", torrent, "--port", "0", *options]
        manifest = directory / "manifest.json"
        manifest.write_text(json.dumps({"version": 1, "torrents": [
            {"id": "loopback", "torrent": str(torrent), "peers": [f"{HOST}:{peer_port}"]},
        ]}), encoding="utf-8")
        return [clients.nt, "download-batch", "--manifest", manifest, "--listen", f"{HOST}:0",
                "--no-dht", "--no-trackers", *options]

    if name == "libtorrent":
        if peer_port is None:
            return [sys.executable, "-B", "-u", SCRIPT_DIR / "compare_libtorrent.py",
                    torrent, download, str(PEER_LIMIT), "--i-understand-this-uses-the-public-network"]
        command, _ = clients.command(name, torrent, download, peer_port)
        return [*command, "--max-peers", str(PEER_LIMIT)]

    options = ["--peer-limit", str(PEER_LIMIT)]
    if peer_port is not None:
        command, _ = clients.command(name, torrent, download, peer_port)
        return [command[0], *options, *command[1:]]
    return [clients.rqbit, *options, "-v", "info", "--disable-dht-persistence",
            "--disable-lsd", "--disable-upnp-port-forward", "download", "--disable-http-api",
            "--exit-on-finish", "--output-folder", download, torrent]


def benchmark_env():
    # Ignore configuration overrides from another qBittorrent/rqbit invocation.
    env = child_env()
    return {key: value for key, value in env.items()
            if not key.startswith("QBT_") and not key.lower().endswith("_proxy")}


@contextmanager
def seed_for_case(clients, inputs, directory, real_swarm, timeout):
    if real_swarm:
        yield None, None
        return
    log = directory / "seed.log"
    command, _ = clients.command("libtorrent", inputs.torrent, inputs.fixture.seed_dir)
    command += ["--max-peers", str(PEER_LIMIT)]
    with child(command, log, benchmark_env()) as seed:
        port = wait_for_seed(seed, "libtorrent", log, time.monotonic() + timeout, check_stop)
        yield seed, port


@contextmanager
def timed_child(command, system, directory):
    wrapped = timed_command(system_time_command(system), directory, command, "compare-client")
    log = directory / "client.log"
    check_stop()
    with log.open("xb") as output:
        output.write(f"$ {shlex.join(map(str, command))}\n".encode())
        output.flush()
        started = time.monotonic()
        timer = subprocess.Popen(wrapped, stdin=subprocess.DEVNULL, stdout=output,
                                 stderr=subprocess.STDOUT, env=benchmark_env(),
                                 start_new_session=True)
        try:
            yield timer, started, log
        finally:
            if timer.poll() is None:
                stop_download(timer, pid_from_file(directory / "pid"))
            # Stop any remaining group members if the timer or its immediate child died first.
            try:
                os.killpg(timer.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


def measure(command, system, directory, timeout, seed, completion=None):
    completion_s = None
    with timed_child(command, system, directory) as (timer, started, log):
        deadline = started + timeout

        def remaining(stage):
            check_stop()
            if seed is not None:
                require_running(seed, "libtorrent seeder", directory / "seed.log")
            return remaining_time(deadline, stage)

        if completion is not None:
            def ready(stage):
                time_left = remaining(stage)
                require_running(timer, "qBittorrent", log)
                return time_left

            completion_s = completion(ready) - started
        while timer.poll() is None:
            time.sleep(min(POLL_SECS, remaining("download or shutdown")))
        check_stop()
        if timer.returncode:
            raise RuntimeError(f"client exited with status {timer.returncode} (see {log})")
    return read_text(directory / "time.txt"), completion_s


def qbittorrent_completion(qbit, torrent, download, expected_name, peer_port, ready):
    while not qbit.login(ready("qBittorrent login")):
        time.sleep(POLL_SECS)
    qbit.check_preferences(ready("qBittorrent preferences"))
    qbit.save_version(download.parent, ready("qBittorrent build info"))
    qbit.add_torrent(torrent, download, ready("qBittorrent torrent upload"))
    while True:
        entry = qbit.status(expected_name, ready("qBittorrent transfer"))
        if entry is not None:
            state = entry.get("state")
            if peer_port is not None and state in ACTIVE_DOWNLOAD_STATES:
                qbit.add_peer(entry["hash"], peer_port, ready("qBittorrent peer injection"))
                peer_port = None
            if state in COMPLETE_STATES and entry.get("progress") == 1 and entry.get("amount_left") == 0:
                completed = time.monotonic()
                qbit.shutdown(ready("qBittorrent shutdown"))
                return completed
        time.sleep(POLL_SECS)


def measure_case(name, clients, qbit_exe, inputs, directory, system, real_swarm, timeout):
    with seed_for_case(clients, inputs, directory, real_swarm, timeout) as (seed, peer_port):
        if name != "qbittorrent":
            command = command_for(name, inputs.torrent, directory, peer_port, clients)
            return measure(command, system, directory, timeout, seed)

        with tempfile.TemporaryDirectory(prefix="qbit-profile-", dir=directory) as root:
            qbit = QBittorrent(qbit_exe, Path(root), PEER_LIMIT, not real_swarm, system)
            download = directory / "download"

            def complete(ready):
                try:
                    return qbittorrent_completion(qbit, inputs.torrent, download,
                                                  next(iter(inputs.fixture.files)), peer_port, ready)
                except http.client.HTTPException as error:
                    raise RuntimeError(f"qBittorrent WebUI request failed: {error}") from error

            return measure(qbit.command, system, directory, timeout, seed, complete)
