"""Scenario input preparation and guards for live comparisons."""

from dataclasses import dataclass
import http.client
import os
from pathlib import Path
import re
import shutil
import ssl
import subprocess
import time

from capture import BLOCKED_ENV, check_stop
from fixtures import Fixture, MIB, Payload, make_fixture_files

UBUNTU_HOST = "releases.ubuntu.com"
UBUNTU_DIRECTORY = "/releases/24.04.5/"
UBUNTU_ISO = "ubuntu-24.04.5.1-desktop-amd64.iso"
LOOPBACK_FILE = "compare-payload.bin"
CLOUD_ENV = (
    "APP_SANDBOX_CONTAINER_ID", "SANDBOX", "KUBERNETES_SERVICE_HOST",
    "GITPOD_WORKSPACE_ID", "CODESPACES", "REPL_ID", "AWS_EXECUTION_ENV",
    "EC2_INSTANCE_ID", "ECS_CONTAINER_METADATA_URI", "ECS_CONTAINER_METADATA_URI_V4",
    "GOOGLE_CLOUD_PROJECT", "AZURE_HTTP_USER_AGENT", "CLOUD_RUN_JOB",
    "GAE_ENV", "FLY_APP_NAME", "HEROKU_APP_ID", "RENDER_INSTANCE_ID",
)
DISK_HEADROOM = 256 * MIB


@dataclass(frozen=True)
class Input:
    torrent: Path
    fixture: Fixture


def guard_live(system, real_swarm, env):
    marker = next((name for name in (*BLOCKED_ENV, *CLOUD_ENV) if name in env), None)
    if marker:
        raise RuntimeError(f"refusing live comparison in CI, a cloud or a sandbox ({marker} is set)")
    if system not in ("Darwin", "Linux"):
        raise RuntimeError("live comparison requires macOS or Linux")
    if real_swarm:
        if system != "Darwin":
            raise RuntimeError("real-swarm comparison requires a local Mac")
        # Detect Darwin guests even when the environment has no provider-specific marker.
        for key in ("kern.hv_vmm_present", "hw.model"):
            probe = subprocess.run(["/usr/sbin/sysctl", "-n", key], capture_output=True,
                                   text=True, timeout=5, check=False)
            value = probe.stdout.strip().lower()
            if probe.returncode == 0 and (value == "1" or value.startswith("virtual")):
                raise RuntimeError(f"refusing real-swarm comparison on a virtual Mac ({key})")


def check_disk(directory, payload_bytes):
    required = payload_bytes + DISK_HEADROOM
    free = shutil.disk_usage(directory).free
    if free < required:
        gib = MIB * 1024
        raise RuntimeError(
            f"insufficient free disk space in {directory}: need {required / gib:.2f} GiB "
            f"({required:,} bytes, including {DISK_HEADROOM // MIB} MiB headroom), "
            f"have {free / gib:.2f} GiB ({free:,} bytes)"
        )


def prepare_loopback(lt, directory, size):
    fixture = make_fixture_files(directory, {LOOPBACK_FILE: size}, check_stop)
    check_stop()
    torrent = directory / "loopback.torrent"
    fixture.write_torrent(lt, torrent, hybrid=False)
    return Input(torrent, fixture)


def fetch_ubuntu(filename, limit):
    # A direct TLS connection pins the host and declines redirects and configured proxies.
    connection = http.client.HTTPSConnection(UBUNTU_HOST, timeout=15, context=ssl.create_default_context())
    path = UBUNTU_DIRECTORY + filename
    deadline = time.monotonic() + 60
    try:
        check_stop()
        connection.request("GET", path)
        with connection.getresponse() as response:
            if response.status != 200:
                raise RuntimeError(f"https://{UBUNTU_HOST}{path} returned HTTP {response.status}")
            data = bytearray()
            while len(data) <= limit:
                check_stop()
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"timed out downloading {filename}")
                chunk = response.read1(min(64 * 1024, limit + 1 - len(data)))
                if not chunk:
                    return bytes(data)
                data.extend(chunk)
            raise RuntimeError(f"{filename} exceeds the {limit} byte metadata limit")
    except (OSError, http.client.HTTPException) as error:
        raise RuntimeError(f"cannot fetch https://{UBUNTU_HOST}{path}: {error}") from error
    finally:
        connection.close()


def ubuntu_sha256(sums, filename):
    matches = []
    for line in sums.splitlines():
        match = re.fullmatch(r"([a-fA-F0-9]{64}) [ *](.+)", line)
        if match and match[2] == filename:
            matches.append(match[1].lower())
    if len(matches) != 1:
        raise ValueError(f"SHA256SUMS must contain exactly one SHA-256 for {filename}")
    return matches[0]


def prepare_ubuntu(lt, directory):
    sums = fetch_ubuntu("SHA256SUMS", 64 * 1024)
    digest = ubuntu_sha256(sums.decode("utf-8"), UBUNTU_ISO)
    name = UBUNTU_ISO + ".torrent"
    raw = fetch_ubuntu(name, 4 * MIB)
    metadata = lt.bdecode(raw)
    info = metadata.get(b"info") if isinstance(metadata, dict) else None
    if not isinstance(info, dict) or info.get(b"name") != UBUNTU_ISO.encode("ascii"):
        raise ValueError("Ubuntu metainfo does not name the expected desktop ISO")
    size = info.get(b"length")
    if not isinstance(size, int) or size <= 0 or b"files" in info or b"file tree" in info:
        raise ValueError("Ubuntu metainfo must describe one v1 ISO with a positive size")
    original = lt.torrent_info(raw)
    files = original.files()
    if files.num_files() != 1 or files.file_path(0) != UBUNTU_ISO or files.file_size(0) != size:
        raise ValueError("Ubuntu torrent file layout disagrees with its info dictionary")
    if not original.trackers():
        raise ValueError("Ubuntu torrent advertised no trackers")

    (directory / "SHA256SUMS").write_bytes(sums)
    torrent = directory / name
    torrent.write_bytes(raw)
    if b"url-list" in metadata or b"httpseeds" in metadata:
        # Use the same BitTorrent swarm across clients even when only some support web seeds.
        metadata.pop(b"url-list", None)
        metadata.pop(b"httpseeds", None)
        peer_only = lt.bencode(metadata)
        if str(lt.torrent_info(peer_only).info_hashes().v1) != str(original.info_hashes().v1):
            raise ValueError("removing Ubuntu web seeds changed the v1 info hash")
        torrent = directory / ("peer-only-" + name)
        torrent.write_bytes(peer_only)
    return Input(torrent, Fixture(directory, {UBUNTU_ISO: Payload(size, digest)}))
