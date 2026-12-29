#!/usr/bin/env python3
"""Measure distinct paused RPC additions in an isolated daemon and fixture library."""

import argparse
import base64
import datetime
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import statistics
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]


def bencode(value):
    if isinstance(value, int):
        return b"i" + str(value).encode() + b"e"
    if isinstance(value, str):
        value = value.encode()
    if isinstance(value, bytes):
        return str(len(value)).encode() + b":" + value
    if isinstance(value, list):
        return b"l" + b"".join(map(bencode, value)) + b"e"
    return b"d" + b"".join(bencode(k) + bencode(value[k]) for k in sorted(value)) + b"e"


def metainfo(root, name, files=1, verification_mib=0):
    if verification_mib:
        # Sparse zero-filled files keep setup writes small. Verification still
        # reads and hashes every byte through the daemon's normal storage path.
        with (root / name).open("wb") as file:
            file.truncate(verification_mib * 1024 * 1024)
        info = {
            "name": name, "length": verification_mib * 1024 * 1024,
            "piece length": 1024 * 1024,
            "pieces": hashlib.sha1(bytes(1024 * 1024)).digest() * verification_mib,
        }
    elif files == 1:
        (root / name).write_bytes(b"x")
        info = {"name": name, "length": 1, "piece length": 16384,
                "pieces": hashlib.sha1(b"x").digest()}
    else:
        directory = root / name
        directory.mkdir()
        entries = []
        for index in range(files):
            leaf = f"file-{index:04}"
            (directory / leaf).write_bytes(b"x")
            entries.append({"length": 1, "path": [leaf]})
        info = {
            "name": name, "files": entries, "piece length": 16384,
            "pieces": b"".join(hashlib.sha1(b"x" * min(16384, files - start)).digest()
                              for start in range(0, files, 16384)),
        }
    return base64.b64encode(bencode({"info": info})).decode()


class API:
    def __init__(self):
        self.base = None
        self.session = ""
        self.http = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def request(self, path, body, timeout=120):
        for _ in range(2):
            request = urllib.request.Request(
                self.base + path, data=json.dumps(body).encode(),
                headers={"Content-Type": "application/json", "X-NT-Request": "1",
                         "X-Transmission-Session-Id": self.session},
            )
            try:
                with self.http.open(request, timeout=timeout) as response:
                    return json.load(response)
            except urllib.error.HTTPError as error:
                if error.code != 409:
                    raise
                self.session = error.headers["X-Transmission-Session-Id"]
                error.close()
        raise RuntimeError("RPC session negotiation failed")

    def rpc(self, method, arguments):
        reply = self.request("/transmission/rpc", {"method": method, "arguments": arguments})
        if reply.get("result") != "success":
            raise RuntimeError(f"{method}: {reply.get('result')}")
        return reply["arguments"]

    def add(self, data, root):
        result = self.rpc("torrent-add", {
            "metainfo": data, "download-dir": str(root), "paused": True,
        })
        if "torrent-added" not in result:
            raise RuntimeError(f"expected a distinct addition: {result}")
        return result["torrent-added"]["id"]

    def rows(self):
        reply = self.request("/api/v1/cmd/get_snapshot", {})
        return {int(key): value["row"] for key, value in reply["snapshot"]["torrents"].items()}


def start(binary, config, api, log):
    offset = os.fstat(log.fileno()).st_size
    api.base = None
    process = subprocess.Popen(
        [str(binary), "--config", str(config)], stdout=log, stderr=subprocess.STDOUT,
        env=os.environ | {"NTD_UPDATE_CHECK": "0"},
    )
    try:
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RuntimeError(f"benchmark daemon exited with {process.returncode}")
            if api.base is None:
                with open(log.name) as output:
                    output.seek(offset)
                    address = re.search(r"listening on (http://127\.0\.0\.1:\d+)", output.read())
                if address is None:
                    time.sleep(0.05)
                    continue
                api.base = address.group(1)
            try:
                api.request("/transmission/rpc", {"method": "session-get", "arguments": {}}, timeout=1)
                return process
            except (urllib.error.URLError, TimeoutError, ConnectionError):
                time.sleep(0.05)
        raise TimeoutError("benchmark daemon did not become ready")
    except BaseException:
        stop(process)
        raise


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def checking_window(api, ids):
    if not ids:
        return 0
    deadline = time.monotonic() + 30
    requested = set()
    observed = set()
    while time.monotonic() < deadline:
        rows = api.rows()
        errors = {i: rows[i].get("error") for i in ids
                  if rows[i].get("error") or rows[i].get("state") == "error"}
        if errors:
            raise RuntimeError(f"verification fixtures failed: {errors}")
        active = {i for i in ids if rows[i].get("verification") == "checking"}
        observed.update(i for i in ids if rows[i].get("verification") in ("queued", "checking"))
        if len(active) == len(ids):
            return len(active)
        ready = [i for i in ids if i not in active and i not in requested]
        if ready:
            api.rpc("torrent-verify", {"ids": ready})
            requested.update(ready)
        elif set(ids) <= observed and all(
                rows[i].get("verification") in (None, "idle") for i in ids):
            raise RuntimeError("checks finished before overlapping; increase --verification-mib")
        time.sleep(0.01)
    raise TimeoutError("could not observe the requested concurrent verification window")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--description", required=True)
    parser.add_argument("--torrents", type=int, default=32)
    parser.add_argument("--files", type=int, default=192)
    parser.add_argument("--candidate-files", type=int, default=1)
    parser.add_argument("--samples", type=int, default=15)
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--verifiers", type=int, default=0)
    parser.add_argument("--verification-mib", type=int, default=8192,
                        help="Sparse bytes verified per checker in MiB (default: 8192)")
    parser.add_argument("--fixture-directory", type=Path,
                        help="Existing parent for disposable synthetic payloads")
    args = parser.parse_args()
    if (args.torrents < 1 or args.files < args.torrents or args.samples < 1
            or args.warmup < 0 or args.verifiers < 0 or args.verification_mib < 1
            or args.candidate_files < 1):
        parser.error("require files >= torrents >= 1, positive samples/MiB, nonnegative warmup/verifiers")
    binary = args.binary.resolve(strict=True)
    def capture(*command):
        return subprocess.check_output(command, cwd=ROOT, text=True)
    sha = capture("git", "rev-parse", "HEAD").strip()
    stamp = datetime.datetime.now().strftime("%Y-%d-%m-%H-%M-%S")
    archive = ROOT / ".bench-results" / "rpc-admission" / f"{stamp}-{sha[:5]}"
    archive.mkdir(parents=True)
    if subprocess.run(["git", "check-ignore", "-q", str(archive)], cwd=ROOT).returncode:
        raise SystemExit(".bench-results/ must be gitignored")
    (archive / "commit.txt").write_text(sha + "\n" + capture("git", "log", "-1", "--oneline"))
    patch = capture("git", "diff", "HEAD")
    for path in capture("git", "ls-files", "--others", "--exclude-standard").splitlines():
        if (ROOT / path).is_file():
            patch += subprocess.run(
                ["git", "diff", "--no-index", "--", "/dev/null", path],
                cwd=ROOT, text=True, stdout=subprocess.PIPE, check=False,
            ).stdout
    (archive / "changes.patch").write_text(patch)
    (archive / "benchmark.py").write_bytes(Path(__file__).read_bytes())
    with binary.open("rb") as file:
        digest = hashlib.file_digest(file, "sha256").hexdigest()
    (archive / "env.json").write_text(json.dumps({
        "host": platform.node(), "platform": platform.platform(),
        "python": platform.python_version(), "cpus": os.cpu_count(),
        "binary": str(binary), "binary_sha256": digest,
        "binary_version": capture(str(binary), "--version").strip(),
        "settings": {key: str(value) if isinstance(value, Path) else value
                     for key, value in vars(args).items()},
    }, indent=2) + "\n")
    hardware = [("lscpu",), ("free", "-h")] if platform.system() == "Linux" else [
        ("sysctl", "-n", "hw.model", "hw.ncpu", "hw.memsize"),
    ]
    environment = "\n".join(
        capture(*command) for command in hardware + [("rustc", "-Vv"), ("cargo", "-V")]
    )
    fixture_parent = args.fixture_directory or archive
    environment += "\n" + capture("df", "-h", str(fixture_parent))
    if shutil.which("findmnt"):
        environment += "\n" + capture(
            "findmnt", "-T", str(fixture_parent), "-o", "TARGET,SOURCE,FSTYPE"
        )
    (archive / "env.txt").write_text(environment)
    (archive / "description.md").write_text(
        args.description + f"\n\nDistinct paused additions with {args.candidate_files} files "
        "per incoming torrent through Transmission RPC. "
        "Fixture construction, initial additions, and restart excluded from sample timings. "
        "Existing and incoming payloads are synthetic. Optional sparse verification files "
        "exercise real reads/hashing; active counts are sampled immediately before/after each add. "
        "No CPU pinning or cache eviction. Quantiles describe this run, not population confidence.\n"
    )
    print(f"Archive: {archive}", flush=True)
    # State stays local even when disposable payloads are placed on a network share.
    with tempfile.TemporaryDirectory(prefix="nt-rpc-state-", dir=archive) as state_tmp, \
            tempfile.TemporaryDirectory(prefix="nt-rpc-payload-", dir=args.fixture_directory or archive) as payload_tmp, \
            (archive / "daemon.log").open("w") as log:
        state = Path(state_tmp).resolve()
        root = Path(payload_tmp).resolve()
        config = state / "benchmark.toml"
        config.write_text(
            f"state_dir = {json.dumps(str(state / 'library'))}\n"
            f"download_dir = {json.dumps(str(root))}\n"
            '[rpc]\nbind = "127.0.0.1:0"\n'
            "[web]\nenabled = true\n[update]\ncheck = false\n"
            "[engine]\nlisten_port = 0\nenable_dht = false\nenable_pex = false\n"
            "enable_lsd = false\nenable_trackers = false\nenable_portmap = false\n"
            "disk_threads = 4\nactive_checking = 0\nactive_downloads = 3\nactive_seeds = 5\n"
        )
        api = API()
        process = start(binary, config, api, log)
        samples = []
        overlapping = []
        try:
            for index in range(args.torrents):
                count = args.files // args.torrents + int(index < args.files % args.torrents)
                api.add(metainfo(root, f"existing-{index:06}", count), root)
            ids = [api.add(metainfo(root, f"verify-{i}", verification_mib=args.verification_mib), root)
                   for i in range(args.verifiers)]
            candidates = [metainfo(root, f"incoming-{i:06}", args.candidate_files)
                          for i in range(args.warmup + args.samples)]
            stop(process)
            started = time.monotonic_ns()
            process = start(binary, config, api, log)
            (archive / "startup.json").write_text(json.dumps({
                "elapsed_ns": time.monotonic_ns() - started,
                "torrents": args.torrents + args.verifiers, "payload_files": args.files + args.verifiers,
            }) + "\n")
            with (archive / "results.jsonl").open("w") as results:
                for index, candidate in enumerate(candidates):
                    before = checking_window(api, ids)
                    began = time.monotonic_ns()
                    torrent_id = api.add(candidate, root)
                    elapsed_ns = time.monotonic_ns() - began
                    rows = api.rows()
                    after = sum(rows[i].get("verification") == "checking" for i in ids)
                    if any(row.get("state") not in ("paused", "checking", "queued", "error")
                           or row.get("total_downloaded", 0) != 0 for row in rows.values()):
                        raise RuntimeError("fixture left paused verification or downloaded payload")
                    if any(row.get("error") for row in rows.values()):
                        raise RuntimeError("a synthetic fixture reported a storage or verification error")
                    row = {"sample": index - args.warmup, "id": torrent_id, "elapsed_ns": elapsed_ns,
                           "checking_before": before, "checking_after": after}
                    results.write(json.dumps(row) + "\n")
                    results.flush()
                    if index >= args.warmup:
                        samples.append(elapsed_ns / 1e6)
                        if args.verifiers and min(before, after) >= args.verifiers:
                            overlapping.append(elapsed_ns / 1e6)
                        print(json.dumps(row), flush=True)
        finally:
            stop(process)
        ordered = sorted(samples)
        summary = {
            "samples": len(samples), "median_ms": statistics.median(samples),
            "p95_ms": ordered[min(len(ordered) - 1, (95 * len(ordered) + 99) // 100 - 1)],
            "min_ms": min(samples), "max_ms": max(samples),
            "under_one_second": sum(value < 1000 for value in samples),
            "verification_at_both_snapshots": len(overlapping),
            "median_ms_both_snapshots": statistics.median(overlapping) if overlapping else None,
        }
        (archive / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
