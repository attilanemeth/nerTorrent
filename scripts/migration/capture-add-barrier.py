#!/usr/bin/env python3
"""Capture reconciliation evidence for stopped legacy inline-add producers.

This barrier is specific to the serial Transmission add service in ntd xav8.
It does not cover URL fetches or daemons with concurrent RPC admission.
"""

import argparse
import base64
import datetime
import fcntl
import hashlib
import json
import os
from pathlib import Path
import runpy
import subprocess
import tarfile
import urllib.request


def instance(command):
    observed = subprocess.run(
        command, check=True, capture_output=True, text=True, timeout=30
    )
    value = json.loads(observed.stdout)
    if (
        not isinstance(value.get("boot_id"), str)
        or not value["boot_id"]
        or type(value.get("pid")) is not int
        or value["pid"] <= 0
        or type(value.get("start_ticks")) is not int
        or value["start_ticks"] < 0
    ):
        raise RuntimeError("instance provider returned an invalid process identity")
    return value


def post(url, body, headers, timeout=120):
    request = urllib.request.Request(
        url, data=json.dumps(body).encode(), headers=headers
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.load(response)


def snapshot(origin, headers):
    result = post(
        origin + "/api/v1/cmd/get_snapshot",
        {},
        {**headers, "X-NT-Request": "1"},
    )
    return {
        int(key): value["row"]
        for key, value in result["snapshot"]["torrents"].items()
    }


def audit(rpc, torrent_id, expected):
    result = rpc.call(
        "torrent-get",
        {
            "ids": [torrent_id],
            "fields": [
                "id", "hashString", "downloadDir", "files",
                "fileStats", "nt-seed-only", "labels",
            ],
        },
    )["torrents"]
    if len(result) != 1:
        raise RuntimeError("the barrier torrent disappeared")
    row = result[0]
    if (
        row["hashString"].lower() != expected["hash"]
        or Path(row["downloadDir"]) != Path(expected["download_dir"])
        or [[f["name"], f["length"]] for f in row["files"]] != expected["files"]
        or row["labels"] != expected["labels"]
        or [(f["wanted"], f["priority"]) for f in row["fileStats"]]
        != [(f["wanted"], f["priority"]) for f in expected["file_stats"]]
        or not row["nt-seed-only"]
    ):
        raise RuntimeError("the barrier torrent differs from its audited plan")
    return {
        **row,
        "fileStats": [
            {"wanted": f["wanted"], "priority": f["priority"]}
            for f in row["fileStats"]
        ],
    }


def capture(args):
    origin = args.url.rstrip("/")
    destination = origin + "/transmission/rpc"
    base = args.data_dir
    library = runpy.run_path(str(Path(__file__).with_name("migrate-transmission.py")))
    command = json.loads(args.instance_command)
    if not isinstance(command, list) or not command or not all(
        isinstance(part, str) and part for part in command
    ):
        raise RuntimeError("instance command must be a nonempty JSON argv array")
    with (
        (base / "transmission-full-migration.lock").open("a") as lock,
        (base / "transmission-awak-cross-seeds.lock").open("a") as earlier_lock,
    ):
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(earlier_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        controller = json.loads(
            (base / "transmission-full-migration-controller.json").read_text()
        )
        if (Path("/proc") / str(controller["pid"])).exists():
            raise RuntimeError("the legacy controller must have exited")
        report = json.loads((base / "transmission-full-migration.json").read_text())
        if report["destination"] != destination:
            raise RuntimeError("journal destination differs from the requested server")
        attempts = report.get("ambiguous_adds", {})
        if not attempts or report.get("pipeline", {}).get("importing_hash"):
            raise RuntimeError("expected quarantined attempts and no active add intent")
        plans = {
            row["hash"]: row
            for name in (
                "transmission-awak-plan.json", "transmission-extra-import-plan.json"
            )
            for row in json.loads((base / name).read_text())["ready"]
        }
        rpc = library["RPC"](destination)
        before_instance = instance(command)
        session = rpc.call("session-get", {})
        if (
            "nertorrent" not in session.get("version", "")
            or session["download-queue-size"] != 3
            or session["seed-queue-size"] != 5
        ):
            raise RuntimeError("daemon identity or queue settings differ")
        if instance(command) != before_instance:
            raise RuntimeError("daemon changed during session negotiation")
        bound_headers = rpc.headers.copy()
        if not bound_headers.get("X-Transmission-Session-Id"):
            raise RuntimeError("session negotiation returned no binding token")
        before = snapshot(origin, rpc.headers)
        row = before[args.barrier_id]
        if (
            row["state"] != "paused"
            or not row.get("seed_only")
            or row.get("verification", "idle") != "idle"
            or row.get("pieces_check_total", 0) != 0
        ):
            raise RuntimeError("the barrier torrent must already be paused and read-only")
        expected = plans[row["info_hash"]]
        before_audit = audit(rpc, args.barrier_id, expected)
        raw = None
        with tarfile.open(args.archive, "r:gz") as archive:
            member = archive.getmember(expected["archive_member"])
            if not member.isfile() or member.size > 32 * 1024 * 1024:
                raise RuntimeError("invalid barrier metainfo archive member")
            raw = archive.extractfile(member).read()
        if hashlib.sha256(raw).hexdigest() != expected["metainfo_sha256"]:
            raise RuntimeError("barrier metainfo differs from the saved plan")
        arguments = {
            "metainfo": base64.b64encode(raw).decode(),
            "download-dir": expected["download_dir"],
            "paused": True,
            "nt-seed-only": True,
            "labels": expected["labels"],
        }
        if expected.get("root_name"):
            arguments["nt-root-name"] = expected["root_name"]
        # Send once with the negotiated token. A 409 must abort this capture,
        # rather than replay the mutation against a replacement daemon.
        result = post(
            destination,
            {"method": "torrent-add", "arguments": arguments},
            bound_headers,
        )
        duplicate = result.get("arguments", {}).get("torrent-duplicate", {})
        if (
            result.get("result") != "success"
            or duplicate.get("id") != args.barrier_id
            or duplicate.get("hashString", "").lower() != expected["hash"]
        ):
            raise RuntimeError("the barrier did not return the expected duplicate")
        after = snapshot(origin, rpc.headers)
        if instance(command) != before_instance:
            raise RuntimeError("daemon changed across the barrier")
        identities = lambda rows: {i: r["info_hash"] for i, r in rows.items()}
        if identities(after) != identities(before):
            raise RuntimeError("library identities changed across the barrier; reconcile again")
        if audit(rpc, args.barrier_id, expected) != before_audit:
            raise RuntimeError("barrier torrent mapping or settings changed")
        if any(
            after[args.barrier_id].get(key) != row.get(key)
            for key in ("state", "seed_only", "downloaded", "total_downloaded")
        ):
            raise RuntimeError("barrier torrent activity changed")
        present = {r["info_hash"] for r in after.values()}
        absent = sorted(set(attempts) - present)
        receipt = {
            "version": 1,
            "kind": "legacy-inline-add-barrier",
            "destination": destination,
            "observed_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "instance": before_instance,
            "barrier": {
                "id": args.barrier_id,
                "hash": expected["hash"],
                "outcome": "torrent-duplicate",
            },
            "attempts": {digest: attempts[digest] for digest in absent},
            "absent_hashes": absent,
        }
        if args.output.exists():
            raise RuntimeError("receipt output already exists")
        library["atomic_json"](args.output, receipt)
        args.output.chmod(0o600)
        print(json.dumps({"receipt": str(args.output), "confirmed_absent": len(absent)}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--url", required=True, help="Daemon origin, without the RPC path")
    parser.add_argument("--instance-command", required=True, help="JSON argv of a live identity provider")
    parser.add_argument("--barrier-id", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--legacy-inline-xav8", action="store_true", required=True,
        help="Attest that the stopped producer used inline adds against serial xav8 admission",
    )
    args = parser.parse_args()
    if "MIGRATION_AUTH" not in os.environ:
        parser.error("MIGRATION_AUTH must be set")
    capture(args)


if __name__ == "__main__":
    main()
