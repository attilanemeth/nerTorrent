#!/usr/bin/env python3
"""Import a saved Transmission inventory into ntd, always paused."""
import argparse
import base64
import collections
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import runpy
import tarfile
import tempfile
import urllib.error
import urllib.request


SCRIPT_DIR = Path(__file__).resolve().parent
BASE = Path(os.environ.get("NTD_MIGRATION_DIR", SCRIPT_DIR))
config = runpy.run_path(str(SCRIPT_DIR / "migration_config.py"))


def decode_metainfo(raw):
    offset = 0
    info_bytes = None

    def value(depth=0):
        nonlocal offset, info_bytes
        if depth > 64:
            raise ValueError("bencode nesting limit")
        kind = raw[offset:offset + 1]
        if kind == b"i":
            end = raw.index(b"e", offset)
            result = int(raw[offset + 1:end])
            offset = end + 1
            return result
        if kind in (b"d", b"l"):
            offset += 1
            result = {} if kind == b"d" else []
            while raw[offset:offset + 1] != b"e":
                if offset >= len(raw):
                    raise ValueError("truncated bencode")
                if kind == b"d":
                    key = value(depth + 1)
                    if not isinstance(key, bytes) or key in result:
                        raise ValueError("invalid or duplicate dictionary key")
                    start = offset
                    result[key] = value(depth + 1)
                    if depth == 0 and key == b"info":
                        info_bytes = raw[start:offset]
                else:
                    result.append(value(depth + 1))
            offset += 1
            return result
        end = raw.index(b":", offset)
        length = int(raw[offset:end])
        offset = end + 1
        if length < 0 or offset + length > len(raw):
            raise ValueError("invalid string length")
        result = raw[offset:offset + length]
        offset += length
        return result

    meta = value()
    if offset != len(raw) or info_bytes is None:
        raise ValueError("invalid metainfo")
    return meta, info_bytes


def metainfo_files(meta):
    info = meta[b"info"]
    # V2-only file trees need a separate layout conversion; do not guess.
    if b"pieces" not in info:
        raise ValueError("v2-only metainfo requires manual layout review")
    name = info.get(b"name.utf-8", info.get(b"name")).decode("utf-8")
    files = []
    for entry in info.get(b"files", [{b"length": info.get(b"length")}]):
        parts = entry.get(b"path.utf-8", entry.get(b"path", []))
        parts = [name] + [part.decode("utf-8") for part in parts]
        if any(part in ("", ".", "..") or "/" in part or "\\" in part or "\0" in part
               for part in parts):
            raise ValueError("file path needs manual review")
        if not isinstance(entry[b"length"], int) or entry[b"length"] < 0:
            raise ValueError("invalid file length")
        files.append(("/".join(parts), entry[b"length"]))
    return files


def atomic_json(path, data):
    fd, name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
    temporary = Path(name)
    try:
        with os.fdopen(fd, "w") as stream:
            json.dump(data, stream, indent=2)
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        temporary.unlink(missing_ok=True)


def preflight(args):
    inventory = json.loads(args.inventory.read_text())
    wanted = {row["hashString"].lower(): row for row in inventory["torrents"]}
    if len(wanted) != len(inventory["torrents"]):
        raise ValueError("duplicate info hashes in inventory")
    candidates = collections.defaultdict(list)
    archive_errors = []
    with tarfile.open(args.archive, "r:gz") as archive:
        for member in archive:
            if not member.isfile() or not member.name.endswith(".torrent"):
                continue
            if member.size > 32 * 1024 * 1024:
                archive_errors.append({"member": member.name, "error": "oversized metainfo"})
                continue
            raw = archive.extractfile(member).read()
            try:
                meta, info = decode_metainfo(raw)
                hashes = [hashlib.sha1(info).hexdigest()]
                if meta[b"info"].get(b"meta version") == 2:
                    hashes.append(hashlib.sha256(info).hexdigest()[:40])
                for digest in hashes:
                    if digest in wanted:
                        candidates[digest].append((member.name, raw, meta))
            except (ValueError, KeyError, TypeError, IndexError) as error:
                archive_errors.append({"member": member.name, "error": str(error)})
    ready, skipped = [], []
    for digest, row in wanted.items():
        base = {"hash": digest, "name": row["name"], "download_dir": row["downloadDir"]}
        matches = candidates[digest]
        preferred = [m for m in matches if PurePosixPath(m[0]).name
                     == PurePosixPath(row["torrentFile"]).name]
        matches = preferred or matches
        if not matches:
            skipped.append({**base, "reason": "metainfo missing from archive"})
            continue
        if len(matches) > 1 and len({hashlib.sha256(m[1]).digest() for m in matches}) > 1:
            skipped.append({**base, "reason": "ambiguous metainfo copies"})
            continue
        member, raw, meta = matches[0]
        try:
            files = metainfo_files(meta)
        except (ValueError, KeyError, AttributeError, UnicodeError) as error:
            skipped.append({**base, "reason": str(error)})
            continue
        expected = [(f["name"], f["length"]) for f in row["files"]]
        if files != expected:
            skipped.append({**base, "reason": "Transmission filenames differ from metainfo",
                            "metainfo_files": files, "transmission_files": expected})
            continue
        if not PurePosixPath(row["downloadDir"]).is_absolute():
            skipped.append({**base, "reason": "relative download directory"})
            continue
        if len(row["fileStats"]) != len(files):
            skipped.append({**base, "reason": "file selection length mismatch"})
            continue
        ready.append({**base, "archive_member": member,
                      "metainfo_sha256": hashlib.sha256(raw).hexdigest(),
                      "files": files, "file_stats": row["fileStats"],
                      "labels": row.get("labels", []),
                      "was_complete": row["leftUntilDone"] == 0})
    plan = {"source": inventory["source"],
            "inventory_sha256": hashlib.sha256(args.inventory.read_bytes()).hexdigest(),
            "archive_sha256": hashlib.sha256(args.archive.read_bytes()).hexdigest(),
            "ready": ready, "skipped": skipped, "archive_errors": archive_errors}
    if args.plan.exists():
        raise ValueError("plan already exists")
    atomic_json(args.plan, plan)
    print(json.dumps({"ready": len(ready), "skipped": len(skipped),
                      "skip_reasons": dict(collections.Counter(r["reason"] for r in skipped)),
                      "archive_errors": len(archive_errors), "plan": str(args.plan)}, indent=2))


class RPCRejected(RuntimeError):
    pass


class RPCSessionRequired(RuntimeError):
    pass


class RPCSessionChanged(RuntimeError):
    """A mutation was not replayed after its session token changed."""

    def __init__(self, expected_token, actual_token):
        self.expected_sha256 = _token_fingerprint(expected_token)
        self.actual_sha256 = _token_fingerprint(actual_token)
        self.mutation_replayed = False
        self.mutation_accepted = False
        self.definitive_rejection = True
        super().__init__(
            "RPC session rejected the mutation before acceptance; it was not replayed "
            f"(expected {self.expected_sha256}, actual {self.actual_sha256})"
        )


def _token_fingerprint(token):
    return hashlib.sha256(token.encode()).hexdigest() if token else None


class RPC:
    def __init__(self, url, timeout=120):
        self.url = url
        self.timeout = timeout
        self.headers = {
            "Content-Type": "application/json",
            "Authorization": "Basic " + base64.b64encode(
                os.environ["MIGRATION_AUTH"].encode()).decode(),
        }
        self.last_session_fingerprint = None
        self.session_changed_after_accept = False

    def negotiate(self):
        """Capture a session token using a read-only call on this client."""
        self.call("session-get", {})
        token = self.headers.get("X-Transmission-Session-Id")
        if not token:
            raise RPCSessionRequired("daemon did not provide a session token")
        return token

    def call(self, method, arguments, *, allow_session_retry=True, expected_session_id=None):
        request = json.dumps({"method": method, "arguments": arguments}).encode()
        request_headers = dict(self.headers)
        if expected_session_id is not None:
            request_headers["X-Transmission-Session-Id"] = expected_session_id
        for _ in range(2):
            try:
                with urllib.request.urlopen(
                    urllib.request.Request(self.url, request, request_headers), timeout=self.timeout
                ) as reply:
                    response_token = reply.headers.get("X-Transmission-Session-Id")
                    if response_token:
                        self.last_session_fingerprint = _token_fingerprint(response_token)
                        if (expected_session_id is not None
                                and response_token != expected_session_id):
                            self.session_changed_after_accept = True
                    result = json.load(reply)
            except urllib.error.HTTPError as error:
                token = error.headers.get("X-Transmission-Session-Id")
                if error.code == 409:
                    if not allow_session_retry or expected_session_id is not None:
                        raise RPCSessionChanged(expected_session_id, token) from None
                    if token:
                        self.headers["X-Transmission-Session-Id"] = token
                        request_headers = dict(self.headers)
                        continue
                raise RuntimeError(f"RPC HTTP {error.code}") from None
            if result.get("result") != "success":
                raise RPCRejected(f'{method}: {result.get("result")}')
            return result["arguments"]
        raise RuntimeError("RPC session negotiation failed")


def import_paused(args):
    plan = json.loads(args.plan.read_text())
    if hashlib.sha256(args.archive.read_bytes()).hexdigest() != plan["archive_sha256"]:
        raise ValueError("archive changed after preflight")
    rpc = RPC(args.url)
    session = rpc.call("session-get", {})
    if "nertorrent" not in session.get("version", ""):
        raise ValueError("destination is not ntd")
    if session.get("incomplete-dir-enabled"):
        raise ValueError("disable the destination incomplete directory before importing")
    if any(row.get("root_name") for row in plan["ready"]) and session.get("nt-root-name-supported") is not True:
        raise ValueError("destination does not support renamed-root imports")
    existing = rpc.call("torrent-get", {"fields": ["id", "hashString", "downloadDir", "status"]})["torrents"]
    if args.journal.exists():
        journal = json.loads(args.journal.read_text())
        if journal["destination"] != args.url or journal["plan"] != str(args.plan):
            raise ValueError("journal belongs to a different migration")
        known = {row["hash"]: row for row in journal["imported"]}
        if len(existing) != len(known):
            raise ValueError("destination changed; reconcile the import journal first")
        for row in existing:
            saved = known.get(row["hashString"].lower())
            if not saved or row["id"] != saved["id"] or row["status"] != 0:
                raise ValueError("destination identity or paused state changed")
            if PurePosixPath(row["downloadDir"]) != PurePosixPath(saved["download_dir"]):
                raise ValueError("destination download directory changed")
    else:
        if existing:
            raise ValueError("destination must be empty for the initial import")
        journal = {"destination": args.url, "imported": [], "failed": [], "plan": str(args.plan)}
        atomic_json(args.journal, journal)
    completed = {row["hash"] for row in journal["imported"]}
    rejected = {row["hash"] for row in journal["failed"]}
    with tarfile.open(args.archive, "r:gz") as archive:
        for row in plan["ready"]:
            if row["hash"] in completed or row["hash"] in rejected:
                continue
            raw = archive.extractfile(row["archive_member"]).read()
            if hashlib.sha256(raw).hexdigest() != row["metainfo_sha256"]:
                raise ValueError("metainfo changed")
            arguments = {"metainfo": base64.b64encode(raw).decode(), "paused": True,
                         "download-dir": row["download_dir"], "labels": row["labels"]}
            if row.get("root_name"):
                arguments["nt-root-name"] = row["root_name"]
            for key, predicate in [
                ("files-unwanted", lambda f: not f["wanted"]),
                ("priority-low", lambda f: f["priority"] == -1),
                ("priority-high", lambda f: f["priority"] == 1),
            ]:
                indices = [i for i, f in enumerate(row["file_stats"]) if predicate(f)]
                if indices:
                    arguments[key] = indices
            try:
                result = rpc.call("torrent-add", arguments)
                added = result.get("torrent-added")
                if not added:
                    raise RuntimeError("unexpected duplicate instead of an added torrent")
                if added["hashString"].lower() != row["hash"]:
                    raise RuntimeError("destination returned a different info hash")
                journal["imported"].append({"hash": row["hash"], "id": added["id"],
                                            "download_dir": row["download_dir"],
                                            "was_complete": row["was_complete"]})
                atomic_json(args.journal, journal)
            except RPCRejected as error:
                journal["failed"].append({"hash": row["hash"], "error": str(error)})
                atomic_json(args.journal, journal)
                print(f'Rejected torrent {row["hash"]}: {error}', flush=True)
                continue
            except Exception:
                # An uncertain reply may follow a successful add. Reconcile before retrying.
                atomic_json(args.journal, journal)
                raise
            if len(journal["imported"]) % 50 == 0:
                print(f'Imported {len(journal["imported"])} paused torrents', flush=True)
    print(json.dumps({"imported": len(journal["imported"]), "failed": len(journal["failed"]),
                      "journal": str(args.journal)}))


def audit(args):
    plan = json.loads(args.plan.read_text())
    journal = json.loads(args.journal.read_text())
    planned = {row["hash"]: row for row in plan["ready"]}
    rpc = RPC(args.url)
    if journal["destination"] != args.url:
        raise ValueError("destination differs from journal")
    accepted, problems = [], []
    imported = journal["imported"]
    for start in range(0, len(imported), 25):
        batch = imported[start:start + 25]
        result = rpc.call("torrent-get", {
            "ids": [r["id"] for r in batch],
            "fields": ["id", "hashString", "downloadDir", "status", "files",
                       "fileStats", "downloadedEver", "error", "errorString"],
        })
        actual = {row["id"]: row for row in result["torrents"]}
        for saved in batch:
            row = actual.get(saved["id"])
            expected = planned[saved["hash"]]
            failures = []
            if not row:
                failures.append("destination row missing")
            else:
                if row["hashString"].lower() != saved["hash"]:
                    failures.append("info hash differs")
                if PurePosixPath(row["downloadDir"]) != PurePosixPath(expected["download_dir"]):
                    failures.append("download directory differs")
                if row["status"] != 0:
                    failures.append("torrent is not paused")
                if row["downloadedEver"] != 0:
                    failures.append("destination has recorded downloads")
                if row["error"] != 0:
                    failures.append(row["errorString"])
                files = [[f["name"], f["length"]] for f in row["files"]]
                if files != expected["files"]:
                    failures.append("destination filenames or lengths differ")
                selection = [(f["wanted"], f["priority"]) for f in row["fileStats"]]
                wanted = [(f["wanted"], f["priority"]) for f in expected["file_stats"]]
                if selection != wanted:
                    failures.append("file selection differs")
            if failures:
                problems.append({**saved, "problems": failures})
            else:
                accepted.append(saved)
    report = {"destination": args.url, "accepted": accepted, "problems": problems}
    atomic_json(args.audit, report)
    print(json.dumps({"accepted": len(accepted), "problems": len(problems),
                      "report": str(args.audit)}, indent=2))


def verify_paused(args):
    report = json.loads(args.audit.read_text())
    if report["destination"] != args.url:
        raise ValueError("audit belongs to another destination")
    rpc = RPC(args.url)
    log_path = args.audit.with_name("transmission-awak-verification.json")
    if log_path.exists():
        raise ValueError("verification already submitted; inspect its journal")
    log = {"destination": args.url, "requested": []}
    atomic_json(log_path, log)
    for start in range(0, len(report["accepted"]), 25):
        batch = report["accepted"][start:start + 25]
        ids = [row["id"] for row in batch]
        current = rpc.call("torrent-get", {"ids": ids, "fields": ["id", "hashString", "status"]})["torrents"]
        expected = {row["id"]: row["hash"] for row in batch}
        if len(current) != len(batch) or any(
            row["status"] != 0 or row["hashString"].lower() != expected.get(row["id"])
            for row in current
        ):
            raise ValueError("torrent identity or paused state changed after audit")
        # ntd preserves the paused flag throughout a recheck.
        rpc.call("torrent-verify", {"ids": ids})
        log["requested"].extend(batch)
        atomic_json(log_path, log)
        print(f'Recheck requested for {len(log["requested"])} paused torrents', flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["preflight", "import", "audit", "verify"])
    parser.add_argument("--inventory", type=Path, default=BASE / "transmission-awak-export.json")
    parser.add_argument("--archive", type=Path, default=config["ARCHIVE"])
    parser.add_argument("--plan", type=Path, default=config["PLAN"])
    parser.add_argument("--journal", type=Path, default=BASE / "transmission-awak-import.json")
    parser.add_argument("--audit", type=Path, default=BASE / "transmission-awak-audit.json")
    parser.add_argument("--url", default=config["URL"] + "/transmission/rpc")
    args = parser.parse_args()
    if args.action == "preflight":
        preflight(args)
    elif args.action == "import":
        import_paused(args)
    elif args.action == "audit":
        audit(args)
    else:
        verify_paused(args)


if __name__ == "__main__":
    main()
