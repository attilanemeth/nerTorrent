#!/usr/bin/env python3
"""Import located torrents, verify paused payloads, then resume safe seeds/downloads."""
import argparse
import base64
import collections
import concurrent.futures
import copy
import fcntl
import hashlib
import http.client
import json
import os
from pathlib import Path, PurePosixPath
import re
import runpy
import signal
import tarfile
import time

SCRIPT_DIR = Path(__file__).resolve().parent
BASE = Path(os.environ.get("NTD_MIGRATION_DIR", SCRIPT_DIR))
api = runpy.run_path(str(SCRIPT_DIR / "ntd-migration-api.py"))
recovery = runpy.run_path(str(SCRIPT_DIR / "migration_recovery.py"))
rpc, snapshot = api["rpc"], api["snapshot"]
VerificationBatch = api["VerificationBatch"]
complete, atomic_json, emit = api["complete"], api["atomic_json"], api["emit"]
ARCHIVE = api["ARCHIVE"]
PLAN = api["PLAN"]
EXTRA_PLAN = api["EXTRA_PLAN"]
REPORT = api["REPORT"]
COMPAT_MOUNT = api["COMPAT_MOUNT"]
RPCRejected = api["library"]["RPCRejected"]
RPCSessionChanged = api["library"]["RPCSessionChanged"]
RPCSessionRequired = api["library"]["RPCSessionRequired"]
AUDIO = {".mp3", ".flac", ".m4a", ".ogg", ".opus", ".wav", ".aac", ".ape", ".wma"}
BATCH_SIZE = 4
QUARANTINE_TIMEOUT = 14400
RPC_TIMEOUT = 600
BACKPRESSURE_MARKERS = (
    "busy with another large import",
    "add preparation queue is full",
    "daemon is busy",
    "retry shortly",
    "backpressure",
    "queue is full",
)


def _is_backpressure(error):
    text = str(error).lower()
    return any(marker in text for marker in BACKPRESSURE_MARKERS)

# Mutating commands can queue behind a slow add in the daemon. Both clients
# need the same allowance; the independent snapshot transport keeps its timeout.
rpc.timeout = RPC_TIMEOUT


class Deferred(RuntimeError):
    pass


class StopRequested(RuntimeError):
    pass


class RecoveryRejected(RuntimeError):
    pass


class WaitingForOwner(Deferred):
    def __init__(self, torrent_id):
        self.torrent_id = torrent_id
        super().__init__(f"waiting for owner {torrent_id} verification")


class VerificationWindow:
    """Keep independently started checks within one controller-owned window."""

    def __init__(self, batch):
        self.batches = [batch]
        self.results = {}

    @property
    def pending(self):
        return {i for batch in self.batches for i in batch.pending}

    @property
    def requesting(self):
        return {i for batch in self.batches for i in batch.requesting}

    @property
    def uncertain(self):
        return {i: error for batch in self.batches
                for i, error in batch.uncertain.items()}

    @property
    def ids(self):
        return tuple(sorted(self.pending))

    @property
    def done(self):
        return not self.pending

    def poll(self):
        settled = {}
        self.results = {}
        for batch in self.batches:
            finished = batch.poll()
            for torrent_id, row in list(finished.items()):
                if checking(row):
                    # The helper reports errors immediately, but the daemon may
                    # still own a check slot. Keep validating it until truly idle.
                    batch.pending.add(torrent_id)
                    batch.results.pop(torrent_id, None)
                    finished.pop(torrent_id)
            time_pending = batch.pending - set(batch.uncertain)
            if time_pending and time.monotonic() >= batch._deadline:
                raise RuntimeError(f"verification timeout: {sorted(time_pending)}")
            settled.update(finished)
            self.results.update(batch.results)
        self.batches = [batch for batch in self.batches if not batch.done]
        return settled


def canonical(path):
    value = PurePosixPath(path)
    try:
        return str(PurePosixPath("/common/crash", value.relative_to("/home/ftp/crash")))
    except ValueError:
        return str(value)


def checking(row):
    """Treat either phase or legacy in-flight counters as unsettled work."""
    return (row.get("verification", "idle") != "idle"
            or row["state"] == "checking" or row.get("pieces_check_total", 0) > 0)


def verification_summary(row):
    return {key: row.get(key) for key in (
        "state", "verification", "pieces_checked", "pieces_check_total",
        "pieces_have", "pieces_total", "verified_bytes", "total_bytes",
        "downloaded", "total_downloaded", "error",
    )}


class Migration:
    def __init__(self):
        original = json.loads(PLAN.read_text())
        extra = json.loads(EXTRA_PLAN.read_text())
        self.expected = {r["hash"]: r for r in original["ready"] + extra["ready"]}
        self.extra_hashes = {r["hash"] for r in extra["ready"]}
        self.report = json.loads(REPORT.read_text()) if REPORT.exists() else {
            "destination": rpc.url, "torrents": {}, "unresolved": extra["unresolved"],
            "phase": "import", "converted_owners": [],
        }
        if self.report["destination"] != rpc.url or extra["destination"] != rpc.url:
            raise RuntimeError("destination changed")
        self.instance_identity = api["instance_identity"]
        self.proof_verifier = api["proof_verifier"]
        saved_requeued = self.report.get("requeued_adds")
        if saved_requeued is None:
            # Older journals persisted only the pipeline mirror.
            saved_requeued = self.report.get("pipeline", {}).get("requeued_adds", [])
        self.requeued = collections.deque(saved_requeued)
        # Scheduling is transient; the durable queue retains intent until a
        # definite outcome. In particular, issuing/unknown work is not retryable.
        self.requeue_taken = set()
        self.stop_requested = False
        self.stop_announced = False
        VerificationBatch.__init__.__globals__["submit_guard"] = self._check_stop
        recovery["recover_issuing_attempt"](self.report)
        self.active = None
        self.ready = collections.deque()
        self.checked = {}
        self.requesting = []
        self.quarantined = set()
        self.quarantine_errors = {}
        self.quarantine_deadlines = {}
        self.quarantine_timed_out = set()
        self.owner_candidates = []
        self.owner_admissions = 0
        self.importing = None
        self.current_session_token = None
        self.add_executor = None
        self.add_rpc = None
        self.raw = {}
        members = {r["archive_member"]: r for r in self.expected.values()}
        with tarfile.open(ARCHIVE, "r:gz") as archive:
            for member in archive:
                if member.name not in members:
                    continue
                row = members[member.name]
                raw = archive.extractfile(member).read()
                if hashlib.sha256(raw).hexdigest() != row["metainfo_sha256"]:
                    raise RuntimeError(f'metainfo changed: {member.name}')
                self.raw[row["hash"]] = raw
        if len(self.raw) != len(self.expected):
            raise RuntimeError("not all expected metainfo files are available")
        self.path_claims = collections.defaultdict(set)
        self.live = {}
        self.pipeline_recovered = False
        self.refresh()
        for torrent_id, row in self.live.items():
            if row["info_hash"] in self.expected:
                self.claim(torrent_id, row["info_hash"])
        self.recover_pipeline()
        self.pipeline_recovered = True
        self.refresh()

    def recover_pipeline(self):
        """Reconcile saved intent without turning an idle request into proof."""
        saved = self.report.get("pipeline", {})
        active = {i for i, row in self.live.items() if checking(row)}
        for torrent_id in active:
            row = self.live[torrent_id]
            if row["state"] not in ("paused", "error") or row["info_hash"] not in self.expected:
                raise RuntimeError(f"cannot adopt untracked or unpaused check: {torrent_id}")
        saved_requesting = set(saved.get("requesting_ids", []))
        uncertain = saved_requesting | set(saved.get("quarantined_ids", []))
        staged = list(dict.fromkeys(
            saved.get("lookahead_ids", []) + saved.get("requesting_ids", [])
        ))
        interrupted = set(
            saved.get("batch_ids", []) + saved.get("pending_ids", []) + staged + list(active)
        )
        importing = saved.get("importing_hash")
        if importing in self.expected:
            self.record(importing)["verified"] = False
        # An idle old ID is not evidence that a check survived a daemon restart.
        for record in self.report["torrents"].values():
            if record.get("id") in interrupted:
                record["verified"] = False
        for torrent_id in interrupted:
            row = self.live.get(torrent_id)
            if row is not None and row["info_hash"] in self.expected:
                self.record(row["info_hash"]).update(id=torrent_id, verified=False)

        errors = saved.get("quarantine_errors", {})
        timeouts = saved.get("quarantine_timeouts", {})
        for torrent_id in sorted(uncertain):
            self._set_quarantine(
                torrent_id,
                errors.get(str(torrent_id), "verification request outcome uncertain"),
                timeout=float(timeouts.get(str(torrent_id), QUARANTINE_TIMEOUT)),
            )
        for torrent_id in staged:
            if torrent_id in uncertain:
                continue
            row = self.live.get(torrent_id)
            if (torrent_id not in active and row is not None
                    and row["info_hash"] in self.expected
                    and row["state"] in ("paused", "error")):
                self.ready.append(torrent_id)

        # Ordinary interrupted batches retain their existing recovery semantics.
        # Saved request intent is different: only a fresh live row can adopt it.
        ordinary = sorted(active - uncertain)
        if ordinary:
            self.active = VerificationWindow(VerificationBatch(ordinary, adopt=True))
        for torrent_id in sorted(active & uncertain):
            self.adopt_quarantined(torrent_id)
        self._expire_quarantined()
        self.save()
        for torrent_id in sorted(active):
            self.audit(torrent_id, self.live[torrent_id]["info_hash"])
        self.poll_checks()

    def _set_quarantine(self, torrent_id, error, *, timeout=QUARANTINE_TIMEOUT):
        """Retain uncertain intent without admitting or confirming the idle ID."""
        if torrent_id not in self.quarantined:
            self.quarantine_deadlines[torrent_id] = (
                time.monotonic() + max(0.0, float(timeout))
            )
        self.quarantined.add(torrent_id)
        self.quarantine_errors[torrent_id] = str(error)
        self.checked.pop(torrent_id, None)
        self.ready = collections.deque(i for i in self.ready if i != torrent_id)
        row = self.live.get(torrent_id)
        digest = row["info_hash"] if row is not None else next((
            digest for digest, record in self.report["torrents"].items()
            if record.get("id") == torrent_id
        ), None)
        if digest in self.expected:
            self.record(digest).update(
                id=torrent_id, verified=False, blocked=str(error)
            )

    def _expire_quarantined(self):
        now = time.monotonic()
        expired = False
        for torrent_id in sorted(self.quarantined - self.quarantine_timed_out):
            if now < self.quarantine_deadlines.get(torrent_id, now + QUARANTINE_TIMEOUT):
                continue
            self.quarantine_timed_out.add(torrent_id)
            self._set_quarantine(
                torrent_id,
                "verification request outcome uncertain after timeout; manual reconciliation required",
            )
            emit("verification_quarantine_timed_out", id=torrent_id)
            expired = True
        if expired:
            self.save()

    def _register_batch(self, batch):
        if self.active is None:
            self.active = VerificationWindow(batch)
        else:
            if not isinstance(self.active, VerificationWindow):
                self.active = VerificationWindow(self.active)
            self.active.batches.append(batch)

    def adopt_quarantined(self, torrent_id):
        """Adopt one uncertain ID only if a new snapshot still shows it live."""
        if torrent_id not in self.quarantined:
            return False
        row = self.live.get(torrent_id)
        if row is None or not checking(row):
            return False
        digest = row["info_hash"]
        if digest not in self.expected or row["state"] not in ("paused", "error"):
            self._set_quarantine(
                torrent_id, "quarantined check changed identity or left paused state"
            )
            return False
        self.invalidate_check(torrent_id)
        self.audit(torrent_id, digest)
        try:
            batch = VerificationBatch([torrent_id], adopt=True, confirm_idle=False)
        except RuntimeError as error:
            self._set_quarantine(torrent_id, error)
            return False
        if torrent_id not in batch.confirmed:
            self._set_quarantine(
                torrent_id, "quarantined check became idle before adoption; intent retained"
            )
            return False
        self.quarantined.discard(torrent_id)
        self.quarantine_errors.pop(torrent_id, None)
        self.quarantine_deadlines.pop(torrent_id, None)
        self.quarantine_timed_out.discard(torrent_id)
        self._register_batch(batch)
        self._sync_requesting()
        self.save()
        emit("verification_quarantine_adopted", id=torrent_id, hash=digest)
        return True

    def save(self):
        now = time.monotonic()
        requesting_quarantine = self.quarantined - self.quarantine_timed_out
        errors = {
            str(i): self.quarantine_errors.get(i, "verification request outcome uncertain")
            for i in sorted(self.quarantined)
        }
        timeouts = {
            str(i): max(
                0.0, self.quarantine_deadlines.get(i, now + QUARANTINE_TIMEOUT) - now
            )
            for i in sorted(self.quarantined)
        }
        # The top-level queue is authoritative on restart. Keep the pipeline
        # field only as a compatibility mirror for older operators.
        self.report["requeued_adds"] = list(self.requeued)
        self.report["pipeline"] = {
            "batch_ids": list(self.active.ids) if self.active is not None else [],
            "pending_ids": sorted(self.active.pending) if self.active is not None else [],
            "lookahead_ids": list(self.ready),
            "requesting_ids": sorted(set(self.requesting) | requesting_quarantine),
            "quarantined_ids": sorted(self.quarantined),
            "quarantine_errors": errors,
            "quarantine_timeouts": timeouts,
            "importing_hash": self.importing,
            "requeued_adds": list(self.requeued),
            "max_active": BATCH_SIZE, "max_lookahead": None,
        }
        atomic_json(REPORT, self.report)

    def _pending_check_ids(self):
        # Idle quarantine is durable intent, not occupied daemon work. It must not
        # starve unrelated replenishment; fresh live adoption moves an ID here.
        pending = set(self.requesting)
        if self.active is not None:
            pending.update(self.active.pending)
        return pending

    def _sync_requesting(self):
        if self.active is None:
            self.requesting = []
            return
        batches = (self.active.batches if isinstance(self.active, VerificationWindow)
                   else [self.active])
        self.requesting = sorted({i for batch in batches for i in batch.requesting})

    def refresh(self):
        self.live = snapshot()
        self.by_hash = {row["info_hash"]: torrent_id for torrent_id, row in self.live.items()}
        if not self.pipeline_recovered:
            return
        self._expire_quarantined()
        for torrent_id in list(self.quarantined):
            row = self.live.get(torrent_id)
            if row is not None and checking(row):
                self.adopt_quarantined(torrent_id)
        # A previous controller may have lost an add reply. Keep its intent
        # separately and reconcile a late commit without resubmitting the add.
        for digest in list(self.report.get("ambiguous_adds", {})):
            if digest in self.by_hash:
                self._reconcile_present_add(digest)

    def _current_instance(self):
        value = self.instance_identity()
        if value is None:
            raise Deferred("daemon instance identity provider is not configured")
        return recovery["canonical_identity"](value)

    def _reconcile_present_add(self, digest):
        torrent_id = self.by_hash[digest]
        attempt = self.report["ambiguous_adds"][digest]
        before_rows = self.live
        instance_before = self._current_instance()
        # Mapping and selection audits are mandatory even for a restored commit.
        self.audit(torrent_id, digest)
        self.claim(torrent_id, digest)
        after_rows = snapshot()
        instance_after = self._current_instance()
        self.live = after_rows
        self.by_hash = {
            row["info_hash"]: torrent_id
            for torrent_id, row in after_rows.items()
        }

        def identities(rows):
            return {i: row["info_hash"] for i, row in rows.items()}

        before = before_rows.get(torrent_id)
        after = after_rows.get(torrent_id)
        stable = (
            instance_before == instance_after
            and identities(before_rows) == identities(after_rows)
            and before is not None
            and after is not None
            and all(before.get(key) == after.get(key) for key in (
                "state", "seed_only", "downloaded", "total_downloaded",
            ))
        )
        if not stable:
            self.record(digest)["blocked"] = (
                "daemon instance, library identity, or torrent activity changed "
                "during the present-commit audit"
            )
            self.save()
            emit("add_present_audit_unstable", hash=digest, id=torrent_id)
            return False
        record = self.record(digest)
        record.update(id=torrent_id, verified=False)
        record.pop("blocked", None)
        details = {
            "torrent_id": torrent_id,
            "source_instance": attempt.get("instance"),
            "reconciled_instance_before": instance_before,
            "reconciled_instance_after": instance_after,
        }
        if attempt.get("attempt_id") is not None:
            cleared = recovery["finish_attempt"](
                self.report, attempt, "committed", **details
            )
        else:
            cleared = {**attempt, **details, "state": "committed"}
        self.report["ambiguous_adds"].pop(digest, None)
        record.setdefault("reconciled_adds", []).append(cleared)
        self._finish_requeue(digest)
        if torrent_id not in self.ready and torrent_id not in self.quarantined:
            self.ready.append(torrent_id)
        self.save()
        emit("ambiguous_add_reconciled", hash=digest, id=torrent_id)
        return True

    def _apply_legacy_barrier(self, receipt, digest=None):
        targets = receipt.get("absent_hashes", [])
        if not targets or len(set(targets)) != len(targets):
            raise ValueError("legacy barrier requires unique target hashes")
        if digest is not None and targets != [digest]:
            raise ValueError("multi-hash barriers must be applied atomically")
        if any(target not in self.expected for target in targets):
            raise ValueError("legacy barrier target is outside the inventory")
        current = self._current_instance()
        evaluated = []
        for target in targets:
            current_row = recovery["snapshot_row"](self.live, target)
            internal = recovery["adapt_legacy_barrier_receipt"](
                self.report, receipt, target, current, current_row
            )
            attempt = recovery["normalize_legacy_attempt"](
                self.report, target, internal
            )
            approved, reason = recovery["evaluate_legacy_receipt"](
                self.report, internal, attempt, current, current_row,
                self.proof_verifier,
            )
            if not approved:
                return reason
            evaluated.append((attempt, internal))

        report_backup = copy.deepcopy(self.report)
        requeued_backup = copy.deepcopy(self.requeued)
        try:
            for attempt, internal in evaluated:
                target = attempt["hash"]
                cleared = recovery["mark_confirmed_absent"](
                    self.report, attempt, internal
                )
                self._requeue(target)
                record = self.record(target)
                record.update(verified=False)
                record.pop("blocked", None)
                record.setdefault("recovery_history", []).append(cleared)
        except Exception as error:
            self.report = report_backup
            self.requeued = requeued_backup
            return str(error)
        self.save()
        emit("add_recovery_confirmed_absent", hashes=targets)
        return "requeued"

    def apply_recovery_receipt(self, receipt, digest=None):
        """Apply one explicit negative receipt on the controller thread."""
        self.refresh()
        identifier = recovery["receipt_identifier"](receipt)
        if identifier in self.report.get("consumed_receipt_ids", []):
            return "already-consumed"
        if receipt.get("kind") == "legacy-inline-add-barrier":
            try:
                return self._apply_legacy_barrier(receipt, digest)
            except ValueError:
                raise
            except Exception as error:
                emit("add_recovery_rejected", reason=str(error))
                return str(error)
        receipt_digest = receipt.get("hash")
        if digest is None:
            digest = receipt_digest
        if digest is None and receipt.get("kind") == "legacy-inline-add-barrier":
            absent = receipt.get("absent_hashes", [])
            if len(absent) == 1:
                digest = absent[0]
        if digest is None:
            raise ValueError("recovery receipt requires a target hash")
        if receipt_digest is not None and receipt_digest != digest:
            raise ValueError("receipt target hash differs")
        if digest not in self.expected:
            raise ValueError("receipt hash is outside the migration inventory")
        if digest in self.by_hash:
            if digest in self.report.get("ambiguous_adds", {}):
                self._reconcile_present_add(digest)
            return "present"
        attempt = self.report.get("ambiguous_adds", {}).get(digest)
        if attempt is None:
            return "not-ambiguous"
        current_row = recovery["snapshot_row"](self.live, digest)
        try:
            current = self._current_instance()
            if attempt.get("legacy") or attempt.get("attempt_id") is None:
                normalized = recovery["normalize_legacy_attempt"](
                    self.report, digest, receipt
                )
                approved, reason = recovery["evaluate_legacy_receipt"](
                    self.report, receipt, normalized, current, current_row,
                    self.proof_verifier,
                )
                attempt = normalized
            else:
                approved, reason = recovery["evaluate_receipt"](
                    self.report, receipt, attempt, current, current_row,
                    self.proof_verifier,
                )
        except Exception as error:
            approved, reason = False, str(error)
        if not approved:
            self.record(digest)["blocked"] = reason
            self.save()
            emit("add_recovery_rejected", hash=digest, reason=reason)
            return reason
        cleared = recovery["mark_confirmed_absent"](self.report, attempt, receipt)
        self._requeue(digest)
        record = self.record(digest)
        record.update(verified=False)
        record.pop("blocked", None)
        record.setdefault("recovery_history", []).append(cleared)
        self.save()
        emit("add_recovery_confirmed_absent", hash=digest,
             attempt_id=attempt["attempt_id"])
        return "requeued"

    def record(self, digest):
        return self.report["torrents"].setdefault(
            digest, {"name": self.expected[digest]["name"], "verified": False}
        )

    def claim(self, torrent_id, digest):
        row = self.expected[digest]
        for name, _ in row["files"]:
            self.path_claims[canonical(PurePosixPath(row["download_dir"], name))].add(torrent_id)

    def music(self, digest):
        row = self.expected[digest]
        return row.get("local_music_only", False) or any(
            PurePosixPath(name).suffix.lower() in AUDIO for name, _ in row["files"]
        )

    def audit(self, torrent_id, digest):
        expected = self.expected[digest]
        result = rpc.call("torrent-get", {"ids": [torrent_id], "fields": [
            "id", "hashString", "downloadDir", "files", "fileStats", "nt-seed-only", "labels",
        ]})["torrents"]
        if len(result) != 1:
            raise RuntimeError("torrent disappeared")
        actual = result[0]
        if (actual["hashString"].lower() != digest
                or PurePosixPath(actual["downloadDir"]) != PurePosixPath(expected["download_dir"])
                or [[f["name"], f["length"]] for f in actual["files"]] != expected["files"]
                or [(f["wanted"], f["priority"]) for f in actual["fileStats"]] !=
                [(f["wanted"], f["priority"]) for f in expected["file_stats"]]
                or actual["labels"] != expected["labels"]):
            raise RuntimeError(f'import mapping/selection/labels differ: {digest}')
        self.record(digest).update({"id": torrent_id, "seed_only": actual["nt-seed-only"]})
        self.save()

    def verified(self, rows):
        for torrent_id, row in rows.items():
            digest = row["info_hash"]
            record = self.record(digest)
            safe = not row.get("error") and row["state"] == "paused" and not checking(row)
            record.update({"id": torrent_id, "verified": safe,
                           "complete": complete(row), "verification": row,
                           "seed_only": row.get("seed_only", False)})
            if not safe:
                record["blocked"] = row.get("error") or "verification did not settle paused and idle"
            else:
                record.pop("blocked", None)
            self.live[torrent_id] = row
        self.save()

    def _quarantine_requests(self, uncertain):
        if not uncertain:
            return
        batches = (self.active.batches if isinstance(self.active, VerificationWindow)
                   else [self.active] if self.active is not None else [])
        for torrent_id, error in uncertain.items():
            remaining = QUARANTINE_TIMEOUT
            for batch in batches:
                if torrent_id in batch.uncertain:
                    remaining = max(0.0, batch._deadline - time.monotonic())
                    break
            self._set_quarantine(torrent_id, error, timeout=remaining)
            for batch in batches:
                batch.pending.discard(torrent_id)
                batch._requesting.discard(torrent_id)
                batch._outcomes.pop(torrent_id, None)
                batch._uncertain.pop(torrent_id, None)
                batch._confirmed.discard(torrent_id)
                batch._observed_live.discard(torrent_id)
                batch.results.pop(torrent_id, None)
                batch._unreported.pop(torrent_id, None)
        if isinstance(self.active, VerificationWindow):
            self.active.batches = [batch for batch in self.active.batches if not batch.done]
        if self.active is not None and self.active.done:
            self.active = None

    def poll_checks(self):
        """Only this thread consumes verification results and writes the journal."""
        batch = self.active
        if batch is None:
            return
        owned = set(batch.ids)
        settled = batch.poll()
        uncertain = batch.uncertain
        # Include already-harvested rejections as well as newly settled checks.
        settled.update({i: row for i, row in batch.results.items() if i not in self.checked})
        self.checked.update(settled)
        self._quarantine_requests(uncertain)
        for torrent_id in uncertain:
            settled.pop(torrent_id, None)
        # A failed poll leaves lookahead intent intact for crash recovery. Once
        # reconciliation succeeds, the active batch is the sole owner of these IDs.
        self.ready = collections.deque(i for i in self.ready if i not in owned)
        self._sync_requesting()
        if self.active is not None and self.active.done:
            self.active = None
        if settled:
            self.verified(settled)
        else:
            self.save()

    def begin_checks(self, ids, *, adopt=False):
        ids = list(dict.fromkeys(ids))
        pending = self._pending_check_ids()
        self.refresh()
        live_checks = {i for i, row in self.live.items() if checking(row)}
        occupied = pending | live_checks
        unexpected = sorted(live_checks - pending - self.quarantined)
        for torrent_id in unexpected:
            row = self.live[torrent_id]
            if row["info_hash"] not in self.expected or row["state"] not in ("paused", "error"):
                raise RuntimeError(f"cannot adopt untracked or unpaused check: {torrent_id}")

        candidates = [i for i in ids if i not in occupied and i not in self.quarantined]
        # Users can start checks outside this controller. Adopt known paused
        # work, but issue no additional checks until the total drops below four.
        available = max(0, BATCH_SIZE - len(occupied))
        admitted = candidates[:available]
        for torrent_id in candidates[len(admitted):]:
            if torrent_id not in self.ready:
                self.ready.append(torrent_id)

        observations = []
        for torrent_id in unexpected:
            row = self.live[torrent_id]
            record = self.record(row["info_hash"])
            prior = record.get("verification") or self.checked.get(torrent_id, {})
            observation = {
                "id": torrent_id, "hash": row["info_hash"], "name": row["name"],
                "prior_verified": record.get("verified", False),
                "prior_complete": record.get("complete"),
                "prior_verification": verification_summary(prior),
                "observed_verification": verification_summary(row),
            }
            # Keep the evidence after a later check replaces the current proof.
            record.setdefault("unexpected_checks", []).append({
                **observation, "prior_snapshot": dict(prior), "observed_snapshot": dict(row),
            })
            self.invalidate_check(torrent_id)
            observations.append(observation)
        if unexpected:
            self.start_check_batch(unexpected, adopt=True)
            for observation in observations:
                emit("unexpected_check_adopted", **observation)
            if len(occupied) > BATCH_SIZE:
                emit("automatic_verification_held", live_checks=len(occupied), target=BATCH_SIZE)
        # Only IDs observed live are adopted. In particular, an idle caller ID
        # must get a fresh request even if the caller supplied adopt=True.
        self.start_check_batch(admitted)
        self.save()

    def invalidate_check(self, torrent_id):
        self.checked.pop(torrent_id, None)
        self.record(self.live[torrent_id]["info_hash"])["verified"] = False
        if self.active is not None:
            batches = (self.active.batches if isinstance(self.active, VerificationWindow)
                       else [self.active])
            for batch in batches:
                # A partially finished old batch may retain this ID's old result.
                # It must not restore proof while its replacement check is active.
                batch.results.pop(torrent_id, None)
                batch._unreported.pop(torrent_id, None)

    def start_check_batch(self, ids, *, adopt=False):
        self._check_stop()
        ids = [i for i in dict.fromkeys(ids) if i not in self.quarantined]
        if not ids:
            return
        self.requesting = list(dict.fromkeys(self.requesting + ids))
        for torrent_id in ids:
            self.invalidate_check(torrent_id)
        # The intent is durable before the constructor can submit any request.
        self.save()
        for torrent_id in ids:
            self.audit(torrent_id, self.live[torrent_id]["info_hash"])
        # Keep requesting IDs durable if construction fails after issuing a request.
        batch = VerificationBatch(ids, adopt=adopt)
        self._register_batch(batch)
        self._sync_requesting()
        self.save()

    def wait_active(self):
        while self.active is not None:
            self._check_stop()
            self.poll_checks()
            self.start_ready()
            if self.active is not None:
                time.sleep(1)

    def start_ready(self, priority=()):
        """Prefer owners, admitting FIFO work after at most three owner checks."""
        self._check_stop()
        pending = self._pending_check_ids()
        covered = set(self.checked) | pending | self.quarantined
        self.ready = collections.deque(i for i in self.ready if i not in covered)
        owners = collections.deque(i for i in dict.fromkeys(
            list(priority) + self.owner_candidates
        ) if i not in covered)
        fifo = collections.deque(self.ready)
        ids = []
        while len(ids) < BATCH_SIZE - len(pending) and (owners or fifo):
            if owners and (self.owner_admissions < BATCH_SIZE - 1 or not fifo):
                torrent_id = owners.popleft()
                self.owner_admissions += 1
            else:
                torrent_id = fifo.popleft()
                self.owner_admissions = 0
            ids.append(torrent_id)
            owners = collections.deque(i for i in owners if i != torrent_id)
            fifo = collections.deque(i for i in fifo if i != torrent_id)
        self.begin_checks(ids)

    def drain_pipeline(self):
        while self.active is not None or self.ready:
            self._check_stop()
            self.wait_active()
            self.start_ready()
        self.save()

    def verify_ids(self, ids):
        """Wait only for required IDs, refilling spare slots with prepared work."""
        ids = list(dict.fromkeys(ids))
        quarantined = sorted(set(ids) & self.quarantined)
        if quarantined:
            raise Deferred(f"verification intent is quarantined pending live evidence: {quarantined}")
        while True:
            self._check_stop()
            self.poll_checks()
            quarantined = sorted(set(ids) & self.quarantined)
            if quarantined:
                raise Deferred(
                    f"verification intent is quarantined pending live evidence: {quarantined}"
                )
            # VerificationBatch automatically adopts IDs already checking in the
            # daemon; no separate batch drain is needed before requesting others.
            self.start_ready(priority=ids)
            if all(i in self.checked for i in ids):
                break
            time.sleep(1)
        return {i: self.checked[i] for i in ids}

    def prepare_owners(self, digests):
        """Check paused owners for a bounded import lookahead; never convert here."""
        self.refresh()
        candidates = []
        covered = set(self.checked) | self._pending_check_ids() | self.quarantined
        for digest in digests[:BATCH_SIZE]:
            expected = self.expected[digest]
            owners = set()
            for name, _ in expected["files"]:
                owners.update(self.path_claims[canonical(PurePosixPath(expected["download_dir"], name))])
            for torrent_id in sorted(owners):
                if torrent_id in covered or torrent_id in candidates:
                    continue
                row = self.live.get(torrent_id)
                if (row is None or row["info_hash"] not in self.expected
                        or row.get("seed_only") or row["state"] not in ("paused", "error")):
                    continue
                # Read-only conversion requires a live check in this daemon
                # run; a persisted proof from before the upgrade is insufficient.
                self.audit(torrent_id, row["info_hash"])
                candidates.append(torrent_id)
                if len(candidates) == BATCH_SIZE:
                    break
            if len(candidates) == BATCH_SIZE:
                break
        self.owner_candidates = candidates
        self.start_ready()

    def seed_verifications(self):
        """Queue older paused payloads as well as recovered and newly added ones."""
        self.refresh()
        covered = (set(self.ready) | set(self.checked)
                   | self._pending_check_ids() | self.quarantined)
        for torrent_id, row in self.live.items():
            digest = row["info_hash"]
            if (torrent_id not in covered and digest in self.expected
                    and row["state"] in ("paused", "error")
                    and (not self.record(digest)["verified"] or checking(row))):
                self.ready.append(torrent_id)
        self.save()

    def request_stop(self):
        """Signal-safe flag only; journal and RPC work stays on the main thread."""
        self.stop_requested = True

    def _check_stop(self):
        if not self.stop_requested:
            return
        if not self.stop_announced:
            self.stop_announced = True
            emit("migration_stop_requested")
        raise StopRequested("graceful stop requested")

    def checkpoint_stop(self):
        """Checkpoint before joining RPCs, then publish final settled evidence."""
        attempt = recovery["recover_issuing_attempt"](self.report)
        if attempt is not None:
            self._requeue(attempt["hash"])
        self.importing = None
        self.current_session_token = None
        self.report["phase"] = "stopped"
        self.save()
        emit("migration_checkpoint", requeued_adds=list(self.requeued))
        api["shutdown_verify_executor"]()
        try:
            self.poll_checks()
        except Exception as error:
            self.report["stop_error"] = str(error)
            emit("migration_checkpoint_error", error=str(error))
        self.save()
        emit("migration_stopped_gracefully")

    def _requeue(self, digest):
        if digest not in self.requeued:
            self.requeued.append(digest)

    def _finish_requeue(self, digest):
        """Prune durable intent only after a definite terminal outcome."""
        self.requeue_taken.discard(digest)
        if digest in self.requeued:
            self.requeued.remove(digest)

    def _actionable_requeued(self):
        current = self.report.get("current_add_attempt")
        return [
            digest for digest in self.requeued
            if digest not in self.requeue_taken
            and digest not in self.report.get("ambiguous_adds", {})
            and (current is None or current.get("hash") != digest)
        ]

    def _take_requeued(self):
        actionable = self._actionable_requeued()
        # Do not dequeue here: a save or crash before the attempt is durable
        # must not erase the only pending intent.
        self.requeue_taken.update(actionable)
        return actionable

    def _record_attempt_epoch(self, attempt):
        attempt["instance_final"] = self._current_instance()
        attempt["response_token_sha256"] = getattr(
            self.add_rpc, "last_session_fingerprint", None
        )
        attempt["session_changed_after_accept"] = getattr(
            self.add_rpc, "session_changed_after_accept", False
        )

    def _backpressure_backoff(self, attempt):
        self._check_stop()
        self.poll_checks()
        self.start_ready()
        delay = min(0.05 * attempt["seq"], 0.5)
        emit("add_backpressure_backoff", hash=attempt["hash"],
             attempt_id=attempt["attempt_id"], delay=delay)
        time.sleep(delay)
        self.poll_checks()
        self._check_stop()

    def begin_add_attempt(self, digest):
        """Bracket negotiation with fresh identity and journal before mutation."""
        self._check_stop()
        self.current_session_token = None
        before = self._current_instance()
        try:
            token = rpc.negotiate()
        except RPCSessionRequired as error:
            raise Deferred(str(error)) from error
        after = self._current_instance()
        before_row = recovery["snapshot_row"](self.live, digest)
        try:
            attempt, token = recovery["begin_attempt"](
                self.report, digest, before, token, before_row
            )
        except RuntimeError as error:
            raise Deferred(str(error)) from error
        attempt["instance_after"] = after
        self.report["current_add_attempt"]["instance_after"] = after
        self.report["add_attempt_history"][-1]["instance_after"] = after
        if before != after:
            recovery["quarantine_attempt"](
                self.report, attempt, "daemon instance changed during session negotiation"
            )
            self._requeue(digest)
            self.save()
            raise Deferred("daemon instance changed during session negotiation")
        self.current_session_token = token
        self.importing = digest
        # Keep the durable queue entry while issuing. Restart recovery turns an
        # interrupted attempt into unknown intent, which remains non-actionable.
        self.save()
        return attempt, token

    def submit_add(self, attempt, token, arguments):
        """Bind the worker mutation to the journaled token; never replay a 409."""
        self._check_stop()
        if self.add_executor is None:
            raise RuntimeError("torrent-add requires the managed import worker")
        return self.add_executor.submit(
            self.add_rpc.call,
            "torrent-add",
            arguments.copy(),
            allow_session_retry=False,
            expected_session_id=token,
        )

    def wait_add(self, future):
        """Keep verification moving; join an in-flight add even after a failure."""
        failure = None
        while not future.done():
            try:
                future.result(timeout=1)
            except concurrent.futures.TimeoutError:
                pass
            except BaseException as error:
                # Worker exceptions are consumed below. A controller interruption
                # while the worker is still running must also wait for its outcome.
                if not future.done() or not isinstance(error, Exception):
                    failure = failure or error
            if future.done():
                break
            if failure is None:
                try:
                    self.poll_checks()
                    if not self.stop_requested:
                        self.start_ready()
                except BaseException as error:
                    # Do not submit anything else. Wait for this RPC's outcome
                    # so a successful add can be audited and journaled first.
                    failure = error
        try:
            # Read the completed result again: completion can race a wait timeout,
            # and the RPC itself may also have raised TimeoutError.
            return future.result(), failure
        except BaseException as error:
            if isinstance(error, (RPCSessionChanged, RPCSessionRequired)):
                raise
            if failure is not None:
                raise RuntimeError(
                    f"verification failed during torrent-add: {failure}; add failed: {error}"
                ) from failure
            raise

    def settle_existing_checks(self, ids):
        """Schedule handoff IDs without trusting idle IDs as completion proof."""
        ids = list(dict.fromkeys(ids))
        self.poll_checks()
        self.refresh()
        for torrent_id in ids:
            row = self.live[torrent_id]
            digest = row["info_hash"]
            if digest not in self.expected:
                raise RuntimeError(f"untracked existing check: {torrent_id}")
            self.audit(torrent_id, digest)
        covered = set(self.checked) | self._pending_check_ids() | self.quarantined
        ids = [i for i in ids if i not in covered]
        if not ids:
            return
        emit("scheduling_existing_checks", ids=ids)
        for torrent_id in ids:
            if torrent_id not in self.ready:
                self.ready.append(torrent_id)
        # Idle CLI IDs have no trustworthy completion provenance. Request fresh
        # verification; the helper automatically adopts only still-live checks.
        self.start_ready(priority=ids)

    def readonly_owner(self, torrent_id, *, wait=True):
        self.poll_checks()
        self.refresh()
        row = self.live[torrent_id]
        digest = row["info_hash"]
        if digest not in self.expected:
            raise Deferred(f'conflicting torrent {torrent_id} is outside the saved inventory')
        if row.get("seed_only"):
            return
        if (self.active is not None and torrent_id in self.active.ids) or checking(row):
            if not wait:
                raise WaitingForOwner(torrent_id)
            self.verify_ids([torrent_id])
            self.refresh()
            row = self.live[torrent_id]
        if row["state"] not in ("paused", "error"):
            if not complete(row):
                raise Deferred(f'waiting for writable owner {torrent_id} to finish downloading')
            rpc.call("torrent-stop", {"ids": [torrent_id]})
            self.refresh()
            row = self.live[torrent_id]
        record = self.record(digest)
        if not record["verified"] or not complete(row) or torrent_id not in self.checked:
            if wait:
                self.verify_ids([torrent_id])
            elif torrent_id not in self.checked:
                self.start_ready(priority=[torrent_id])
                raise WaitingForOwner(torrent_id)
        self.refresh()
        row = self.live[torrent_id]
        if (row["state"] != "paused" or checking(row)
                or not record["verified"] or not complete(row)):
            raise Deferred(f'writable owner {torrent_id} needs missing/corrupt pieces downloaded first')
        rpc.call("torrent-set", {"ids": [torrent_id], "nt-seed-only": True})
        self.refresh()
        if not self.live[torrent_id].get("seed_only"):
            raise RuntimeError("read-only conversion did not take effect")
        record["seed_only"] = True
        self.report["converted_owners"].append(torrent_id)
        self.save()
        emit("owner_read_only", id=torrent_id, name=row["name"])

    def add(self, digest):
        expected = self.expected[digest]
        self.refresh()
        if digest in self.by_hash:
            torrent_id = self.by_hash[digest]
            self.audit(torrent_id, digest)
            self.claim(torrent_id, digest)
            self._finish_requeue(digest)
            return torrent_id
        if expected.get("requires_compatibility_links"):
            if not COMPAT_MOUNT:
                raise Deferred(
                    "compatibility hardlinks require NTD_MIGRATION_COMPAT_MOUNT"
                )
            mount = Path(COMPAT_MOUNT)
            directory = mount / PurePosixPath(expected["download_dir"]).relative_to("/common/crash")
            for name, length in expected["files"]:
                path = directory / name
                if not path.is_file() or path.stat().st_size != length:
                    raise Deferred("compatibility hardlinks require the prepared server-side command")
        owners = set()
        for name, _ in expected["files"]:
            owners.update(self.path_claims[canonical(PurePosixPath(expected["download_dir"], name))])
        for owner in sorted(owners):
            self.readonly_owner(owner, wait=False)
        seed_only = bool(owners) or self.music(digest) or expected.get("read_only_existing", False)
        arguments = {
            "metainfo": base64.b64encode(self.raw[digest]).decode(),
            "download-dir": expected["download_dir"], "paused": True,
            "nt-seed-only": seed_only, "labels": expected["labels"],
        }
        if expected.get("root_name"):
            arguments["nt-root-name"] = expected["root_name"]
        # A previous journal entry may describe an older instance of this torrent.
        # Clear its proof before add, so a crash with a staged import cannot skip
        # verification in the next whole-library pass.
        self.record(digest)["verified"] = False
        self.save()
        for _ in range(8):
            self.poll_checks()
            self.start_ready()
            # Observe checks after owner conversion, immediately before submitting
            # the blocking RPC. Only the main thread touches the durable intent.
            self.poll_checks()
            try:
                attempt, token = self.begin_add_attempt(digest)
            except Deferred:
                self.importing = None
                self.current_session_token = None
                self.save()
                raise
            emit("import_requested", hash=digest, name=expected["name"],
                 attempt_id=attempt["attempt_id"],
                 pending_check_ids=sorted(self._pending_check_ids()))
            try:
                result, verification_failure = self.wait_add(
                    self.submit_add(attempt, token, arguments)
                )
                break
            except RPCSessionChanged as error:
                if error.expected_sha256 != attempt["token_sha256"]:
                    raise RuntimeError("session fingerprint does not match the attempt") from error
                self._record_attempt_epoch(attempt)
                attempt["actual_token_sha256"] = error.actual_sha256
                recovery["finish_attempt"](
                    self.report, attempt, "rejected",
                    rejection_kind="session_token_409", error=str(error),
                )
                self._requeue(digest)
                self.importing = None
                self.current_session_token = None
                self.save()
                emit("add_session_rejected", hash=digest, attempt_id=attempt["attempt_id"],
                     expected_sha256=error.expected_sha256,
                     actual_sha256=error.actual_sha256)
                continue
            except RPCRejected as error:
                backpressure = _is_backpressure(error)
                recovery["finish_attempt"](
                    self.report, attempt, "rejected",
                    rejection_kind="backpressure" if backpressure else "rpc_rejected",
                    error=str(error),
                )
                self.importing = None
                self.current_session_token = None
                if backpressure:
                    self._requeue(digest)
                self.save()
                if backpressure:
                    self._backpressure_backoff(attempt)
                    continue
                match = re.fullmatch(r"torrent-add: output path conflicts with torrent (\d+)", str(error))
                if not match:
                    raise
                owner = int(match.group(1))
                if owner in owners:
                    raise Deferred(f'output still conflicts with read-only owner {owner}')
                self.readonly_owner(owner, wait=False)
                owners.add(owner)
                arguments["nt-seed-only"] = True
            except (OSError, http.client.HTTPException) as error:
                # The server may commit after the client disconnects. Preserve
                # that intent and let snapshot reconciliation discover it;
                # neither retry this hash nor stop unrelated verification.
                recovery["quarantine_attempt"](
                    self.report, attempt, "add transport failed before its outcome was known",
                    str(error),
                )
                self._requeue(digest)
                self.importing = None
                self.current_session_token = None
                self.save()
                emit("add_outcome_unknown", hash=digest, attempt_id=attempt["attempt_id"],
                     error=str(error))
                raise Deferred(f"awaiting add reconciliation: {error}") from error
        else:
            raise Deferred("add attempt bound exhausted for this import pass")
        added = result.get("torrent-added") or result.get("torrent-duplicate")
        if not added or added["hashString"].lower() != digest:
            raise RuntimeError("unexpected import reply")
        torrent_id = added["id"]
        self.record(digest).update(id=torrent_id, verified=False)
        self.save()
        self.audit(torrent_id, digest)
        self.claim(torrent_id, digest)
        self._record_attempt_epoch(attempt)
        recovery["finish_attempt"](
            self.report, attempt, "committed", torrent_id=torrent_id
        )
        self._finish_requeue(digest)
        self.record(digest).pop("blocked", None)
        if (torrent_id not in self.ready and torrent_id not in self.checked
                and torrent_id not in self.quarantined):
            self.ready.append(torrent_id)
        self.importing = None
        self.current_session_token = None
        self.save()
        emit("imported", id=torrent_id, hash=digest, name=expected["name"],
             attempt_id=attempt["attempt_id"], seed_only=arguments["nt-seed-only"])
        if verification_failure is not None:
            raise RuntimeError(
                f"verification failed during torrent-add: {verification_failure}"
            ) from verification_failure
        return torrent_id

    def import_all(self, limit=None):
        """One add worker; all verification, state, and journal work stays here."""
        try:
            with concurrent.futures.ThreadPoolExecutor(
                    max_workers=1, thread_name_prefix="migration-add") as executor:
                self.add_executor = executor
                # RPC carries a mutable session header, so the worker must not
                # share the main thread's client.
                self.add_rpc = api["library"]["RPC"](rpc.url)
                self.add_rpc.timeout = RPC_TIMEOUT
                self._import_all(limit)
        finally:
            self.add_executor = None
            self.add_rpc = None

    def _import_all(self, limit=None):
        self.seed_verifications()
        # Existing payload candidates go first; entirely missing payloads use the configured default.
        missing = [digest for digest in self.expected
                   if digest not in self.by_hash
                   and digest not in self.report.get("ambiguous_adds", {})]
        missing.sort(key=lambda h: (
            "all_sizes_match" not in self.expected[h].get("location_evidence", {}),
            sum(size for _, size in self.expected[h]["files"]),
        ))
        if limit is not None:
            missing = missing[:limit]
        waiting = {}
        while missing or waiting or self._actionable_requeued():
            self._check_stop()
            for index, digest in enumerate(missing):
                self._check_stop()
                if digest in self.requeued:
                    self.requeue_taken.add(digest)
                self.poll_checks()
                self.prepare_owners(missing[index:index + BATCH_SIZE])
                try:
                    torrent_id = self.add(digest)
                    if (torrent_id not in self.checked and torrent_id not in self.ready
                            and torrent_id not in self.quarantined
                            and (self.active is None or torrent_id not in self.active.ids)):
                        self.record(digest)["verified"] = False
                        self.ready.append(torrent_id)
                    self.save()
                except WaitingForOwner as error:
                    # A dependent import must not hold up unrelated additions.
                    # Retry it as soon as its owner settles, not after every owner.
                    waiting[digest] = error.torrent_id
                    emit("import_waiting_for_owner", hash=digest, owner=error.torrent_id)
                except (Deferred, RPCRejected) as error:
                    self.record(digest)["blocked"] = str(error)
                    if digest in self.report.get("ambiguous_adds", {}):
                        # Unknown intent stays durable but is never actionable.
                        self.requeue_taken.discard(digest)
                    else:
                        self._finish_requeue(digest)
                    self.save()
                    emit("import_deferred", hash=digest, name=self.expected[digest]["name"], reason=str(error))
                self.poll_checks()
                self.start_ready()
            missing = []
            missing.extend(self._take_requeued())
            while waiting and not missing:
                self._check_stop()
                self.poll_checks()
                self.start_ready(priority=waiting.values())
                self.refresh()
                for digest, owner in list(waiting.items()):
                    if owner in self.checked or self.live.get(owner, {}).get("seed_only"):
                        missing.append(digest)
                        del waiting[digest]
                if not missing:
                    time.sleep(1)
        self.owner_candidates = []
        self.drain_pipeline()

    def verify_library(self):
        self.drain_pipeline()
        # Retry failed/unverified imports in the final pass, including staged imports
        # from a previous run whose in-memory pipeline was lost. Quarantined request
        # intent is excluded because an idle snapshot is not authoritative proof.
        self.checked.clear()
        self.refresh()
        for torrent_id, row in self.live.items():
            self._check_stop()
            digest = row["info_hash"]
            if digest not in self.expected or torrent_id in self.quarantined:
                continue
            self.audit(torrent_id, digest)
            record = self.record(digest)
            active_check = checking(row)
            if not active_check and record["verified"] and (not record.get("complete") or complete(row)):
                continue
            if not active_check and row["state"] not in ("paused", "error"):
                # Active rows are resumed by an earlier pass; never interrupt ongoing downloads.
                if complete(row):
                    rpc.call("torrent-stop", {"ids": [torrent_id]})
                else:
                    record["blocked"] = "active download; final verification deferred until complete"
                    self.save()
                    continue
            if torrent_id not in self.ready:
                self.ready.append(torrent_id)
            self.poll_checks()
            self.start_ready()
        self.drain_pipeline()

    def start_library(self):
        self.refresh()
        start = []
        for torrent_id, row in self.live.items():
            digest = row["info_hash"]
            if digest not in self.expected:
                continue
            record = self.record(digest)
            if row.get("error") or not record["verified"]:
                continue
            if checking(row):
                record["blocked"] = "verification is still active"
                continue
            if self.music(digest) and not row.get("seed_only"):
                record["blocked"] = "local-music payload requires read-only mode before starting"
                continue
            if (row.get("seed_only") or self.music(digest)) and not complete(row):
                record["blocked"] = "read-only/local-music payload is incomplete"
                continue
            if row["state"] == "paused":
                start.append(torrent_id)
        for offset in range(0, len(start), 12):
            self._check_stop()
            batch = start[offset:offset + 12]
            rpc.call("torrent-start", {"ids": batch})
            for torrent_id in batch:
                self.record(self.live[torrent_id]["info_hash"])["start_requested"] = True
            self.save()
            emit("start_requested", ids=batch)
        self.refresh()
        for torrent_id, row in self.live.items():
            if row["info_hash"] in self.expected:
                self.record(row["info_hash"])["last_state"] = row["state"]
        self.report["phase"] = "started"
        self.save()
        emit("pass_complete", library_count=len(self.live),
             imports_missing=sum(digest not in self.by_hash for digest in self.expected),
             unresolved_locations=len(self.report["unresolved"]),
             started=len(start), states=dict(collections.Counter(row["state"] for row in self.live.values())),
             blocked=sum(bool(r.get("blocked")) for r in self.report["torrents"].values()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit-imports", type=int)
    parser.add_argument("--import-only", action="store_true")
    parser.add_argument("--settle-existing-checks", type=int, nargs="+", default=[])
    parser.add_argument("--graceful-stop", action="store_true",
                        help="checkpoint on SIGINT/SIGTERM instead of abandoning intent")
    parser.add_argument("--recovery-receipt", type=Path, action="append", default=[],
                        help="apply a negative-evidence receipt before imports; repeatable")
    args = parser.parse_args()
    with (BASE / "transmission-full-migration.lock").open("a") as own_lock:
        fcntl.flock(own_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        # The earlier cross-seed worker owns this lock until its full batch finishes.
        with (BASE / "transmission-awak-cross-seeds.lock").open("a") as earlier_lock:
            emit("waiting_for_earlier_cross_seed_batch")
            fcntl.flock(earlier_lock, fcntl.LOCK_EX)
            migration = Migration()
            previous_handlers = {}
            if args.graceful_stop:
                for signum in (signal.SIGINT, signal.SIGTERM):
                    previous_handlers[signum] = signal.getsignal(signum)
                    signal.signal(signum, lambda _signum, _frame: migration.request_stop())
            try:
                for receipt_path in args.recovery_receipt:
                    receipt = json.loads(receipt_path.read_text())
                    if not isinstance(receipt, dict):
                        raise RecoveryRejected(f"{receipt_path}: receipt must be an object")
                    result = migration.apply_recovery_receipt(receipt)
                    if result not in ("requeued", "present", "already-consumed"):
                        raise RecoveryRejected(f"{receipt_path}: {result}")
                    emit("recovery_receipt_applied", path=str(receipt_path), result=result)
                if args.settle_existing_checks:
                    migration.settle_existing_checks(args.settle_existing_checks)
                migration.import_all(args.limit_imports)
                if not args.import_only:
                    migration.report["phase"] = "verify_library"
                    migration.save()
                    migration.verify_library()
                    migration.start_library()
            except StopRequested:
                migration.checkpoint_stop()
            except Exception as error:
                migration.report["fatal_error"] = str(error)
                migration.save()
                emit("migration_stopped", error=str(error))
                raise
            finally:
                for signum, handler in previous_handlers.items():
                    signal.signal(signum, handler)


if __name__ == "__main__":
    main()
