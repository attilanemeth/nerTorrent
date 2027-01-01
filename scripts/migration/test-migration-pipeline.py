#!/usr/bin/env python3
"""Offline contract tests. Nested runpy loads, RPC, time, and archives are injected."""
import base64
import collections
import copy
import functools
import hashlib
import io
import json
from pathlib import Path
import runpy
import socket
import sys
import tarfile
import tempfile
import threading
import unittest
from unittest import mock
import urllib.request


BASE = Path(__file__).resolve().parent
REAL_RUN_PATH = runpy.run_path
REAL_TAR_OPEN = tarfile.open


class RPCRejected(RuntimeError):
    pass


class RPCSessionRequired(RuntimeError):
    pass


class RPCSessionChanged(RuntimeError):
    def __init__(self, expected, actual):
        self.expected_sha256 = hashlib.sha256(expected.encode()).hexdigest()
        self.actual_sha256 = hashlib.sha256(actual.encode()).hexdigest()
        self.mutation_replayed = False
        self.mutation_accepted = False
        self.definitive_rejection = True
        super().__init__("fake session change")


def synchronized(method):
    @functools.wraps(method)
    def locked(self, *args, **kwargs):
        with self.lock:
            return method(self, *args, **kwargs)
    return locked


class Client:
    """Independent RPC client state backed by the same offline daemon."""

    def __init__(self, daemon, url):
        self.daemon = daemon
        self.url = url
        self.headers = {}
        self.timeout = 120
        self.calls = []
        self.call_timeouts = []
        self.owner_thread = None
        self.expected_session_ids = []
        self.last_session_fingerprint = None
        self.session_changed_after_accept = False

    def negotiate(self):
        self.call("session-get", {})
        return self.headers["X-Transmission-Session-Id"]

    def call(self, method, arguments, *, allow_session_retry=True,
             expected_session_id=None):
        thread = threading.get_ident()
        if self.owner_thread is None:
            self.owner_thread = thread
        elif self.owner_thread != thread:
            raise AssertionError("RPC client shared across threads")
        self.calls.append((method, thread))
        self.call_timeouts.append(self.timeout)
        self.expected_session_ids.append(expected_session_id)
        self.session_changed_after_accept = False
        if method == "session-get" and self.daemon.restart_before_negotiate:
            self.daemon.session_id = "token-B"
            self.daemon.instance_id = "daemon-B"
            self.daemon.restart_before_negotiate = False
        if method == "torrent-add" and self.daemon.restart_before_add:
            self.daemon.session_id = "token-B"
            self.daemon.instance_id = "daemon-B"
            self.daemon.restart_before_add = False
        if method == "torrent-add" and self.daemon.session_rotations_remaining > 0:
            self.daemon.rotation_count += 1
            self.daemon.session_rotations_remaining -= 1
            suffix = chr(ord("A") + self.daemon.rotation_count)
            self.daemon.session_id = f"token-{suffix}"
            self.daemon.instance_id = f"daemon-{suffix}"
        if (method == "torrent-add" and expected_session_id is not None
                and expected_session_id != self.daemon.session_id):
            raise RPCSessionChanged(expected_session_id, self.daemon.session_id)
        try:
            result = self.daemon.call(method, arguments)
            self.last_session_fingerprint = hashlib.sha256(
                self.daemon.session_id.encode()
            ).hexdigest()
            if (expected_session_id is not None
                    and expected_session_id != self.daemon.session_id):
                self.session_changed_after_accept = True
            if method == "session-get":
                self.headers["X-Transmission-Session-Id"] = self.daemon.session_id
            return result
        finally:
            self.daemon.call_finished(method, arguments)


class Clock:
    def __init__(self):
        self.lock = threading.RLock()
        self.now = 0.0
        self.sleeps = 0

    @synchronized
    def monotonic(self):
        return self.now

    @synchronized
    def advance(self, seconds):
        self.now += seconds

    @synchronized
    def sleep(self, seconds):
        self.sleeps += 1
        if self.sleeps > 1000:
            raise AssertionError("mock clock watchdog: verification did not drain")
        self.now += seconds


def digest(number):
    return f"{number:040x}"


def row(number, *, verified=False):
    return {
        "id": number, "info_hash": digest(number), "name": f"torrent-{number}",
        "state": "paused", "verification": "idle", "seed_only": False,
        "pieces_total": 1, "pieces_have": int(verified),
        "verified_bytes": 32 if verified else 0, "total_bytes": 32,
        "wanted_bytes": 32, "wanted_verified_bytes": 32 if verified else 0,
        "pieces_checked": 0, "pieces_check_total": 0,
        "total_downloaded": 0, "downloaded": 0,
        "download_rate": 0, "upload_rate": 0, "error": None,
    }


class Daemon:
    """Checks progress only on the fake clock, including configured slow adds."""
    url = "https://offline.invalid/transmission/rpc"

    def __init__(self):
        self.lock = threading.RLock()
        self.clock = Clock()
        self.session_id = "token-A"
        self.instance_id = "daemon-A"
        self.restart_before_add = False
        self.restart_before_negotiate = False
        self.session_rotations_remaining = 0
        self.rotation_count = 0
        self.rows = {}
        self.expected = {}
        self.events = []
        self.active = set()
        self.prepared = set()
        self.deadlines = {}
        self.max_active = 0
        self.max_prepared = 0
        self.active_limit = 4
        self.auto_finish = True
        self.reject_add = set()
        self.add_busy_remaining = {}
        self.add_busy_message = (
            "torrent-add: the daemon is busy with another large import; retry shortly"
        )
        self.reject_verify = set()
        self.fail_verify = set()
        self.verify_requests = []
        self.verify_seconds = {}
        self.add_seconds = 0
        self.add_observations = []
        self.add_gates = {}
        self.verify_events = {}
        self.verify_gates = {}
        self.verify_reply_gates = {}
        self.verify_errors = {}
        self.lost_verify_replies = {}
        self.call_events = {}
        self.verify_rpc_active = 0
        self.max_verify_rpc = 0
        self.add_errors = {}
        self.lost_add_replies = {}
        self.calls = []

    @synchronized
    def call_event(self, method, number):
        return self.call_events.setdefault((method, number), threading.Event())

    def call_finished(self, method, arguments):
        if method == "torrent-verify":
            with self.lock:
                self.verify_rpc_active -= 1
        numbers = arguments.get("ids", [])
        if not numbers and method == "torrent-add":
            numbers = [json.loads(base64.b64decode(arguments["metainfo"]))["number"]]
        for number in numbers:
            self.call_event(method, number).set()

    @synchronized
    def seed(self, number, *, active=False, verified=False):
        self.rows[number] = row(number, verified=verified)
        if active:
            self.activate(number, adopted=True)

    @synchronized
    def bounds(self):
        self.max_active = max(self.max_active, len(self.active))
        self.max_prepared = max(self.max_prepared, len(self.prepared))

    @synchronized
    def activate(self, number, *, adopted=False):
        if number in self.active:
            raise AssertionError(f"restarted an existing check: {number}")
        if not adopted and len(self.active) >= self.active_limit:
            raise AssertionError(f"controller exceeded its check limit: {self.active}")
        self.prepared.discard(number)
        self.active.add(number)
        self.deadlines[number] = self.clock.now + self.verify_seconds.get(number, 6)
        self.rows[number].update(verification="queued", pieces_check_total=0)
        self.events.append(("adopted" if adopted else "verify", number))
        self.bounds()
        self.verify_events.setdefault(number, threading.Event()).set()

    @synchronized
    def finish(self, number):
        self.active.remove(number)
        current = self.rows[number]
        current.update(verification="idle", pieces_check_total=0, pieces_checked=1)
        if number in self.fail_verify:
            current.update(state="error", error="mock corrupt payload")
        else:
            current.update(state="paused", pieces_have=1, verified_bytes=32,
                           wanted_verified_bytes=32, error=None)
        self.events.append(("settled", number))

    @synchronized
    def snapshot(self):
        if self.auto_finish:
            for number in sorted(self.active):
                if self.clock.now >= self.deadlines[number]:
                    self.finish(number)
                elif self.clock.now >= self.deadlines[number] - 3:
                    self.rows[number].update(verification="checking", pieces_check_total=1)
        return copy.deepcopy(self.rows)

    def call(self, method, arguments):
        with self.lock:
            self.calls.append((method, threading.get_ident()))
            if method == "torrent-verify":
                self.verify_requests.extend(arguments.get("ids", []))
                self.verify_rpc_active += 1
                self.max_verify_rpc = max(self.max_verify_rpc, self.verify_rpc_active)
        if method != "torrent-add":
            number = (arguments.get("ids") or [None])[0]
            with self.lock:
                gate = self.verify_gates.get(number) if method == "torrent-verify" else None
            if gate is not None:
                entered, release = gate
                entered.set()
                if not release.wait(5):
                    raise AssertionError("verify worker was not released")
            with self.lock:
                if method == "torrent-verify" and number in self.verify_errors:
                    raise self.verify_errors[number]
                result = self.control_call(method, arguments)
            if method == "torrent-verify":
                with self.lock:
                    reply_gate = self.verify_reply_gates.get(number)
                if reply_gate is not None:
                    entered, release = reply_gate
                    entered.set()
                    if not release.wait(5):
                        raise AssertionError("verify reply was not released")
                with self.lock:
                    if number in self.lost_verify_replies:
                        raise self.lost_verify_replies[number]
            return result
        number = json.loads(base64.b64decode(arguments["metainfo"]))["number"]
        with self.lock:
            self.snapshot()
            self.add_observations.append({
                "id": number, "time": self.clock.monotonic(),
                "active": frozenset(self.active), "prepared": frozenset(self.prepared),
            })
            self.events.append(("add_started", number))
            if not arguments["paused"]:
                raise AssertionError("import was not paused")
            gate = self.add_gates.get(number)
        if gate is not None:
            entered, release = gate
            entered.set()
            if not release.wait(5):
                raise AssertionError("add worker was not released: verifier failed to refill")
        with self.lock:
            if number in self.add_errors:
                raise self.add_errors[number]
            result = self.add_call(number, arguments)
            if number in self.lost_add_replies:
                raise self.lost_add_replies[number]
            return result

    def add_call(self, number, arguments):
        if self.add_busy_remaining.get(number, 0) > 0:
            self.add_busy_remaining[number] -= 1
            raise RPCRejected(self.add_busy_message)
        if number in self.reject_add:
            raise RPCRejected("torrent-add: mock rejected import")
        expected = self.expected[digest(number)]
        for other, existing in self.rows.items():
            other_expected = self.expected[existing["info_hash"]]
            if (not existing["seed_only"]
                    and expected["download_dir"] == other_expected["download_dir"]
                    and set(name for name, _ in expected["files"])
                    & set(name for name, _ in other_expected["files"])):
                raise RPCRejected(
                    f"torrent-add: output path conflicts with torrent {other}"
                )
        self.clock.advance(self.add_seconds)
        self.snapshot()
        self.rows[number] = row(number)
        self.rows[number]["seed_only"] = arguments["nt-seed-only"]
        self.prepared.add(number)
        self.events.append(("add", number))
        self.bounds()
        return {"torrent-added": {"id": number, "hashString": digest(number)}}

    def control_call(self, method, arguments):
        ids = arguments.get("ids", [])
        if method == "torrent-verify":
            for number in ids:
                if number in self.reject_verify:
                    raise RPCRejected("torrent-verify: mock rejection")
                self.activate(number)
            return {}
        if method == "session-get":
            return {"version": "ntd-offline"}
        if method == "torrent-get":
            result = []
            for number in ids:
                self.events.append(("audit", number))
                current = self.rows[number]
                expected = self.expected[current["info_hash"]]
                result.append({
                    "id": number, "hashString": current["info_hash"],
                    "downloadDir": expected["download_dir"],
                    "files": [{"name": name, "length": size}
                              for name, size in expected["files"]],
                    "fileStats": expected["file_stats"],
                    "labels": expected["labels"], "nt-seed-only": current["seed_only"],
                })
            return {"torrents": copy.deepcopy(result)}
        if method == "torrent-stop":
            for number in ids:
                self.rows[number]["state"] = "paused"
                self.events.append(("stop", number))
            return {}
        if method == "torrent-set":
            for number in ids:
                if number in self.active:
                    raise AssertionError(f"converted an actively checking owner: {number}")
                if self.rows[number]["pieces_have"] != 1:
                    raise RPCRejected("torrent-set: owner is incomplete")
                self.rows[number]["seed_only"] = True
                self.events.append(("convert", number))
            return {}
        raise AssertionError(f"unexpected fake RPC: {method}")


class OfflineCase(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="migration-pipeline-", dir=BASE)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.daemon = Daemon()
        self.addCleanup(self.release_gates)
        self.journals = []
        self.writer_thread = threading.get_ident()
        self.writing = False
        self.clients = []
        for target in ("urllib.request.urlopen", "socket.create_connection", "socket.socket"):
            patcher = mock.patch(target, side_effect=AssertionError("network forbidden"))
            patcher.start()
            self.addCleanup(patcher.stop)

        def client(url):
            instance = Client(self.daemon, url)
            self.clients.append(instance)
            return instance

        library = {"RPC": client, "RPCRejected": RPCRejected,
                   "RPCSessionChanged": RPCSessionChanged,
                   "RPCSessionRequired": RPCSessionRequired,
                   "atomic_json": self.atomic_json}

        def dependency(path, *args, **kwargs):
            if Path(path).name in ("migration_config.py", "migration_recovery.py"):
                return REAL_RUN_PATH(path)
            if Path(path).name != "migrate-transmission.py":
                raise AssertionError(f"unexpected helper load: {path}")
            return library

        with mock.patch.object(runpy, "run_path", side_effect=dependency):
            loaded = REAL_RUN_PATH(str(BASE / "ntd-migration-api.py"),
                                   run_name="offline_migration_api")
        # runpy returns a copy; patch the actual function globals, not that copy.
        self.api = loaded["snapshot"].__globals__
        self.api.update(snapshot=self.daemon.snapshot,
                        time=self.daemon.clock, emit=self.emit, atomic_json=self.atomic_json,
                        instance_identity=lambda: self.daemon.instance_id,
                        proof_verifier=lambda proof, receipt: proof.get("verified") is True)
        self.api["rpc"].url = self.daemon.url
        self.assertIn("VerificationBatch", self.api, "agent1's helper is not ready")

    def emit(self, event, **details):
        with self.daemon.lock:
            self.daemon.events.append(("emit", event, copy.deepcopy(details)))

    def atomic_json(self, path, value):
        self.assertEqual(threading.get_ident(), self.writer_thread,
                         "journal write from a background thread")
        self.assertFalse(self.writing, "overlapping journal writers")
        path = Path(path)
        self.assertTrue(path.is_relative_to(self.root), f"non-fixture write: {path}")
        self.writing = True
        try:
            self.journals.append(copy.deepcopy(value))
            path.write_text(json.dumps(value))
        finally:
            self.writing = False

    def migration(self, numbers, *, existing=(), shared=None, report=None):
        shared = shared or {}
        ready = []
        raw = {}
        for number in numbers:
            payload = json.dumps({"number": number}).encode()
            item = {
                "hash": digest(number), "name": f"torrent-{number}",
                "archive_member": f"{number}.torrent",
                "metainfo_sha256": hashlib.sha256(payload).hexdigest(),
                "download_dir": "/fixture/payload",
                "files": [[shared.get(number, f"{number}.bin"), 32]],
                "file_stats": [{"wanted": True, "priority": 0}],
                "labels": [], "location_evidence": {"all_sizes_match": True},
            }
            ready.append(item)
            raw[item["archive_member"]] = payload
            self.daemon.expected[item["hash"]] = item
        for number in existing:
            if number not in self.daemon.rows:
                self.daemon.seed(number)
        (self.root / "transmission-awak-plan.json").write_text(json.dumps({"ready": ready}))
        (self.root / "transmission-extra-import-plan.json").write_text(json.dumps({
            "ready": [], "unresolved": [], "destination": self.daemon.url,
        }))
        report_path = self.root / "transmission-full-migration.json"
        if report is not None:
            report_path.write_text(json.dumps(report))
        archive_path = self.root / "fixture.tgz"
        with REAL_TAR_OPEN(archive_path, "w:gz") as archive:
            for name, payload in raw.items():
                entry = tarfile.TarInfo(name)
                entry.size = len(payload)
                archive.addfile(entry, io.BytesIO(payload))

        def dependency(path, *args, **kwargs):
            if Path(path).name == "migration_recovery.py":
                return REAL_RUN_PATH(path)
            if Path(path).name != "ntd-migration-api.py":
                raise AssertionError(f"unexpected controller helper: {path}")
            return self.api

        with mock.patch.object(runpy, "run_path", side_effect=dependency):
            loaded = REAL_RUN_PATH(str(BASE / "finish-torrent-migration.py"),
                                   run_name="offline_migration_controller")
        namespace = loaded["Migration"].__init__.__globals__
        namespace.update(BASE=self.root, REPORT=report_path, time=self.daemon.clock,
                         PLAN=self.root / "transmission-awak-plan.json",
                         EXTRA_PLAN=self.root / "transmission-extra-import-plan.json",
                         ARCHIVE=self.root / "torrents.tgz", COMPAT_MOUNT=None)

        def archive_open(path, *args, **kwargs):
            self.assertEqual(Path(path), self.root / "torrents.tgz")
            return REAL_TAR_OPEN(archive_path, *args, **kwargs)

        with mock.patch.object(tarfile, "open", side_effect=archive_open):
            migration = namespace["Migration"]()
        return migration

    def recovery_module(self, migration):
        return migration.__init__.__globals__["recovery"]

    def make_ambiguous(self, migration, number):
        digest_value = digest(number)
        attempt, _ = migration.begin_add_attempt(digest_value)
        module = self.recovery_module(migration)
        module["quarantine_attempt"](
            migration.report, attempt, "test uncertain outcome", "fake transport"
        )
        migration._requeue(digest_value)
        migration.importing = None
        migration.current_session_token = None
        migration.save()
        return migration.report["ambiguous_adds"][digest_value]

    def make_receipt(self, migration, attempt, *, kind="daemon_restart",
                     current_instance="daemon-B", verified=True):
        module = self.recovery_module(migration)
        self.daemon.instance_id = current_instance
        proof = {
            "verified": verified,
            "before_verified": True,
            "original_process_dead": True,
            "attempt_predates_replacement": True,
            "metainfo_transport": "inline",
        }
        if kind == "daemon_restart":
            proof.update({
                "kind": kind,
                "retired_instance": attempt["instance"],
                "replacement_instance": current_instance,
                "old_process_dead": True,
            })
        else:
            proof.update({
                "kind": "admission_barrier",
                "attempt_id": attempt["attempt_id"],
                "token_sha256": attempt["token_sha256"],
                "outcome": "rejected_before_commit",
                "barrier_seq": int(attempt.get("seq", 0)) + 1,
            })
        return {
            "schema": module["SCHEMA"],
            "destination": migration.report["destination"],
            "hash": attempt["hash"],
            "attempt_id": attempt["attempt_id"],
            "attempt_seq": attempt["seq"],
            "attempt_instance": attempt["instance"],
            "evidence_instance": current_instance,
            "token_sha256": attempt["token_sha256"],
            "before": copy.deepcopy(attempt.get("pre_snapshot")),
            "after": {"present": False, "row": None},
            "proof": proof,
        }

    def verify_calls(self):
        return [event[1] for event in self.daemon.events if event[0] == "verify"]

    def add_observation(self, number):
        observations = [entry for entry in self.daemon.add_observations
                        if entry["id"] == number]
        self.assertEqual(len(observations), 1, observations)
        return observations[0]

    def assert_drained(self, migration, numbers):
        self.assertFalse(self.daemon.active)
        self.assertFalse(self.daemon.prepared)
        for number in numbers:
            record = migration.report["torrents"][digest(number)]
            self.assertEqual(record["id"], number)
            self.assertTrue(record["verified"], record)
            self.assertEqual(self.daemon.rows[number]["total_downloaded"], 0)
            self.assertEqual(self.daemon.rows[number]["downloaded"], 0)

    def release_gates(self):
        for gates in (self.daemon.add_gates, self.daemon.verify_gates,
                      self.daemon.verify_reply_gates):
            for _, release in list(gates.values()):
                release.set()

    def wait_verify(self, *numbers):
        for number in numbers:
            with self.daemon.lock:
                entered = self.daemon.verify_events.setdefault(number, threading.Event())
            if not entered.wait(4):
                with self.daemon.lock:
                    self.fail(
                        f"verify {number} did not reach the daemon; "
                        f"active={sorted(self.daemon.active)}, events={self.daemon.events}, "
                        f"calls={self.daemon.calls}"
                    )

    def wait_rpc(self, method, number):
        entered = self.daemon.call_event(method, number)
        self.assertTrue(entered.wait(4), f"{method} {number} did not finish")

    def coordinate(self, action):
        """Run fixture events off-thread while the controller retains journal ownership."""
        errors = []

        def run():
            try:
                action()
            except BaseException as error:
                errors.append(error)
            finally:
                with self.daemon.lock:
                    self.daemon.auto_finish = True
                self.release_gates()

        thread = threading.Thread(target=run, daemon=True)
        thread.start()

        def join():
            thread.join(6)
            self.assertFalse(thread.is_alive(), "fixture coordinator did not stop")
            if errors:
                raise errors[0]

        self.addCleanup(join)
        return join


class VerificationBatchTests(OfflineCase):
    def test_queued_and_checking_zero_totals_never_settle(self):
        self.daemon.auto_finish = False
        self.daemon.seed(1, verified=True)
        batch = self.api["VerificationBatch"]([1])
        self.wait_verify(1)
        self.assertEqual(set(batch.ids), {1})
        for phase in ("queued", "checking"):
            self.daemon.rows[1].update(verification=phase, pieces_check_total=0)
            self.assertEqual(batch.poll(), {})
            self.assertEqual(set(batch.pending), {1})
            self.assertFalse(batch.done)
            self.assertFalse(self.api["complete"](self.daemon.rows[1]))
        self.daemon.finish(1)
        self.assertEqual(set(batch.poll()), {1})
        self.assertTrue(batch.done)
        self.assertEqual(batch.poll(), {})
        self.assertEqual(set(batch.wait()), {1})
        self.assertEqual(set(batch.results), {1})

    def test_poll_returns_only_new_results_and_wait_retains_all(self):
        self.daemon.auto_finish = False
        self.daemon.seed(1)
        self.daemon.seed(2)
        batch = self.api["VerificationBatch"]([1, 2])
        self.wait_verify(1, 2)
        self.daemon.finish(2)
        self.assertEqual(set(batch.poll()), {2})
        self.assertEqual(set(batch.pending), {1})
        self.assertEqual(batch.poll(), {})
        self.daemon.finish(1)
        self.assertEqual(set(batch.poll()), {1})
        self.assertEqual(set(batch.wait()), {1, 2})

    def test_adoption_does_not_issue_verification_again(self):
        self.daemon.seed(1, active=True)
        self.daemon.seed(2, active=True)
        batch = self.api["VerificationBatch"]([1, 2], adopt=True)
        self.assertEqual(set(batch.wait()), {1, 2})
        self.assertEqual(self.verify_calls(), [])

    def test_existing_live_check_is_reused_without_explicit_adopt(self):
        self.daemon.seed(1, active=True)
        batch = self.api["VerificationBatch"]([1])
        self.assertEqual(set(batch.wait()), {1})
        self.assertEqual(self.verify_calls(), [])

    def test_empty_batch_is_done_without_snapshot_or_rpc(self):
        with mock.patch.dict(self.api, {
            "snapshot": mock.Mock(side_effect=AssertionError("empty batch queried API")),
        }):
            batch = self.api["VerificationBatch"]([])
            self.assertTrue(batch.done)
            self.assertEqual(batch.poll(), {})
            self.assertEqual(batch.wait(), {})
            self.assertFalse(batch.ids)
            self.assertFalse(batch.pending)
            self.assertEqual(batch.results, {})
        self.assertEqual(self.verify_calls(), [])

    def test_rejection_and_simultaneous_settlement_are_reported_once(self):
        for number in (1, 2, 3):
            self.daemon.seed(number)
        self.daemon.reject_verify.add(1)
        batch = self.api["VerificationBatch"]([1, 2, 3])
        self.wait_verify(2, 3)
        for number in (1, 2, 3):
            self.wait_rpc("torrent-verify", number)
        self.daemon.clock.now += 6
        settled = batch.poll()
        self.assertEqual(set(settled), {1, 2, 3})
        self.assertTrue(settled[1]["error"])
        self.assertTrue(batch.done)
        self.assertEqual(batch.poll(), {})
        self.assertEqual(set(batch.results), {1, 2, 3})

    def test_error_state_without_message_is_not_complete(self):
        self.daemon.auto_finish = False
        self.daemon.seed(1)
        batch = self.api["VerificationBatch"]([1])
        self.wait_verify(1)
        self.daemon.finish(1)
        self.daemon.rows[1].update(state="error", error=None)
        try:
            result = batch.poll()[1]
        except RuntimeError:
            # Rejecting an inconsistent API row is also a fail-closed outcome.
            return
        self.assertEqual(result["state"], "error")
        self.assertFalse(self.api["complete"](result))

    def test_rejection_and_failed_verification_are_results(self):
        for number in (1, 2, 3):
            self.daemon.seed(number)
        self.daemon.reject_verify.add(1)
        self.daemon.fail_verify.add(2)
        batch = self.api["VerificationBatch"]([1, 2, 3])
        self.wait_verify(2, 3)
        for number in (1, 2, 3):
            self.wait_rpc("torrent-verify", number)
        results = batch.wait()
        self.assertEqual(set(results), {1, 2, 3})
        self.assertTrue(results[1]["error"])
        self.assertTrue(results[2]["error"])
        self.assertFalse(results[3].get("error"))
        self.assertTrue(batch.done)

    def test_identity_change_and_payload_download_are_rejected(self):
        self.daemon.auto_finish = False
        for number, field, changed in (
            (1, "info_hash", digest(99)),
            (2, "total_downloaded", 1),
        ):
            with self.subTest(field=field):
                self.daemon.seed(number)
                batch = self.api["VerificationBatch"]([number])
                self.wait_verify(number)
                self.daemon.rows[number][field] = changed
                with self.assertRaises(RuntimeError):
                    batch.poll()

    def test_live_only_adoption_leaves_idle_unconfirmed(self):
        self.daemon.seed(1, verified=True)
        batch = self.api["VerificationBatch"]([1], adopt=True, confirm_idle=False)
        self.assertEqual(batch.confirmed, set())
        self.assertEqual(batch.requesting, {1})
        self.assertEqual(batch.poll(), {})
        self.assertEqual(batch.pending, {1})
        self.assertFalse(batch.done)
        self.assertEqual(self.daemon.verify_requests, [])

    def test_timeout_keeps_unfinished_ids_pending(self):
        self.daemon.auto_finish = False
        self.daemon.seed(1)
        batch = self.api["VerificationBatch"]([1], timeout=1)
        self.wait_verify(1)
        self.wait_rpc("torrent-verify", 1)
        self.daemon.clock.now += 2
        with self.assertRaises(RuntimeError):
            batch.poll()
        self.assertEqual(set(batch.pending), {1})
        self.assertFalse(batch.done)

    def test_verify_dispatch_is_bounded_and_queued_requests_progress(self):
        self.daemon.auto_finish = False
        self.daemon.active_limit = 20  # This helper test has no four-check controller.
        for number in range(1, 21):
            self.daemon.seed(number)
        gates = {number: (threading.Event(), threading.Event()) for number in range(1, 17)}
        self.daemon.verify_gates.update(gates)
        queued_events = {number: threading.Event() for number in range(17, 21)}
        self.daemon.verify_events.update(queued_events)

        batch = self.api["VerificationBatch"](range(1, 21))
        for number in range(1, 17):
            self.assertTrue(gates[number][0].wait(4), f"verify {number} did not start")
        self.assertEqual(self.daemon.max_verify_rpc, 16)
        self.assertFalse(any(event.is_set() for event in queued_events.values()),
                         "more than 16 verify RPCs entered the daemon")

        for number in range(1, 17):
            gates[number][1].set()
            if number <= 4:
                extra = 16 + number
                self.wait_verify(number, extra)
                for active in (number, extra):
                    self.daemon.finish(active)
            else:
                self.wait_verify(number)
                self.daemon.finish(number)
        for number in range(1, 21):
            self.wait_rpc("torrent-verify", number)
        self.assertLessEqual(self.daemon.max_verify_rpc, 16)

        self.assertEqual(set(batch.wait()), set(range(1, 21)))
        self.assertEqual(collections.Counter(self.verify_calls()),
                         collections.Counter(range(1, 21)))

    def test_slow_first_verify_does_not_block_later_requests(self):
        self.daemon.auto_finish = False
        for number in range(1, 5):
            self.daemon.seed(number)
        entered, release = threading.Event(), threading.Event()
        self.daemon.verify_gates[1] = (entered, release)

        batch = self.api["VerificationBatch"](range(1, 5))
        self.assertTrue(entered.wait(4), "first verify did not start")
        self.wait_verify(2, 3, 4)
        for number in (2, 3, 4):
            self.wait_rpc("torrent-verify", number)
        self.assertEqual(batch.poll(), {})
        self.assertEqual(batch.pending, set(range(1, 5)))
        self.assertEqual(batch.requesting, {1})
        self.assertEqual(set(self.verify_calls()), {2, 3, 4})
        self.assertFalse(release.is_set())

        release.set()
        self.wait_verify(1)
        self.wait_rpc("torrent-verify", 1)
        self.daemon.auto_finish = True
        self.daemon.clock.advance(6)
        self.assertEqual(set(batch.wait()), set(range(1, 5)))
        self.assertEqual(collections.Counter(self.verify_calls()),
                         collections.Counter(range(1, 5)))
        for number in range(1, 5):
            self.assertEqual(self.daemon.rows[number]["total_downloaded"], 0)
            self.assertEqual(self.daemon.rows[number]["downloaded"], 0)


class PipelineTests(OfflineCase):
    def test_error_state_without_message_is_journaled_as_failure(self):
        migration = self.migration([1], existing=[1])
        failed = row(1)
        failed.update(state="error", error=None)
        migration.verified({1: failed})
        record = migration.report["torrents"][digest(1)]
        self.assertFalse(record["verified"])
        self.assertTrue(record.get("blocked"))

    def test_rejected_check_and_settled_peers_are_all_journaled(self):
        migration = self.migration([1, 2, 3], existing=[1, 2, 3])
        self.daemon.reject_verify.add(1)
        migration.verify_ids([1, 2, 3])
        records = migration.report["torrents"]
        self.assertFalse(records[digest(1)]["verified"])
        self.assertTrue(records[digest(1)]["blocked"])
        for number in (2, 3):
            self.assertTrue(records[digest(number)]["verified"])
        self.assertEqual(self.journals[-1]["torrents"], records)

    def test_restart_recovers_interrupted_batch_and_prepared_ids(self):
        for number in range(1, 9):
            self.daemon.seed(number, active=number <= 4)
        self.daemon.prepared.update(range(5, 9))
        report = {
            "destination": self.daemon.url, "unresolved": [], "phase": "import",
            "converted_owners": [],
            "torrents": {
                digest(i): {"name": f"torrent-{i}", "id": i, "verified": False}
                for i in range(1, 9)
            },
            "pipeline": {
                "batch_ids": [1, 2, 3, 4], "pending_ids": [1, 2, 3, 4],
                "lookahead_ids": [5, 6, 7, 8], "requesting_ids": [],
                "max_active": 4, "max_lookahead": 4,
            },
        }
        migration = self.migration(range(1, 11), existing=range(1, 9), report=report)
        pipeline = self.journals[-1]["pipeline"]
        retained = set(pipeline["batch_ids"] + pipeline["pending_ids"]
                       + pipeline["requesting_ids"])
        self.assertTrue(set(range(1, 5)).issubset(retained),
                        "startup erased metadata for checks still running")
        self.assertEqual(set(pipeline["lookahead_ids"]), set(range(5, 9)))
        migration.import_all()
        migration.verify_library()
        self.assert_drained(migration, range(1, 11))
        self.assertTrue(set(self.verify_calls()).isdisjoint(range(1, 5)),
                        "restart reissued an interrupted check")

    def test_restart_quarantines_idle_requesting_and_continues_unrelated_imports(self):
        migration = self.migration(range(1, 7), existing=range(1, 5))
        migration.ready.extend(range(1, 5))
        gates = {number: (threading.Event(), threading.Event()) for number in (2, 3, 4)}
        self.daemon.verify_gates.update(gates)
        self.daemon.verify_errors[2] = OSError("mock connection lost before commitment")
        migration.start_ready()
        self.wait_verify(1)
        self.wait_rpc("torrent-verify", 1)
        for number in (2, 3, 4):
            self.assertTrue(gates[number][0].wait(4), f"verify {number} was not dispatched")

        gates[2][1].set()
        self.wait_rpc("torrent-verify", 2)
        migration.poll_checks()
        pipeline = self.journals[-1]["pipeline"]
        self.assertEqual(pipeline["quarantined_ids"], [2])
        self.assertEqual(set(pipeline["requesting_ids"]), {2, 3, 4})
        self.assertEqual(self.daemon.active, {1})
        for number in range(1, 5):
            self.assertFalse(self.journals[-1]["torrents"][digest(number)]["verified"])

        # Finish the abandoned controller's other workers without activating them,
        # then recover solely from the durable journal and fresh daemon state.
        for number in (3, 4):
            self.daemon.verify_errors[number] = OSError("abandoned worker")
            gates[number][1].set()
            self.wait_rpc("torrent-verify", number)
        self.daemon.verify_errors.clear()
        requests_before_restart = list(self.daemon.verify_requests)
        restarted = self.migration(
            range(1, 7), existing=range(1, 5), report=copy.deepcopy(self.journals[-1])
        )
        self.assertEqual(self.daemon.verify_requests, requests_before_restart)
        self.assertEqual(set(restarted.active.ids), {1})
        self.assertEqual(restarted.quarantined, {2, 3, 4})
        self.assertEqual(list(restarted.ready), [])
        self.assertEqual(self.verify_calls(), [1])
        pipeline = self.journals[-1]["pipeline"]
        self.assertEqual(set(pipeline["requesting_ids"]), {2, 3, 4})
        self.assertEqual(set(pipeline["quarantined_ids"]), {2, 3, 4})

        restarted.import_all()
        restarted.verify_library()
        self.assert_drained(restarted, [1, 5, 6])
        for number in (2, 3, 4):
            record = restarted.record(digest(number))
            self.assertFalse(record["verified"])
            self.assertTrue(record["blocked"])
        self.assertEqual(collections.Counter(self.verify_calls()),
                         collections.Counter([1, 5, 6]))
        new_requests = (collections.Counter(self.daemon.verify_requests)
                        - collections.Counter(requests_before_restart))
        self.assertEqual(new_requests, collections.Counter([5, 6]))
        pipeline = self.journals[-1]["pipeline"]
        self.assertEqual(set(pipeline["requesting_ids"]), {2, 3, 4})
        self.assertEqual(set(pipeline["quarantined_ids"]), {2, 3, 4})

    def test_quarantine_timeout_survives_restart_without_reissue(self):
        self.daemon.seed(1, verified=True)
        self.daemon.seed(2)
        report = {
            "destination": self.daemon.url, "unresolved": [], "phase": "import",
            "converted_owners": [],
            "torrents": {
                digest(1): {"name": "torrent-1", "id": 1, "verified": True},
                digest(2): {"name": "torrent-2", "id": 2, "verified": False},
            },
            "pipeline": {
                "batch_ids": [1], "pending_ids": [1], "lookahead_ids": [1, 2],
                "requesting_ids": [1], "quarantined_ids": [1],
                "quarantine_timeouts": {"1": 0},
            },
        }
        migration = self.migration([1, 2, 3], existing=[1, 2], report=report)
        self.assertEqual(migration.quarantined, {1})
        self.assertEqual(migration.quarantine_timed_out, {1})
        self.assertEqual(self.verify_calls(), [])
        self.assertEqual(self.daemon.verify_requests, [])
        pipeline = self.journals[-1]["pipeline"]
        self.assertNotIn(1, pipeline["requesting_ids"])
        self.assertEqual(pipeline["quarantined_ids"], [1])

        migration.import_all()
        migration.verify_library()
        self.assert_drained(migration, [2, 3])
        self.assertFalse(migration.record(digest(1))["verified"])
        self.assertIn("timeout", migration.record(digest(1))["blocked"])
        self.assertEqual(collections.Counter(self.verify_calls()),
                         collections.Counter([2, 3]))
        self.assertEqual(collections.Counter(self.daemon.verify_requests),
                         collections.Counter([2, 3]))
        pipeline = self.journals[-1]["pipeline"]
        self.assertNotIn(1, pipeline["requesting_ids"])
        self.assertEqual(pipeline["quarantined_ids"], [1])
        self.assertEqual(pipeline["quarantine_timeouts"]["1"], 0)

    def test_daemon_restart_idle_prior_batch_requires_fresh_verification(self):
        for number in range(1, 5):
            # Stale complete-piece counters make this stricter than an empty row.
            self.daemon.seed(number, verified=True)
        report = {
            "destination": self.daemon.url, "unresolved": [], "phase": "import",
            "converted_owners": [],
            "torrents": {
                digest(i): {"name": f"torrent-{i}", "id": i,
                            "verified": True, "complete": True}
                for i in range(1, 5)
            },
            "pipeline": {
                "batch_ids": [1, 2, 3, 4], "pending_ids": [1, 2, 3, 4],
                "lookahead_ids": [], "requesting_ids": [],
            },
        }
        migration = self.migration(range(1, 5), existing=range(1, 5), report=report)
        self.assertIsNone(migration.active)
        self.assertFalse(migration.checked)
        self.assertEqual(self.verify_calls(), [])
        for journal in self.journals:
            for number in range(1, 5):
                self.assertFalse(journal["torrents"][digest(number)]["verified"],
                                 "idle zero-total state was treated as successful verification")
        migration.import_all()
        migration.verify_library()
        self.assert_drained(migration, range(1, 5))
        self.assertEqual(collections.Counter(self.verify_calls()),
                         collections.Counter(range(1, 5)))

    def test_explicit_handoff_is_idempotent_before_and_after_settlement(self):
        for number in range(1, 5):
            self.daemon.seed(number, active=True)
        migration = self.migration(range(1, 5), existing=range(1, 5))
        original_batch = migration.active
        migration.settle_existing_checks([1, 2, 3, 4])
        migration.settle_existing_checks([4, 3, 2, 1, 1])
        self.assertIs(migration.active, original_batch)
        self.assertEqual(self.verify_calls(), [])
        migration.wait_active()
        migration.settle_existing_checks([1, 2, 3, 4])
        migration.verify_library()
        self.assert_drained(migration, range(1, 5))
        self.assertEqual(self.verify_calls(), [])
        for number in range(1, 5):
            self.assertEqual(self.daemon.events.count(("settled", number)), 1)

    def test_explicit_handoff_rechecks_idle_ids_and_adopts_live_checks_without_reissue(self):
        for number in range(1, 5):
            self.daemon.seed(number, active=number <= 2, verified=number > 2)
        migration = self.migration(range(1, 5), existing=range(1, 5))
        original_batch = migration.active
        migration.settle_existing_checks([1, 2, 3, 4])
        self.wait_verify(3, 4)
        self.assertIs(migration.active, original_batch)
        self.assertFalse(migration.checked,
                         "idle CLI IDs with stale complete counters were accepted as proof")
        self.assertEqual(collections.Counter(self.verify_calls()), collections.Counter([3, 4]))
        for number in range(1, 5):
            self.assertFalse(self.journals[-1]["torrents"][digest(number)]["verified"])
        migration.settle_existing_checks([1, 2, 3, 4])
        migration.drain_pipeline()
        migration.verify_library()
        self.assert_drained(migration, range(1, 5))
        self.assertEqual(collections.Counter(self.verify_calls()), collections.Counter([3, 4]))
        self.assertEqual(self.journals[-1]["torrents"], migration.report["torrents"])

    def test_continuous_import_overlap_and_final_partial_batch(self):
        migration = self.migration(range(1, 11))
        migration.import_all()
        self.assert_drained(migration, range(1, 11))
        events = self.daemon.events
        first_finish = min(i for i, event in enumerate(events)
                           if event[0] == "settled" and event[1] <= 4)
        for number in range(5, 9):
            self.assertLess(events.index(("add", number)), first_finish,
                            "next paused batch was not prepared while current batch checked")
        self.assertEqual(self.daemon.max_active, 4)
        self.assertGreaterEqual(self.daemon.max_prepared, 4)
        self.assertEqual(collections.Counter(self.verify_calls()),
                         collections.Counter(range(1, 11)))

    def test_failed_add_and_check_preserve_prepared_imports_and_journal(self):
        self.daemon.reject_add.add(6)
        self.daemon.fail_verify.add(2)
        migration = self.migration(range(1, 11))
        migration.import_all()
        self.assert_drained(migration, [1, 3, 4, 5, 7, 8, 9, 10])
        records = migration.report["torrents"]
        self.assertTrue(records[digest(6)]["blocked"])
        self.assertFalse(records[digest(2)]["verified"])
        self.assertIn("corrupt", records[digest(2)]["blocked"])
        self.assertEqual(self.journals[-1]["torrents"], records)
        self.assertNotIn(6, self.verify_calls())

    def test_owner_in_current_batch_is_reused_without_restart(self):
        self.daemon.verify_seconds.update({1: 6, 2: 60, 3: 90, 4: 120})
        migration = self.migration(range(1, 10), shared={1: "shared.bin", 5: "shared.bin"})
        migration.import_all()
        self.assert_drained(migration, range(1, 10))
        self.assertEqual(self.verify_calls().count(1), 1)
        self.assertTrue(self.daemon.rows[1]["seed_only"])
        self.assertLess(self.daemon.events.index(("settled", 1)),
                        self.daemon.events.index(("convert", 1)))
        self.assertLess(self.daemon.events.index(("convert", 1)),
                         self.daemon.events.index(("add", 5)))
        self.assertTrue(self.add_observation(5)["active"] & {2, 3, 4},
                        "dependent add waited for unrelated checks in the owner's batch")

    def test_separate_owner_prerequisite_respects_limits_and_verifies_before_conversion(self):
        numbers = list(range(1, 7)) + [100]
        migration = self.migration(numbers, existing=[100],
                                   shared={5: "shared.bin", 100: "shared.bin"})
        migration.import_all()
        self.assert_drained(migration, numbers)
        events = self.daemon.events
        self.assertLess(events.index(("verify", 100)), events.index(("settled", 100)))
        self.assertLess(events.index(("settled", 100)), events.index(("convert", 100)))
        self.assertLess(events.index(("convert", 100)), events.index(("add", 5)))
        self.assertEqual(self.verify_calls().count(100), 1)
        self.assertLessEqual(self.daemon.max_active, 4)

    def test_sequential_crossseeds_batch_future_owners_and_add_during_live_checks(self):
        imports = list(range(1, 9))
        owners = list(range(101, 109))
        shared = {number: f"shared-{number}.bin" for number in imports}
        shared.update({owner: shared[number] for number, owner in zip(imports, owners)})
        self.daemon.verify_seconds.update({
            owner: 6 if index % 4 == 0 else 60 * (index % 4)
            for index, owner in enumerate(owners)
        })
        self.daemon.add_seconds = 16
        migration = self.migration(imports + owners, existing=owners, shared=shared)
        migration.import_all()
        self.assert_drained(migration, imports + owners)

        first_add = self.add_observation(1)
        self.assertTrue(first_add["active"] & set(owners[1:]),
                        "first dependent add must overlap another real owner check")
        events = self.daemon.events
        self.assertTrue(any(
            events.index(("verify", owner)) < events.index(("settled", 101))
            for owner in first_add["active"] & set(owners)
        ), "future owners must start before the first owner finishes")
        for number, owner in zip(imports, owners):
            self.assertLess(events.index(("settled", owner)), events.index(("convert", owner)))
            self.assertLess(events.index(("convert", owner)), events.index(("add_started", number)))
            self.assertTrue(self.daemon.rows[owner]["seed_only"])
            self.assertTrue(self.daemon.rows[number]["seed_only"])
        self.assertEqual(collections.Counter(self.verify_calls()),
                         collections.Counter(imports + owners))
        self.assertEqual(self.daemon.max_active, 4)

    def test_ready_imports_share_new_batch_with_future_owner_checks(self):
        owners = [101, 102, 103]
        self.daemon.verify_seconds.update({101: 6, 102: 60, 103: 90, 5: 120})
        for number in range(1, 6):
            self.daemon.seed(number, active=number <= 4)
        self.daemon.prepared.add(5)
        report = {
            "destination": self.daemon.url, "unresolved": [], "phase": "import",
            "converted_owners": [], "torrents": {},
            "pipeline": {"batch_ids": [1, 2, 3, 4], "pending_ids": [1, 2, 3, 4],
                         "lookahead_ids": [5], "requesting_ids": []},
        }
        shared = {6: "a.bin", 101: "a.bin", 7: "b.bin", 102: "b.bin",
                  8: "c.bin", 103: "c.bin"}
        migration = self.migration(list(range(1, 9)) + owners, existing=owners,
                                   shared=shared, report=report)
        self.daemon.add_seconds = 16
        migration.import_all()
        self.assert_drained(migration, list(range(1, 9)) + owners)

        active_at_add = self.add_observation(6)["active"]
        self.assertIn(5, active_at_add,
                      "a prepared import must join owner checks before the dependent add")
        self.assertTrue(active_at_add & {102, 103},
                        "future owner checks must join the prepared-import batch")
        self.assertEqual(collections.Counter(self.verify_calls()),
                         collections.Counter([5, 6, 7, 8] + owners))
        self.assertEqual(self.daemon.max_active, 4)

    def test_finished_batch_promotes_partial_ready_before_another_slow_add(self):
        self.daemon.verify_seconds.update({5: 60, 6: 90, 7: 120})
        for number in range(1, 7):
            self.daemon.seed(number, active=number <= 4)
        self.daemon.prepared.update({5, 6})
        report = {
            "destination": self.daemon.url, "unresolved": [], "phase": "import",
            "converted_owners": [], "torrents": {},
            "pipeline": {"batch_ids": [1, 2, 3, 4], "pending_ids": [1, 2, 3, 4],
                         "lookahead_ids": [5, 6], "requesting_ids": []},
        }
        migration = self.migration(range(1, 11), report=report)
        self.daemon.add_seconds = 16
        migration.import_all()
        self.assert_drained(migration, range(1, 11))

        events = self.daemon.events
        for number in (5, 6):
            self.assertLess(events.index(("verify", number)), events.index(("add_started", 8)),
                            "partial ready work waited for another slow import to fill its batch")
            self.assertIn(number, self.add_observation(8)["active"])
        self.assertEqual(collections.Counter(self.verify_calls()),
                         collections.Counter(range(5, 11)))

    def test_existing_check_is_adopted_before_imports_without_reissue(self):
        for number in range(1, 5):
            self.daemon.seed(number, active=True)
        migration = self.migration(range(1, 10), existing=range(1, 5))
        migration.settle_existing_checks([1, 2, 3, 4])
        migration.import_all()
        migration.verify_library()
        self.assert_drained(migration, range(1, 10))
        self.assertEqual(collections.Counter(self.verify_calls()),
                         collections.Counter(range(5, 10)))
        first_finish = self.daemon.events.index(("settled", 1))
        for number in range(5, 9):
            self.assertLess(self.daemon.events.index(("add", number)), first_finish)

    def test_final_library_verifies_all_remaining_paused_rows(self):
        migration = self.migration(range(1, 8), existing=[1, 2, 3, 4, 5])
        migration.import_all(limit=1)
        migration.verify_library()
        self.assert_drained(migration, range(1, 7))
        self.assertEqual(set(self.verify_calls()), set(range(1, 7)))
        self.assertNotIn(7, self.daemon.rows)

    def test_final_library_refills_each_slot_before_the_slowest_check_finishes(self):
        self.daemon.verify_seconds[1] = 60
        migration = self.migration(range(1, 10), existing=range(1, 10))
        migration.verify_library()
        self.assert_drained(migration, range(1, 10))
        events = self.daemon.events
        self.assertLess(events.index(("verify", 5)), events.index(("settled", 1)))
        self.assertLess(events.index(("verify", 8)), events.index(("settled", 1)))
        self.assertEqual(self.daemon.max_active, 4)

    def test_waiting_owner_does_not_block_an_unrelated_import(self):
        self.daemon.verify_seconds[1] = 60
        migration = self.migration(
            range(1, 4), existing=[1], shared={1: "shared.bin", 2: "shared.bin"}
        )
        migration.import_all()
        self.assert_drained(migration, range(1, 4))
        events = self.daemon.events
        self.assertLess(events.index(("add", 3)), events.index(("settled", 1)))
        self.assertLess(events.index(("settled", 1)), events.index(("add", 2)))
        self.assertTrue(self.daemon.rows[1]["seed_only"])
        self.assertTrue(self.daemon.rows[2]["seed_only"])

    def test_owner_conversion_rechecks_a_proof_from_before_daemon_restart(self):
        self.daemon.seed(1, verified=True)
        report = {
            "destination": self.daemon.url, "unresolved": [], "phase": "import",
            "converted_owners": [],
            "torrents": {digest(1): {"id": 1, "verified": True, "complete": True}},
        }
        migration = self.migration(
            [1, 2], shared={1: "shared.bin", 2: "shared.bin"}, report=report,
        )
        migration.import_all()
        self.assert_drained(migration, [1, 2])
        self.assertEqual(self.verify_calls().count(1), 1)
        self.assertLess(self.daemon.events.index(("settled", 1)),
                        self.daemon.events.index(("add", 2)))
        self.assertTrue(self.daemon.rows[1]["seed_only"])

    def test_ready_owner_import_does_not_wait_for_other_owner_checks(self):
        self.daemon.verify_seconds.update({1: 6, 2: 60})
        migration = self.migration(
            range(1, 6), existing=[1, 2],
            shared={1: "first.bin", 3: "first.bin", 2: "second.bin", 4: "second.bin"},
        )
        migration.import_all()
        self.assert_drained(migration, range(1, 6))
        events = self.daemon.events
        self.assertLess(events.index(("add", 5)), events.index(("settled", 1)))
        self.assertLess(events.index(("settled", 1)), events.index(("add", 3)))
        self.assertLess(events.index(("add", 3)), events.index(("settled", 2)))
        self.assertLess(events.index(("settled", 2)), events.index(("add", 4)))
        self.assertLessEqual(self.daemon.max_active, 4)

    def test_blocked_add_worker_allows_main_thread_to_refill_a_finished_slot(self):
        self.daemon.auto_finish = False
        for number in range(1, 7):
            self.daemon.seed(number, active=number <= 4)
        self.daemon.prepared.update({5, 6})
        report = {
            "destination": self.daemon.url, "unresolved": [], "phase": "import",
            "converted_owners": [], "torrents": {},
            "pipeline": {"batch_ids": [1, 2, 3, 4], "pending_ids": [1, 2, 3, 4],
                         "lookahead_ids": [5, 6], "requesting_ids": []},
        }
        migration = self.migration(range(1, 8), report=report)
        entered, release = threading.Event(), threading.Event()
        self.daemon.add_gates[7] = (entered, release)
        refilled = threading.Event()
        self.daemon.verify_events[5] = refilled

        def finish_one_during_add():
            self.assertTrue(entered.wait(4), "controller never submitted the add")
            self.daemon.clock.advance(16)
            self.daemon.finish(1)
            self.assertTrue(refilled.wait(4), "main thread did not refill during blocked add")
            with self.daemon.lock:
                self.assertFalse(release.is_set())
                self.assertEqual(self.daemon.active, {2, 3, 4, 5})
                self.assertNotIn(7, self.daemon.rows)
                self.assertLess(self.daemon.events.index(("settled", 1)),
                                self.daemon.events.index(("verify", 5)))
                self.assertTrue(self.journals[-1]["torrents"][digest(1)]["verified"],
                                "settlement was not journaled while the add was blocked")
                self.daemon.auto_finish = True
            release.set()

        join = self.coordinate(finish_one_during_add)
        migration.import_all()
        join()
        self.assert_drained(migration, range(1, 8))
        events = self.daemon.events
        self.assertLess(events.index(("verify", 5)), events.index(("add", 7)))
        self.assertEqual(self.daemon.max_active, 4)
        add_threads = {thread for method, thread in self.daemon.calls if method == "torrent-add"}
        self.assertEqual(len(add_threads), 1)
        self.assertNotIn(self.writer_thread, add_threads)
        verify_threads = {thread for method, thread in self.daemon.calls
                          if method == "torrent-verify"}
        self.assertTrue(verify_threads)
        self.assertNotIn(self.writer_thread, verify_threads)
        self.assertTrue(all(thread == self.writer_thread for method, thread in self.daemon.calls
                            if method not in ("torrent-add", "torrent-verify")))
        used_clients = [client for client in self.clients if client.calls]
        verify_call_count = sum(method == "torrent-verify"
                                for method, _ in self.daemon.calls)
        self.assertEqual(len(used_clients), 2 + verify_call_count,
                         "add and every verify request need independent RPC clients")

    def test_completions_refill_while_first_verify_reply_is_stuck(self):
        self.daemon.auto_finish = False
        migration = self.migration(range(1, 9), existing=range(1, 9))
        entered, release = threading.Event(), threading.Event()
        self.daemon.verify_reply_gates[1] = (entered, release)
        migration.seed_verifications()
        migration.start_ready()
        self.wait_verify(1, 2, 3, 4)
        self.assertTrue(entered.wait(4), "first verify reply was not held")
        for number in (2, 3, 4):
            self.wait_rpc("torrent-verify", number)
        migration.poll_checks()

        for number in (2, 3, 4):
            self.daemon.finish(number)
        migration.poll_checks()
        migration.start_ready()
        self.wait_verify(5, 6, 7)
        self.assertEqual(self.daemon.active, {1, 5, 6, 7})
        self.assertFalse(release.is_set(), "refill waited for the stuck RPC reply")
        self.assertNotIn(8, self.verify_calls())
        for number in (2, 3, 4):
            self.assertTrue(migration.record(digest(number))["verified"])

        # The live check was observed before its reply stalled, so its fresh idle
        # snapshot is proof of settlement and must release one more admission slot.
        self.daemon.finish(1)
        migration.poll_checks()
        migration.start_ready()
        self.wait_verify(8)
        self.assertEqual(self.daemon.active, {5, 6, 7, 8})
        self.assertEqual(self.verify_calls().count(1), 1)
        self.assertFalse(release.is_set())

        release.set()
        self.wait_rpc("torrent-verify", 1)
        self.daemon.auto_finish = True
        migration.drain_pipeline()
        self.assert_drained(migration, range(1, 9))
        self.assertEqual(self.daemon.max_active, 4)
        self.assertEqual(collections.Counter(self.verify_calls()),
                         collections.Counter(range(1, 9)))

    def test_transport_unknown_quarantines_without_stopping_refill(self):
        self.daemon.auto_finish = False
        migration = self.migration(range(1, 7), existing=range(1, 7))
        self.daemon.verify_errors[1] = OSError("mock uncertain transport")
        migration.seed_verifications()
        migration.start_ready()
        self.wait_rpc("torrent-verify", 1)
        self.wait_verify(2, 3, 4)
        for number in (2, 3, 4):
            self.wait_rpc("torrent-verify", number)
        migration.poll_checks()

        self.assertEqual(migration.quarantined, {1})
        self.assertEqual(set(migration.active.pending), {2, 3, 4})
        self.assertFalse(migration.record(digest(1))["verified"])
        self.assertTrue(migration.record(digest(1))["blocked"])
        self.assertEqual(self.journals[-1]["pipeline"]["requesting_ids"], [1])

        migration.start_ready()
        self.wait_verify(5)
        self.assertEqual(self.daemon.active, {2, 3, 4, 5})
        self.daemon.finish(2)
        migration.poll_checks()
        migration.start_ready()
        self.wait_verify(6)
        self.assertEqual(self.daemon.active, {3, 4, 5, 6})
        self.assertNotIn(1, self.verify_calls())

        self.daemon.auto_finish = True
        migration.drain_pipeline()
        migration.verify_library()
        self.assert_drained(migration, range(2, 7))
        self.assertFalse(migration.record(digest(1))["verified"])
        self.assertEqual(set(self.verify_calls()), {2, 3, 4, 5, 6})
        self.assertEqual(self.daemon.verify_requests.count(1), 1)
        pipeline = self.journals[-1]["pipeline"]
        self.assertEqual(pipeline["requesting_ids"], [1])
        self.assertEqual(pipeline["quarantined_ids"], [1])

    def test_stuck_replies_do_not_starve_refill_workers(self):
        self.daemon.auto_finish = False
        migration = self.migration(range(1, 9), existing=range(1, 9))
        gates = {number: (threading.Event(), threading.Event()) for number in range(1, 5)}
        self.daemon.verify_reply_gates.update(gates)
        migration.seed_verifications()
        migration.start_ready()
        self.wait_verify(1, 2, 3, 4)
        for number in range(1, 5):
            self.assertTrue(gates[number][0].wait(4), f"reply {number} was not held")
        migration.poll_checks()

        for number in range(1, 5):
            self.daemon.finish(number)
        migration.poll_checks()
        migration.start_ready()
        self.wait_verify(5, 6, 7, 8)
        self.assertEqual(self.daemon.active, {5, 6, 7, 8})
        for number in range(1, 5):
            self.assertFalse(gates[number][1].is_set())
            self.assertEqual(self.verify_calls().count(number), 1)

        for _, release in gates.values():
            release.set()
        for number in range(1, 9):
            self.wait_rpc("torrent-verify", number)
        self.daemon.auto_finish = True
        migration.drain_pipeline()
        self.assert_drained(migration, range(1, 9))
        self.assertEqual(self.daemon.max_active, 4)
        self.assertEqual(collections.Counter(self.verify_calls()),
                         collections.Counter(range(1, 9)))

    def test_quarantined_idle_id_adopts_only_after_live_snapshot(self):
        self.daemon.auto_finish = False
        self.daemon.seed(1, verified=True)
        self.daemon.seed(2)
        report = {
            "destination": self.daemon.url, "unresolved": [], "phase": "import",
            "converted_owners": [],
            "torrents": {
                digest(1): {"name": "torrent-1", "id": 1, "verified": True},
                digest(2): {"name": "torrent-2", "id": 2, "verified": False},
            },
            "pipeline": {
                "batch_ids": [1], "pending_ids": [1], "lookahead_ids": [1, 2],
                "requesting_ids": [1], "quarantined_ids": [1],
            },
        }
        migration = self.migration([1, 2], existing=[1, 2], report=report)
        self.assertEqual(migration.quarantined, {1})
        self.assertEqual(list(migration.ready), [2])
        self.assertFalse(migration.record(digest(1))["verified"])
        self.assertEqual(self.verify_calls(), [])

        migration.refresh()
        self.assertEqual(migration.quarantined, {1})
        self.assertEqual(self.verify_calls(), [])
        self.daemon.activate(1, adopted=True)
        migration.refresh()
        self.assertEqual(migration.quarantined, set())
        self.assertEqual(set(migration.active.pending), {1})
        self.assertEqual(self.verify_calls(), [])

        self.daemon.finish(1)
        migration.poll_checks()
        self.assertTrue(migration.record(digest(1))["verified"])
        migration.start_ready()
        self.wait_verify(2)
        self.daemon.auto_finish = True
        migration.drain_pipeline()
        self.assert_drained(migration, [1, 2])
        self.assertEqual(self.verify_calls(), [2])
        self.assertEqual(self.daemon.verify_requests, [2])

    def test_post_commit_rpc_exception_recovers_journal_without_duplicate(self):
        self.daemon.auto_finish = False
        migration = self.migration(range(1, 5), existing=range(1, 5))
        self.daemon.lost_verify_replies[1] = OSError("mock reply lost after commit")
        migration.seed_verifications()
        migration.start_ready()
        self.wait_verify(1, 2, 3, 4)
        for number in range(1, 5):
            self.wait_rpc("torrent-verify", number)
        migration.poll_checks()
        journal = copy.deepcopy(self.journals[-1])
        self.assertEqual(set(journal["pipeline"]["pending_ids"]), set(range(1, 5)))

        restarted = self.migration(range(1, 5), existing=range(1, 5), report=journal)
        self.assertEqual(set(restarted.active.pending), set(range(1, 5)))
        self.assertEqual(collections.Counter(self.verify_calls()),
                         collections.Counter(range(1, 5)))
        for number in range(1, 5):
            self.daemon.finish(number)
        restarted.poll_checks()
        self.assert_drained(restarted, range(1, 5))
        self.assertEqual(collections.Counter(self.verify_calls()),
                         collections.Counter(range(1, 5)))

    def test_continuous_adds_can_accumulate_more_than_four_prepared_imports(self):
        self.daemon.auto_finish = False
        for number in range(1, 5):
            self.daemon.seed(number, active=True)
        migration = self.migration(range(1, 15))
        entered, release = threading.Event(), threading.Event()
        self.daemon.add_gates[14] = (entered, release)

        def release_after_backlog_grows():
            self.assertTrue(entered.wait(4), "imports were capped by the prepared queue")
            with self.daemon.lock:
                self.assertEqual(self.daemon.active, {1, 2, 3, 4})
                self.assertEqual(self.daemon.prepared, set(range(5, 14)))
                self.assertFalse(any(event[0] == "settled" for event in self.daemon.events))
                self.daemon.auto_finish = True
            release.set()

        join = self.coordinate(release_after_backlog_grows)
        migration.import_all()
        join()
        self.assert_drained(migration, range(1, 15))
        self.assertGreater(self.daemon.max_prepared, 4)
        self.assertEqual(self.daemon.max_active, 4)

    def test_old_paused_unverified_inventory_is_checked_during_imports(self):
        existing = list(range(101, 109))
        self.daemon.auto_finish = False
        migration = self.migration([1, 2] + existing, existing=existing)
        entered, release = threading.Event(), threading.Event()
        self.daemon.add_gates[1] = (entered, release)
        refill_events = {number: threading.Event() for number in existing}
        self.daemon.verify_events.update(refill_events)

        def finish_old_rows_during_first_add():
            self.assertTrue(entered.wait(4), "first new import did not start")
            with self.daemon.lock:
                initially_active = set(self.daemon.active)
                self.assertEqual(len(initially_active), 4)
                self.assertTrue(initially_active.issubset(existing))
            for number in initially_active:
                self.daemon.finish(number)
            for number, event in refill_events.items():
                self.assertTrue(event.wait(4), f"old paused torrent {number} was never queued")
            with self.daemon.lock:
                self.assertNotIn(1, self.daemon.rows)
                self.assertEqual(self.daemon.active, set(existing) - initially_active)
                self.daemon.auto_finish = True
            release.set()

        join = self.coordinate(finish_old_rows_during_first_add)
        migration.import_all()
        join()
        self.assert_drained(migration, [1, 2] + existing)
        self.assertEqual(collections.Counter(self.verify_calls()),
                         collections.Counter([1, 2] + existing))
        events = self.daemon.events
        for number in existing:
            self.assertLess(events.index(("verify", number)), events.index(("add", 1)))

    def test_restart_preserves_all_prepared_ids_above_the_old_four_item_cap(self):
        for number in range(1, 14):
            self.daemon.seed(number, active=number <= 4)
        self.daemon.prepared.update(range(5, 14))
        report = {
            "destination": self.daemon.url, "unresolved": [], "phase": "import",
            "converted_owners": [], "torrents": {},
            "pipeline": {"batch_ids": [1, 2, 3, 4], "pending_ids": [1, 2, 3, 4],
                         "lookahead_ids": list(range(5, 14)), "requesting_ids": []},
        }
        migration = self.migration(range(1, 15), report=report)
        self.assertEqual(set(self.journals[-1]["pipeline"]["lookahead_ids"]), set(range(5, 14)))
        migration.import_all()
        self.assert_drained(migration, range(1, 15))
        self.assertEqual(collections.Counter(self.verify_calls()),
                         collections.Counter(range(5, 15)))

    def test_worker_transport_error_preserves_intent_and_keeps_other_work_running(self):
        for number in range(1, 5):
            self.daemon.seed(number, active=True)
        migration = self.migration(range(1, 8))
        self.daemon.add_errors[5] = OSError("mock add connection lost")
        migration.import_all()
        self.assertNotIn(5, self.daemon.rows)
        self.assert_drained(migration, [1, 2, 3, 4, 6, 7])
        journal = copy.deepcopy(self.journals[-1])
        self.assertFalse(journal["torrents"][digest(5)]["verified"])
        pipeline = journal["pipeline"]
        self.assertIsNone(pipeline["importing_hash"])
        self.assertIn(digest(5), journal["ambiguous_adds"])
        self.assertEqual(self.daemon.events.count(("add_started", 5)), 1,
                         "an unknown add outcome must not trigger a blind retry")
        self.daemon.add_errors.clear()
        self.daemon.seed(5)  # The original server request eventually committed.
        restarted = self.migration(range(1, 8), report=journal)
        restarted.import_all()
        self.assert_drained(restarted, range(1, 8))
        self.assertEqual(collections.Counter(self.verify_calls()),
                         collections.Counter(range(5, 8)))

    def test_import_clients_have_independent_600_second_timeouts(self):
        migration = self.migration([1, 2])
        migration.import_all()
        self.assert_drained(migration, [1, 2])
        used_clients = [client for client in self.clients if client.calls]
        verify_call_count = sum(method == "torrent-verify"
                                for method, _ in self.daemon.calls)
        self.assertEqual(len(used_clients), 2 + verify_call_count)
        self.assertEqual(len({id(client.headers) for client in used_clients}), len(used_clients))
        for client in used_clients:
            self.assertEqual(client.timeout, 600)
            self.assertEqual(set(client.call_timeouts), {600},
                             "some controller or worker RPCs retained the 120-second timeout")
            if any(method == "torrent-verify" for method, _ in client.calls):
                self.assertEqual(len(client.calls), 1,
                                 "a mutable verification session client was reused")
                self.assertNotEqual(client.owner_thread, self.writer_thread)

    def test_worker_timeout_preserves_unknown_outcome_without_blocking_next_import(self):
        migration = self.migration([1, 2])
        self.daemon.add_errors[1] = TimeoutError("mock add timed out")
        migration.import_all()
        self.assertNotIn(1, self.daemon.rows)
        self.assert_drained(migration, [2])
        self.assertEqual(self.daemon.events.count(("add_started", 1)), 1)
        self.assertIn(("add_started", 2), self.daemon.events)
        journal = self.journals[-1]
        self.assertIsNone(journal["pipeline"]["importing_hash"])
        self.assertIn(digest(1), journal["ambiguous_adds"])
        self.assertFalse(journal["torrents"][digest(1)]["verified"])

    def test_lost_add_reply_audits_visible_hash_without_duplicate_add_or_restart(self):
        migration = self.migration([1, 2])
        self.daemon.lost_add_replies[1] = TimeoutError("mock reply lost after commit")
        migration.import_all()
        self.assertIn(1, self.daemon.rows)
        self.assertFalse(migration.report.get("ambiguous_adds", {}))
        self.assert_drained(migration, [1, 2])
        self.assertEqual(self.daemon.events.count(("add_started", 1)), 1)
        self.assertLess(self.daemon.events.index(("add", 1)),
                        self.daemon.events.index(("audit", 1)))
        self.assertEqual(self.verify_calls().count(1), 1)

    def test_verification_failure_joins_add_and_journals_its_success_before_raising(self):
        for number in range(1, 5):
            self.daemon.seed(number, active=True)
        migration = self.migration(range(1, 7))
        entered, release = threading.Event(), threading.Event()
        observed_failure = threading.Event()
        self.daemon.add_gates[5] = (entered, release)

        def interrupted_snapshot():
            if entered.is_set() and not observed_failure.is_set():
                observed_failure.set()
                raise RuntimeError("mock verification snapshot failed")
            return self.daemon.snapshot()

        def release_after_verification_failure():
            self.assertTrue(entered.wait(4), "add worker never entered RPC")
            self.assertTrue(observed_failure.wait(4),
                            "verification was not polled while add was blocked")
            release.set()

        join = self.coordinate(release_after_verification_failure)
        with mock.patch.dict(self.api, {"snapshot": interrupted_snapshot}):
            with self.assertRaisesRegex(RuntimeError, "mock verification snapshot failed"):
                migration.import_all()
        join()
        self.assertIn(5, self.daemon.rows, "in-flight successful add was abandoned")
        self.assertNotIn(6, self.daemon.rows, "imports continued after verification failed")
        journal = copy.deepcopy(self.journals[-1])
        self.assertEqual(journal["torrents"][digest(5)]["id"], 5)
        self.assertFalse(journal["torrents"][digest(5)]["verified"])
        self.assertIn(5, journal["pipeline"]["lookahead_ids"])
        restarted = self.migration(range(1, 7), report=journal)
        restarted.import_all()
        self.assert_drained(restarted, range(1, 7))
        self.assertEqual(self.daemon.events.count(("add", 5)), 1)

    def test_failed_owner_is_not_converted_and_dependent_is_not_added(self):
        self.daemon.fail_verify.add(100)
        migration = self.migration([1, 100, 101, 102, 103], existing=[100, 101, 102, 103],
                                   shared={1: "shared.bin", 100: "shared.bin"})
        migration.import_all()
        self.assertNotIn(1, self.daemon.rows)
        self.assertNotIn(("convert", 100), self.daemon.events)
        self.assertFalse(self.daemon.rows[100]["seed_only"])
        records = self.journals[-1]["torrents"]
        self.assertTrue(records[digest(1)]["blocked"])
        self.assertFalse(records[digest(100)]["verified"])
        self.assertTrue(records[digest(100)]["blocked"])
        self.assertEqual(self.verify_calls().count(100), 1)
        self.assert_drained(migration, [101, 102, 103])

    def test_error_with_checking_phase_keeps_its_slot_until_truly_idle(self):
        self.daemon.auto_finish = False
        self.daemon.fail_verify.add(1)
        for number in range(1, 7):
            self.daemon.seed(number, active=number <= 4)
        self.daemon.rows[1].update(state="error", error="mock check still shutting down",
                                   verification="checking", pieces_check_total=0)
        self.daemon.prepared.update({5, 6})
        report = {
            "destination": self.daemon.url, "unresolved": [], "phase": "import",
            "converted_owners": [], "torrents": {},
            "pipeline": {"batch_ids": [1, 2, 3, 4], "pending_ids": [1, 2, 3, 4],
                         "lookahead_ids": [5, 6], "requesting_ids": []},
        }
        migration = self.migration(range(1, 7), report=report)
        migration.poll_checks()
        migration.start_ready()
        self.assertEqual(set(migration.active.pending), {1, 2, 3, 4})
        self.assertNotIn(1, migration.checked)
        self.assertEqual(self.verify_calls(), [])
        self.assertFalse(self.journals[-1]["torrents"][digest(1)]["verified"])

        self.daemon.finish(2)
        migration.poll_checks()
        migration.start_ready()
        self.wait_verify(5)
        self.assertEqual(self.daemon.active, {1, 3, 4, 5})
        self.assertEqual(self.verify_calls(), [5])
        self.assertIn(1, migration.active.pending)

        self.daemon.finish(1)
        migration.poll_checks()
        migration.start_ready()
        self.wait_verify(6)
        self.assertEqual(self.daemon.active, {3, 4, 5, 6})
        self.assertEqual(self.verify_calls(), [5, 6])
        self.assertFalse(self.journals[-1]["torrents"][digest(1)]["verified"])
        self.assertTrue(self.journals[-1]["torrents"][digest(1)]["blocked"])
        self.daemon.auto_finish = True
        migration.drain_pipeline()
        self.assert_drained(migration, range(2, 7))
        self.assertEqual(self.daemon.max_active, 4)

    def test_unknown_error_check_prevents_admission_of_a_fifth_check(self):
        for number in (1, 2, 3, 5):
            self.daemon.seed(number, active=number <= 3)
        migration = self.migration([1, 2, 3, 5])
        self.daemon.seed(4, active=True)
        self.daemon.rows[4].update(state="error", error=None,
                                   verification="checking", pieces_check_total=0)
        with self.assertRaises(RuntimeError):
            migration.begin_checks([5])
        self.assertEqual(self.daemon.active, {1, 2, 3, 4})
        self.assertNotIn(5, self.verify_calls())
        self.assertEqual(self.daemon.max_active, 4)

    def test_known_restarted_check_invalidates_old_proof_and_adopts_without_fifth_check(self):
        self.daemon.verify_seconds.update({1: 600, 2: 600, 3: 600})
        numbers = [1, 2, 3, 4, 5, 7]
        for number in numbers:
            self.daemon.seed(number, active=number <= 3)
        migration = self.migration(numbers)
        migration.verify_ids([7])
        old_proof = copy.deepcopy(migration.report["torrents"][digest(7)]["verification"])
        self.assertTrue(migration.report["torrents"][digest(7)]["verified"])
        self.assertIn(7, migration.checked)
        self.assertEqual(self.daemon.active, {1, 2, 3})

        self.daemon.auto_finish = False
        self.daemon.activate(7, adopted=True)
        self.daemon.rows[7].update(verification="checking", pieces_check_total=0)
        self.daemon.prepared.update({4, 5})
        migration.ready.extend([4, 5])
        verify_calls_before_adoption = self.verify_calls()
        migration.start_ready()

        self.assertEqual(self.daemon.active, {1, 2, 3, 7})
        self.assertEqual(set(migration.active.pending), {1, 2, 3, 7})
        self.assertEqual(self.verify_calls(), verify_calls_before_adoption)
        self.assertEqual(set(migration.ready), {4, 5})
        self.assertNotIn(7, migration.checked)
        journal = self.journals[-1]
        record = journal["torrents"][digest(7)]
        self.assertFalse(record["verified"])
        self.assertIn(7, journal["pipeline"]["pending_ids"])

        def contains_old_proof(value):
            if value == old_proof:
                return True
            if isinstance(value, dict):
                return any(contains_old_proof(item) for item in value.values())
            if isinstance(value, list):
                return any(contains_old_proof(item) for item in value)
            return False

        self.assertTrue(any(contains_old_proof(value) for key, value in record.items()
                            if key != "verification"),
                        "invalidating proof must preserve the previous snapshot as history")
        self.daemon.finish(1)
        migration.poll_checks()
        migration.start_ready()
        self.wait_verify(4)
        self.assertEqual(self.daemon.active, {2, 3, 4, 7})
        self.assertEqual(self.verify_calls(), verify_calls_before_adoption + [4])
        self.assertIn(5, migration.ready)

        self.daemon.finish(7)
        migration.poll_checks()
        migration.start_ready()
        self.wait_verify(5)
        self.assertEqual(self.daemon.active, {2, 3, 4, 5})
        self.assertTrue(self.journals[-1]["torrents"][digest(7)]["verified"])
        self.daemon.auto_finish = True
        migration.drain_pipeline()
        self.assert_drained(migration, numbers)
        self.assertEqual(self.verify_calls().count(7), 1,
                         "the externally restarted check must not issue another verify RPC")
        self.assertEqual(self.daemon.max_active, 4)

    def test_known_error_check_is_adopted_and_prepared_work_waits_for_a_slot(self):
        self.daemon.auto_finish = False
        for number in range(1, 6):
            self.daemon.seed(number, active=number <= 3)
        migration = self.migration(range(1, 6))
        self.daemon.activate(4, adopted=True)
        self.daemon.rows[4].update(state="error", error=None,
                                   verification="checking", pieces_check_total=0)
        self.daemon.prepared.add(5)
        migration.ready.append(5)
        migration.start_ready()
        self.assertEqual(set(migration.active.pending), {1, 2, 3, 4})
        self.assertEqual(self.verify_calls(), [])
        self.assertIn(5, migration.ready)
        self.daemon.finish(4)
        migration.poll_checks()
        migration.start_ready()
        self.wait_verify(5)
        self.assertEqual(self.daemon.active, {1, 2, 3, 5})
        self.assertEqual(self.verify_calls(), [5])
        self.daemon.auto_finish = True
        migration.drain_pipeline()
        self.assert_drained(migration, range(1, 6))

    def test_known_but_unpaused_unexpected_check_still_stops_admission(self):
        for number in range(1, 6):
            self.daemon.seed(number, active=number <= 3)
        migration = self.migration(range(1, 6))
        self.daemon.activate(4, adopted=True)
        self.daemon.rows[4].update(state="downloading", verification="checking")
        migration.ready.append(5)
        with self.assertRaises(RuntimeError):
            migration.start_ready()
        self.assertNotIn(5, self.verify_calls())
        self.assertEqual(self.daemon.active, {1, 2, 3, 4})

    def test_more_than_four_external_live_checks_stops_new_verification(self):
        self.daemon.auto_finish = False
        for number in range(1, 7):
            self.daemon.seed(number, active=number <= 4)
        migration = self.migration(range(1, 7))
        self.daemon.activate(5, adopted=True)
        migration.begin_checks([6])
        self.assertNotIn(6, self.verify_calls())
        self.assertEqual(migration.active.pending, {1, 2, 3, 4, 5})
        self.daemon.finish(1)
        migration.poll_checks()
        migration.start_ready()
        self.assertNotIn(6, self.verify_calls(), "four existing checks still occupy all slots")
        self.daemon.finish(2)
        migration.poll_checks()
        migration.start_ready()
        self.wait_verify(6)
        self.assertEqual(self.daemon.active, {3, 4, 5, 6})
        self.assertEqual(self.verify_calls(), [6])

    def test_restart_adopts_six_manual_checks_without_reissuing_them(self):
        self.daemon.auto_finish = False
        for number in range(1, 8):
            self.daemon.seed(number, active=number <= 6)
        migration = self.migration(range(1, 8))
        migration.ready.append(7)
        migration.start_ready()
        self.assertEqual(migration.active.pending, set(range(1, 7)))
        self.assertEqual(self.verify_calls(), [])
        self.assertIn(7, migration.ready)

    def test_explicit_handoff_allows_more_than_four_manual_checks(self):
        self.daemon.auto_finish = False
        for number in range(1, 8):
            self.daemon.seed(number, active=number <= 6)
        migration = self.migration(range(1, 8), existing=range(1, 8))
        migration.settle_existing_checks(range(1, 8))
        self.assertEqual(set(migration.active.pending), set(range(1, 7)))
        self.assertEqual(self.verify_calls(), [])
        self.assertIn(7, migration.ready)
        self.assertEqual(self.daemon.max_active, 6)

        for number in (1, 2, 3):
            self.daemon.finish(number)
        migration.poll_checks()
        migration.start_ready()
        self.wait_verify(7)
        self.assertEqual(self.daemon.active, {4, 5, 6, 7})
        self.assertEqual(self.verify_calls(), [7])
        self.daemon.auto_finish = True
        migration.drain_pipeline()
        self.assert_drained(migration, range(1, 8))
        self.assertEqual(self.verify_calls(), [7])

    def test_unresolved_add_is_not_retried_and_other_imports_continue(self):
        report = {
            "destination": self.daemon.url, "unresolved": [], "phase": "import",
            "converted_owners": [], "torrents": {},
            "ambiguous_adds": {digest(1): {"previous_pid": 123}},
        }
        migration = self.migration([1, 2], report=report)
        migration.import_all()
        self.assertNotIn(1, self.daemon.rows)
        self.assertIn(digest(1), migration.report["ambiguous_adds"])
        self.assertNotIn(("add_started", 1), self.daemon.events)
        self.assert_drained(migration, [2])

    def test_late_ambiguous_add_is_adopted_during_another_import(self):
        report = {
            "destination": self.daemon.url, "unresolved": [], "phase": "import",
            "converted_owners": [], "torrents": {},
            "ambiguous_adds": {digest(1): {"previous_pid": 123}},
        }
        migration = self.migration([1, 2], report=report)
        entered, release = threading.Event(), threading.Event()
        self.daemon.add_gates[2] = (entered, release)
        verified = threading.Event()
        self.daemon.verify_events[1] = verified

        def late_commit():
            self.assertTrue(entered.wait(4))
            self.daemon.seed(1)
            self.assertTrue(verified.wait(4), "late commit was not reconciled while add was pending")
            release.set()

        join = self.coordinate(late_commit)
        migration.import_all()
        join()
        self.assertNotIn(("add_started", 1), self.daemon.events)
        self.assertFalse(migration.report.get("ambiguous_adds", {}))
        reconciled = migration.record(digest(1))["reconciled_adds"][-1]
        self.assertEqual(reconciled["previous_pid"], 123)
        self.assertEqual(reconciled["state"], "committed")
        self.assertIsNone(reconciled["source_instance"])
        self.assertEqual(reconciled["reconciled_instance_before"], "daemon-A")
        self.assertEqual(reconciled["reconciled_instance_after"], "daemon-A")
        self.assert_drained(migration, [1, 2])

    def test_import_continues_while_manual_checks_exceed_the_target(self):
        self.daemon.auto_finish = False
        for number in range(1, 7):
            self.daemon.seed(number, active=number <= 5)
        migration = self.migration(range(1, 8))
        entered, release = threading.Event(), threading.Event()
        self.daemon.add_gates[7] = (entered, release)
        refilled = threading.Event()
        self.daemon.verify_events[6] = refilled

        def finish_manual_checks_during_add():
            self.assertTrue(entered.wait(4), "manual checks blocked an independent add")
            with self.daemon.lock:
                self.assertEqual(self.daemon.active, {1, 2, 3, 4, 5})
                self.assertEqual(self.verify_calls(), [])
            self.daemon.finish(1)
            self.daemon.finish(2)
            self.assertTrue(refilled.wait(4), "slot was not refilled below the target")
            with self.daemon.lock:
                self.assertEqual(self.daemon.active, {3, 4, 5, 6})
                self.daemon.auto_finish = True
            release.set()

        join = self.coordinate(finish_manual_checks_during_add)
        migration.import_all()
        join()
        self.assert_drained(migration, range(1, 8))
        self.assertEqual(self.verify_calls(), [6, 7])


class RecoveryTests(OfflineCase):
    def test_attempt_identity_and_token_are_durable_before_add(self):
        migration = self.migration([1])
        module = self.recovery_module(migration)
        attempt, token = migration.begin_add_attempt(digest(1))
        current = self.journals[-1]["current_add_attempt"]
        self.assertEqual(current["instance"], "daemon-A")
        self.assertEqual(current["instance_before"], "daemon-A")
        self.assertEqual(current["instance_after"], "daemon-A")
        self.assertEqual(current["token_sha256"], module["token_fingerprint"](token))
        self.assertEqual(current["state"], "issuing")
        self.assertIsNone(current["pre_snapshot"])
        self.assertNotIn(token, json.dumps(self.journals[-1]))
        self.assertIn("session-get", [method for method, _ in self.daemon.calls])
        self.assertNotIn("torrent-add", [method for method, _ in self.daemon.calls])
        module["finish_attempt"](migration.report, attempt, "committed", torrent_id=1)
        migration.save()
        self.assertIsNone(migration.report["current_add_attempt"])
        self.assertEqual(migration.report["add_attempt_history"][-1]["state"], "committed")

    def test_token_rotation_rejects_then_fresh_attempt_succeeds(self):
        migration = self.migration([1])
        self.daemon.restart_before_add = True
        migration.import_all()
        history = migration.report["add_attempt_history"]
        self.assertEqual(len(history), 2)
        self.assertEqual(history[0]["state"], "rejected")
        self.assertEqual(history[0]["rejection_kind"], "session_token_409")
        self.assertEqual(history[0]["instance"], "daemon-A")
        self.assertEqual(history[1]["state"], "committed")
        self.assertEqual(history[1]["instance"], "daemon-B")
        self.assertEqual(history[1]["seq"], history[0]["seq"] + 1)
        self.assertEqual(history[1]["instance_final"], "daemon-B")
        self.assertFalse(migration.report.get("ambiguous_adds", {}))
        self.assertEqual(self.daemon.events.count(("add_started", 1)), 1)
        serialized = json.dumps(migration.report)
        self.assertNotIn("token-A", serialized)
        self.assertNotIn("token-B", serialized)

    def test_repeated_token_rejection_is_bounded_without_replay(self):
        migration = self.migration([1])
        self.daemon.session_rotations_remaining = 8
        migration.import_all()
        history = migration.report["add_attempt_history"]
        self.assertEqual(len(history), 8)
        self.assertTrue(all(item["state"] == "rejected" for item in history))
        self.assertTrue(all(
            item["rejection_kind"] == "session_token_409" for item in history
        ))
        self.assertEqual(self.daemon.rotation_count, 8)
        self.assertEqual(self.daemon.events.count(("add_started", 1)), 0)
        self.assertFalse(migration.report.get("ambiguous_adds", {}))
        self.assertIsNone(migration.report["current_add_attempt"])
        self.assertIn("bound exhausted", migration.record(digest(1))["blocked"])

    def test_same_instance_absence_requires_verified_barrier(self):
        migration = self.migration([1])
        attempt = self.make_ambiguous(migration, 1)
        wrong_epoch = self.make_receipt(
            migration, attempt, kind="daemon_restart", current_instance="daemon-A"
        )
        self.assertNotEqual(migration.apply_recovery_receipt(wrong_epoch), "requeued")
        self.assertIn(digest(1), migration.report["ambiguous_adds"])

        receipt = self.make_receipt(
            migration, attempt, kind="admission_barrier",
            current_instance="daemon-A", verified=False,
        )
        self.assertNotEqual(migration.apply_recovery_receipt(receipt), "requeued")
        self.assertIn(digest(1), migration.report["ambiguous_adds"])
        receipt["proof"]["verified"] = True
        self.assertEqual(migration.apply_recovery_receipt(receipt), "requeued")
        self.assertNotIn(digest(1), migration.report["ambiguous_adds"])

    def test_positive_late_commit_requires_mapping_and_instance_audit(self):
        migration = self.migration([1, 2])
        first = self.make_ambiguous(migration, 1)
        second = self.make_ambiguous(migration, 2)
        self.daemon.seed(1)
        self.daemon.seed(2)
        migration.refresh()
        self.assertFalse(migration.report.get("ambiguous_adds", {}))
        self.assertEqual(self.daemon.events.count(("add_started", 1)), 0)
        self.assertEqual(self.daemon.events.count(("add_started", 2)), 0)
        self.assertIn(("audit", 1), self.daemon.events)
        self.assertIn(("audit", 2), self.daemon.events)
        self.assertIn(1, migration.ready)
        self.assertIn(2, migration.ready)
        states = [item["state"] for item in migration.report["add_attempt_history"]]
        self.assertEqual(states, ["committed", "committed"])

        other = self.migration([3])
        self.make_ambiguous(other, 3)
        self.daemon.seed(3)
        self.daemon.instance_id = "daemon-B"
        other.refresh()
        self.assertFalse(other.report["ambiguous_adds"])
        self.assertIn(3, other.ready)
        self.assertEqual(self.daemon.events.count(("add_started", 3)), 0)
        cleared = other.record(digest(3))["reconciled_adds"][-1]
        self.assertEqual(cleared["state"], "committed")
        self.assertEqual(cleared["source_instance"], "daemon-A")
        self.assertEqual(cleared["reconciled_instance_before"], "daemon-B")
        self.assertEqual(cleared["reconciled_instance_after"], "daemon-B")

    def test_newer_attempt_is_not_cleared_by_stale_evidence(self):
        migration = self.migration([1])
        first = self.make_ambiguous(migration, 1)
        second, _ = migration.begin_add_attempt(digest(1))
        module = self.recovery_module(migration)
        module["quarantine_attempt"](migration.report, second, "newer uncertainty")
        migration._requeue(digest(1))
        migration.importing = None
        migration.current_session_token = None
        migration.save()
        second = migration.report["ambiguous_adds"][digest(1)]

        stale = self.make_receipt(migration, first, current_instance="daemon-B")
        self.assertNotEqual(migration.apply_recovery_receipt(stale), "requeued")
        self.assertEqual(migration.report["ambiguous_adds"][digest(1)]["attempt_id"],
                         second["attempt_id"])
        fresh = self.make_receipt(migration, second, current_instance="daemon-B")
        self.assertEqual(migration.apply_recovery_receipt(fresh), "requeued")

    def test_coordinator_legacy_inline_barrier_shape_and_one_time_consumption(self):
        digest_value = digest(1)
        previous = {"reason": "old controller", "error": "interrupted"}
        report = {
            "destination": self.daemon.url, "unresolved": [], "phase": "import",
            "converted_owners": [], "torrents": {},
            "ambiguous_adds": {digest_value: previous},
        }
        identity = {"boot_id": "boot-A", "pid": 10, "start_ticks": 100}
        self.daemon.instance_id = identity
        migration = self.migration([1], report=report)
        receipt = {
            "version": 1,
            "kind": "legacy-inline-add-barrier",
            "destination": self.daemon.url,
            "observed_at": "2026-12-29T00:00:00Z",
            "instance": identity,
            "original_instance": identity,
            "barrier": {"id": 7, "hash": digest(99), "outcome": "torrent-duplicate"},
            "attempts": {digest_value: previous},
            "absent_hashes": [digest_value],
            "verified": True,
        }
        missing_original = copy.deepcopy(receipt)
        del missing_original["original_instance"]
        with self.assertRaisesRegex(ValueError, "original_instance"):
            migration.apply_recovery_receipt(missing_original)
        self.assertIn(digest_value, migration.report["ambiguous_adds"])

        self.assertEqual(migration.apply_recovery_receipt(receipt), "requeued")
        self.assertNotIn(digest_value, migration.report["ambiguous_adds"])
        self.assertIn(digest_value, migration.requeued)
        self.assertIn(self.recovery_module(migration)["receipt_identifier"](receipt),
                      migration.report["consumed_receipt_ids"])
        self.assertEqual(len(migration.report["recovery_receipts"]), 1)

        # Even an exact record reinserted by a stale journal cannot consume it twice.
        migration.report["ambiguous_adds"][digest_value] = previous
        self.assertNotEqual(migration.apply_recovery_receipt(receipt), "requeued")
        self.assertIn(digest_value, migration.report["ambiguous_adds"])
        attempt, _ = migration.begin_add_attempt(digest_value)
        self.assertNotEqual(attempt["attempt_id"], f"legacy-{digest_value}")
        self.assertGreater(attempt["seq"], 0)

    def test_adapter_matches_pinned_verifier_contract(self):
        digest_value = digest(1)
        previous = {"reason": "captured"}
        identity = {"boot_id": "boot-A", "pid": 10, "start_ticks": 100}
        report = {
            "destination": self.daemon.url, "unresolved": [], "phase": "import",
            "converted_owners": [], "torrents": {},
            "ambiguous_adds": {digest_value: previous},
        }
        capture = {
            "version": 1, "kind": "legacy-inline-add-barrier",
            "destination": self.daemon.url, "instance": identity,
            "original_instance": identity,
            "barrier": {"id": 7, "hash": digest(99), "outcome": "torrent-duplicate"},
            "attempts": {digest_value: previous}, "absent_hashes": [digest_value],
        }
        module = self.recovery_module(self.migration([1], report=report))
        internal = module["adapt_legacy_barrier_receipt"](
            report, capture, digest_value, identity, None
        )
        proof = internal["proof"]
        self.assertEqual(proof["original_receipt"], capture)
        self.assertEqual(internal["proof"], proof)
        self.assertEqual(internal["destination"], capture["destination"])
        self.assertIn(internal["hash"], capture["absent_hashes"])
        self.assertIn(proof["kind"], ("admission_barrier", "daemon_restart"))

    def test_distinct_captures_can_share_barrier_torrent_id(self):
        digest_value = digest(1)
        previous = {"reason": "first capture"}
        report = {
            "destination": self.daemon.url, "unresolved": [], "phase": "import",
            "converted_owners": [], "torrents": {},
            "ambiguous_adds": {digest_value: previous},
        }
        identity = {"boot_id": "boot-A", "pid": 10, "start_ticks": 100}
        self.daemon.instance_id = identity
        migration = self.migration([1], report=report)
        first = {
            "version": 1, "kind": "legacy-inline-add-barrier",
            "destination": self.daemon.url, "observed_at": "2026-12-29T00:00:00Z",
            "instance": identity, "original_instance": identity,
            "barrier": {"id": 7, "hash": digest(99), "outcome": "torrent-duplicate"},
            "attempts": {digest_value: previous}, "absent_hashes": [digest_value],
            "verified": True,
        }
        self.assertEqual(migration.apply_recovery_receipt(first), "requeued")

        second_record = {"reason": "second legitimate capture"}
        migration.report["ambiguous_adds"][digest_value] = second_record
        second = copy.deepcopy(first)
        second["observed_at"] = "2026-12-29T00:01:00Z"
        second["attempts"] = {digest_value: second_record}
        self.assertEqual(migration.apply_recovery_receipt(second), "requeued")
        identifiers = migration.report["consumed_receipt_ids"]
        self.assertEqual(len(identifiers), 2)
        self.assertNotEqual(identifiers[0], identifiers[1])

        migration.report["ambiguous_adds"][digest_value] = second_record
        self.assertEqual(migration.apply_recovery_receipt(first), "already-consumed")
        self.assertIn(digest_value, migration.report["ambiguous_adds"])

    def test_legacy_restart_requires_original_process_proof(self):
        digest_value = digest(1)
        previous = {"reason": "old controller"}
        report = {
            "destination": self.daemon.url, "unresolved": [], "phase": "import",
            "converted_owners": [], "torrents": {},
            "ambiguous_adds": {digest_value: previous},
        }
        current = {"boot_id": "boot-new", "pid": 20, "start_ticks": 200}
        original = {"boot_id": "boot-old", "pid": 10, "start_ticks": 100}
        self.daemon.instance_id = current
        migration = self.migration([1], report=report)
        receipt = {
            "version": 1, "kind": "legacy-inline-add-barrier",
            "destination": self.daemon.url, "instance": current,
            "original_instance": original,
            "barrier": {"id": 8, "hash": digest(99), "outcome": "torrent-duplicate"},
            "attempts": {digest_value: previous}, "absent_hashes": [digest_value],
            "old_process_dead": False, "attempt_predates_replacement": True,
            "verified": True,
        }
        self.assertNotEqual(migration.apply_recovery_receipt(receipt), "requeued")
        self.assertIn(digest_value, migration.report["ambiguous_adds"])
        receipt["old_process_dead"] = True
        self.assertEqual(migration.apply_recovery_receipt(receipt), "requeued")

    def test_restart_after_committed_requeue_has_no_pending(self):
        migration = self.migration([1])
        attempt = self.make_ambiguous(migration, 1)
        receipt = self.make_receipt(migration, attempt, current_instance="daemon-B")
        self.assertEqual(migration.apply_recovery_receipt(receipt), "requeued")
        self.assertEqual(migration.report["requeued_adds"], [digest(1)])

        migration.import_all()
        self.assertNotIn(digest(1), migration.requeued)
        self.assertNotIn(digest(1), migration.report["requeued_adds"])
        self.assertNotIn(digest(1), migration.report["pipeline"]["requeued_adds"])
        add_calls = self.daemon.events.count(("add_started", 1))
        self.assertEqual(add_calls, 1)

        restarted = self.migration([1], report=copy.deepcopy(self.journals[-1]))
        self.assertEqual(list(restarted.requeued), [])
        self.assertEqual(restarted.report["requeued_adds"], [])
        restarted.import_all()
        self.assertEqual(self.daemon.events.count(("add_started", 1)), add_calls)
        self.assertEqual(restarted.report["requeued_adds"], [])

    def test_requeue_during_active_verification_does_not_drain(self):
        self.daemon.auto_finish = False
        self.daemon.seed(2, active=True)
        migration = self.migration([1, 2], existing=[2])
        attempt = self.make_ambiguous(migration, 1)
        active = migration.active
        self.assertEqual(set(active.pending), {2})
        receipt = self.make_receipt(migration, attempt, current_instance="daemon-B")
        self.assertEqual(migration.apply_recovery_receipt(receipt), "requeued")
        self.assertIs(migration.active, active)
        self.assertEqual(set(migration.active.pending), {2})
        self.assertEqual(migration._actionable_requeued(), [digest(1)])
        self.assertNotIn(2, self.verify_calls())
        self.daemon.finish(2)
        migration.poll_checks()
        migration.drain_pipeline()

    def test_graceful_stop_joins_add_and_checkpoints(self):
        migration = self.migration([1, 2])
        entered, release = threading.Event(), threading.Event()
        self.daemon.add_gates[1] = (entered, release)

        def stop_during_add():
            self.assertTrue(entered.wait(4), "add worker did not start")
            migration.request_stop()
            release.set()

        join = self.coordinate(stop_during_add)
        namespace = migration.__init__.__globals__
        with self.assertRaises(namespace["StopRequested"]):
            migration.import_all()
        join()
        migration.checkpoint_stop()
        self.assertEqual(migration.report["phase"], "stopped")
        self.assertIsNone(migration.report["current_add_attempt"])
        self.assertEqual(migration.report["add_attempt_history"][-1]["state"], "committed")
        self.assertNotIn("fatal_error", migration.report)
        self.assertEqual(self.daemon.events.count(("add_started", 1)), 1)
        self.assertEqual(self.daemon.events.count(("add_started", 2)), 0)


class RecoveryEdgeTests(OfflineCase):
    def test_missing_instance_provider_fails_closed(self):
        migration = self.migration([1])
        attempt = self.make_ambiguous(migration, 1)
        migration.instance_identity = lambda: None
        receipt = self.make_receipt(migration, attempt, current_instance="daemon-B")
        migration.instance_identity = lambda: None
        calls_before = list(self.daemon.calls)
        self.assertNotEqual(migration.apply_recovery_receipt(receipt), "requeued")
        self.assertIn(digest(1), migration.report["ambiguous_adds"])
        migration.import_all()
        self.assertEqual(self.daemon.calls, calls_before)

    def test_identity_change_during_negotiation_blocks_mutation(self):
        migration = self.migration([1])
        self.daemon.restart_before_negotiate = True
        migration.import_all()
        attempt = migration.report["ambiguous_adds"][digest(1)]
        self.assertEqual(attempt["instance_before"], "daemon-A")
        self.assertEqual(attempt["instance_after"], "daemon-B")
        self.assertEqual(self.daemon.events.count(("add_started", 1)), 0)
        self.assertIn(digest(1), migration.requeued)

    def test_issuing_attempt_recovers_as_uncertain_without_retry(self):
        migration = self.migration([1, 2])
        attempt, _ = migration.begin_add_attempt(digest(1))
        journal = copy.deepcopy(self.journals[-1])
        restarted = self.migration([1, 2], report=journal)
        self.assertIsNone(restarted.report["current_add_attempt"])
        self.assertIn(digest(1), restarted.report["ambiguous_adds"])
        restarted.import_all()
        self.assertEqual(self.daemon.events.count(("add_started", 1)), 0)
        self.assertEqual(self.daemon.events.count(("add_started", 2)), 1)
        recovered = restarted.report["ambiguous_adds"][digest(1)]
        self.assertEqual(recovered["attempt_id"], attempt["attempt_id"])
        self.assertEqual(recovered["state"], "unknown")

    def test_interrupted_unknown_requeue_is_preserved_without_retry(self):
        migration = self.migration([1])
        first = self.make_ambiguous(migration, 1)
        receipt = self.make_receipt(migration, first, current_instance="daemon-B")
        self.assertEqual(migration.apply_recovery_receipt(receipt), "requeued")

        # Scheduling and saving before attempt creation must not erase intent.
        self.assertEqual(migration._take_requeued(), [digest(1)])
        migration.save()
        # A later attempt is interrupted after its issuing intent is durable.
        migration.begin_add_attempt(digest(1))
        journal = copy.deepcopy(self.journals[-1])
        self.assertIn(digest(1), journal["requeued_adds"])
        restarted = self.migration([1], report=journal)
        self.assertIn(digest(1), restarted.requeued)
        self.assertIn(digest(1), restarted.report["requeued_adds"])
        self.assertEqual(
            restarted.report["ambiguous_adds"][digest(1)]["state"], "unknown"
        )
        self.assertEqual(restarted._actionable_requeued(), [])

        restarted.import_all()
        self.assertEqual(self.daemon.events.count(("add_started", 1)), 0)
        self.assertIn(digest(1), restarted.requeued)
        self.assertIn(digest(1), restarted.report["requeued_adds"])
        self.assertIn(digest(1), restarted.report["pipeline"]["requeued_adds"])
        self.assertEqual(
            restarted.report["ambiguous_adds"][digest(1)]["state"], "unknown"
        )

    def test_multi_hash_capture_is_atomic(self):
        first = {"reason": "first"}
        second = {"reason": "second"}
        report = {
            "destination": self.daemon.url, "unresolved": [], "phase": "import",
            "converted_owners": [], "torrents": {},
            "ambiguous_adds": {digest(1): first, digest(2): second},
        }
        identity = {"boot_id": "boot-A", "pid": 10, "start_ticks": 100}
        self.daemon.instance_id = identity
        migration = self.migration([1, 2], report=report)
        receipt = {
            "version": 1, "kind": "legacy-inline-add-barrier",
            "destination": self.daemon.url, "instance": identity,
            "original_instance": identity,
            "barrier": {"id": 11, "hash": digest(99), "outcome": "torrent-duplicate"},
            "attempts": {digest(1): first, digest(2): second},
            "absent_hashes": [digest(1), digest(2)], "verified": True,
        }
        with self.assertRaises(ValueError):
            migration.apply_recovery_receipt(receipt, digest=digest(1))
        self.assertIn(digest(1), migration.report["ambiguous_adds"])
        self.assertIn(digest(2), migration.report["ambiguous_adds"])

        self.assertEqual(migration.apply_recovery_receipt(receipt), "requeued")
        self.assertNotIn(digest(1), migration.report["ambiguous_adds"])
        self.assertNotIn(digest(2), migration.report["ambiguous_adds"])
        self.assertEqual(set(migration.requeued), {digest(1), digest(2)})
        self.assertEqual(migration.report["consumed_receipt_ids"], [
            self.recovery_module(migration)["receipt_identifier"](receipt)
        ])
        self.assertEqual(len(migration.report["recovery_receipts"]), 2)

    def test_backpressure_retries_while_verification_progresses(self):
        self.daemon.verify_seconds[2] = 0.1
        self.daemon.seed(2, active=True)
        self.daemon.add_busy_remaining[1] = 2
        migration = self.migration([1, 2], existing=[2])
        migration.import_all()
        history = migration.report["add_attempt_history"]
        self.assertEqual([item["state"] for item in history],
                         ["rejected", "rejected", "committed"])
        self.assertEqual([item["rejection_kind"] for item in history[:2]],
                         ["backpressure", "backpressure"])
        self.assertGreaterEqual(self.daemon.clock.now, 0.15)
        self.assertLess(self.daemon.events.index(("settled", 2)),
                        self.daemon.events.index(("add", 1)))
        self.assertEqual(self.daemon.events.count(("add_started", 1)), 3)
        self.assertEqual(self.daemon.events.count(("add", 1)), 1)
        self.assertFalse(migration.report.get("ambiguous_adds", {}))
        self.assert_drained(migration, [1, 2])

    def test_backpressure_exhaustion_is_bounded(self):
        self.daemon.add_busy_remaining[1] = 8
        migration = self.migration([1])
        migration.import_all()
        history = migration.report["add_attempt_history"]
        self.assertEqual(len(history), 8)
        self.assertTrue(all(item["rejection_kind"] == "backpressure"
                            for item in history))
        self.assertEqual(self.daemon.events.count(("add_started", 1)), 8)
        self.assertEqual(self.daemon.events.count(("add", 1)), 0)
        self.assertEqual(self.daemon.clock.sleeps, 8)
        self.assertIn("bound exhausted", migration.record(digest(1))["blocked"])
        self.assertNotIn(digest(1), migration.requeued)

    def test_permanent_rejection_is_not_retried(self):
        migration = self.migration([1])
        attempt = self.make_ambiguous(migration, 1)
        receipt = self.make_receipt(migration, attempt, current_instance="daemon-B")
        self.assertEqual(migration.apply_recovery_receipt(receipt), "requeued")
        self.daemon.reject_add.add(1)
        migration.import_all()
        history = migration.report["add_attempt_history"]
        self.assertEqual(len(history), 2)
        self.assertEqual(history[-1]["rejection_kind"], "rpc_rejected")
        self.assertEqual(self.daemon.events.count(("add_started", 1)), 1)
        self.assertIn("mock rejected", migration.record(digest(1))["blocked"])
        self.assertNotIn(digest(1), migration.requeued)
        self.assertNotIn(digest(1), migration.report["requeued_adds"])
        self.assertNotIn(digest(1), migration.report["pipeline"]["requeued_adds"])

    def test_stop_is_respected_during_backpressure_backoff(self):
        self.daemon.add_busy_remaining[1] = 8
        migration = self.migration([1])
        original = migration._backpressure_backoff

        def stop_during_backoff(attempt):
            migration.request_stop()
            original(attempt)

        migration._backpressure_backoff = stop_during_backoff
        namespace = migration.__init__.__globals__
        with self.assertRaises(namespace["StopRequested"]):
            migration.import_all()
        migration.checkpoint_stop()
        self.assertEqual(len(migration.report["add_attempt_history"]), 1)
        self.assertEqual(self.daemon.events.count(("add_started", 1)), 1)
        self.assertEqual(migration.report["phase"], "stopped")

    def test_current_attempt_cannot_be_overwritten(self):
        module = self.recovery_module(self.migration([1]))
        report = {"destination": "offline", "add_attempt_history": []}
        module["begin_attempt"](report, digest(1), "daemon-A", "token-A", None)
        with self.assertRaisesRegex(RuntimeError, "already issuing"):
            module["begin_attempt"](report, digest(2), "daemon-A", "token-A", None)
        self.assertEqual(report["current_add_attempt"]["hash"], digest(1))
        self.assertEqual(len(report["add_attempt_history"]), 1)

    def test_stop_after_intent_before_verify_submit_preserves_journal(self):
        migration = self.migration([1], existing=[1])
        migration.ready.append(1)
        namespace = migration.__init__.__globals__
        batch_class = namespace["VerificationBatch"]
        original_guard = batch_class.__init__.__globals__["submit_guard"]

        def stop_at_submit():
            migration.request_stop()
            original_guard()

        batch_class.__init__.__globals__["submit_guard"] = stop_at_submit
        with self.assertRaises(namespace["StopRequested"]):
            migration.start_ready()
        self.assertEqual(self.verify_calls(), [])
        self.assertEqual(migration.requesting, [1])
        migration.checkpoint_stop()
        pipeline = migration.report["pipeline"]
        self.assertEqual(pipeline["requesting_ids"], [1])
        self.assertEqual(migration.report["phase"], "stopped")

    def _run_cli(self, namespace, results, receipt_paths):
        instances = []
        owner = self

        class FakeMigration:
            def __init__(self):
                self.report = {"phase": "import"}
                self.calls = []
                instances.append(self)
                owner.cli_fake = self

            def apply_recovery_receipt(self, receipt):
                self.calls.append("receipt")
                return results.pop(0)

            def import_all(self, limit=None):
                self.calls.append("import")

            def save(self):
                pass

        argv = ["finish-torrent-migration.py", "--import-only"]
        for path in receipt_paths:
            argv.extend(["--recovery-receipt", str(path)])
        with mock.patch.dict(namespace, {
                "Migration": FakeMigration,
                "emit": lambda *args, **kwargs: None,
             }), \
                mock.patch.object(namespace["fcntl"], "flock", return_value=None), \
                mock.patch.object(sys, "argv", argv):
            namespace["main"]()

    def test_cli_applies_receipts_before_import_and_skips_consumed(self):
        migration = self.migration([1])
        namespace = migration.__init__.__globals__
        receipt = self.root / "receipt.json"
        receipt.write_text("{}")
        self._run_cli(namespace, ["requeued", "already-consumed"], [receipt, receipt])
        self.assertEqual(self.cli_fake.calls, ["receipt", "receipt", "import"])

    def test_cli_rejected_receipt_stops_before_import(self):
        migration = self.migration([1])
        namespace = migration.__init__.__globals__
        receipt = self.root / "rejected.json"
        receipt.write_text("{}")
        with self.assertRaises(namespace["RecoveryRejected"]):
            self._run_cli(namespace, ["proof rejected"], [receipt])
        self.assertEqual(self.cli_fake.calls, ["receipt"])
        self.assertIn("proof rejected", self.cli_fake.report["fatal_error"])


class RecoveryModuleTests(unittest.TestCase):
    def setUp(self):
        self.module = runpy.run_path(str(BASE / "migration_recovery.py"))
        self.digest = digest(1)
        self.report = {
            "destination": "offline", "ambiguous_adds": {},
            "add_attempt_history": [], "add_attempt_counter": 0,
        }

    def receipt(self, attempt):
        return {
            "schema": self.module["SCHEMA"], "destination": "offline",
            "hash": self.digest, "attempt_id": attempt["attempt_id"],
            "attempt_seq": attempt["seq"], "attempt_instance": "daemon-A",
            "evidence_instance": "daemon-B",
            "token_sha256": attempt["token_sha256"],
            "before": copy.deepcopy(attempt["pre_snapshot"]),
            "after": {"present": False, "row": None},
            "proof": {
                "kind": "daemon_restart", "retired_instance": "daemon-A",
                "replacement_instance": "daemon-B", "old_process_dead": True,
            },
        }

    def test_attempt_bound_and_one_time_receipt(self):
        for _ in range(self.module["MAX_ADD_ATTEMPTS"]):
            attempt, _ = self.module["begin_attempt"](
                self.report, self.digest, "daemon-A", "token-A", None
            )
            self.module["quarantine_attempt"](self.report, attempt, "unknown")
            attempt = self.report["ambiguous_adds"][self.digest]
            receipt = self.receipt(attempt)
            approved, reason = self.module["evaluate_receipt"](
                self.report, receipt, attempt, "daemon-B", None,
                lambda proof, receipt: True,
            )
            self.assertTrue(approved, reason)
            self.module["mark_confirmed_absent"](self.report, attempt, receipt)

            # Reintroducing the same record cannot consume the same receipt twice.
            self.report["ambiguous_adds"][self.digest] = copy.deepcopy(attempt)
            approved, reason = self.module["evaluate_receipt"](
                self.report, receipt, attempt, "daemon-B", None,
                lambda proof, receipt: True,
            )
            self.assertFalse(approved)
            self.assertIn("already consumed", reason)
            self.report["ambiguous_adds"].pop(self.digest)

        with self.assertRaisesRegex(RuntimeError, "bound exhausted"):
            self.module["begin_attempt"](
                self.report, self.digest, "daemon-A", "token-A", None
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
