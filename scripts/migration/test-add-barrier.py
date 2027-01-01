#!/usr/bin/env python3
"""Verify barrier evidence and its fail-closed paths without network access."""

import argparse
import copy
import fcntl
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch
import urllib.error


spec = importlib.util.spec_from_file_location(
    "barrier", Path(__file__).with_name("capture-add-barrier.py")
)
barrier = importlib.util.module_from_spec(spec)
spec.loader.exec_module(barrier)


class BarrierTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.base = Path(self.temporary.name)
        self.hash = "1" * 40
        self.missing = "2" * 40
        self.url = "http://127.0.0.1:9091"
        self.raw = b"fixture metainfo"
        self.plan = {
            "hash": self.hash,
            "download_dir": "/fixture",
            "archive_member": "fixture.torrent",
            "metainfo_sha256": hashlib.sha256(self.raw).hexdigest(),
            "files": [["fixture", 1]],
            "file_stats": [{"wanted": True, "priority": 0}],
            "labels": ["fixture"],
        }
        self.report = {
            "destination": self.url + "/transmission/rpc",
            "pipeline": {"importing_hash": None},
            "ambiguous_adds": {self.missing: {"error": "old timeout"}},
        }
        for name, value in (
            ("transmission-full-migration-controller.json", {"pid": 9999999999}),
            ("transmission-full-migration.json", self.report),
            ("transmission-awak-plan.json", {"ready": [self.plan]}),
            ("transmission-extra-import-plan.json", {"ready": []}),
        ):
            (self.base / name).write_text(json.dumps(value))
        archive = self.base / "torrents.tgz"
        with tarfile.open(archive, "w:gz") as stream:
            member = tarfile.TarInfo(self.plan["archive_member"])
            member.size = len(self.raw)
            stream.addfile(member, io.BytesIO(self.raw))
        self.args = argparse.Namespace(
            data_dir=self.base,
            archive=archive,
            url=self.url,
            instance_command='["fixture-provider"]',
            barrier_id=7,
            output=self.base / "receipt.json",
        )
        self.identity = {"boot_id": "boot", "pid": 10, "start_ticks": 20}
        self.rows = {
            7: {
                "info_hash": self.hash,
                "state": "paused",
                "seed_only": True,
                "verification": "idle",
                "pieces_check_total": 0,
                "downloaded": 0,
                "total_downloaded": 0,
            }
        }
        self.audit = {
            "id": 7,
            "hashString": self.hash,
            "downloadDir": "/fixture",
            "files": [{"name": "fixture", "length": 1}],
            "fileStats": [{"wanted": True, "priority": 0, "bytesCompleted": 1}],
            "nt-seed-only": True,
            "labels": ["fixture"],
        }
        owner = self

        class RPC:
            def __init__(self, _url):
                self.headers = {}

            def call(self, method, _arguments):
                if method == "session-get":
                    self.headers["X-Transmission-Session-Id"] = "bound-token"
                    return {
                        "version": "nertorrent 1.1.0",
                        "download-queue-size": 3,
                        "seed-queue-size": 5,
                    }
                if method == "torrent-get":
                    return {"torrents": [copy.deepcopy(owner.audit)]}
                raise AssertionError(method)

        self.library = {
            "RPC": RPC,
            "atomic_json": lambda path, value: path.write_text(json.dumps(value)),
        }
        self.result = {
            "result": "success",
            "arguments": {"torrent-duplicate": {"id": 7, "hashString": self.hash}},
        }

    def run_capture(self, identities=None, result=None, error=None):
        with (
            patch.object(barrier.runpy, "run_path", return_value=self.library),
            patch.object(
                barrier, "instance",
                side_effect=identities or [self.identity] * 3,
            ),
            patch.object(barrier, "snapshot", return_value=self.rows),
            patch.object(
                barrier, "post", return_value=result or self.result, side_effect=error
            ) as mutation,
            patch("sys.stdout", new_callable=io.StringIO),
        ):
            try:
                barrier.capture(self.args)
            finally:
                self.mutation_calls = mutation.call_args_list

    def test_receipt_preserves_attempts_and_leaves_journal_unchanged(self):
        journal = self.base / "transmission-full-migration.json"
        before = journal.read_bytes()
        self.run_capture()
        receipt = json.loads(self.args.output.read_text())
        self.assertEqual(receipt["attempts"], self.report["ambiguous_adds"])
        self.assertEqual(receipt["absent_hashes"], [self.missing])
        self.assertEqual(receipt["instance"], self.identity)
        self.assertEqual(journal.read_bytes(), before)
        self.assertEqual(len(self.mutation_calls), 1)
        sent = self.mutation_calls[0].args
        self.assertTrue(sent[1]["arguments"]["paused"])
        self.assertTrue(sent[1]["arguments"]["nt-seed-only"])
        self.assertEqual(sent[2]["X-Transmission-Session-Id"], "bound-token")

    def test_replacement_process_invalidates_barrier(self):
        replacement = {**self.identity, "start_ticks": 21}
        with self.assertRaisesRegex(RuntimeError, "changed across"):
            self.run_capture(identities=[self.identity, self.identity, replacement])
        self.assertFalse(self.args.output.exists())

    def test_busy_or_added_response_is_not_a_barrier(self):
        for result in (
            {"result": "busy"},
            {"result": "success", "arguments": {"torrent-added": {"id": 7}}},
        ):
            with self.subTest(result=result), self.assertRaisesRegex(
                RuntimeError, "expected duplicate"
            ):
                self.run_capture(result=result)
            self.assertFalse(self.args.output.exists())

    def test_session_change_is_not_automatically_replayed(self):
        error = urllib.error.HTTPError(
            self.url, 409, "session changed",
            {"X-Transmission-Session-Id": "replacement-token"}, None,
        )
        with self.assertRaises(urllib.error.HTTPError):
            self.run_capture(error=error)
        self.assertEqual(len(self.mutation_calls), 1)
        self.assertFalse(self.args.output.exists())

    def test_mapping_mismatch_prevents_submission(self):
        self.audit["files"][0]["name"] = "another-file"
        with self.assertRaisesRegex(RuntimeError, "audited plan"):
            self.run_capture()
        self.assertEqual(self.mutation_calls, [])
        self.assertFalse(self.args.output.exists())

    def test_either_active_producer_prevents_capture(self):
        for name in (
            "transmission-full-migration.lock",
            "transmission-awak-cross-seeds.lock",
        ):
            with self.subTest(lock=name), (self.base / name).open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with self.assertRaises(BlockingIOError):
                    self.run_capture()
                self.assertEqual(self.mutation_calls, [])
                self.assertFalse(self.args.output.exists())


if __name__ == "__main__":
    unittest.main()
