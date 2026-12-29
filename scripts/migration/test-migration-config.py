#!/usr/bin/env python3
"""Portability and session-boundary tests; all network and identity data is fake."""
import hashlib
import json
import os
from pathlib import Path
import runpy
import sys
import tempfile
import unittest
from unittest import mock
import urllib.error


BASE = Path(__file__).resolve().parent
SCRIPTS = (
    "migration_config.py", "migration_recovery.py", "migrate-transmission.py",
    "ntd-migration-api.py", "finish-torrent-migration.py",
)


class ConfigTests(unittest.TestCase):
    def test_script_relative_defaults(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            config = runpy.run_path(str(BASE / "migration_config.py"))
        self.assertEqual(config["BASE"], BASE)
        self.assertEqual(config["URL"], "http://127.0.0.1:9091")
        self.assertEqual(config["ARCHIVE"], BASE / "torrents.tgz")
        self.assertEqual(config["PLAN"], BASE / "transmission-awak-plan.json")
        self.assertEqual(
            config["EXTRA_PLAN"], BASE / "transmission-extra-import-plan.json"
        )
        self.assertEqual(config["REPORT"], BASE / "transmission-full-migration.json")

    def test_environment_overrides(self):
        with mock.patch.dict(os.environ, {
            "NTD_MIGRATION_DIR": "/generic/migration",
            "NTD_MIGRATION_URL": "https://example.invalid:9443",
            "NTD_MIGRATION_ARCHIVE": "/generic/input.tgz",
            "NTD_MIGRATION_PLAN": "/generic/plan.json",
            "NTD_MIGRATION_EXTRA_PLAN": "/generic/extra.json",
            "NTD_MIGRATION_REPORT": "/generic/report.json",
            "NTD_MIGRATION_COMPAT_MOUNT": "/generic/mount",
        }, clear=True):
            config = runpy.run_path(str(BASE / "migration_config.py"))
        self.assertEqual(config["BASE"], Path("/generic/migration"))
        self.assertEqual(config["URL"], "https://example.invalid:9443")
        self.assertEqual(config["ARCHIVE"], Path("/generic/input.tgz"))
        self.assertEqual(config["PLAN"], Path("/generic/plan.json"))
        self.assertEqual(config["EXTRA_PLAN"], Path("/generic/extra.json"))
        self.assertEqual(config["REPORT"], Path("/generic/report.json"))
        self.assertEqual(config["COMPAT_MOUNT"], "/generic/mount")

    def test_json_argv_identity_and_proof_commands(self):
        identity_code = (
            "import json; print(json.dumps("
            "{'boot_id':'boot-test','pid':42,'start_ticks':100}))"
        )
        proof_code = (
            "import sys,json; value=json.load(sys.stdin); "
            "print(json.dumps({'verified': value['proof']['ok']}))"
        )
        environment = {
            "MIGRATION_AUTH": "fake:credentials",
            "NTD_MIGRATION_INSTANCE_COMMAND": json.dumps(
                [sys.executable, "-c", identity_code]
            ),
            "NTD_MIGRATION_PROOF_COMMAND": json.dumps(
                [sys.executable, "-c", proof_code]
            ),
        }
        with mock.patch.dict(os.environ, environment, clear=True):
            api = runpy.run_path(str(BASE / "ntd-migration-api.py"))
            self.assertEqual(api["instance_identity"](), {
                "boot_id": "boot-test", "pid": 42, "start_ticks": 100,
            })
            self.assertTrue(api["proof_verifier"]({"ok": True}, {"receipt": 1}))
            self.assertFalse(api["proof_verifier"]({"ok": False}, {"receipt": 1}))

    def test_provider_rejects_invalid_identity(self):
        invalid_values = (
            "daemon-A",
            {"boot_id": "boot", "pid": 0, "start_ticks": 1},
            {"boot_id": "boot", "pid": 1, "start_ticks": -1},
            {"boot_id": "", "pid": 1, "start_ticks": 1},
        )
        for value in invalid_values:
            with self.subTest(value=value):
                code = f"import json; print(json.dumps({value!r}))"
                environment = {
                    "MIGRATION_AUTH": "fake:credentials",
                    "NTD_MIGRATION_INSTANCE_COMMAND": json.dumps(
                        [sys.executable, "-c", code]
                    ),
                }
                with mock.patch.dict(os.environ, environment, clear=True):
                    api = runpy.run_path(str(BASE / "ntd-migration-api.py"))
                    with self.assertRaises(ValueError):
                        api["instance_identity"]()

    def test_code_and_data_directories_are_independent(self):
        with tempfile.TemporaryDirectory(dir=BASE) as temporary:
            root = Path(temporary)
            code = root / "code"
            data = root / "data"
            code.mkdir()
            data.mkdir()
            for name in SCRIPTS:
                (code / name).write_text((BASE / name).read_text())
            environment = {
                "MIGRATION_AUTH": "fake:credentials",
                "NTD_MIGRATION_DIR": str(data),
            }
            paths = []
            real_run_path = runpy.run_path

            def logging_run_path(path, *args, **kwargs):
                paths.append(Path(path))
                return real_run_path(path, *args, **kwargs)

            with mock.patch.dict(os.environ, environment, clear=True), mock.patch.object(
                runpy, "run_path", side_effect=logging_run_path
            ):
                api = runpy.run_path(str(code / "ntd-migration-api.py"))
                runpy.run_path(str(code / "finish-torrent-migration.py"))

        self.assertEqual(api["BASE"], data)
        self.assertEqual(api["PLAN"], data / "transmission-awak-plan.json")
        self.assertEqual(api["ARCHIVE"], data / "torrents.tgz")
        self.assertIn(code / "migration_config.py", paths)
        self.assertIn(code / "migration_recovery.py", paths)
        self.assertIn(code / "migrate-transmission.py", paths)
        self.assertTrue(all(path.parent == code for path in paths))


class Reply:
    def __init__(self, payload, token=None):
        self.payload = payload
        self.headers = {}
        if token:
            self.headers["X-Transmission-Session-Id"] = token

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self):
        return json.dumps(self.payload).encode()


class RPCTests(unittest.TestCase):
    def setUp(self):
        with mock.patch.dict(os.environ, {"MIGRATION_AUTH": "fake:credentials"}, clear=True):
            self.library = runpy.run_path(str(BASE / "migrate-transmission.py"))
            self.rpc = self.library["RPC"]("http://offline.invalid", timeout=1)

    def test_mutation_409_is_not_replayed(self):
        error = urllib.error.HTTPError(
            "http://offline.invalid", 409, "conflict",
            {"X-Transmission-Session-Id": "token-B"}, None,
        )
        self.addCleanup(error.close)
        with mock.patch("urllib.request.urlopen", side_effect=error) as request:
            with self.assertRaises(self.library["RPCSessionChanged"]) as caught:
                self.rpc.call(
                    "torrent-add", {}, allow_session_retry=False,
                    expected_session_id="token-A",
                )
        self.assertEqual(request.call_count, 1)
        self.assertFalse(caught.exception.mutation_replayed)
        self.assertFalse(caught.exception.mutation_accepted)
        self.assertTrue(caught.exception.definitive_rejection)
        self.assertEqual(
            caught.exception.expected_sha256,
            hashlib.sha256(b"token-A").hexdigest(),
        )
        self.assertEqual(
            caught.exception.actual_sha256,
            hashlib.sha256(b"token-B").hexdigest(),
        )
        self.assertNotIn("token-A", str(caught.exception))
        self.assertNotIn("token-B", str(caught.exception))

    def test_read_only_negotiation_still_retries(self):
        conflict = urllib.error.HTTPError(
            "http://offline.invalid", 409, "conflict",
            {"X-Transmission-Session-Id": "token-B"}, None,
        )
        self.addCleanup(conflict.close)
        success = Reply({"result": "success", "arguments": {"ok": True}}, "token-B")
        with mock.patch(
            "urllib.request.urlopen", side_effect=[conflict, success]
        ) as request:
            result = self.rpc.call("session-get", {})
        self.assertEqual(result, {"ok": True})
        self.assertEqual(request.call_count, 2)
        headers = {
            key.lower(): value
            for key, value in request.call_args_list[1].args[0].headers.items()
        }
        self.assertEqual(headers["x-transmission-session-id"], "token-B")

    def test_negotiate_uses_read_only_session_get(self):
        conflict = urllib.error.HTTPError(
            "http://offline.invalid", 409, "conflict",
            {"X-Transmission-Session-Id": "token-A"}, None,
        )
        self.addCleanup(conflict.close)
        success = Reply({"result": "success", "arguments": {}}, "token-A")
        with mock.patch(
            "urllib.request.urlopen", side_effect=[conflict, success]
        ) as request:
            token = self.rpc.negotiate()
        self.assertEqual(token, "token-A")
        self.assertEqual(request.call_count, 2)
        for call in request.call_args_list:
            self.assertEqual(
                json.loads(call.args[0].data)["method"], "session-get"
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
