"""Offline coverage for measurements, driver arguments, guards and cleanup."""

import argparse
import csv
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

import compare
from compare_clients import command_for, measure
from compare_inputs import DISK_HEADROOM, Input, check_disk, guard_live, ubuntu_sha256
from compare_qbit import QBittorrent, multipart_torrent, torrent_added, torrent_status
from compare_results import Run, aggregate, write_reports
from fixtures import MIB, make_fixture_files
from interop import Clients, HOST

MAC_TIME = """        3.50 real         1.10 user         0.40 sys
    12582912  maximum resident set size
"""
GNU_TIME = """User time (seconds): 2.00
System time (seconds): 0.25
Elapsed (wall clock) time (h:mm:ss or m:ss): 1:00.50
Maximum resident set size (kbytes): 16384
"""


class MeasurementTests(unittest.TestCase):
    def test_darwin_clock_cpu_rss_and_completion_override(self):
        run = Run("loopback", "qbittorrent", 1, 1, 21 * MIB)
        run.record_time(MAC_TIME, completion_s=3)
        self.assertEqual((run.wall_s, run.process_wall_s), (3, 3.5))
        self.assertEqual((run.user_s, run.sys_s, run.cpu_s), (1.1, 0.4, 1.5))
        self.assertEqual(run.peak_rss_bytes, 12 * MIB)
        self.assertEqual(run.average_mib_s, 7)

    def test_gnu_time_units(self):
        run = Run("loopback", "nt", 1, 1, 121 * MIB)
        run.record_time(GNU_TIME)
        self.assertEqual((run.wall_s, run.cpu_s, run.peak_rss_mib), (60.5, 2.25, 16))
        self.assertEqual(run.average_mib_s, 2)

    def test_missing_timing_fields_and_invalid_completion_are_errors(self):
        run = Run("loopback", "nt", 1, 1, MIB)
        with self.assertRaisesRegex(ValueError, "missing or invalid"):
            run.record_time("3.50 real 1.10 user 0.40 sys")
        with self.assertRaisesRegex(ValueError, "completion time"):
            run.record_time(MAC_TIME, completion_s=float("nan"))

    def test_stats_use_verified_runs_and_group_by_scenario_and_client(self):
        runs = [
            Run("loopback", "nt", index, 1, 12 * MIB, status, verified, wall_s=wall)
            for index, (status, verified, wall) in enumerate([
                ("PASS", True, 2), ("PASS", True, 4), ("FAIL", False, 1), ("PASS", False, 1),
            ], 1)
        ]
        runs += [Run("ubuntu", "nt", 1, 1, 12 * MIB),
                 Run("loopback", "rqbit", 1, 2, 12 * MIB)]
        nt, rqbit, ubuntu = aggregate(runs)
        self.assertEqual((nt["verified"], nt["attempts"]), (2, 4))
        self.assertEqual((nt["wall_s_median"], nt["wall_s_min"], nt["wall_s_max"]), (3, 2, 4))
        self.assertEqual((nt["average_mib_s_min"], nt["average_mib_s_max"]), (3, 6))
        self.assertIsNone(ubuntu["wall_s_median"])
        self.assertEqual((rqbit["client"], rqbit["verified"]), ("rqbit", 0))

    def test_tables_and_csv_include_failures_and_synthetic_marker(self):
        run = Run("loopback", "nt", 1, 1, MIB, error="wrong SHA-256")
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            rendered = write_reports(directory, [run], synthetic=True)
            with (directory / "runs.csv").open(newline="", encoding="utf-8") as stream:
                row, = csv.DictReader(stream)
            with (directory / "summary.csv").open(newline="", encoding="utf-8") as stream:
                summary, = csv.DictReader(stream)
        self.assertEqual((row["status"], row["error"], row["synthetic"]),
                         ("FAIL", "wrong SHA-256", "True"))
        self.assertEqual((summary["verified"], summary["wall_s_median"]), ("0", ""))
        self.assertIn("synthetic data", rendered)
        self.assertIn("| 0 / 1 | — |", rendered)


class InputTests(unittest.TestCase):
    def test_public_flags_and_dry_run(self):
        with redirect_stdout(io.StringIO()), patch("sys.stderr", new_callable=io.StringIO):
            with self.assertRaises(SystemExit):
                compare.arguments(["--nt", "/nt", "--real-swarm"])
        self.assertTrue(compare.arguments(["--dry-run", "--real-swarm"]).real_swarm)

    def test_refuses_ci_sandbox_cloud_linux_and_virtual_macs_for_public_runs(self):
        for marker in ("CI", "CODEX_SANDBOX_NETWORK_DISABLED", "AWS_EXECUTION_ENV"):
            with self.subTest(marker=marker), self.assertRaisesRegex(RuntimeError, marker):
                guard_live("Darwin", True, {marker: ""})
        with self.assertRaisesRegex(RuntimeError, "local Mac"):
            guard_live("Linux", True, {})
        with patch("compare_inputs.subprocess.run") as probe:
            probe.return_value = argparse.Namespace(returncode=0, stdout="1\n")
            with self.assertRaisesRegex(RuntimeError, "virtual Mac"):
                guard_live("Darwin", True, {})

    def test_disk_message_names_required_space(self):
        with patch("compare_inputs.shutil.disk_usage") as usage:
            usage.return_value = argparse.Namespace(free=DISK_HEADROOM)
            with self.assertRaisesRegex(RuntimeError, "need .*have"):
                check_disk(Path("/fixture"), 1)

    def test_sha256_matches_exact_filename_and_rejects_duplicates(self):
        raw = "A" * 64 + " *desktop.iso\n" + "b" * 64 + "  desktop.iso.sig\n"
        self.assertEqual(ubuntu_sha256(raw, "desktop.iso"), "a" * 64)
        for bad in (raw + raw, raw.replace("*desktop.iso", "*desktop.iso.bak"), "invalid"):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "exactly one"):
                ubuntu_sha256(bad, "desktop.iso")


class DriverTests(unittest.TestCase):
    def test_loopback_and_public_nt_commands(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            torrent = directory / "fixture.torrent"
            clients = Clients(Path("/release/nt"), Path("/bin/rqbit"), directory / "allowlist")
            local = command_for("nt", torrent, directory, 50000, clients)
            public = command_for("nt", torrent, directory, None, clients)
            manifest = json.loads((directory / "manifest.json").read_text())
            rqbit = command_for("rqbit", torrent, directory, 50000, clients)
        self.assertEqual(local[1], "download-batch")
        self.assertIn(f"{HOST}:0", local)
        self.assertIn("--no-dht", local)
        self.assertEqual(manifest["torrents"][0]["peers"], [f"{HOST}:50000"])
        self.assertEqual(public[1], "download")
        self.assertNotIn("--no-trackers", public)
        self.assertIn("--disable-trackers", rqbit)
        self.assertIn("--peer-limit", rqbit)

    def test_qbittorrent_login_uses_server_cookie_name_and_drops_attributes(self):
        for body, name in ((b"Ok.", "SID"), (b"", "QBT_SID_50000")):
            with self.subTest(name=name), patch("compare_qbit.web_port", return_value=50000):
                with tempfile.TemporaryDirectory() as temporary:
                    qbit = QBittorrent(Path("/nox"), Path(temporary), 100, True, "Darwin")
                    profile, = Path(temporary).glob("*/config/qBittorrent.ini")
                    settings = profile.read_text()
                    self.assertIn("WebUI\\Address=127.0.0.1", settings)
                    self.assertNotIn(qbit.password, settings)
                    with patch.object(qbit, "request", return_value=(body, f"{name}=abc; Path=/")):
                        self.assertTrue(qbit.login(1))
                    self.assertEqual(qbit.cookie, f"{name}=abc")

    def test_qbittorrent_multipart_and_torrent_response_parsing(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            torrent = directory / "fixture.torrent"
            torrent.write_bytes(b"\x00synthetic\xff")
            payload, content_type = multipart_torrent(torrent, directory / "download")
        boundary = content_type.split("=")[1].encode()
        self.assertIn(b'name="torrents"; filename="fixture.torrent"', payload)
        self.assertIn(b"\x00synthetic\xff\r\n", payload)
        self.assertTrue(payload.endswith(b"--" + boundary + b"--\r\n"))
        self.assertTrue(torrent_added(b"Ok."))
        self.assertTrue(torrent_added(b'{"success_count":1,"pending_count":0,"failure_count":0}'))
        self.assertTrue(torrent_added(b'{"success_count":0,"pending_count":1,"failure_count":0}'))
        self.assertFalse(torrent_added(b'{"success_count":0,"pending_count":1,"failure_count":1}'))
        self.assertFalse(torrent_added(b"Fails."))
        self.assertIsNone(torrent_status([], "fixture"))
        entry = {"name": "fixture", "hash": "2" * 40, "state": "stalledUP"}
        self.assertEqual(torrent_status([entry], "fixture"), entry)
        with self.assertRaisesRegex(ValueError, "torrent identity"):
            torrent_status([entry], "different")
        with self.assertRaisesRegex(RuntimeError, "missingFiles"):
            torrent_status([dict(entry, state="missingFiles")], "fixture")


class OrchestrationTests(unittest.TestCase):
    def test_each_round_is_shuffle_of_available_clients(self):
        order = list(compare.trial_order(compare.CLIENTS, 3, 3248))
        self.assertEqual(order, list(compare.trial_order(compare.CLIENTS, 3, 3248)))
        for round_number in (1, 2, 3):
            clients = [name for group, _, name in order if group == round_number]
            self.assertCountEqual(clients, compare.CLIENTS)
        self.assertNotEqual([entry[2] for entry in order[:4]], [entry[2] for entry in order[4:8]])

    def test_verified_payload_cleanup_and_failed_row_without_real_clients(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            args = compare.arguments(["--nt", str(Path(__file__)), "--size-mib", "1",
                                      "--cooldown", "0", "--repetitions", "1"])
            clients = Clients(args.nt, Path("/rqbit"), directory / "allowlist")

            def inputs(_lt, path, size):
                fixture = make_fixture_files(path, {"payload.bin": size})
                return Input(path / "fixture.torrent", fixture)

            def measure(name, _clients, _qbit, input_, case, *_):
                if name != "rqbit":
                    shutil.copyfile(input_.fixture.seed_dir / "payload.bin",
                                    case / "download" / "payload.bin")
                return MAC_TIME, None

            runs, notes = [], []
            with (patch("compare.setup_clients", return_value=(object(), clients, None)),
                  patch("compare.libtorrent_version", return_value="2.1.3"),
                  patch("compare.check_disk"), patch("compare.prepare_loopback", side_effect=inputs),
                  patch("compare.measure_case", side_effect=measure),
                  redirect_stdout(io.StringIO())):
                compare.live_runs(directory, args, "Darwin", "loopback", runs, notes, {})
            self.assertCountEqual([(run.client, run.status, run.sha256_verified) for run in runs],
                                  [("nt", "PASS", True), ("libtorrent", "PASS", True),
                                   ("rqbit", "FAIL", False)])
            self.assertIn("Skipped qbittorrent", notes[0])
            self.assertFalse(list(directory.glob("round-*/*/download")))
            self.assertFalse((directory / "inputs" / "seed").exists())

    def test_timed_shim_and_timeout_with_local_processes(self):
        fake_timer = (
            "import pathlib, subprocess, sys\n"
            "output, *command = sys.argv[2:]\n"
            "status = subprocess.call(command)\n"
            f"pathlib.Path(output).write_text({MAC_TIME!r}, encoding='utf-8')\n"
            "sys.exit(status)\n"
        )
        with (tempfile.TemporaryDirectory() as temporary,
              patch("compare_clients.system_time_command",
                    return_value=[sys.executable, "-c", fake_timer])):
            directory = Path(temporary)
            completed = directory / "completed"
            completed.mkdir()
            command = [sys.executable, "-c", "print('dummy work complete')"]
            self.assertEqual(measure(command, "Darwin", completed, 5, None), (MAC_TIME, None))
            self.assertIn("dummy work complete", (completed / "client.log").read_text())

            timed_out = directory / "timed-out"
            timed_out.mkdir()
            command = [sys.executable, "-c", "import time; time.sleep(30)"]
            with self.assertRaisesRegex(compare.CaseError, "timeout"):
                measure(command, "Darwin", timed_out, 0.5, None)
            pid = int((timed_out / "pid").read_text())
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)
