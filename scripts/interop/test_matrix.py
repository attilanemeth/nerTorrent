"""Exercise the full matrix planner and reporting without sockets or clients."""

from itertools import product
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from fixtures import Fixture, MIB, PIECE_SIZE
from interop import CaseError, Clients
from matrix import (
    Cell, MatrixPeers, Result, execute_cell, fixture_sizes, generate_matrix, summarize,
    unsupported_reason,
)


class MatrixTests(unittest.TestCase):
    def test_full_cartesian_product_with_unique_case_directories(self):
        cells = generate_matrix()
        expected = set(product(("single", "multi"), ("v1", "hybrid", "v2"), ("tcp", "utp"),
                               ("libtorrent", "rqbit"), (True, False)))
        actual = {(c.layout, c.version, c.transport, c.client, c.nt_seeds) for c in cells}
        self.assertEqual(actual, expected)
        self.assertEqual(len(cells), 48)
        self.assertEqual(len({c.path for c in cells}), 48)
        self.assertEqual({c.peers for c in cells}, {
            ("nt", "libtorrent"), ("libtorrent", "nt"), ("nt", "rqbit"), ("rqbit", "nt"),
        })

    def test_payload_scale_odd_tail_and_empty_file(self):
        for size in (1, 4):
            with self.subTest(size=size):
                single = fixture_sizes("single", "v1", size)
                self.assertEqual(single, {"single.bin": size * MIB + 103})
                for version in ("v1", "hybrid", "v2"):
                    multi = fixture_sizes("multi", version, size)
                    self.assertEqual(sum(multi.values()), size * MIB + 123)
                    self.assertEqual(multi["multi/nested/03-payload.bin"] % PIECE_SIZE, 103)
                    self.assertEqual(0 in multi.values(), version != "v2")

    def test_rqbit_capabilities_are_specific_to_transport_and_role(self):
        for nt_seeds in (True, False):
            self.assertIn("requires v1", unsupported_reason(Cell("single", "v2", "tcp", "rqbit",
                                                              nt_seeds), set()))
            self.assertIsNone(unsupported_reason(Cell("single", "v2", "utp", "libtorrent",
                                                      nt_seeds), set()))
        listener = {"--experimental-enable-utp-listen", "--disable-tcp-listen"}
        seed = Cell("multi", "hybrid", "utp", "rqbit", False)
        leech = Cell("multi", "hybrid", "utp", "rqbit", True)
        self.assertIsNone(unsupported_reason(seed, listener))
        self.assertIn("--disable-tcp-connect", unsupported_reason(leech, listener))
        self.assertIsNone(unsupported_reason(leech, listener | {"--disable-tcp-connect"}))

    def test_commands_force_transport_and_loopback(self):
        clients = Clients(Path("nt"), Path("rqbit"), Path("/allowlist.txt"))
        for transport in ("tcp", "utp"):
            cell = Cell("multi", "hybrid", transport, "rqbit", True)
            peers = MatrixPeers(clients, cell)
            nt, _ = peers.command("nt", Path("input.torrent"), Path("output"), 1234)
            self.assertEqual(nt[nt.index("--listen") + 1], "127.0.0.1:0")
            self.assertEqual(nt[nt.index("--peer") + 1], "127.0.0.1:1234")
            self.assertEqual(nt[nt.index("--utp") + 1], "prefer" if transport == "utp" else "disabled")
            self.assertEqual(nt[nt.index("--encryption") + 1], "disabled")
            for port in (None, 1234):
                rqbit, _ = peers.command("rqbit", Path("input.torrent"), Path("output"), port)
                self.assertEqual("--experimental-enable-utp-listen" in rqbit, transport == "utp")
                self.assertEqual("--disable-tcp-listen" in rqbit, port is not None or transport == "utp")
                self.assertEqual("--disable-tcp-connect" in rqbit, port is not None and transport == "utp")

    def test_nt_seeder_uses_the_advertised_port_for_each_transport(self):
        process = Mock()
        process.poll.return_value = None
        with TemporaryDirectory() as temp:
            log = Path(temp) / "nt-seed.log"
            log.write_bytes(b"listening on 127.0.0.1:1234\nUDP listening on 127.0.0.1:5678\n"
                            b"\rchecking 0.0%\rseeding 100.0%")
            for transport, port in (("tcp", 1234), ("utp", 5678)):
                peers = MatrixPeers(None, Cell("single", "v1", transport, "libtorrent", True))
                with patch("matrix.remaining_time", return_value=1):
                    self.assertEqual(peers.wait_for_seed(process, "nt", log, 0), port)


class ResultsTests(unittest.TestCase):
    def test_aggregate_and_render_all_statuses(self):
        cell = generate_matrix()[0]
        results = [Result(cell, "PASS", 1.23, "verified"),
                   Result(cell, "UNSUPPORTED", 0, "unavailable")]
        report, exit_code = summarize(results)
        self.assertEqual(exit_code, 0)
        self.assertIn("| PASS | 1.23 | verified |", report)
        self.assertIn("| UNSUPPORTED | 0.00 | unavailable |", report)
        report, exit_code = summarize([*results, Result(cell, "FAIL", 20, "seed | timed\nout")])
        self.assertEqual(exit_code, 1)
        self.assertIn(r"| FAIL | 20.00 | seed \| timed out |", report)

    def test_transfer_failure_is_not_unsupported_and_results_are_logged(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            cell = Cell("single", "v1", "tcp", "rqbit", True)
            prepared = (Fixture(root, {}), root / "v1.torrent")
            with patch("matrix.run_case", side_effect=CaseError("timeout")) as run:
                result = execute_cell(root, cell, None, set(), 20, prepared, None)
                unsupported = Cell("single", "v2", "tcp", "rqbit", True)
                skip = execute_cell(root, unsupported, None, set(), 20, prepared, None)
            run.assert_called_once()
            for result, expected in ((result, "FAIL"), (skip, "UNSUPPORTED")):
                self.assertEqual(result.status, expected)
                log = root / "cases" / result.cell.path / "result.log"
                self.assertIn(expected, log.read_text(encoding="utf-8"))

    def test_dry_run_needs_no_clients_and_refuses_ci(self):
        env = {k: v for k, v in os.environ.items() if k not in ("CI", "GITHUB_ACTIONS")}
        command = [sys.executable, "-B", Path(__file__).with_name("matrix.py"), "--dry-run",
                   "--nt", "/missing/nt", "--size-mib", "2"]
        result = subprocess.run(command, env=env, capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(result.stdout.splitlines()), 50)
        self.assertIn("2097255", result.stdout)
        for flag in ("CI", "GITHUB_ACTIONS"):
            result = subprocess.run(command, env={**env, flag: "true"}, capture_output=True,
                                    text=True, timeout=10)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("disabled in CI", result.stderr)


if __name__ == "__main__":
    unittest.main()
