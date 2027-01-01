#!/usr/bin/env python3
"""Check process identity parsing without requiring systemd or a daemon."""

from pathlib import Path
import runpy
import tempfile
import unittest


identity = runpy.run_path(str(Path(__file__).with_name("daemon-instance.py")))[
    "process_identity"
]


class ProcessIdentityTests(unittest.TestCase):
    def test_comm_parentheses_do_not_change_start_time_position(self):
        with tempfile.TemporaryDirectory() as directory:
            proc = Path(directory)
            (proc / "42").mkdir()
            (proc / "sys/kernel/random").mkdir(parents=True)
            (proc / "sys/kernel/random/boot_id").write_text("boot-one\n")
            fields = ["S"] + ["0"] * 18 + ["123456"] + ["0"] * 8
            stat = proc / "42/stat"
            stat.write_text("42 (ntd (worker)) " + " ".join(fields))
            first = identity(42, proc)
            self.assertEqual(
                first, {"boot_id": "boot-one", "pid": 42, "start_ticks": 123456}
            )
            fields[19] = "654321"
            stat.write_text("42 (ntd (worker)) " + " ".join(fields))
            self.assertNotEqual(first, identity(42, proc))

    def test_exited_process_cannot_authorize_reconciliation(self):
        with tempfile.TemporaryDirectory() as directory:
            proc = Path(directory)
            (proc / "42").mkdir()
            (proc / "42/stat").write_text(
                "42 (ntd) " + " ".join(["Z"] + ["0"] * 18 + ["123456"])
            )
            with self.assertRaisesRegex(RuntimeError, "exited"):
                identity(42, proc)


if __name__ == "__main__":
    unittest.main()
