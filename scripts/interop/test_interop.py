"""Regression tests for the interoperability harness without foreign clients."""

from contextlib import suppress
import hashlib
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
from textwrap import dedent
import unittest
from unittest.mock import patch

from fixtures import Fixture, Payload
from interop import expand_creator, run_matrix


class SignalTests(unittest.TestCase):
    @unittest.skipUnless(hasattr(signal, "SIGHUP"), "requires POSIX signals")
    def test_hangup_stops_detached_seeder(self):
        with TemporaryDirectory() as work_dir:
            script = dedent("""\
                import os
                from pathlib import Path
                import signal
                import sys

                import interop

                def transfer():
                    command = [sys.executable, "-c", "import time; time.sleep(30)"]
                    with interop.child(command, Path(sys.argv[1]), os.environ.copy()) as seed:
                        print(seed.pid, flush=True)
                        os.kill(os.getpid(), signal.SIGHUP)

                interop.main = transfer
                sys.exit(interop.cli())
                """)
            result = subprocess.run(
                [sys.executable, "-B", "-c", script, str(Path(work_dir) / "seed.log")],
                cwd=Path(__file__).resolve().parent,
                capture_output=True, text=True, timeout=10, check=False,
            )
        self.assertTrue(result.stdout.strip(), result.stderr)
        seed_pid = int(result.stdout)
        try:
            os.kill(seed_pid, 0)
        except ProcessLookupError:
            pass
        else:
            # Clean up the test seeder even if the harness regresses.
            with suppress(ProcessLookupError):
                os.kill(seed_pid, signal.SIGKILL)
            self.fail(f"Detached seeder survived SIGHUP (harness exited {result.returncode})")
        self.assertEqual(result.returncode, 128 + signal.SIGHUP, result.stderr)


class CreatedMatrixTests(unittest.TestCase):
    def test_creator_expands_placeholders_within_arguments(self):
        source = Path("/fixtures with spaces/it's {output};.bin")
        output = Path("/results with spaces/created.torrent")
        template = '"tools/my creator" create {source} -o "{output}" --{version} --piece-size={piece_size}'
        for version in ("v1", "v2", "hybrid"):
            with self.subTest(version=version):
                self.assertEqual(expand_creator(template, source, output, version, 262144), [
                    "tools/my creator", "create", str(source), "-o", str(output), f"--{version}",
                    "--piece-size=262144",
                ])

    def test_creator_reports_invalid_templates(self):
        for template in (" ", "nt {unknown}", "nt '{source}"):
            with self.subTest(template=template), self.assertRaisesRegex(ValueError, "--creator"):
                expand_creator(template, Path("source"), Path("output"), "v1", 262144)

    def test_created_v1_and_hybrid_run_both_foreign_leechers(self):
        with TemporaryDirectory() as work_dir:
            root = Path(work_dir)
            fixtures = [
                (layout, Fixture(root / layout, {}), root / layout / f"{version}.torrent")
                for layout in ("single", "multi")
                for version in ("v1", "hybrid")
            ]
            with patch("interop.run_case") as run_case, patch("builtins.print"):
                self.assertEqual(run_matrix(None, root, fixtures, 90, created=True), 0)

            cases = [
                (torrent.parent.name, torrent.stem, seeder, leecher)
                for _, _, _, torrent, seeder, leecher, _ in
                (call.args for call in run_case.call_args_list)
            ]
            self.assertCountEqual(cases, [
                (layout, version, "nt", leecher)
                for layout in ("single", "multi")
                for version in ("v1", "hybrid")
                for leecher in ("libtorrent", "rqbit")
            ])


class VerificationTests(unittest.TestCase):
    def setUp(self):
        temp_dir = TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        work_dir = Path(temp_dir.name)
        self.download = work_dir / "download"
        files = {}
        for relative, data in {
            "multi/01-prefix.bin": b"prefix",
            "multi/nested/02-middle.bin": b"middle",
            "multi/nested/03-payload.bin": b"payload",
        }.items():
            path = self.download / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
            files[relative] = Payload(len(data), hashlib.sha256(data).hexdigest())
        self.fixture = Fixture(work_dir / "seed", files)

    def test_exact_layout_passes(self):
        self.fixture.verify(self.download)

    def test_unexpected_duplicate_fails_before_hashing(self):
        original = self.download / "multi/nested/03-payload.bin"
        original.with_name("duplicate.bin").write_bytes(original.read_bytes())

        with patch("fixtures.hashlib.sha256", wraps=hashlib.sha256) as sha256:
            with self.assertRaisesRegex(ValueError, r"multi/nested/duplicate\.bin: unexpected file"):
                self.fixture.verify(self.download)
            sha256.assert_not_called()

    def test_missing_file_fails_before_hashing(self):
        (self.download / "multi/nested/02-middle.bin").unlink()

        with patch("fixtures.hashlib.sha256", wraps=hashlib.sha256) as sha256:
            with self.assertRaisesRegex(ValueError, r"multi/nested/02-middle\.bin: missing file"):
                self.fixture.verify(self.download)
            sha256.assert_not_called()

    @unittest.skipUnless(os.name == "posix", "requires POSIX symlinks")
    def test_symlink_at_expected_path_fails(self):
        path = self.download / "multi/01-prefix.bin"
        target = self.download.parent / "prefix.bin"
        path.rename(target)
        path.symlink_to(target)

        with self.assertRaisesRegex(ValueError, r"multi/01-prefix\.bin: expected a regular file"):
            self.fixture.verify(self.download)

    def test_exact_layout_with_corruption_fails(self):
        (self.download / "multi/nested/03-payload.bin").write_bytes(b"corrupt")

        with self.assertRaisesRegex(ValueError, r"multi/nested/03-payload\.bin: SHA-256 mismatch"):
            self.fixture.verify(self.download)
