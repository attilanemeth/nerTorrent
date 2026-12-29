import errno
import json
from pathlib import Path
import runpy
import tempfile
import unittest
from unittest.mock import patch


BASE = Path(__file__).resolve().parent
atomic_json = runpy.run_path(str(BASE / "migrate-transmission.py"))["atomic_json"]


class AtomicJournalTests(unittest.TestCase):
    def test_failed_write_preserves_committed_journal_and_allows_retry(self):
        with tempfile.TemporaryDirectory(dir=BASE) as directory:
            path = Path(directory) / "journal.json"
            atomic_json(path, {"committed": 1})
            previous = path.read_bytes()

            def no_space(data, stream, **kwargs):
                stream.write('{"interrupted":')
                raise OSError(errno.ENOSPC, "injected full filesystem")

            with patch.dict(atomic_json.__globals__, json=type(
                "JsonWriter", (), {"dump": staticmethod(no_space)}
            )):
                with self.assertRaises(OSError) as error:
                    atomic_json(path, {"committed": 2})
            self.assertEqual(error.exception.errno, errno.ENOSPC)
            self.assertEqual(path.read_bytes(), previous)
            self.assertEqual(list(path.parent.glob("*.tmp")), [])
            atomic_json(path, {"committed": 3})
            self.assertEqual(json.loads(path.read_text()), {"committed": 3})
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_abandoned_staging_file_is_preserved(self):
        with tempfile.TemporaryDirectory(dir=BASE) as directory:
            path = Path(directory) / "journal.json"
            abandoned = path.with_suffix(".json.tmp")
            abandoned.write_text("incomplete evidence")
            atomic_json(path, {"valid": True})
            self.assertEqual(abandoned.read_text(), "incomplete evidence")
            self.assertEqual(json.loads(path.read_text()), {"valid": True})


if __name__ == "__main__":
    unittest.main()
