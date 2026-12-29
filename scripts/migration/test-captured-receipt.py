#!/usr/bin/env python3
"""Ensure a pinned capture cannot authorize unrelated recovery evidence."""

import copy
import hashlib
import json
from pathlib import Path
import runpy
import unittest


verified = runpy.run_path(
    str(Path(__file__).with_name("verify-captured-receipt.py"))
)["verified"]


class CapturedReceiptTests(unittest.TestCase):
    def setUp(self):
        self.capture = {
            "kind": "legacy-inline-add-barrier",
            "destination": "http://fixture/transmission/rpc",
            "absent_hashes": ["target"],
            "attempts": {"target": {"error": "timeout"}},
        }
        self.raw = json.dumps(self.capture).encode()
        self.digest = hashlib.sha256(self.raw).hexdigest()
        proof = {"kind": "admission_barrier", "original_receipt": self.capture}
        self.request = {
            "proof": proof,
            "receipt": {
                "hash": "target",
                "destination": self.capture["destination"],
                "proof": proof,
            },
        }

    def test_exact_pinned_capture_matches(self):
        self.assertTrue(verified(self.raw, self.digest, self.request))

    def test_changed_capture_or_attempt_does_not_match(self):
        self.assertFalse(verified(self.raw + b"\n", self.digest, self.request))
        request = copy.deepcopy(self.request)
        request["proof"]["original_receipt"]["attempts"]["target"]["error"] = "new timeout"
        self.assertFalse(verified(self.raw, self.digest, request))

    def test_other_hash_or_destination_is_rejected(self):
        for key, value in (("hash", "another-target"), ("destination", "http://other")):
            request = copy.deepcopy(self.request)
            request["receipt"][key] = value
            self.assertFalse(verified(self.raw, self.digest, request))


if __name__ == "__main__":
    unittest.main()
