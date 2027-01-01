#!/usr/bin/env python3
"""Verify that recovery uses exactly the operator's reviewed capture.

The capture tool establishes the evidence. This helper pins that evidence; the
controller separately checks live daemon identity, attempt identity, and absence.
"""

import argparse
import hashlib
import json
from pathlib import Path
import sys


def verified(capture_bytes, expected_sha256, request):
    if hashlib.sha256(capture_bytes).hexdigest() != expected_sha256:
        return False
    captured = json.loads(capture_bytes)
    if captured.get("kind") != "legacy-inline-add-barrier":
        return False
    proof = request.get("proof", {})
    receipt = request.get("receipt", {})
    return (
        proof.get("original_receipt") == captured
        and receipt.get("proof") == proof
        and receipt.get("destination") == captured.get("destination")
        and receipt.get("hash") in captured.get("absent_hashes", [])
        and proof.get("kind") in ("admission_barrier", "daemon_restart")
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--receipt", type=Path, required=True, action="append")
    parser.add_argument(
        "--sha256", required=True, action="append",
        help="Digest recorded after reviewing each capture, in the same order",
    )
    args = parser.parse_args()
    if len(args.receipt) != len(args.sha256):
        parser.error("each receipt requires its own SHA-256 digest")
    try:
        request = json.load(sys.stdin)
        approved = any(
            verified(path.read_bytes(), digest, request)
            for path, digest in zip(args.receipt, args.sha256)
        )
    except (OSError, ValueError, TypeError, AttributeError):
        approved = False
    print(json.dumps({"verified": approved}))


if __name__ == "__main__":
    main()
