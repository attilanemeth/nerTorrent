"""Instance-scoped add attempts and negative-reconciliation receipts.

The module deliberately contains no host configuration or credentials. Proof
verification is injected by the operator; structural checks alone never authorize
clearing an uncertain add.
"""
import copy
import hashlib
import json


SCHEMA = "ntd-negative-add-receipt-v1"
MAX_ADD_ATTEMPTS = 8


def validate_provider_identity(value):
    """Validate the production provider schema before canonicalization."""
    if not isinstance(value, dict):
        raise ValueError("instance provider must return a JSON object")
    if not isinstance(value.get("boot_id"), str) or not value["boot_id"]:
        raise ValueError("instance boot_id must be a nonempty string")
    if type(value.get("pid")) is not int or value["pid"] <= 0:
        raise ValueError("instance pid must be a positive integer")
    if type(value.get("start_ticks")) is not int or value["start_ticks"] < 0:
        raise ValueError("instance start_ticks must be a nonnegative integer")
    return value


def canonical_identity(value):
    """Return a stable identity string without accepting an empty epoch."""
    if isinstance(value, dict):
        value = validate_provider_identity(value)
        return json.dumps(
            {key: value[key] for key in ("boot_id", "pid", "start_ticks")},
            sort_keys=True, separators=(",", ":"),
        )
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            # Test doubles and old internal journals may use opaque epoch labels.
            return value
        if isinstance(parsed, dict):
            return canonical_identity(parsed)
        raise ValueError("canonical instance JSON must contain an object")
    raise ValueError("daemon instance identity requires boot_id, pid, and start_ticks")


def token_fingerprint(token):
    if not token:
        raise ValueError("a pre-negotiated session token is required")
    return hashlib.sha256(token.encode()).hexdigest()


def snapshot_row(rows, digest):
    for row in rows.values():
        if row.get("info_hash") == digest:
            return copy.deepcopy(row)
    return None


def begin_attempt(report, digest, instance, token, before_row):
    """Create durable issuing intent; the raw token is returned only in memory."""
    if report.get("current_add_attempt") is not None:
        raise RuntimeError("another add attempt is already issuing")
    instance = canonical_identity(instance)
    history = report.setdefault("add_attempt_history", [])
    count = 1 + sum(item.get("hash") == digest for item in history)
    if not history and digest in report.get("ambiguous_adds", {}):
        count += 1  # A legacy ambiguous entry already represents one attempt.
    if count > MAX_ADD_ATTEMPTS:
        raise RuntimeError(f"add attempt bound exhausted for {digest}")
    sequence = int(report.get("add_attempt_counter", 0)) + 1
    report["add_attempt_counter"] = sequence
    attempt = {
        "attempt_id": f"add-{sequence}-{digest}",
        "seq": sequence,
        "hash": digest,
        "instance": instance,
        "instance_before": instance,
        "instance_after": instance,
        "token_sha256": token_fingerprint(token),
        "state": "issuing",
        "pre_snapshot": copy.deepcopy(before_row),
    }
    report["current_add_attempt"] = copy.deepcopy(attempt)
    history.append(copy.deepcopy(attempt))
    return attempt, token


def finish_attempt(report, attempt, state, **details):
    """Record an outcome and clear current intent in the same journal write."""
    updated = copy.deepcopy(attempt)
    updated.update(details)
    updated["state"] = state
    current = report.get("current_add_attempt")
    if current and current.get("attempt_id") == attempt.get("attempt_id"):
        report["current_add_attempt"] = None
    history = report.setdefault("add_attempt_history", [])
    for index in range(len(history) - 1, -1, -1):
        if history[index].get("attempt_id") == attempt["attempt_id"]:
            history[index] = copy.deepcopy(updated)
            break
    else:
        history.append(copy.deepcopy(updated))
    return updated


def quarantine_attempt(report, attempt, reason, error=None):
    """Move issuing intent to ambiguous_adds without losing its identity."""
    uncertain = finish_attempt(report, attempt, "unknown", reason=reason)
    if error is not None:
        uncertain["error"] = str(error)
    report.setdefault("ambiguous_adds", {})[attempt["hash"]] = copy.deepcopy(uncertain)
    return uncertain


def recover_issuing_attempt(report):
    """Convert crash-interrupted issuing intent to durable uncertainty."""
    attempt = report.get("current_add_attempt")
    if not attempt:
        return None
    return quarantine_attempt(
        report, attempt, "controller restarted before the add outcome was recorded"
    )


def _same_snapshot(left, right):
    return copy.deepcopy(left) == copy.deepcopy(right)


def _attempt_seq(report, digest):
    sequences = [
        int(item.get("seq", 0))
        for item in report.get("add_attempt_history", [])
        if item.get("hash") == digest
    ]
    if digest in report.get("ambiguous_adds", {}):
        sequences.append(int(report["ambiguous_adds"][digest].get("seq", 0)))
    return max(sequences, default=0)


def evaluate_receipt(report, receipt, attempt, current_instance, current_row, verifier):
    """Return (approved, reason) for one explicit negative-evidence receipt.

    Every identity and snapshot check is mandatory. `verifier` validates the
    external process/barrier proof and must not be replaced by a timestamp or a
    token-rotation check alone.
    """
    digest = attempt.get("hash")
    try:
        if receipt.get("schema") != SCHEMA:
            return False, "unsupported receipt schema"
        if receipt_identifier(receipt) in report.get("consumed_receipt_ids", []):
            return False, "receipt was already consumed"
        if receipt.get("destination") != report.get("destination"):
            return False, "receipt destination differs"
        if receipt.get("hash") != digest:
            return False, "receipt hash differs"
        if receipt.get("attempt_id") != attempt.get("attempt_id"):
            return False, "receipt is for a different attempt"
        if int(receipt.get("attempt_seq", -1)) != int(attempt.get("seq", -1)):
            return False, "receipt attempt sequence differs"
        if int(attempt.get("seq", 0)) != _attempt_seq(report, digest):
            return False, "a newer attempt supersedes this receipt"
        current_instance = canonical_identity(current_instance)
        attempt_instance = canonical_identity(attempt.get("instance"))
        if receipt.get("attempt_instance") != attempt_instance:
            return False, "receipt instance differs from the attempt"
        if receipt.get("token_sha256") != attempt.get("token_sha256"):
            return False, "receipt token fingerprint differs"
        if not _same_snapshot(receipt.get("before"), attempt.get("pre_snapshot")):
            return False, "receipt pre-snapshot differs from the attempt"
        after = receipt.get("after")
        if not isinstance(after, dict) or after.get("present") is not False:
            return False, "negative receipt requires proven absence"
        if current_row is not None or after.get("row") is not None:
            return False, "current snapshot is not absent"
        proof = receipt.get("proof")
        if not isinstance(proof, dict):
            return False, "receipt proof is missing"
        kind = proof.get("kind")
        evidence_instance = canonical_identity(receipt.get("evidence_instance"))
        if kind == "daemon_restart":
            if evidence_instance != current_instance:
                return False, "restart evidence is not for the current instance"
            if evidence_instance == attempt_instance:
                return False, "token or instance did not change"
            if proof.get("retired_instance") != attempt_instance:
                return False, "retired instance differs from the attempt"
            if proof.get("replacement_instance") != evidence_instance:
                return False, "replacement instance differs from current evidence"
            if proof.get("old_process_dead") is not True:
                return False, "old daemon process retirement is unproven"
        elif kind == "admission_barrier":
            if evidence_instance != current_instance or evidence_instance != attempt_instance:
                return False, "barrier evidence crossed daemon instances"
            if proof.get("attempt_id") != attempt.get("attempt_id"):
                return False, "barrier is not bound to this attempt"
            if proof.get("token_sha256") != attempt.get("token_sha256"):
                return False, "barrier token fingerprint differs"
            outcome = proof.get("outcome")
            if outcome == "not_received" and proof.get("original_process_dead") is not True:
                return False, "original process can still commit"
            if outcome not in ("rejected_before_commit", "not_received"):
                return False, "barrier did not prove a negative outcome"
            if not isinstance(proof.get("barrier_seq"), int) or proof["barrier_seq"] <= 0:
                return False, "barrier sequence is missing"
        else:
            return False, "unknown proof kind"
        if verifier is None or not verifier(proof, receipt):
            return False, "external proof verification failed"
        return True, "confirmed absent"
    except (TypeError, ValueError, KeyError) as error:
        return False, f"invalid receipt: {error}"


def receipt_identifier(receipt):
    if receipt.get("receipt_id"):
        return receipt["receipt_id"]
    encoded = json.dumps(receipt, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode()).hexdigest()


def adapt_legacy_barrier_receipt(report, receipt, digest, current_instance, current_row):
    """Adapt the coordinator's capture shape without relaxing its evidence checks."""
    if receipt.get("version") != 1 or receipt.get("kind") != "legacy-inline-add-barrier":
        raise ValueError("unsupported legacy barrier receipt")
    if receipt.get("destination") != report.get("destination"):
        raise ValueError("legacy barrier destination differs")
    current_instance = canonical_identity(current_instance)
    if canonical_identity(receipt.get("instance")) != current_instance:
        raise ValueError("legacy barrier instance is stale")
    attempts = receipt.get("attempts")
    if not isinstance(attempts, dict) or digest not in attempts:
        raise ValueError("legacy barrier attempts are missing")
    ambiguous = report.get("ambiguous_adds", {})
    for key, recorded in attempts.items():
        if key not in ambiguous or ambiguous[key] != recorded:
            raise ValueError("legacy barrier does not match current attempt journals")
    absent = receipt.get("absent_hashes")
    if not isinstance(absent, list) or digest not in absent or current_row is not None:
        raise ValueError("legacy barrier target is not freshly absent")
    barrier = receipt.get("barrier")
    if not isinstance(barrier, dict) or not isinstance(barrier.get("id"), int):
        raise ValueError("legacy barrier ID is missing")
    if barrier.get("outcome") != "torrent-duplicate":
        raise ValueError("legacy control did not return torrent-duplicate")
    if barrier.get("hash") in absent:
        raise ValueError("duplicate control cannot also be an absent target")
    if "original_instance" not in receipt:
        raise ValueError("legacy receipt requires original_instance")
    original_instance = canonical_identity(receipt["original_instance"])
    internal = {
        "schema": SCHEMA,
        "legacy": True,
        "receipt_id": receipt_identifier(receipt),
        "destination": receipt["destination"],
        "hash": digest,
        "attempt_id": f"legacy-{digest}",
        "attempt_instance": original_instance,
        "evidence_instance": receipt["instance"],
        "token_sha256": None,
        "before": {"present": False, "row": None, "journal_record": attempts[digest]},
        "after": {"present": False, "row": None},
        "proof": {
            "kind": "admission_barrier",
            "attempt_id": f"legacy-{digest}",
            "outcome": "rejected_before_commit",
            "barrier_seq": barrier["id"],
            "before_verified": True,
            "original_receipt": copy.deepcopy(receipt),
        },
    }
    if original_instance != current_instance:
        internal["proof"].update({
            "kind": "daemon_restart",
            "retired_instance": original_instance,
            "replacement_instance": current_instance,
            "old_process_dead": receipt.get("old_process_dead"),
            "attempt_predates_replacement": receipt.get("attempt_predates_replacement"),
        })
    if "verified" in receipt:
        internal["proof"]["verified"] = receipt["verified"]
    return internal


def normalize_legacy_attempt(report, digest, receipt):
    """Wrap a pre-identity journal entry without inventing a token or epoch."""
    previous = copy.deepcopy(report.get("ambiguous_adds", {}).get(digest, {}))
    return {
        "attempt_id": f"legacy-{digest}",
        "seq": 0,
        "hash": digest,
        "instance": receipt.get("attempt_instance"),
        "token_sha256": None,
        "pre_snapshot": copy.deepcopy(receipt.get("before")),
        "state": "unknown",
        "legacy": True,
        "previous": previous,
    }


def evaluate_legacy_receipt(report, receipt, attempt, current_instance, current_row, verifier):
    """Validate the stronger evidence required for pre-identity attempts."""
    digest = attempt["hash"]
    try:
        if receipt.get("schema") != SCHEMA or receipt.get("legacy") is not True:
            return False, "legacy receipt marker is required"
        if receipt_identifier(receipt) in report.get("consumed_receipt_ids", []):
            return False, "receipt was already consumed"
        if receipt.get("destination") != report.get("destination"):
            return False, "receipt destination differs"
        if receipt.get("hash") != digest or receipt.get("attempt_id") != attempt["attempt_id"]:
            return False, "legacy receipt identity differs"
        if _attempt_seq(report, digest) != 0:
            return False, "a newer identified attempt supersedes legacy evidence"
        if receipt.get("token_sha256") is not None:
            return False, "legacy attempt cannot be bound to a new token"
        current_instance = canonical_identity(current_instance)
        attempt_instance = canonical_identity(attempt.get("instance"))
        if receipt.get("attempt_instance") != attempt_instance:
            return False, "legacy process identity differs"
        after = receipt.get("after")
        if not isinstance(after, dict) or after.get("present") is not False:
            return False, "negative receipt requires proven absence"
        if current_row is not None or after.get("row") is not None:
            return False, "current snapshot is not absent"
        if not isinstance(receipt.get("before"), dict):
            return False, "legacy pre-snapshot is missing"
        proof = receipt.get("proof")
        if not isinstance(proof, dict) or proof.get("before_verified") is not True:
            return False, "legacy pre-snapshot is unverified"
        kind = proof.get("kind")
        evidence_instance = canonical_identity(receipt.get("evidence_instance"))
        if evidence_instance != current_instance:
            return False, "legacy evidence is not for the current instance"
        if kind == "daemon_restart":
            if attempt_instance == current_instance:
                return False, "legacy attempt and current process are identical"
            if proof.get("old_process_dead") is not True:
                return False, "old process retirement is unproven"
            if proof.get("replacement_instance") != current_instance:
                return False, "replacement process identity differs"
            if proof.get("retired_instance") != attempt_instance:
                return False, "known old start identity differs"
            if proof.get("attempt_predates_replacement") is not True:
                return False, "old start ordering is unproven"
        elif kind == "admission_barrier":
            if attempt_instance != current_instance:
                return False, "barrier crossed process instances"
            if proof.get("attempt_id") != attempt["attempt_id"]:
                return False, "barrier is not bound to the legacy attempt"
            outcome = proof.get("outcome")
            if outcome == "not_received" and proof.get("original_process_dead") is not True:
                return False, "original process can still commit"
            if outcome not in ("rejected_before_commit", "not_received"):
                return False, "barrier did not prove a negative outcome"
            if not isinstance(proof.get("barrier_seq"), int) or proof["barrier_seq"] <= 0:
                return False, "barrier sequence is missing"
        else:
            return False, "unknown legacy proof kind"
        if verifier is None or not verifier(proof, receipt):
            return False, "external legacy proof verification failed"
        return True, "confirmed legacy absence"
    except (TypeError, ValueError, KeyError) as error:
        return False, f"invalid legacy receipt: {error}"


def mark_confirmed_absent(report, attempt, receipt):
    """Atomically clear ambiguity and create durable requeue intent."""
    digest = attempt["hash"]
    cleared = finish_attempt(report, attempt, "confirmed_absent", receipt=receipt)
    report.setdefault("ambiguous_adds", {}).pop(digest, None)
    requeued = report.setdefault("requeued_adds", [])
    if digest not in requeued:
        requeued.append(digest)
    report.setdefault("recovery_receipts", []).append(copy.deepcopy(receipt))
    consumed = report.setdefault("consumed_receipt_ids", [])
    identifier = receipt_identifier(receipt)
    if identifier not in consumed:
        consumed.append(identifier)
    return cleared
