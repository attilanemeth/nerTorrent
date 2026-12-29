"""Shared authenticated API and durable journal helpers for the migration workers."""
import base64
import concurrent.futures
import datetime
import json
import os
from pathlib import Path
import runpy
import subprocess
import time
import urllib.request

SCRIPT_DIR = Path(__file__).resolve().parent
BASE = Path(os.environ.get("NTD_MIGRATION_DIR", SCRIPT_DIR))
config = runpy.run_path(str(SCRIPT_DIR / "migration_config.py"))
URL = config["URL"]
ARCHIVE = config["ARCHIVE"]
PLAN = config["PLAN"]
EXTRA_PLAN = config["EXTRA_PLAN"]
REPORT = config["REPORT"]
COMPAT_MOUNT = config["COMPAT_MOUNT"]
identity_schema = runpy.run_path(str(SCRIPT_DIR / "migration_recovery.py"))
library = runpy.run_path(str(SCRIPT_DIR / "migrate-transmission.py"))
atomic_json = library["atomic_json"]
rpc = library["RPC"](URL + "/transmission/rpc")


def _command(name, payload=None):
    """Run an operator-supplied JSON argv command without a shell or log output."""
    raw = os.environ.get(name)
    if not raw:
        return None
    try:
        argv = json.loads(raw)
        if (not isinstance(argv, list) or not argv
                or any(not isinstance(item, str) for item in argv)):
            raise ValueError("command must be a JSON string array")
        completed = subprocess.run(
            argv,
            input=None if payload is None else json.dumps(payload),
            text=True,
            capture_output=True,
            timeout=30,
            check=False,
        )
        if completed.returncode != 0:
            raise RuntimeError(f"{name} failed")
        return json.loads(completed.stdout)
    except (ValueError, TypeError, subprocess.SubprocessError, json.JSONDecodeError) as error:
        raise RuntimeError(f"{name} returned invalid evidence") from error


def instance_identity():
    """Return fresh validated boot_id/pid/start_ticks evidence, if configured."""
    payload = _command("NTD_MIGRATION_INSTANCE_COMMAND")
    if payload is None:
        return None
    return identity_schema["validate_provider_identity"](payload)


def proof_verifier(proof, receipt):
    """Ask the operator's proof helper to validate a recovery receipt."""
    result = _command(
        "NTD_MIGRATION_PROOF_COMMAND", {"proof": proof, "receipt": receipt}
    )
    return isinstance(result, dict) and result.get("verified") is True


def emit(event, **details):
    print(json.dumps({"time": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                      "event": event, **details}), flush=True)


def snapshot():
    headers = {
        "Content-Type": "application/json", "X-NT-Request": "1",
        "Authorization": "Basic " + base64.b64encode(os.environ["MIGRATION_AUTH"].encode()).decode(),
    }
    request = urllib.request.Request(URL + "/api/v1/cmd/get_snapshot", data=b"{}", headers=headers)
    with urllib.request.urlopen(request, timeout=120) as response:
        result = json.load(response)
    return {int(key): value["row"] for key, value in result["snapshot"]["torrents"].items()}


# RPC replies can remain stuck after the daemon check was observed live. Oversubscribe
# workers so those replies cannot starve the controller's four-check admission target.
# This is an RPC worker bound, not a verification concurrency cap.
VERIFY_RPC_WORKERS = 16
_verify_executor = concurrent.futures.ThreadPoolExecutor(
    max_workers=VERIFY_RPC_WORKERS, thread_name_prefix="migration-verify"
)


def shutdown_verify_executor():
    """Cancel queued requests and join running RPCs up to their client timeout."""
    _verify_executor.shutdown(wait=True, cancel_futures=True)


class VerificationBatch:
    """Dispatch bounded asynchronous checks and reconcile them on the caller thread.

    Workers only execute RPC calls with independent mutable session clients. The
    caller retains snapshot validation, adoption, result delivery, and journaling.
    Pending request intent occupies an admission slot until a reply or fresh live
    snapshot resolves it. With `confirm_idle=False`, adoption is live-only and an
    idle ID remains unconfirmed for controller quarantine. Missing verification
    fields mean idle on older snapshots.
    """

    def __init__(self, ids, timeout=14400, *, adopt=False, confirm_idle=True):
        self.ids = tuple(dict.fromkeys(ids or ()))
        self.pending = set(self.ids)
        self.results = {}
        self._unreported = {}
        self._before = {}
        self._requests = {}
        self._outcomes = {}
        self._uncertain = {}
        self._requesting = set()
        self._confirmed = set()
        self._observed_live = set()
        now = time.monotonic()
        self._deadline = now + timeout
        self._next_report = now + 120
        if not self.ids:
            return

        before = snapshot()
        for torrent_id in self.ids:
            row = self._row(before, torrent_id)
            if row["state"] not in ("paused", "error"):
                raise RuntimeError(f'torrent {torrent_id} must be paused before verification')
            self._phase(row, torrent_id)
            self._before[torrent_id] = dict(row)

        for torrent_id in self.ids:
            row = self._before[torrent_id]
            live = self._live(row)
            if live:
                self._confirmed.add(torrent_id)
                self._observed_live.add(torrent_id)
                continue
            if adopt:
                if confirm_idle:
                    self._confirmed.add(torrent_id)
                else:
                    # Live-only recovery must not turn an idle snapshot into proof.
                    # The controller retains this intent as quarantined and issues no RPC.
                    self._requesting.add(torrent_id)
                continue
            # RPC negotiates and mutates its session header on this client. Never
            # share that state with the controller, add worker, or another request.
            client = library["RPC"](rpc.url)
            client.timeout = rpc.timeout
            guard = globals().get("submit_guard")
            if guard is not None:
                guard()
            future = _verify_executor.submit(
                client.call, "torrent-verify", {"ids": [torrent_id]}
            )
            self._requests[torrent_id] = future
            self._requesting.add(torrent_id)
        emit("verify_adopted" if adopt else "verify_requested", ids=list(self.ids))

    @property
    def done(self):
        return not self.pending

    @property
    def requesting(self):
        """IDs whose request intent is not yet acknowledged or adopted."""
        return set(self._requesting)

    @property
    def confirmed(self):
        """IDs with an accepted reply, live evidence, or explicit idle confirmation."""
        return set(self._confirmed)

    @property
    def uncertain(self):
        """Transport outcomes that require durable quarantine, keyed by torrent ID."""
        return dict(self._uncertain)

    @staticmethod
    def _row(rows, torrent_id):
        if torrent_id not in rows:
            raise RuntimeError(f'torrent disappeared during verification: {torrent_id}')
        return rows[torrent_id]

    @staticmethod
    def _phase(row, torrent_id):
        phase = row.get("verification", "idle")
        if phase not in ("idle", "queued", "checking"):
            raise RuntimeError(f'unknown verification phase for torrent {torrent_id}: {phase!r}')
        return phase

    @staticmethod
    def _live(row):
        return (row.get("verification", "idle") in ("queued", "checking")
                or row["state"] in ("queued", "checking")
                or row.get("pieces_check_total", 0) > 0)

    def _validate(self, row, torrent_id):
        before = self._before[torrent_id]
        if row["info_hash"] != before["info_hash"]:
            raise RuntimeError(f'torrent identity changed: {torrent_id}')
        for counter in ("total_downloaded", "downloaded"):
            if counter in before and row.get(counter) != before[counter]:
                raise RuntimeError(f'payload downloaded during paused verification: {torrent_id}')
        if row["state"] not in ("paused", "checking", "queued", "error"):
            raise RuntimeError(f'torrent left paused verification: {torrent_id}')
        self._phase(row, torrent_id)

    def _harvest_requests(self):
        """Collect completed replies without waiting; only the caller runs here."""
        for torrent_id, future in list(self._requests.items()):
            if not future.done():
                continue
            self._requests.pop(torrent_id)
            try:
                future.result()
            except library["RPCRejected"] as error:
                self._outcomes[torrent_id] = ("rejected", error)
            except Exception as error:
                # A transport failure can follow a daemon-side commit. Keep the
                # intent pending until a fresh snapshot proves what happened.
                self._outcomes[torrent_id] = ("unknown", error)
            else:
                self._outcomes[torrent_id] = ("accepted", None)
                self._confirmed.add(torrent_id)
                self._requesting.discard(torrent_id)

    def _settle(self, torrent_id, row):
        row = dict(row)
        self.results[torrent_id] = row
        self._unreported[torrent_id] = row
        self.pending.remove(torrent_id)
        self._requesting.discard(torrent_id)
        self._outcomes.pop(torrent_id, None)
        self._uncertain.pop(torrent_id, None)
        emit("verify_settled", id=torrent_id, name=row["name"],
             verified=row["verified_bytes"], total=row["total_bytes"],
             error=row.get("error"))

    def poll(self):
        """Reconnect replies and fresh snapshots; return each settled row once."""
        self._harvest_requests()
        current = snapshot() if self.pending else {}
        for torrent_id in sorted(self.pending):
            self._validate(self._row(current, torrent_id), torrent_id)

        for torrent_id in sorted(list(self.pending)):
            row = current[torrent_id]
            outcome = self._outcomes.get(torrent_id)
            if self._live(row):
                # A live row resolves an uncertain reply by adoption, not reissue.
                self._observed_live.add(torrent_id)
                self._confirmed.add(torrent_id)
                self._requesting.discard(torrent_id)
                self._outcomes.pop(torrent_id, None)
                self._uncertain.pop(torrent_id, None)
                continue
            if outcome is not None and outcome[0] == "unknown":
                if torrent_id not in self._observed_live:
                    # Idle is not proof that an uncertain request ran or failed.
                    # The controller durably quarantines this intent and continues peers.
                    self._uncertain[torrent_id] = outcome[1]
                    continue
            elif outcome is not None and outcome[0] == "rejected":
                if torrent_id not in self._observed_live:
                    self._settle(torrent_id, {**row, "error": str(outcome[1])})
                    continue
            if torrent_id not in self._confirmed:
                # An idle row can predate a request whose reply is still stuck.
                continue
            if (row.get("error") or row["state"] == "error"
                    or (row["state"] == "paused" and row["pieces_check_total"] == 0
                        and self._phase(row, torrent_id) == "idle")):
                self._settle(torrent_id, row)

        now = time.monotonic()
        time_pending = self.pending - set(self._uncertain)
        if time_pending and now >= self._deadline:
            raise RuntimeError(f'verification timeout: {sorted(time_pending)}')
        if time_pending and now >= self._next_report:
            emit("verify_progress", torrents=[
                {"id": i, "checked": current[i]["pieces_checked"],
                 "total": current[i]["pieces_check_total"]} for i in sorted(time_pending)
            ])
            self._next_report = now + 120
        settled = self._unreported
        self._unreported = {}
        return settled

    def wait(self):
        """Wait for the remainder of this batch and return all settled results."""
        while True:
            self.poll()
            if self._uncertain:
                # Direct waiters still fail closed. The migration controller uses
                # poll() and durably quarantines these IDs instead of stopping peers.
                raise next(iter(self._uncertain.values()))
            if self.done:
                return dict(self.results)
            time.sleep(3)


def verify(ids, timeout=14400):
    """Fully settle paused rechecks, including incomplete payloads, with bounded work."""
    return VerificationBatch(ids, timeout).wait()


def complete(row):
    return (not row.get("error") and row.get("state") != "error"
            and row.get("verification", "idle") == "idle" and row["pieces_total"] > 0
            and row["pieces_have"] == row["pieces_total"]
            and row["verified_bytes"] == row["total_bytes"]
            and row["pieces_check_total"] == 0)
