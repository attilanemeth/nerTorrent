# Migration recovery

These Linux operator tools keep torrent data paused while imports and verification
run. Inventories, metainfo archives, credentials, and journals belong in a separate
data directory; they are not checked into this repository.

## Process identity

`daemon-instance.py` prints the running service's boot ID, PID, and process start
ticks. PID reuse therefore produces a different identity. The helper reads
`systemctl` and `/proc`; it does not restart the service or require access to its
payloads.

```sh
python3 scripts/migration/daemon-instance.py --unit ntd.service
```

Run the helper on the daemon host. A reconciliation provider must execute it for
each observation; a saved identity file cannot establish that a daemon is still
running. A controller restart is not evidence of a daemon restart.

## Legacy inline-add barrier

`capture-add-barrier.py` supports recovery from the **serial RPC admission in
ntd xav8**. It is not a general barrier for later concurrent admission, URL
downloads, or other producers.

Before using it:

1. Stop the producer that issued the uncertain requests and retain its journal.
2. Confirm that those requests carried inline metainfo, rather than URL sources.
3. Choose an existing, idle, paused, read-only torrent as the barrier.
4. Provide its original metainfo archive, import plans, credentials through
   `MIGRATION_AUTH`, and a live process-identity command.

The helper takes both migration-worker locks and checks that the recorded
controller has exited. It audits the barrier torrent's identity, paths, selections, and labels
against the plan, verifies the archived metainfo's checksum, and submits the
same torrent once with the negotiated session token. Only an explicit
`torrent-duplicate` response qualifies. A changed token is not automatically
retried.

The serial RPC permit must pass all earlier accepted inline additions before
this duplicate can finish. A fresh snapshot then identifies absent hashes.
Process identity, library identities, and the barrier torrent's settings must
remain unchanged. The resulting private capture records the exact uncertain
attempts; the helper does not change the journal. Before consumption, split
attempts by their original daemon instance and add `original_instance` to each
resulting receipt. Historical receipts also need verified `old_process_dead: true`
and `attempt_predates_replacement: true` evidence. Pin the SHA-256 only after this
enrichment. An unannotated capture is deliberately rejected by the controller.

Example command shape:

```sh
python3 scripts/migration/capture-add-barrier.py \
  --data-dir /path/to/migration-data \
  --archive /path/to/torrents.tgz \
  --url https://daemon.example:9091 \
  --instance-command '["python3","/path/to/daemon-instance.py"]' \
  --barrier-id 123 \
  --output /path/to/migration-data/add-barrier.json \
  --legacy-inline-xav8
```

The identity command must observe the same host as `--url`; use an SSH command
when the daemon is remote. The data directory contains the legacy filenames
`transmission-full-migration.json`, `transmission-full-migration-controller.json`,
`transmission-awak-plan.json`, and `transmission-extra-import-plan.json`.
Python modules load from the script directory, independently of the data directory.

Receipt consumers must match the destination, exact attempt records, and live
daemon identity, and take a fresh snapshot before requeuing anything. Preserve
the original uncertainty and receipt in recovery history. Time passing, an
absent snapshot alone, or a new controller PID is insufficient.

## Controller and helper checks

```sh
python3 scripts/migration/test-daemon-instance.py
python3 scripts/migration/test-add-barrier.py
python3 scripts/migration/test-captured-receipt.py
python3 scripts/migration/test-migration-pipeline.py
python3 scripts/migration/test-migration-config.py
python3 scripts/migration/test-migration-atomic-json.py
```

These tests use local fixtures and mocked RPC calls.

The [controller interface](INTERFACE.md) documents configuration, receipt
application, bounded retries, and graceful shutdown. `verify-captured-receipt.py`
pins one or more reviewed captures using paired `--receipt` and `--sha256`
arguments; configure it as `NTD_MIGRATION_PROOF_COMMAND`. It verifies the
provenance of the reviewed evidence, not process death by itself.
