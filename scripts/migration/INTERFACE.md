# Migration controller interface and recovery protocol

## Package contents and data exclusion

Version only the Python files and this document. Do not package journals, plans,
inventories, archives, captured identity responses, logs, credentials, or
host-specific mount configuration. Tests create all fixtures in temporary
directories and block network access.

The controller uses Linux `fcntl` locks. This does not change daemon platform
support.

## Code and data directories

`SCRIPT_DIR` is always `Path(__file__).resolve().parent`. Python modules are
loaded only from `SCRIPT_DIR` with `runpy`.

`BASE` is the data directory used for plans, journals, locks, and the default
archive. It defaults to `SCRIPT_DIR` for compatibility, but can be independent:
`NTD_MIGRATION_DIR=/path/to/data` never requires Python files to be copied into
that data directory. A test loads the controller from one directory while using
a different data directory.

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `NTD_MIGRATION_DIR` | `SCRIPT_DIR` | **Data** directory for plans, reports, locks, and default archive |
| `NTD_MIGRATION_URL` | `http://127.0.0.1:9091` | Daemon origin; `/transmission/rpc` is appended for RPC |
| `NTD_MIGRATION_ARCHIVE` | `BASE/torrents.tgz` | Metainfo archive, validated per member against the plan's SHA-256 |
| `NTD_MIGRATION_PLAN` | `BASE/transmission-awak-plan.json` | Primary plan |
| `NTD_MIGRATION_EXTRA_PLAN` | `BASE/transmission-extra-import-plan.json` | Additional plan |
| `NTD_MIGRATION_REPORT` | `BASE/transmission-full-migration.json` | Atomic durable journal |
| `NTD_MIGRATION_COMPAT_MOUNT` | Unset | Required only for plans requesting compatibility hardlinks |
| `MIGRATION_AUTH` | Required by the existing RPC client | Runtime credential; never written to the journal or event output |
| `NTD_MIGRATION_INSTANCE_COMMAND` | Unset | Fresh daemon-instance provider; required before any add mutation |
| `NTD_MIGRATION_PROOF_COMMAND` | Unset | External negative-proof verifier; required to clear uncertainty |

Existing script-directory and legacy plan/report names remain compatible. A
rollout must explicitly configure the daemon origin, archive, authentication,
and identity/proof commands. Without an instance provider, adds fail closed
before session negotiation or mutation.

Both command variables contain a JSON array of argument strings. Commands run
without a shell, with a 30-second timeout. Output is parsed as JSON; failures
are not logged with command output or credentials.

The production instance command returns an object with a nonempty string
`boot_id`, positive integer `pid`, and nonnegative integer `start_ticks`:

```json
{"boot_id":"string","pid":123,"start_ticks":456}
```

The default argv provider validates those types and values before
canonicalization. Injected test callables may use opaque fake epoch labels.
Canonical JSON identities are parsed and validated as well. The coordinator's
`daemon-instance.py` helper implements the production schema and checks the
process twice. A captured JSON response is evidence, not a live provider. Do
not substitute a static identity file, uptime, or a date check.

The proof command receives `{"proof": ..., "receipt": ...}` on stdin and returns
`{"verified": true}` or `{"verified": false}`. Missing, invalid, or negative
responses preserve quarantine. `verify-captured-receipt.py` implements this
contract with repeated `--receipt` and `--sha256` arguments, pinning the exact
reviewed capture bytes and digest.

## Add attempts and session binding

Every add attempt stores a globally increasing sequence, unique attempt ID,
trusted instance identity, token fingerprint, and pre-RPC snapshot before the
worker is submitted. Identity is checked before and after read-only session
negotiation and after the outcome. The raw session token exists only in memory;
journals and events contain only its SHA-256 fingerprint. An issuing attempt
cannot be overwritten.

The add worker must use the journaled token. A bound-token 409 is a definitive
rejection before mutation acceptance, not transport uncertainty. It is journaled
as `rejected` with `rejection_kind: session_token_409`; one fresh instance/token
attempt is then journaled per loop iteration, up to the attempt bound. The
mutation is never replayed after 409. Token rotation alone is not proof of
daemon restart and does not substitute for negative evidence when outcome is
unknown.

Attempt outcomes are `issuing`, `committed`, `rejected`, `unknown`, and
`confirmed_absent`. Recovery converts an interrupted `issuing` record to
`unknown`; it never treats controller restart as daemon restart. History is
retained in `add_attempt_history` and per-torrent `recovery_history`.

At most eight attempts per hash are issued. The ninth is rejected before RPC.

### Present and restored commits

A present late commit is accepted without another mutation when all of these
are stable:

- fresh instance identity before the audit;
- exact hash, path, file selection, and label audits;
- a fresh snapshot with unchanged library identities and barrier-torrent state;
- the same fresh instance identity after the snapshot.

The attempt's original instance may differ from the current instance, allowing
a restored committed row. `source_instance`, `reconciled_instance_before`, and
`reconciled_instance_after` preserve that history. Instability during the
bracket preserves quarantine.

### Definite backpressure

Only explicit backpressure is retried, including:

- `the daemon is busy with another large import; retry shortly`;
- `the engine's add preparation queue is full`;
- equivalent `backpressure` or `queue is full` responses.

Retries use bounded 50–500 ms backoff while `poll_checks()` and `start_ready()`
continue verification. Every retry is a fresh durable attempt and counts toward
the eight-attempt bound. Exhaustion is blocked rather than a tight loop, and
stop requests are honored during backoff. Permanent mapping/other rejections
remain blocked without retry. Transport uncertainty is never automatically
retried.

## Negative receipts

Normal receipts use schema `ntd-negative-add-receipt-v1` and bind together:

- destination and hash;
- attempt ID, sequence, instance, and token fingerprint;
- exact pre-RPC snapshot and fresh post-RPC absence;
- latest-attempt sequencing;
- external proof and one-time receipt identity.

`daemon_restart` requires different attempt/current instances, retired and
replacement identities, and proof that the old process is dead.
`admission_barrier` requires the same instance, attempt/token binding, a
positive barrier sequence, and either `rejected_before_commit` or `not_received`
plus proof that the original process cannot commit.

The external verifier is mandatory. A token change, timestamp, timeout, or
absence snapshot by itself never clears an attempt.

Receipt consumption uses a SHA-256 hash of the canonical full receipt content,
not only the barrier torrent ID. Distinct captures can therefore share a
barrier torrent ID, while an exact stale receipt is rejected as already consumed.

### Coordinator legacy capture shape

`legacy-inline-add-barrier` receipts are adapted without relaxing checks:

- `version == 1` and exact destination;
- every object in `attempts` exactly equals the current ambiguous record;
- fresh provider identity equals `instance`;
- every target in `absent_hashes` is freshly absent;
- the duplicate control returns `torrent-duplicate` and is not an absent target;
- all targets are validated before any change, then all are cleared and
  requeued in one atomic journal write. Partial multi-hash application is
  rejected.

**`original_instance` is required for every legacy receipt.** It is never
defaulted to the current daemon. Same-epoch captures set it explicitly to the
current identity. Older captures supply the verified original identity plus
`old_process_dead: true` and `attempt_predates_replacement: true`. These fields
must be present in the exact receipt bytes pinned by `--sha256`; out-of-band
attestation is not accepted. This permits separate historical and same-epoch
receipts even when they share a barrier torrent ID. Unknown original epochs
remain quarantined.

The adapter preserves the pinned verifier contract:
`proof.original_receipt` contains the exact capture, the internal receipt
repeats the same proof, destination and target hash match, the target belongs to
`absent_hashes`, and the proof kind is `admission_barrier` or `daemon_restart`.

Receipt IDs are archived in `consumed_receipt_ids` in the same write as
ambiguity clearing and requeueing. Replaying a receipt cannot clear an attempt
again, including an exact record reinserted by a stale journal.

Call `Migration.apply_recovery_receipt(receipt)` on the controller thread.
Single-target captures may omit `digest=`; multi-target captures must be
applied atomically without selecting a subset. Present late commits are
reconciled before negative evidence is considered.

## Operator receipt input

Pass one or more receipt files with repeatable `--recovery-receipt` flags:

```sh
python3 finish-torrent-migration.py \
  --recovery-receipt /path/to/first.json \
  --recovery-receipt /path/to/second.json \
  --import-only
```

Receipts are applied while both migration locks are held, before
`settle-existing-checks` or `import_all`. A rejected receipt raises
`RecoveryRejected`, records `fatal_error`, and prevents imports. A receipt whose
canonical content hash is already in `consumed_receipt_ids` returns
`already-consumed` and is skipped idempotently on restart.

There is no automatic receipt-file polling during drain. Active-loop requeue
works when `apply_recovery_receipt` is called by the operator or embedding
controller; it is not an automatic recovery input route.

## Requeue and graceful stop

Approved absence removes ambiguity and appends the hash to durable
`requeued_adds`. The active import loop accepts actionable requeues without
draining verification. Ambiguous or currently issuing hashes are not
actionable, and non-ambiguous deferrals do not cause tight retry loops.

Start the staged controller with `--graceful-stop` to opt into SIGINT/SIGTERM
checkpointing. After the flag:

- no new add or verify submission is allowed, including a submission race
  immediately after intent was journaled;
- the current add worker is joined and its outcome audited;
- unsubmitted issuing intent is quarantined;
- the first checkpoint is written before verify RPCs are joined;
- queued verify calls are cancelled and running calls are joined up to the
  existing 600-second RPC timeout;
- final settled evidence and `phase: "stopped"` are saved.

### Old-controller warning

The old controller has no graceful signal handler. Do not signal it until a
checkpoint exists and in-flight RPC state is proven. Its `KeyboardInterrupt`
path bypasses the `Exception` fatal handler, although the last atomic journal
write remains durable; executor contexts can wait for workers and the
supervisor then exits. This is not a substitute for a checkpoint protocol.

The coordinator should stop the old controller and acquire its lock, capture
forward process identity (PID and start ticks) before and after the action,
then capture the explicit duplicate barrier and pre/post epoch snapshots.
External journal edits are not polled by the old controller, so offline
receipt application requires a stop/restart. Use the new graceful option only
for the staged controller after review.

## Validation

```sh
python3 test-migration-pipeline.py
python3 test-migration-config.py
python3 test-migration-atomic-json.py
```

The final staged run passes 85 pipeline tests, 8 configuration/RPC tests, and
2 atomic-journal tests (95 total). Coverage includes separate code/data
directories, CLI receipt ordering and rejection, async verification, manual
checks above four, paused/no-download invariants, durable attempt identity,
definite 409 rejection and bounded fresh attempts, backpressure retry during
verification, positive and restored late-commit audits, crash recovery,
full-content receipt identity, stale/newer evidence, original-instance legacy
proof, atomic multi-hash recovery, one-time consumption, attempt bounds,
active-verification requeue, graceful stop races, strict provider schemas, and
portable configuration.
