#!/usr/bin/env python3
"""Archive paired release benchmarks of startup or clean checkpoint preparation."""

import argparse
import datetime
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import shutil
import statistics
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
TARGET = Path("/home/xav/.cache/ntd-builds/admission-fairness")
BINARY_ARCHIVE = Path("/home/xav/.cache/ntd-benchmark-binaries/admission-fairness")
CASES = {
    "startup": ("nt-engine", "actor::outputs::admission_bench::paired_startup",
                "two_pass", "one_pass"),
    "checkpoint": ("nt-session", "resume::checkpoint_bench::paired_checkpoint",
                    "full_inspection", "stats_only"),
    "restored-start": ("nt-engine", "actor::startup::tests::paired_restored_start",
                       "sequential", "parallel"),
    "parallel-startup": ("nt-engine", "actor::outputs::admission_bench::paired_parallel_startup",
                         "sequential", "parallel"),
    "startup-checkpoint": ("nt-session", "resume::startup_checkpoint_bench::paired_startup_checkpoint",
                           "baseline", "candidate"),
}


def capture(*command):
    return subprocess.check_output(command, cwd=ROOT, stderr=subprocess.STDOUT).decode()


def snapshot():
    patch = subprocess.check_output(["git", "diff", "--binary", "HEAD"], cwd=ROOT)
    paths = subprocess.check_output(
        ["git", "ls-files", "-z", "--others", "--exclude-standard"], cwd=ROOT
    ).split(b"\0")
    for path in paths:
        if path and (ROOT / os.fsdecode(path)).is_file():
            diff = subprocess.run(
                ["git", "diff", "--binary", "--no-index", "--", "/dev/null", os.fsdecode(path)],
                cwd=ROOT, stdout=subprocess.PIPE, check=False,
            )
            if diff.returncode not in (0, 1):
                raise RuntimeError(f"Cannot archive untracked path {path!r}")
            patch += diff.stdout
    return patch


def interval(values, seed=6917):
    rng = random.Random(seed)
    means = sorted(statistics.mean(rng.choices(values, k=len(values))) for _ in range(10000))
    return [means[249], means[9749]]


def summarize(rows, baseline, candidate):
    pairs = {}
    for row in rows:
        if row["variant"] not in (baseline, candidate):
            raise ValueError(f"Unknown benchmark variant: {row['variant']}")
        pair = pairs.setdefault(row["pair"], {})
        if row["variant"] in pair:
            raise ValueError(f"Duplicate arm in pair {row['pair']}")
        pair[row["variant"]] = row
    if any(set(pair) != {baseline, candidate} for pair in pairs.values()):
        raise ValueError("Every pair must contain both benchmark variants")
    result = {}
    metrics = [key for key in rows[0] if key.endswith("_ns")]
    for metric in metrics:
        groups = {
            arm: [r[metric] / 1e6 for r in rows if r["variant"] == arm]
            for arm in (baseline, candidate)
        }
        summary = {}
        for arm, values in groups.items():
            ordered = sorted(values)
            summary[arm] = {
                "mean_ms": statistics.mean(values), "median_ms": statistics.median(values),
                "mean_bootstrap_95ci_ms": interval(values),
                "p95_ms": ordered[min(len(values) - 1, (95 * len(values) + 99) // 100 - 1)],
                "min_ms": min(values), "max_ms": max(values),
            }
        differences = [
            (pair[candidate][metric] - pair[baseline][metric]) / 1e6
            for pair in pairs.values()
        ]
        summary["paired_candidate_minus_baseline"] = {
            "mean_ms": statistics.mean(differences),
            "mean_bootstrap_95ci_ms": interval(differences),
        }
        result[metric] = summary
    count_keys = [
        key for key, value in rows[0].items()
        if key not in ("pair", "order", "variant") and not key.endswith("_ns")
        and isinstance(value, (int, float)) and not isinstance(value, bool)
    ]
    result["operation_counts"] = {
        arm: {
            key: sorted({row[key] for row in rows if row["variant"] == arm})
            for key in count_keys
        }
        for arm in (baseline, candidate)
    }
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", choices=CASES)
    parser.add_argument("--description", required=True)
    parser.add_argument("--samples", type=int, default=15)
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--torrents", type=int, default=1706)
    parser.add_argument("--files", type=int, default=30348)
    parser.add_argument("--large-files", type=int,
                        help="Files in the skewed restored-start fixture's largest torrent")
    parser.add_argument("--roots", type=int, default=1)
    parser.add_argument("--observation-delay-us", type=int, default=0,
                        help="Synthetic per-observation sleep in parallel-startup, not CIFS")
    parser.add_argument("--binding-delay-ms", type=int, default=0,
                        help="Synthetic large-binding delay in restored-start, not CIFS")
    parser.add_argument("--pieces", type=int, default=4764871,
                        help="Total checkpoint pieces, stored in sparse synthetic files")
    parser.add_argument("--partial-names", action=argparse.BooleanOptionalAction, default=True,
                        help="Enable production alternate .part checks in checkpoint fixtures")
    parser.add_argument("--seeds", type=int, default=1052)
    parser.add_argument("--fixture-directory", type=Path, default=TARGET / "fixtures")
    parser.add_argument("--metadata-delay-us", type=int, default=0,
                        help="strace-injected fstat/newfstatat/statx delay, synthetic not CIFS")
    parser.add_argument("--strace", action="store_true", help="Trace without delay as a control")
    parser.add_argument("--binary-from", type=Path,
                        help="Reuse a prior archive's binary and exact source provenance")
    args = parser.parse_args()
    if not (args.samples >= 2 and args.warmup >= 0 and args.torrents > 0
            and args.files >= args.torrents and 0 <= args.seeds <= args.torrents
             and args.metadata_delay_us >= 0 and args.pieces >= args.files):
        parser.error("invalid sample count, fixture dimensions, seeds, or delay")
    if not 1 <= args.roots <= args.torrents or args.observation_delay_us < 0:
        parser.error("invalid root count or observation delay")
    if args.observation_delay_us and args.case != "parallel-startup":
        parser.error("observation-delay-us applies only to parallel-startup")
    if args.binding_delay_ms < 0 or (args.binding_delay_ms and args.case != "restored-start"):
        parser.error("binding-delay-ms must be nonnegative and applies only to restored-start")
    if args.large_files is not None and not 0 < args.large_files <= args.files:
        parser.error("large-files must be positive and no greater than files")
    package, test, baseline, candidate = CASES[args.case]
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%d-%m-%H-%M-%S-%f")
    sha = capture("git", "rev-parse", "HEAD").strip()
    archive = ROOT / ".bench-results" / f"lifecycle-{args.case}" / f"{stamp}-{sha[:5]}"
    archive.mkdir(parents=True)
    if subprocess.run(["git", "check-ignore", "-q", str(archive)], cwd=ROOT).returncode:
        raise SystemExit(".bench-results must be gitignored")
    args.fixture_directory.mkdir(parents=True, exist_ok=True)
    filesystem = capture("findmnt", "-n", "-T", str(TARGET), "-o", "FSTYPE").strip()
    if filesystem in ("tmpfs", "ramfs"):
        raise SystemExit("CARGO_TARGET_DIR must be disk-backed")
    env = os.environ | {"CARGO_TARGET_DIR": str(TARGET), "CARGO_BUILD_JOBS": "6"}
    before = snapshot()
    (archive / "changes.patch").write_bytes(before)
    (archive / "commit.txt").write_text(sha + "\n" + capture("git", "log", "-1", "--oneline"))
    scope = (
        "Startup checkpoint pairs include fresh resume validation, mandatory flush, "
        "checkpoint preparation, and an atomic durable record write in both arms. "
        "The candidate retains matching original evidence after rereading the record "
        "and verifying the bound root; the reference repeats full file inspection. "
        "Sparse local files and synthetic piece hashes model metadata work only; "
        "payload hashing, actor scheduling, and continuation queue wait are excluded. "
        "Both arms use the same binary, with alternating order and updated counters. "
        "The fixture distributes files evenly across torrents; large single-torrent "
        "cases must be measured separately. Write and flush counts are retained, "
        "and explicit root-check counts are inferred, not metadata syscall counts.\n\n"
        if args.case == "startup-checkpoint" else
        "Fresh ownership observations compare one probe with four probes using "
        "32-file round-robin chunks. Both arms include index construction and "
        "read-only ownership validation, with identical path-observation counts. "
        "The reference uses the same binary and scheduler infrastructure, not an "
        "archived xav19 executable. Fixtures contain real local files across the "
        "configured roots; each arm restores a fresh ownership table outside timing. "
        "Optional per-observation sleep is synthetic latency, not a CIFS measurement.\n\n"
        if args.case == "parallel-startup" else
        "Restored-start compares same-binary sequential and parallel preparation. "
        "It includes real storage binding, queue registration, settings restoration, "
        "and resume acknowledgements, with a skewed layout of populated payloads and "
        "valid complete checkpoints. Arms start with identical copied persisted state "
        "and drain checks and checkpoints before the next arm. Ownership initialization "
        "is outside timing. First-small activation and durable-completion latency are "
        "reported separately. Stage work durations can overlap and must not be summed "
        "into wall time. Optional binding delay is synthetic, not CIFS. This is not "
        "the archived xav19 executable.\n\n"
        if args.case == "restored-start" else
        "Same-binary alternating AB/BA pairs; setup and claim restoration excluded. "
        "Two-pass startup is an algorithmic reference sharing the new comparison code, "
        "not the old production executable. Checkpoints include clean storage flush, "
        "prepare, and atomic durable record write; no actor scheduling or queue wait. "
        "Checkpoints execute sequentially, unlike production's four disk workers; "
        "whole-fixture time must not be equated to observed production shutdown time. "
        "Fixtures use real local files with synthetic content, evenly distributed; "
        "checkpoint files are sparse with 16KiB pieces and realistic total bitfield size. "
        "Defaults approximate 1706 accepted resume records, 60696 ownership observations "
        "(30348 logical files), 1052 seeds and 4764871 resumed pieces in the supplied "
        "journal summary; these are not a reconstruction of actual per-torrent layouts. "
        f"Checkpoint partial-name checks enabled: {args.partial_names}; logical payloads "
        "exist and alternate .part names are absent. Bound save roots are unconfined local "
        "directories; additional production confinement traversals are not represented. "
        "explicit_root_checks_inferred counts the expected StorageCheck::verify calls "
        "in successful preparation, NOT metadata syscalls or lower-level path checks. "
        "payload_stat_calls and storage_* counters are instrumented. "
        "No cache eviction, CPU pinning, frequency controls, or host isolation. "
        "Bootstrap percentile 95% CIs use 10000 resamples of paired differences "
        "and arm means; these describe this run, not production predictability. "
        "Injected metadata latency includes fixture setup and record metadata too; "
        "it is a synthetic sensitivity experiment, NOT CIFS measurement.\n\n"
    )
    (archive / "description.md").write_text(
        args.description + "\n\n" + scope
        + "Alternating paired measurements on this machine, with warm caches and "
        "no host isolation. Bootstrap 95% CIs use 10000 resamples. Injected syscall "
        "latency is a synthetic sensitivity experiment, not CIFS measurement.\n\n"
        + f"Command: {sys.argv!r}\n"
    )
    info = platform.node() + "\n" + platform.platform() + "\n"
    for command in [
        ("lscpu",), ("free", "-h"), ("rustc", "-Vv"), ("cargo", "-V"),
        ("df", "-h", str(TARGET), str(args.fixture_directory)),
        ("findmnt", "-T", str(args.fixture_directory), "-o", "TARGET,SOURCE,FSTYPE,OPTIONS"),
        ("uptime",),
    ]:
        info += capture(*command) + "\n"
    info += json.dumps({key: value for key, value in env.items()
                       if key.startswith(("CARGO", "RUST"))}, indent=2)
    (archive / "env.txt").write_text(info)
    print(f"Archive: {archive}", flush=True)
    if args.binary_from:
        provenance = args.binary_from.resolve()
        binary = Path((provenance / "binary.txt").read_text().strip())
        expected = (provenance / "binary.sha256").read_text().strip()
        with binary.open("rb") as file:
            if hashlib.file_digest(file, "sha256").hexdigest() != expected:
                raise SystemExit("Prior archive binary was overwritten; rebuild required")
        for name in ("commit.txt", "changes.patch", "source-state.json"):
            shutil.copyfile(provenance / name, archive / f"binary-source-{name}")
        (archive / "binary-provenance.txt").write_text(str(provenance) + "\n")
    else:
        command = ["cargo", "test", "--release", "--locked", "-p", package, "--lib",
                   "--no-run", "--message-format=json"]
        binary = None
        with (archive / "build.jsonl").open("w") as log:
            process = subprocess.Popen(command, cwd=ROOT, env=env, text=True,
                                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            for line in process.stdout:
                log.write(line)
                try:
                    message = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if message.get("reason") == "compiler-artifact" and message.get("executable"):
                    binary = Path(message["executable"])
            if process.wait() or binary is None:
                raise SystemExit("Release build failed; see build.jsonl")
        after = snapshot()
        (archive / "changes-after-build.patch").write_bytes(after)
        if before != after:
            (archive / "source-state.json").write_text(json.dumps({"stable_build_snapshot": False}))
            raise SystemExit("Sources changed during build; rerun to obtain exact provenance")
    # Cargo can replace target executables on a later build. Keep the exact bytes
    # on disk so each archived result remains reproducible.
    with binary.open("rb") as file:
        digest = hashlib.file_digest(file, "sha256").hexdigest()
    BINARY_ARCHIVE.mkdir(parents=True, exist_ok=True)
    retained = BINARY_ARCHIVE / f"{package}-{digest}"
    if retained.exists():
        with retained.open("rb") as file:
            if hashlib.file_digest(file, "sha256").hexdigest() != digest:
                raise SystemExit(f"Retained binary hash mismatch: {retained}")
    else:
        shutil.copy2(binary, retained)
    binary = retained
    (archive / "binary.txt").write_text(str(binary) + "\n")
    (archive / "binary.sha256").write_text(digest + "\n")
    run_env = env | {
        "NT_BENCH_TORRENTS": str(args.torrents), "NT_BENCH_FILES": str(args.files),
        "NT_BENCH_PIECES": str(args.pieces),
        "NT_BENCH_PARTIAL": str(int(args.partial_names)),
        "NT_BENCH_ROOTS": str(args.roots),
        "NT_BENCH_METADATA_LATENCY_US": str(args.observation_delay_us),
        "NT_BENCH_BIND_DELAY_MS": str(args.binding_delay_ms),
        "NT_BENCH_SEEDS": str(args.seeds), "NT_BENCH_SAMPLES": str(args.samples),
        "NT_BENCH_WARMUP": str(args.warmup), "NT_BENCH_DIRECTORY": str(args.fixture_directory),
    }
    if args.large_files is not None:
        run_env["NT_BENCH_LARGE_FILES"] = str(args.large_files)
    command = [str(binary), test, "--ignored", "--exact", "--nocapture", "--test-threads=1"]
    if args.strace or args.metadata_delay_us:
        trace = ["strace", "-f", "-c", "-o", str(archive / "strace.txt")]
        if args.metadata_delay_us:
            trace += ["-e", f"inject=fstat,newfstatat,statx:delay_enter={args.metadata_delay_us}us"]
        command = trace + command
    (archive / "run.json").write_text(json.dumps({"command": command, "env": {
        k: v for k, v in run_env.items() if k.startswith("NT_BENCH")
    }}, indent=2))
    (archive / "activity-before.txt").write_text(
        capture("uptime") + capture("ps", "-eo", "pid,comm,pcpu", "--sort=-pcpu")
    )
    rows = []
    with (archive / "results.txt").open("w") as log:
        process = subprocess.Popen(command, cwd=ROOT, env=run_env, text=True,
                                   stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        for line in process.stdout:
            log.write(line)
            print(line, end="", flush=True)
            if "LIFECYCLE_SAMPLE " in line:
                rows.append(json.loads(line.split("LIFECYCLE_SAMPLE ", 1)[1]))
        exit_code = process.wait()
    (archive / "activity-after.txt").write_text(
        capture("uptime") + capture("ps", "-eo", "pid,comm,pcpu", "--sort=-pcpu")
    )
    (archive / "results.json").write_text(json.dumps(rows, indent=2) + "\n")
    end = snapshot()
    (archive / "changes-after-run.patch").write_bytes(end)
    (archive / "source-state.json").write_text(json.dumps({
        "stable_build_snapshot": True,
        "workspace_changed_during_run": before != end,
        "binary_from": str(args.binary_from) if args.binary_from else None,
    }, indent=2))
    if exit_code or len(rows) != 2 * args.samples:
        raise SystemExit("Benchmark failed or wrong row count; see results.txt")
    summary = summarize(rows, baseline, candidate)
    (archive / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    # Avoid overlapping this harness's measurements or builds. Other host activity
    # is intentionally not controlled, and is disclosed in the archived setup.
    (ROOT / ".bench-results").mkdir(exist_ok=True)
    with (ROOT / ".bench-results" / "lifecycle.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        main()
