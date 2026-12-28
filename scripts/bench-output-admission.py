#!/usr/bin/env python3
"""Build, run, and archive the opt-in output-admission benchmark."""

import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import statistics
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
TARGET = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target"))
TEST = "actor::outputs::admission_bench::restored_library_admission"


def capture(*command):
    return subprocess.check_output(command, cwd=ROOT, text=True, stderr=subprocess.STDOUT)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--description", required=True)
    parser.add_argument("--samples", type=int, default=15)
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--candidate-files", type=int, default=1,
                        help="Files in each distinct incoming torrent (default: 1)")
    parser.add_argument("--case", choices=["scaling", "production", "current", "seed-control"], default="scaling")
    parser.add_argument("--torrents", type=int, help="Override the case with one fixture size")
    parser.add_argument("--files", type=int, help="Total files for --torrents")
    parser.add_argument("--binary", type=Path, help="Reuse an already built release test binary")
    parser.add_argument("--fixture-directory", type=Path,
                        help="Parent for disposable fixtures, e.g. a test directory on a network share")
    parser.add_argument("--strace", action="store_true", help="Archive syscall counts; timings include tracing")
    parser.add_argument("--metadata-delay-us", type=int, default=0,
                        help="strace-injected newfstatat delay; synthetic latency, not CIFS")
    args = parser.parse_args()
    if args.samples < 1 or args.warmup < 0 or args.candidate_files < 1 or args.metadata_delay_us < 0:
        parser.error("samples and candidate-files must be positive; warmup and delay must be nonnegative")
    if args.fixture_directory and not args.fixture_directory.is_dir():
        parser.error("fixture-directory must be an existing directory")
    if (args.torrents is None) != (args.files is None):
        parser.error("--torrents and --files must be supplied together")
    if args.torrents is not None and not (0 <= args.torrents <= args.files
                                        and (args.torrents > 0 or args.files == 0)):
        parser.error("require files >= torrents >= 0; zero torrents requires zero files")
    sha = capture("git", "rev-parse", "HEAD").strip()
    stamp = datetime.datetime.now().strftime("%Y-%d-%m-%H-%M-%S")
    archive = ROOT / ".bench-results" / "output-admission" / f"{stamp}-{sha[:5]}"
    archive.mkdir(parents=True)
    if subprocess.run(["git", "check-ignore", "-q", str(archive)], cwd=ROOT).returncode:
        raise SystemExit("Parent must gitignore .bench-results/ before running.")
    (archive / "commit.txt").write_text(sha + "\n" + capture("git", "log", "-1", "--oneline"))
    patch = capture("git", "diff", "HEAD")
    # git diff omits untracked benchmark files; archive those additions as well.
    for path in capture("git", "ls-files", "--others", "--exclude-standard").splitlines():
        file = ROOT / path
        if file.is_file():
            diff = subprocess.run(
                ["git", "diff", "--no-index", "--", "/dev/null", path],
                cwd=ROOT, text=True, stdout=subprocess.PIPE, check=False,
            )
            patch += diff.stdout
    (archive / "changes.patch").write_text(patch)
    (archive / "description.md").write_text(
        args.description + "\n\n"
        "Real Outputs::insert_with_access against restored disjoint claims. "
        "1225 torrents / 33712 files in the historical stress case; "
        "1223 torrents / 7342 disjoint files in the current-count approximation "
        "(actual current claims include shared paths). Files distributed evenly among "
        f"per-torrent directories beneath one save root; {args.candidate_files} candidate files. "
        f"Synthetic text payload only. Setup excluded; {args.warmup} warm-up admissions. "
        "Index initialization is recorded separately when supported by the test binary. "
        "Each admission has a distinct prepared candidate and ID; the library grows "
        "during the run. This isolates ownership checking, not full RPC. "
        "No CPU pinning, frequency controls, or cache eviction. "
        "Quantiles summarize these samples, not a population-confidence claim.\n"
        + f"\nCommand: {' '.join(sys.argv)}\n"
    )
    env = os.environ.copy()
    env["CARGO_TARGET_DIR"] = str(TARGET)
    env["RUSTFLAGS"] = "-C force-frame-pointers=yes"
    machine = platform.node() + "\n" + platform.platform() + "\n"
    hardware = [("lscpu",), ("free", "-h")] if platform.system() == "Linux" else [
        ("sysctl", "-n", "hw.model", "hw.ncpu", "hw.memsize"),
    ]
    for command in hardware + [("rustc", "-Vv"), ("cargo", "-V")]:
        machine += (capture(*command) if shutil.which(command[0])
                    else f"{command[0]} unavailable on measurement host") + "\n"
    fixture_parent = args.fixture_directory or (
        Path("/tmp/opencode") if Path("/tmp/opencode").is_dir() else Path("/tmp")
    )
    machine += capture("df", "-h", str(fixture_parent)) + "\n"
    if shutil.which("findmnt"):
        machine += capture("findmnt", "-T", str(fixture_parent), "-o", "TARGET,SOURCE,FSTYPE") + "\n"
    machine += f"CARGO_TARGET_DIR={TARGET}\nRUSTFLAGS={env['RUSTFLAGS']}\n"
    machine += "Available profilers: " + ", ".join(
        tool for tool in ["perf", "samply", "valgrind", "strace", "hyperfine"] if shutil.which(tool)
    )
    (archive / "env.txt").write_text(machine)
    print(f"Archive: {archive}", flush=True)
    if args.binary:
        binary = args.binary.resolve()
    else:
        command = [
            "cargo", "test", "--release", "--locked", "-p", "nt-engine",
            "--lib", "--no-run", "--message-format=json",
        ]
        with (archive / "build.jsonl").open("w") as log:
            process = subprocess.Popen(command, cwd=ROOT, env=env, text=True, stdout=subprocess.PIPE)
            binary = None
            for line in process.stdout:
                log.write(line)
                try:
                    message = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if message.get("reason") == "compiler-artifact" and message.get("executable"):
                    binary = Path(message["executable"])
            if process.wait():
                raise SystemExit("Release benchmark build failed; see archive.")
        if binary is None:
            raise SystemExit("Cargo did not report a test executable.")
    (archive / "binary.txt").write_text(str(binary) + "\n")
    with binary.open("rb") as file:
        (archive / "binary.sha256").write_text(hashlib.file_digest(file, "sha256").hexdigest() + "\n")
    cases = [(0, 0), (32, 880), (256, 7040), (1225, 33712)]
    if args.case != "scaling":
        cases = [(1225, 33712)]
    if args.case == "current":
        cases = [(1223, 7342)]
    if args.torrents is not None:
        cases = [(args.torrents, args.files)]
    rows = []
    startups = []
    with (archive / "results.txt").open("w") as log:
        for torrents, files in cases:
            run_env = env | {
                "NT_BENCH_TORRENTS": str(torrents),
                "NT_BENCH_FILES": str(files),
                "NT_BENCH_SAMPLES": str(args.samples),
                "NT_BENCH_WARMUP": str(args.warmup),
                "NT_BENCH_CANDIDATE_FILES": str(args.candidate_files),
                "NT_BENCH_SEED": str(int(args.case == "seed-control")),
                "NT_BENCH_EXISTING_SEED": str(int(args.case == "seed-control")),
            }
            if args.fixture_directory:
                run_env["NT_BENCH_DIRECTORY"] = str(args.fixture_directory.resolve())
            command = [str(binary), TEST, "--ignored", "--exact", "--nocapture", "--test-threads=1"]
            if args.strace or args.metadata_delay_us:
                command = ["strace", "-f", "-c", "-o", str(archive / f"strace-{torrents}.txt")] + command
                if args.metadata_delay_us:
                    command[1:1] = [
                        "-e", f"inject=newfstatat:delay_enter={args.metadata_delay_us}us",
                    ]
            process = subprocess.Popen(
                command, cwd=ROOT, env=run_env, text=True,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            )
            count = 0
            for line in process.stdout:
                print(line, end="", flush=True)
                log.write(line)
                if "ADMISSION_SAMPLE " in line:
                    rows.append(json.loads(line.split("ADMISSION_SAMPLE ", 1)[1]))
                    count += 1
                elif "ADMISSION_STARTUP " in line:
                    startups.append(json.loads(line.split("ADMISSION_STARTUP ", 1)[1]))
            if process.wait() or count != args.samples:
                raise SystemExit("Benchmark failed or no matching test ran; see results.txt.")
    (archive / "results.json").write_text(json.dumps(rows, indent=2) + "\n")
    (archive / "startup.json").write_text(json.dumps(startups, indent=2) + "\n")
    summaries = []
    for torrents, files in cases:
        group = [row for row in rows if row["torrents"] == torrents]
        times = sorted(row["elapsed_ns"] / 1e6 for row in group)
        summaries.append({
            "torrents": torrents, "files": files, "samples": len(times),
            "min_ms": min(times), "median_ms": statistics.median(times),
            "p95_ms": times[min(len(times) - 1, (95 * len(times) + 99) // 100 - 1)],
            "max_ms": max(times), "mean_ms": statistics.mean(times),
            "observation_counts": sorted({row["observations"] for row in group}),
        })
    summary = json.dumps(summaries, indent=2) + "\n"
    (archive / "summary.json").write_text(summary)
    print(summary)


if __name__ == "__main__":
    main()
