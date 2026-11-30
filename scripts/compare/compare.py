"""Compare BitTorrent downloaders on the same machine."""

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import random
import secrets
import shutil
import signal
import subprocess
import sys
import time

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(SCRIPTS / "profile"), str(SCRIPTS / "interop")]

from capture import check_stop, output_directory, probe, request_stop, system_time_command
from fixtures import MIB, make_fixture_files
from interop import CaseError, Clients, RQBIT_VERSION, find_rqbit, libtorrent_version, load_libtorrent

from compare_clients import PEER_LIMIT, measure_case
from compare_inputs import (LOOPBACK_FILE, UBUNTU_ISO, check_disk, guard_live,
                            prepare_loopback, prepare_ubuntu)
from compare_results import Run, write_reports

CLIENTS = ("nt", "libtorrent", "rqbit", "qbittorrent")
LIBTORRENT_VERSION = "2.1.3"
DEFAULT_SIZE = 38 * 1024**3 // 10


def count(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("expected a positive count")
    return number


def nonnegative(value):
    number = float(value)
    if not math.isfinite(number) or number < 0:
        raise argparse.ArgumentTypeError("expected a finite, non-negative number")
    return number


def size_mib(value):
    size = nonnegative(value) * MIB
    if not math.isfinite(size) or not 1 <= size < 2**63:
        raise argparse.ArgumentTypeError("expected a size of at least one byte and below 8 EiB")
    return int(size)


def arguments(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nt", type=Path, help="path to the release nt executable")
    parser.add_argument("--out", type=Path, help="new or empty results directory on the test filesystem")
    parser.add_argument("--size-mib", dest="size_bytes", type=size_mib, default=DEFAULT_SIZE,
                        help="loopback payload size in MiB (default 3.8 GiB)")
    parser.add_argument("--repetitions", type=count, default=3)
    parser.add_argument("--cooldown", type=nonnegative, default=5.0,
                        help="seconds between trials (default 5)")
    parser.add_argument("--timeout", type=count, help="seconds per stage (default 300 / 1800)")
    parser.add_argument("--random-seed", type=int, help="reproduce the order of trials")
    parser.add_argument("--real-swarm", action="store_true", help="select the public Ubuntu Desktop swarm")
    parser.add_argument("--i-understand-this-uses-the-public-network", action="store_true",
                        help="acknowledge that a live Ubuntu run contacts public trackers and peers")
    parser.add_argument("--keep", action="store_true", help="keep the seed and all trial payloads")
    parser.add_argument("--dry-run", action="store_true", help="run offline with synthetic measurements")
    args = parser.parse_args(argv)
    acknowledged = args.i_understand_this_uses_the_public_network
    if args.real_swarm and not (acknowledged or args.dry_run):
        parser.error("--real-swarm requires --i-understand-this-uses-the-public-network")
    if acknowledged and not args.real_swarm:
        parser.error("--i-understand-this-uses-the-public-network requires --real-swarm")
    if not args.nt and not args.dry_run:
        parser.error("--nt is required for a live comparison")
    if args.timeout is None:
        args.timeout = 1800 if args.real_swarm else 300
    if args.random_seed is None:
        args.random_seed = secrets.randbits(64)
    return args


def trial_order(clients, repetitions, random_seed):
    rng = random.Random(random_seed)
    for round_number in range(1, repetitions + 1):
        order = list(clients)
        rng.shuffle(order)
        for position, client in enumerate(order, 1):
            yield round_number, position, client


def cooldown(seconds):
    end = time.monotonic() + seconds
    while (remaining := end - time.monotonic()) > 0:
        check_stop()
        time.sleep(min(0.2, remaining))


def setup_clients(args, system, directory):
    nt = args.nt.resolve()
    if not nt.is_file() or not os.access(nt, os.X_OK):
        raise RuntimeError(f"--nt must point to an executable release binary: {nt}")
    lt = load_libtorrent()
    version = libtorrent_version(lt)
    if version.split(".", 3)[:3] != LIBTORRENT_VERSION.split("."):
        raise RuntimeError(f"expected libtorrent {LIBTORRENT_VERSION}, found {version!r}; "
                           "install the pinned Python binding listed in the README")
    rqbit = find_rqbit()
    timer = probe([*system_time_command(system), "-o", os.devnull, "/usr/bin/true"])
    if timer is None or timer.returncode:
        raise RuntimeError("system time unavailable (macOS time -l or GNU time -v on Linux required)")
    allowlist = directory / "loopback-allowlist.txt"
    if not args.real_swarm:
        allowlist.write_text("loopback:127.0.0.1-127.0.0.1\n", encoding="ascii")
    qbit = shutil.which("qbittorrent-nox")
    if qbit:
        qbit = Path(qbit).resolve()
    return lt, Clients(nt, rqbit, allowlist), qbit


def synthetic_runs(directory, args, scenario, runs):
    fixture_dir = directory / "synthetic"
    fixture_dir.mkdir()
    seed = fixture_dir / "seed"
    try:
        fixture = make_fixture_files(fixture_dir, {LOOPBACK_FILE: 65536}, check_stop)
        fixture.verify(fixture.seed_dir, check_stop)
        rng = random.Random(args.random_seed)
        size = 6 * 1024**3 if args.real_swarm else args.size_bytes
        for round_number, order, name in trial_order(CLIENTS, args.repetitions, args.random_seed):
            check_stop()
            run = Run(scenario, name, round_number, order, size)
            wall = 5 + rng.random() + CLIENTS.index(name) / 2
            process_wall = wall + 0.2 if name == "qbittorrent" else wall
            raw = (f"{process_wall:.2f} real 2.25 user 0.75 sys\n"
                   f"{int(wall * 30 * MIB)} maximum resident set size\n")
            run.record_time(raw, wall if name == "qbittorrent" else None)
            run.status, run.sha256_verified = "PASS", True
            runs.append(run)
    finally:
        if not args.keep and seed.exists():
            shutil.rmtree(seed)


def live_runs(directory, args, system, scenario, runs, notes, metadata):
    lt, clients, qbit = setup_clients(args, system, directory)
    names = CLIENTS if qbit else CLIENTS[:-1]
    if not qbit:
        note = "Skipped qbittorrent because qbittorrent-nox was absent from PATH."
        notes.append(note)
        print(note, flush=True)

    metadata.update(nt=str(clients.nt), nt_sha256=hashlib.sha256(clients.nt.read_bytes()).hexdigest(),
                    libtorrent=libtorrent_version(lt), python=sys.version.split()[0],
                    rqbit=str(clients.rqbit), rqbit_version=RQBIT_VERSION, peer_limit=PEER_LIMIT,
                    qbittorrent=str(qbit) if qbit else None)
    inputs_dir = directory / "inputs"
    inputs_dir.mkdir()
    try:
        copies = args.repetitions * len(names) if args.keep else 1
        if args.real_swarm:
            inputs = prepare_ubuntu(lt, inputs_dir)
            check_disk(directory, copies * inputs.fixture.size)
            metadata["iso"] = UBUNTU_ISO
        else:
            check_disk(directory, (copies + 1) * args.size_bytes)
            inputs = prepare_loopback(lt, inputs_dir, args.size_bytes)
        metadata["payload_bytes"] = inputs.fixture.size
        metadata["torrent"] = str(inputs.torrent.relative_to(directory))
        size = inputs.fixture.size
        for index, (round_number, order, name) in enumerate(
                trial_order(names, args.repetitions, args.random_seed), 1):
            check_stop()
            if index > 1:
                cooldown(args.cooldown)
            check_disk(directory, size)
            case = directory / f"round-{round_number:03d}" / f"{order:02d}-{name}"
            download = case / "download"
            download.mkdir(parents=True)
            run = Run(scenario, name, round_number, order, size)
            runs.append(run)
            print(f"Round {round_number}, trial {order}: {name}", flush=True)
            try:
                raw, completion_s = measure_case(name, clients, qbit, inputs, case, system,
                                                 args.real_swarm, args.timeout)
                run.record_time(raw, completion_s)
                inputs.fixture.verify(download, check_stop)
                run.status, run.sha256_verified = "PASS", True
            except (CaseError, OSError, RuntimeError, ValueError) as error:
                run.error = str(error)
            except KeyboardInterrupt:
                run.status, run.error = "INTERRUPTED", "interrupted by signal"
                raise
            finally:
                if not args.keep:
                    shutil.rmtree(download)
            print(f"  {run.status}" + (f"  {run.error}" if run.error else ""), flush=True)
    finally:
        seed = inputs_dir / "seed"
        if not args.keep and seed.exists():
            shutil.rmtree(seed)


def main(argv):
    args = arguments(argv)
    system = platform.system()
    if not args.dry_run:
        guard_live(system, args.real_swarm, os.environ)
    directory = output_directory(args.out, prefix="nt-compare-")
    scenario = "ubuntu" if args.real_swarm else "loopback"
    metadata = {"scenario": scenario, "synthetic": args.dry_run, "platform": platform.platform(),
                "random_seed": args.random_seed, "repetitions": args.repetitions,
                "timeout_s": args.timeout, "cooldown_s": args.cooldown, "keep": args.keep}
    manifest = directory / "run.json"
    with manifest.open("x", encoding="utf-8") as stream:
        json.dump(metadata, stream, indent=2)
        stream.write("\n")
    print(f"Results directory: {directory}", flush=True)
    runs = []
    notes = [f"Trial order used seed `{args.random_seed}`."]
    try:
        if args.dry_run:
            synthetic_runs(directory, args, scenario, runs)
        else:
            live_runs(directory, args, system, scenario, runs, notes, metadata)
    finally:
        manifest.write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
        print(write_reports(directory, runs, synthetic=args.dry_run, notes=notes))
    return int(any(run.status != "PASS" for run in runs))


if __name__ == "__main__":
    os.umask(0o077)
    os.environ["LC_ALL"] = "C"
    for signum in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(signum, request_stop)
    try:
        sys.exit(main(sys.argv[1:]))
    except KeyboardInterrupt:
        sys.exit(130)
    except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as error:
        sys.exit(f"compare: {error}")
