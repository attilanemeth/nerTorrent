"""Check nt against libtorrent 2.1.3 and rqbit 9.1.0 on IPv4 loopback."""

import argparse
from contextlib import redirect_stdout
from dataclasses import dataclass
from functools import partial
from http.client import HTTPException
from itertools import product
import math
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time

from fixtures import MIB, PIECE_SIZE, make_fixture_files, validate_metadata
from interop import (
    CaseError, Clients, HOST, POLL_INTERVAL, PORT, RQBIT_PEER, cargo_exe,
    child, child_env, expand_creator, find_rqbit, libtorrent_version, load_libtorrent, logged_port,
    remaining_time, require_loopback, require_running, run_case, terminate, wait_for_seed,
)

VERSIONS = {"v1": (True, False), "hybrid": (True, True), "v2": (False, True)}
LAYOUTS = ("single", "multi")
TRANSPORTS = ("tcp", "utp")
FOREIGN_CLIENTS = ("libtorrent", "rqbit")
RQBIT_UTP = re.compile(rb"Listening on UDP 127\.0\.0\.1:" + PORT)
NT_LISTEN = {
    "tcp": re.compile(rb"(?m)^listening on 127\.0\.0\.1:" + PORT + rb"$"),
    "utp": re.compile(rb"(?m)^UDP listening on 127\.0\.0\.1:" + PORT + rb"$"),
}


@dataclass(frozen=True)
class Cell:
    layout: str
    version: str
    transport: str
    client: str
    nt_seeds: bool

    @property
    def format_label(self):
        return "v2-only" if self.version == "v2" else self.version

    @property
    def peers(self):
        return ("nt", self.client) if self.nt_seeds else (self.client, "nt")

    @property
    def path(self):
        seeder, leecher = self.peers
        return Path(self.layout, self.format_label, self.transport, f"{seeder}-to-{leecher}")

    def columns(self):
        transport = "TCP" if self.transport == "tcp" else "uTP"
        return (self.layout, self.format_label, transport, self.client, " → ".join(self.peers))


@dataclass(frozen=True)
class Result:
    cell: Cell
    status: str
    seconds: float
    detail: str


def generate_matrix():
    return [Cell(*values) for values in product(
        LAYOUTS, VERSIONS, TRANSPORTS, FOREIGN_CLIENTS, (True, False),
    )]


def markdown_table(headers, rows):
    def line(values):
        return "| " + " | ".join(str(value).replace("|", r"\|").replace("\n", " ")
                                 for value in values) + " |"

    return "\n".join((line(headers), line(["---"] * len(headers)), *(line(row) for row in rows))) + "\n"


COLUMNS = ("Layout", "Format", "Transport", "Client", "Seeder → Leecher")


def summarize(results):
    report = markdown_table((*COLUMNS, "Result", "Seconds", "Details"), (
        (*r.cell.columns(), r.status, f"{r.seconds:.2f}", r.detail) for r in results
    ))
    return report, int(any(r.status == "FAIL" for r in results))


def fixture_sizes(layout, version, size_mib):
    size = size_mib * MIB
    if layout == "single":
        return {"single.bin": size + 103}
    files = {
        "multi/01-prefix.bin": 17,
        "multi/nested/02-middle.bin": PIECE_SIZE + 3,
        "multi/nested/03-payload.bin": size - PIECE_SIZE + 103,
    }
    if version != "v2":
        files["multi/00-empty.bin"] = 0
    return files


def prepare_fixture(lt, directory, layout, version, size_mib, creator, deadline):
    def check_time():
        return remaining_time(deadline, "fixture creation or validation")

    fixture = make_fixture_files(directory, fixture_sizes(layout, version, size_mib), check_time)
    fixture.verify(fixture.seed_dir, check_time)
    source = fixture.seed_dir / ("single.bin" if layout == "single" else "multi")
    torrent = directory / f"{version}.torrent"
    log = directory / "create.log"
    command = creator(source, torrent, version, PIECE_SIZE)
    with child(command, log, matrix_env()) as process:
        if status := process.wait(timeout=check_time()):
            raise CaseError(f"nt create exited with status {status}, see {log}")
    info = validate_metadata(lt, torrent.read_bytes(), allow_v2_only=True)
    hashes = info.info_hashes()
    if (hashes.has_v1(), hashes.has_v2()) != VERSIONS[version]:
        raise CaseError(f"expected {version} info hashes in {torrent}")
    storage = info.files()
    files = {storage.file_path(i): storage.file_size(i) for i in range(storage.num_files())
             if not storage.file_flags(i) & storage.flag_pad_file}
    if info.piece_length() != PIECE_SIZE or files != {p: f.size for p, f in fixture.files.items()}:
        raise CaseError(f"unexpected piece length or payload file layout in {torrent}")
    check_time()
    return fixture, torrent


def matrix_env():
    return {key: value for key, value in child_env().items() if not key.lower().endswith("_proxy")}


def nt_create(nt, source, output, version, size):
    return [nt, "create", source, "-o", output, f"--{version}", "--piece-size", str(size),
            "--private", "--no-date"]


def rqbit_help(rqbit):
    result = subprocess.run([rqbit, "--help"], env=matrix_env(), capture_output=True,
                            text=True, timeout=10, check=True)
    return set(re.findall(r"--[\w-]+", result.stdout))


def unsupported_reason(cell, switches):
    if cell.client != "rqbit":
        return None
    if cell.version == "v2":
        # librqbit-core 9.1.0 parses TorrentMetaV1Info and requires the v1 `pieces` field.
        return "rqbit 9.1.0 requires v1 piece hashes"
    if cell.transport == "utp":
        required = {"--experimental-enable-utp-listen", "--disable-tcp-listen"}
        if cell.nt_seeds:
            required.add("--disable-tcp-connect")
        if missing := required - switches:
            return f"rqbit cannot select uTP for this role (missing {', '.join(sorted(missing))})"
    return None


@dataclass(frozen=True)
class MatrixPeers:
    legacy: Clients
    cell: Cell

    def command(self, name, torrent, directory, peer_port=None):
        utp = self.cell.transport == "utp"
        env = matrix_env()
        if name == "nt":
            command = [
                self.legacy.nt, "download", torrent, "-o", directory, "--listen", f"{HOST}:0",
                "--no-trackers", "--no-dht", "--no-portmap", "--no-state",
                "--encryption", "disabled", "--utp", "prefer" if utp else "disabled",
            ]
            command += ["--seed"] if peer_port is None else ["--peer", f"{HOST}:{peer_port}"]
            return command, env

        command, _ = self.legacy.command(name, torrent, directory, peer_port)
        if name == "libtorrent":
            command += ["--transport", self.cell.transport]
            if self.cell.version == "v2":
                command += ["--allow-v2-only"]
        elif utp:
            flags = ["--experimental-enable-utp-listen"]
            if peer_port is None:
                flags += ["--disable-tcp-listen"]
            else:
                flags += ["--disable-tcp-connect"]
            command[1:1] = flags
        return command, env

    def wait_for_seed(self, process, name, log, deadline):
        if name != "nt":
            peer = RQBIT_UTP if self.cell.transport == "utp" else RQBIT_PEER
            return wait_for_seed(process, name, log, deadline, rqbit_peer=peer)

        while True:
            remaining = remaining_time(deadline, "nt seed startup/checking")
            require_running(process, name, log.name)
            output = log.read_bytes()
            if b"\rseeding " in output:
                if port := logged_port(NT_LISTEN[self.cell.transport], output):
                    return port
                raise CaseError(f"nt has no loopback {self.cell.transport} listener (see {log.name})")
            time.sleep(min(POLL_INTERVAL, remaining))


def execute_cell(root, cell, clients, switches, timeout, prepared, fixture_error):
    directory = root / "cases" / cell.path
    directory.mkdir(parents=True)
    start = time.monotonic()
    try:
        if fixture_error:
            raise CaseError(fixture_error)
        if reason := unsupported_reason(cell, switches):
            status, detail = "UNSUPPORTED", reason
        else:
            fixture, torrent = prepared
            peers = MatrixPeers(clients, cell)
            run_case(peers, directory, fixture, torrent, *cell.peers, start + timeout,
                     seed_wait=peers.wait_for_seed)
            status, detail = "PASS", f"{len(fixture.files)} files matched SHA-256"
    except (CaseError, HTTPException, KeyError, OSError, ValueError) as error:
        status, detail = "FAIL", str(error)
    seconds = time.monotonic() - start
    (directory / "result.log").write_text(f"{status} ({seconds:.2f}s) {detail}\n", encoding="utf-8")
    return Result(cell, status, seconds, detail)


def live_run(args, cells):
    lt = load_libtorrent()
    version = libtorrent_version(lt)
    if not re.fullmatch(r"2\.1\.3(?:\.0)?", version):
        raise RuntimeError(f"The full matrix requires libtorrent 2.1.3, found {version}.")
    rqbit = find_rqbit()
    switches = rqbit_help(rqbit)
    require_loopback()
    root = Path(tempfile.mkdtemp(prefix="nt-interop-matrix-")).resolve()
    print(f"Work directory: {root}", file=sys.stderr)
    if args.nt:
        if not (executable := shutil.which(args.nt)):
            raise RuntimeError(f"nt executable not found: {args.nt}")
        nt = Path(executable).resolve()
    else:
        with redirect_stdout(sys.stderr):
            nt = cargo_exe(root / "cargo.log", ["build", "--release", "-p", "nt-cli"], "bin", "nt")
    help_text = subprocess.run([nt, "download", "--help"], capture_output=True, text=True,
                               timeout=10, check=True).stdout
    if "--listen" not in help_text:
        raise RuntimeError("This nt does not support download --listen; rebuild nt from this checkout.")

    allowlist = root / "allowlist.txt"
    allowlist.write_text(f"loopback:{HOST}-{HOST}\n", encoding="ascii")
    clients = Clients(nt, rqbit, allowlist)
    creator = (partial(expand_creator, args.creator) if args.creator is not None
               else partial(nt_create, nt))
    fixtures = {}
    for cell in cells:
        key = (cell.layout, cell.version)
        if key not in fixtures:
            directory = root / "fixtures" / cell.layout / cell.format_label
            try:
                prepared = prepare_fixture(lt, directory, *key, args.size_mib, creator,
                                           time.monotonic() + args.timeout)
                fixtures[key] = (prepared, None)
            except (CaseError, RuntimeError, OSError, TypeError, ValueError, KeyError,
                    subprocess.TimeoutExpired) as error:
                fixtures[key] = (None, f"Fixture setup failed: {error} (see {directory})")

    results = []
    for cell in cells:
        print(f"Running {cell.path}", file=sys.stderr)
        results.append(execute_cell(root, cell, clients, switches, args.timeout,
                                    *fixtures[cell.layout, cell.version]))
    report, status = summarize(results)
    (root / "results.md").write_text(report, encoding="utf-8")
    print(report, end="")
    return status


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", help="list all cells without running clients")
    parser.add_argument("--size-mib", type=int, default=1, help="payload scale in MiB (default: 1)")
    parser.add_argument("--timeout", type=float, default=20, help="timeout in seconds per cell (default: 20)")
    parser.add_argument("--nt", default=os.environ.get("NT"), help="path to a built nt executable")
    parser.add_argument("--creator", metavar="CMD", help="nt create template with {source}, {output}, "
                        "{version} and {piece_size}, as in run.sh --created")
    args = parser.parse_args()
    if "CI" in os.environ or "GITHUB_ACTIONS" in os.environ:
        parser.error("the full interoperability matrix is disabled in CI")
    if args.size_mib <= 0:
        parser.error("--size-mib must be positive")
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("--timeout must be a positive finite number of seconds")

    cells = generate_matrix()
    if args.dry_run:
        rows = []
        for cell in cells:
            sizes = fixture_sizes(cell.layout, cell.version, args.size_mib)
            rows.append((*cell.columns(), sum(sizes.values()), len(sizes)))
        print(markdown_table((*COLUMNS, "Payload bytes", "Files"), rows), end="")
        return 0
    return live_run(args, cells)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    signal.signal(signal.SIGHUP, terminate)
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(130)
    except (OSError, RuntimeError, subprocess.SubprocessError, ValueError) as error:
        sys.exit(str(error))
