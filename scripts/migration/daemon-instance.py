#!/usr/bin/env python3
"""Print the identity of a running Linux daemon for migration reconciliation."""

import argparse
import json
from pathlib import Path
import subprocess


def main_pid(unit):
    value = subprocess.check_output(
        ["systemctl", "show", unit, "--property=MainPID", "--value"],
        text=True,
        timeout=10,
    )
    pid = int(value.strip())
    if pid <= 0:
        raise RuntimeError(f"{unit} has no running main process")
    return pid


def process_identity(pid, proc=Path("/proc")):
    # The comm field can contain spaces and parentheses. The remaining fields
    # start with state (field 3); starttime is field 22.
    fields = (proc / str(pid) / "stat").read_text().rsplit(")", 1)[1].split()
    if fields[0] in ("Z", "X"):
        raise RuntimeError("the daemon process has exited")
    return {
        "boot_id": (proc / "sys/kernel/random/boot_id").read_text().strip(),
        "pid": pid,
        "start_ticks": int(fields[19]),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--unit", default="ntd.service")
    group.add_argument("--pid", type=int)
    args = parser.parse_args()
    pid = args.pid if args.pid is not None else main_pid(args.unit)
    before = process_identity(pid)
    # Avoid returning an old identity when systemd replaces the daemon during
    # observation. A process disappearing or a PID being reused also fails.
    current_pid = args.pid if args.pid is not None else main_pid(args.unit)
    if current_pid != pid or process_identity(pid) != before:
        raise RuntimeError("the daemon changed during identity observation")
    print(json.dumps(before))


if __name__ == "__main__":
    main()
