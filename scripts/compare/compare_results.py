"""Raw comparison measurements and verified-only aggregates."""

import csv
from dataclasses import asdict, dataclass, fields
import math
from pathlib import Path
from statistics import median

from fixtures import MIB
from report import parse_time

METRICS = (
    ("wall_s", "Wall (s)"), ("average_mib_s", "MiB/s"),
    ("cpu_s", "CPU (s)"), ("peak_rss_mib", "Peak RSS (MiB)"),
)


@dataclass
class Run:
    scenario: str
    client: str
    round: int
    order: int
    size_bytes: int
    status: str = "FAIL"
    sha256_verified: bool = False
    wall_s: float | None = None
    process_wall_s: float | None = None
    user_s: float | None = None
    sys_s: float | None = None
    cpu_s: float | None = None
    peak_rss_bytes: int | None = None
    error: str = ""

    @property
    def average_mib_s(self):
        return self.size_bytes / MIB / self.wall_s if self.wall_s else None

    @property
    def peak_rss_mib(self):
        return self.peak_rss_bytes / MIB if self.peak_rss_bytes is not None else None

    def record_time(self, raw, completion_s=None):
        timing = parse_time(raw)
        required = {"wall", "user", "sys", "rss"}
        if (not required.issubset(timing) or not all(math.isfinite(timing[key]) for key in required)
                or timing["wall"] <= 0 or timing["rss"] <= 0):
            raise ValueError("missing or invalid wall, CPU or RSS measurements in time.txt")
        if completion_s is not None and (not math.isfinite(completion_s) or completion_s <= 0):
            raise ValueError("invalid download completion time")
        self.process_wall_s = timing["wall"]
        self.wall_s = completion_s if completion_s is not None else self.process_wall_s
        self.user_s, self.sys_s = timing["user"], timing["sys"]
        self.cpu_s = self.user_s + self.sys_s
        self.peak_rss_bytes = timing["rss"]


def aggregate(runs):
    groups = {}
    for run in runs:
        groups.setdefault((run.scenario, run.client), []).append(run)

    for (scenario, client), group in sorted(groups.items()):
        verified = [run for run in group if run.status == "PASS" and run.sha256_verified]
        summary = {"scenario": scenario, "client": client, "verified": len(verified),
                   "attempts": len(group)}
        for metric, _ in METRICS:
            numbers = [value for run in verified if (value := getattr(run, metric)) is not None]
            for suffix, reducer in (("median", median), ("min", min), ("max", max)):
                summary[f"{metric}_{suffix}"] = reducer(numbers) if numbers else None
        yield summary


def write_csv(path, columns, rows):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, columns)
        writer.writeheader()
        writer.writerows(rows)


def markdown(rows, synthetic, notes):
    heading = "# Client comparison (synthetic data)" if synthetic else "# Client comparison"
    headings = ["Scenario", "Client", "Verified / attempts", *(label for _, label in METRICS)]
    lines = [heading, "", "Values are median [min, max] over SHA-256-verified runs.", "",
             "| " + " | ".join(headings) + " |",
             "| --- | --- | ---: |" + " ---: |" * len(METRICS)]
    for row in rows:
        cells = [row["scenario"], row["client"], f"{row['verified']} / {row['attempts']}"]
        for metric, _ in METRICS:
            middle, low, high = (row[f"{metric}_{suffix}"] for suffix in ("median", "min", "max"))
            cells.append(f"{middle:.2f} [{low:.2f}, {high:.2f}]" if middle is not None else "—")
        lines.append("| " + " | ".join(cells) + " |")
    if notes:
        lines.extend(["", *notes])
    return "\n".join(lines) + "\n"


def write_reports(directory: Path, runs, *, synthetic=False, notes=()):
    summary = list(aggregate(runs))
    write_csv(directory / "runs.csv",
              [*(field.name for field in fields(Run)), "average_mib_s", "synthetic"],
              (dict(asdict(run), average_mib_s=run.average_mib_s, synthetic=synthetic)
               for run in runs))
    write_csv(directory / "summary.csv",
              ["scenario", "client", "verified", "attempts",
               *(f"{metric}_{suffix}" for metric, _ in METRICS
                 for suffix in ("median", "min", "max")), "synthetic"],
              (dict(row, synthetic=synthetic) for row in summary))
    report = markdown(summary, synthetic, notes)
    (directory / "results.md").write_text(report, encoding="utf-8")
    return report
