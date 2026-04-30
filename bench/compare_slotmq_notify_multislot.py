#!/usr/bin/env python3

import argparse
import csv
import io
import statistics
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class CaseKey:
    reserve_size: int
    capacity: int
    producers: int
    consumers: int


@dataclass
class CaseStats:
    throughput_mps: float
    p50_us: float
    p99_us: float


@dataclass
class ComparisonRow:
    key: CaseKey
    before: CaseStats
    after: CaseStats

    @property
    def throughput_delta_pct(self) -> float:
        if self.before.throughput_mps == 0.0:
            return float("nan")
        return (self.after.throughput_mps - self.before.throughput_mps) / self.before.throughput_mps * 100.0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Compare two slotmq_notify_compare binaries")
    parser.add_argument("--before-bin", required=True)
    parser.add_argument("--after-bin", required=True)
    parser.add_argument("--messages", type=int, default=20000)
    parser.add_argument("--sample-stride", type=int, default=20000)
    parser.add_argument("--reserve-sizes", default="2,4,8")
    parser.add_argument("--capacities", default="32,64")
    parser.add_argument("--configs", default="4x4,8x8")
    parser.add_argument("--repetitions", type=int, default=2)
    parser.add_argument("--csv")
    return parser.parse_args()


def parse_output(stdout: str) -> dict[CaseKey, CaseStats]:
    lines = [line.strip() for line in stdout.splitlines() if line.strip()]
    start = next(i for i, line in enumerate(lines) if line.startswith("mode,"))
    reader = csv.DictReader(io.StringIO("\n".join(lines[start:])))
    rows: dict[CaseKey, CaseStats] = {}
    for row in reader:
        if row["mode"] != "notify_on":
            continue
        key = CaseKey(
            reserve_size=int(row["reserve_size"]),
            capacity=int(row["capacity"]),
            producers=int(row["producers"]),
            consumers=int(row["consumers"]),
        )
        rows[key] = CaseStats(
            throughput_mps=float(row["throughput_mps"]),
            p50_us=float(row["p50_us"]),
            p99_us=float(row["p99_us"]),
        )
    return rows


def run_once(binary: Path, args: argparse.Namespace) -> dict[CaseKey, CaseStats]:
    cmd = [
        str(binary),
        f"--messages={args.messages}",
        f"--sample-stride={args.sample_stride}",
        f"--reserve-sizes={args.reserve_sizes}",
        f"--capacities={args.capacities}",
        f"--configs={args.configs}",
        "--notify-on-only",
    ]
    completed = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return parse_output(completed.stdout)


def avg_stats(values: list[CaseStats]) -> CaseStats:
    return CaseStats(
        throughput_mps=statistics.mean(v.throughput_mps for v in values),
        p50_us=statistics.mean(v.p50_us for v in values),
        p99_us=statistics.mean(v.p99_us for v in values),
    )


def main() -> int:
    args = parse_args()
    before_bin = Path(args.before_bin)
    after_bin = Path(args.after_bin)

    before_runs = []
    after_runs = []
    for index in range(args.repetitions):
        print(f"[{before_bin.name}] run {index + 1}/{args.repetitions}", file=sys.stderr)
        before_runs.append(run_once(before_bin, args))
    for index in range(args.repetitions):
        print(f"[{after_bin.name}] run {index + 1}/{args.repetitions}", file=sys.stderr)
        after_runs.append(run_once(after_bin, args))

    keys = sorted(before_runs[0].keys(), key=lambda k: (k.reserve_size, k.capacity, k.producers, k.consumers))
    rows: list[ComparisonRow] = []
    for key in keys:
        rows.append(
            ComparisonRow(
                key=key,
                before=avg_stats([run[key] for run in before_runs]),
                after=avg_stats([run[key] for run in after_runs]),
            )
        )

    print(
        "reserve_size,capacity,producers,consumers,"
        "throughput_before_avg,throughput_after_avg,throughput_delta_pct,"
        "p50_before_avg,p50_after_avg,p99_before_avg,p99_after_avg"
    )
    for row in rows:
        print(
            f"{row.key.reserve_size},{row.key.capacity},{row.key.producers},{row.key.consumers},"
            f"{row.before.throughput_mps:.2f},{row.after.throughput_mps:.2f},{row.throughput_delta_pct:.2f},"
            f"{row.before.p50_us:.2f},{row.after.p50_us:.2f},{row.before.p99_us:.2f},{row.after.p99_us:.2f}"
        )

    if args.csv:
        output = Path(args.csv)
        output.parent.mkdir(parents=True, exist_ok=True)
        with output.open("w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow([
                "reserve_size", "capacity", "producers", "consumers",
                "throughput_before_avg", "throughput_after_avg", "throughput_delta_pct",
                "p50_before_avg", "p50_after_avg", "p99_before_avg", "p99_after_avg",
            ])
            for row in rows:
                writer.writerow([
                    row.key.reserve_size, row.key.capacity, row.key.producers, row.key.consumers,
                    f"{row.before.throughput_mps:.2f}", f"{row.after.throughput_mps:.2f}", f"{row.throughput_delta_pct:.2f}",
                    f"{row.before.p50_us:.2f}", f"{row.after.p50_us:.2f}", f"{row.before.p99_us:.2f}", f"{row.after.p99_us:.2f}",
                ])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

