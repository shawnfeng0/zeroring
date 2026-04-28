#!/usr/bin/env python3

import argparse
import csv
import io
import statistics
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterable, List, Tuple


DEFAULT_QUEUES = ("mpmc_slot", "mpmc_varslot")
DEFAULT_PAYLOADS = (16, 64, 256)
DEFAULT_CONFIGS = ((4, 4), (8, 8), (16, 16))


@dataclass(frozen=True)
class CaseKey:
    queue: str
    payload_bytes: int
    producers: int
    consumers: int


@dataclass
class CaseStats:
    throughput_mps: float
    p50_us: float
    p99_us: float
    status: str


@dataclass
class AveragedStats:
    throughput_mps: float
    p50_us: float
    p99_us: float
    status: str


@dataclass
class ComparisonRow:
    key: CaseKey
    before: AveragedStats
    after: AveragedStats

    @property
    def throughput_delta_pct(self) -> float:
        if self.before.throughput_mps == 0.0:
            return float("nan")
        return (self.after.throughput_mps - self.before.throughput_mps) / self.before.throughput_mps * 100.0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Focused before/after benchmark comparison for SlotMq / VarSlotMq notify tuning")
    parser.add_argument("--before-bin", required=True, help="Path to baseline zeroring_bench executable")
    parser.add_argument("--after-bin", required=True, help="Path to candidate zeroring_bench executable")
    parser.add_argument("--messages", type=int, default=50000, help="messages per producer for each benchmark run")
    parser.add_argument("--sample-stride", type=int, default=50000, help="latency sample stride passed to zeroring_bench")
    parser.add_argument("--capacity", type=int, default=65536, help="queue capacity passed to zeroring_bench")
    parser.add_argument("--repetitions", type=int, default=3, help="number of repeated runs per side")
    parser.add_argument("--queues", default=",".join(DEFAULT_QUEUES), help="comma-separated queue names to include")
    parser.add_argument("--payloads", default=",".join(str(x) for x in DEFAULT_PAYLOADS), help="comma-separated payload sizes")
    parser.add_argument(
        "--configs",
        default=",".join(f"{p}x{c}" for p, c in DEFAULT_CONFIGS),
        help="comma-separated producer x consumer configs, e.g. 4x4,8x8,16x16",
    )
    parser.add_argument("--csv", help="optional output CSV path for the focused summary")
    return parser.parse_args()


def parse_configs(raw: str) -> Tuple[Tuple[int, int], ...]:
    configs = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        producers, consumers = item.lower().split("x", 1)
        configs.append((int(producers), int(consumers)))
    if not configs:
        raise ValueError("at least one config must be provided")
    return tuple(configs)


def parse_int_list(raw: str) -> Tuple[int, ...]:
    values = tuple(int(x.strip()) for x in raw.split(",") if x.strip())
    if not values:
        raise ValueError("expected at least one integer value")
    return values


def parse_str_list(raw: str) -> Tuple[str, ...]:
    values = tuple(x.strip() for x in raw.split(",") if x.strip())
    if not values:
        raise ValueError("expected at least one string value")
    return values


def parse_benchmark_output(stdout: str) -> Dict[CaseKey, CaseStats]:
    lines = [line.strip() for line in stdout.splitlines() if line.strip()]
    try:
        start = next(i for i, line in enumerate(lines) if line.startswith("queue,"))
    except StopIteration as exc:
        raise RuntimeError("benchmark output did not contain CSV header") from exc

    reader = csv.DictReader(io.StringIO("\n".join(lines[start:])))
    results: Dict[CaseKey, CaseStats] = {}
    for row in reader:
        key = CaseKey(
            queue=row["queue"],
            payload_bytes=int(row["payload_bytes"]),
            producers=int(row["producers"]),
            consumers=int(row["consumers"]),
        )
        results[key] = CaseStats(
            throughput_mps=float(row["throughput_mps"]),
            p50_us=float(row["p50_us"]),
            p99_us=float(row["p99_us"]),
            status=row["status"],
        )
    return results


def run_benchmark(binary: Path, messages: int, sample_stride: int, capacity: int) -> Dict[CaseKey, CaseStats]:
    cmd = [
        str(binary),
        f"--messages={messages}",
        f"--sample-stride={sample_stride}",
        f"--capacity={capacity}",
    ]
    completed = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return parse_benchmark_output(completed.stdout)


def average_stats(stats: List[CaseStats]) -> AveragedStats:
    if not stats:
        raise ValueError("cannot average empty stats list")
    statuses = {s.status for s in stats}
    status = stats[0].status if len(statuses) == 1 else "MIXED"
    return AveragedStats(
        throughput_mps=statistics.mean(s.throughput_mps for s in stats),
        p50_us=statistics.mean(s.p50_us for s in stats),
        p99_us=statistics.mean(s.p99_us for s in stats),
        status=status,
    )


def collect_runs(binary: Path, repetitions: int, messages: int, sample_stride: int, capacity: int) -> List[Dict[CaseKey, CaseStats]]:
    runs = []
    for index in range(repetitions):
        print(f"[{binary.name}] run {index + 1}/{repetitions}", file=sys.stderr)
        runs.append(run_benchmark(binary, messages=messages, sample_stride=sample_stride, capacity=capacity))
    return runs


def build_comparison(
    before_runs: List[Dict[CaseKey, CaseStats]],
    after_runs: List[Dict[CaseKey, CaseStats]],
    wanted_keys: Iterable[CaseKey],
) -> List[ComparisonRow]:
    rows = []
    for key in wanted_keys:
        before_stats = [run[key] for run in before_runs]
        after_stats = [run[key] for run in after_runs]
        rows.append(ComparisonRow(key=key, before=average_stats(before_stats), after=average_stats(after_stats)))
    return rows


def print_summary(rows: List[ComparisonRow]) -> None:
    print(
        "queue,payload_bytes,producers,consumers,"
        "throughput_before_avg,throughput_after_avg,throughput_delta_pct,"
        "p50_before_avg,p50_after_avg,p99_before_avg,p99_after_avg,status_before,status_after"
    )
    for row in rows:
        print(
            f"{row.key.queue},{row.key.payload_bytes},{row.key.producers},{row.key.consumers},"
            f"{row.before.throughput_mps:.2f},{row.after.throughput_mps:.2f},{row.throughput_delta_pct:.2f},"
            f"{row.before.p50_us:.2f},{row.after.p50_us:.2f},{row.before.p99_us:.2f},{row.after.p99_us:.2f},"
            f"{row.before.status},{row.after.status}"
        )


def write_csv(path: Path, rows: List[ComparisonRow]) -> None:
    with path.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "queue",
                "payload_bytes",
                "producers",
                "consumers",
                "throughput_before_avg",
                "throughput_after_avg",
                "throughput_delta_pct",
                "p50_before_avg",
                "p50_after_avg",
                "p99_before_avg",
                "p99_after_avg",
                "status_before",
                "status_after",
            ]
        )
        for row in rows:
            writer.writerow(
                [
                    row.key.queue,
                    row.key.payload_bytes,
                    row.key.producers,
                    row.key.consumers,
                    f"{row.before.throughput_mps:.2f}",
                    f"{row.after.throughput_mps:.2f}",
                    f"{row.throughput_delta_pct:.2f}",
                    f"{row.before.p50_us:.2f}",
                    f"{row.after.p50_us:.2f}",
                    f"{row.before.p99_us:.2f}",
                    f"{row.after.p99_us:.2f}",
                    row.before.status,
                    row.after.status,
                ]
            )


def main() -> int:
    args = parse_args()
    before_bin = Path(args.before_bin)
    after_bin = Path(args.after_bin)
    if not before_bin.is_file():
        raise FileNotFoundError(f"before binary not found: {before_bin}")
    if not after_bin.is_file():
        raise FileNotFoundError(f"after binary not found: {after_bin}")

    queues = parse_str_list(args.queues)
    payloads = parse_int_list(args.payloads)
    configs = parse_configs(args.configs)
    wanted_keys = [CaseKey(queue=q, payload_bytes=p, producers=prod, consumers=cons) for q in queues for p in payloads for prod, cons in configs]

    before_runs = collect_runs(before_bin, args.repetitions, args.messages, args.sample_stride, args.capacity)
    after_runs = collect_runs(after_bin, args.repetitions, args.messages, args.sample_stride, args.capacity)
    rows = build_comparison(before_runs, after_runs, wanted_keys)
    print_summary(rows)

    if args.csv:
        path = Path(args.csv)
        path.parent.mkdir(parents=True, exist_ok=True)
        write_csv(path, rows)
        print(f"CSV written to: {path}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

