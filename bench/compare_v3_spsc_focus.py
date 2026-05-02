#!/usr/bin/env python3

import argparse
import csv
import re
import statistics
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List


METRIC_RE = re.compile(r"^(?P<name>[a-z0-9_]+),(?P<body>.+)$")
RATIO_RE = re.compile(r"^(?P<name>[a-z0-9_]+)=(?P<value>[0-9.]+)$")


@dataclass(frozen=True)
class MetricSample:
    best_mops: float
    mean_mops: float
    stddev_mops: float
    p95_mops: float
    median_mops: float


@dataclass(frozen=True)
class RatioSample:
    value: float


@dataclass(frozen=True)
class AveragedMetric:
    best_mops: float
    mean_mops: float
    stddev_mops: float
    p95_mops: float
    median_mops: float


@dataclass(frozen=True)
class AveragedRatio:
    value: float


@dataclass(frozen=True)
class MetricComparison:
    name: str
    before: AveragedMetric
    after: AveragedMetric

    @property
    def best_delta_pct(self) -> float:
        if self.before.best_mops == 0.0:
            return float("nan")
        return (self.after.best_mops - self.before.best_mops) / self.before.best_mops * 100.0

    @property
    def mean_delta_pct(self) -> float:
        if self.before.mean_mops == 0.0:
            return float("nan")
        return (self.after.mean_mops - self.before.mean_mops) / self.before.mean_mops * 100.0


@dataclass(frozen=True)
class RatioComparison:
    name: str
    before: AveragedRatio
    after: AveragedRatio

    @property
    def delta_pct(self) -> float:
        if self.before.value == 0.0:
            return float("nan")
        return (self.after.value - self.before.value) / self.before.value * 100.0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Focused before/after comparison for v3_spsc_optimizer_bench")
    parser.add_argument("--before-bin", required=True, help="path to baseline v3_spsc_optimizer_bench")
    parser.add_argument("--after-bin", required=True, help="path to candidate v3_spsc_optimizer_bench")
    parser.add_argument("--iters", type=int, default=2_000_000)
    parser.add_argument("--batch-iters", type=int, default=100_000)
    parser.add_argument("--batch-size", type=int, default=64)
    parser.add_argument("--capacity", type=int, default=4096)
    parser.add_argument("--runs", type=int, default=3, help="internal runs passed to each benchmark binary")
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--repetitions", type=int, default=3, help="number of external process repetitions per side")
    parser.add_argument("--timeout-sec", type=int, default=180)
    parser.add_argument("--csv", help="optional csv output path")
    parser.add_argument("--md", help="optional markdown output path")
    return parser.parse_args()


def run_once(binary: Path, args: argparse.Namespace) -> str:
    cmd = [
        "timeout",
        str(args.timeout_sec),
        str(binary),
        f"--iters={args.iters}",
        f"--batch-iters={args.batch_iters}",
        f"--batch-size={args.batch_size}",
        f"--capacity={args.capacity}",
        f"--runs={args.runs}",
        f"--warmup={args.warmup}",
    ]
    completed = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return completed.stdout


def parse_output(stdout: str) -> tuple[Dict[str, MetricSample], Dict[str, RatioSample]]:
    metrics: Dict[str, MetricSample] = {}
    ratios: Dict[str, RatioSample] = {}
    for raw_line in stdout.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        metric_match = METRIC_RE.match(line)
        if metric_match:
            fields: Dict[str, float] = {}
            for part in metric_match.group("body").split(","):
                if "=" not in part:
                    continue
                key, value = part.split("=", 1)
                try:
                    fields[key] = float(value)
                except ValueError:
                    continue
            if "best_mops" in fields:
                mean_mops = fields.get("mean_mops", fields["best_mops"])
                stddev_mops = fields.get("stddev_mops", 0.0)
                p95_mops = fields.get("p95_mops", fields["best_mops"])
                median_mops = fields.get("median_mops", mean_mops)
                metrics[metric_match.group("name")] = MetricSample(
                    best_mops=fields["best_mops"],
                    mean_mops=mean_mops,
                    stddev_mops=stddev_mops,
                    p95_mops=p95_mops,
                    median_mops=median_mops,
                )
            continue
        ratio_match = RATIO_RE.match(line)
        if ratio_match:
            ratios[ratio_match.group("name")] = RatioSample(value=float(ratio_match.group("value")))
    if not metrics:
        raise RuntimeError("failed to parse any metrics from benchmark output")
    return metrics, ratios


def collect(binary: Path, args: argparse.Namespace) -> tuple[List[Dict[str, MetricSample]], List[Dict[str, RatioSample]]]:
    metric_runs: List[Dict[str, MetricSample]] = []
    ratio_runs: List[Dict[str, RatioSample]] = []
    for index in range(args.repetitions):
        print(f"[{binary.name}] run {index + 1}/{args.repetitions}", file=sys.stderr)
        metrics, ratios = parse_output(run_once(binary, args))
        metric_runs.append(metrics)
        ratio_runs.append(ratios)
    return metric_runs, ratio_runs


def avg_metric(samples: List[MetricSample]) -> AveragedMetric:
    return AveragedMetric(
        best_mops=statistics.mean(s.best_mops for s in samples),
        mean_mops=statistics.mean(s.mean_mops for s in samples),
        stddev_mops=statistics.mean(s.stddev_mops for s in samples),
        p95_mops=statistics.mean(s.p95_mops for s in samples),
        median_mops=statistics.mean(s.median_mops for s in samples),
    )


def avg_ratio(samples: List[RatioSample]) -> AveragedRatio:
    return AveragedRatio(value=statistics.mean(s.value for s in samples))


def build_metric_comparisons(
    before_runs: List[Dict[str, MetricSample]], after_runs: List[Dict[str, MetricSample]]
) -> List[MetricComparison]:
    names = sorted(set(before_runs[0].keys()) & set(after_runs[0].keys()))
    return [
        MetricComparison(
            name=name,
            before=avg_metric([run[name] for run in before_runs]),
            after=avg_metric([run[name] for run in after_runs]),
        )
        for name in names
    ]


def build_ratio_comparisons(
    before_runs: List[Dict[str, RatioSample]], after_runs: List[Dict[str, RatioSample]]
) -> List[RatioComparison]:
    if not before_runs or not before_runs[0]:
        return []
    names = sorted(set(before_runs[0].keys()) & set(after_runs[0].keys()))
    return [
        RatioComparison(
            name=name,
            before=avg_ratio([run[name] for run in before_runs]),
            after=avg_ratio([run[name] for run in after_runs]),
        )
        for name in names
    ]


def print_summary(metrics: List[MetricComparison], ratios: List[RatioComparison]) -> None:
    print("type,name,before_best_mops,after_best_mops,best_delta_pct,before_mean_mops,after_mean_mops,mean_delta_pct")
    for row in metrics:
        print(
            f"metric,{row.name},{row.before.best_mops:.2f},{row.after.best_mops:.2f},{row.best_delta_pct:.2f},"
            f"{row.before.mean_mops:.2f},{row.after.mean_mops:.2f},{row.mean_delta_pct:.2f}"
        )
    for row in ratios:
        print(
            f"ratio,{row.name},{row.before.value:.3f},{row.after.value:.3f},{row.delta_pct:.2f},,,"
        )


def write_csv(path: Path, metrics: List[MetricComparison], ratios: List[RatioComparison]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            "type",
            "name",
            "before_best_mops",
            "after_best_mops",
            "best_delta_pct",
            "before_mean_mops",
            "after_mean_mops",
            "mean_delta_pct",
        ])
        for row in metrics:
            writer.writerow([
                "metric",
                row.name,
                f"{row.before.best_mops:.2f}",
                f"{row.after.best_mops:.2f}",
                f"{row.best_delta_pct:.2f}",
                f"{row.before.mean_mops:.2f}",
                f"{row.after.mean_mops:.2f}",
                f"{row.mean_delta_pct:.2f}",
            ])
        for row in ratios:
            writer.writerow([
                "ratio",
                row.name,
                f"{row.before.value:.3f}",
                f"{row.after.value:.3f}",
                f"{row.delta_pct:.2f}",
                "",
                "",
                "",
            ])


def write_markdown(path: Path, args: argparse.Namespace, metrics: List[MetricComparison], ratios: List[RatioComparison]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [
        "# v3 SPSC micro-optimization compare",
        "",
        "## Command",
        "",
        "```bash",
        f"python3 bench/compare_v3_spsc_focus.py --before-bin={args.before_bin} --after-bin={args.after_bin} --iters={args.iters} --batch-iters={args.batch_iters} --batch-size={args.batch_size} --capacity={args.capacity} --runs={args.runs} --warmup={args.warmup} --repetitions={args.repetitions}",
        "```",
        "",
        "## Metric summary",
        "",
        "| metric | before best Mops | after best Mops | delta % | before mean Mops | after mean Mops | delta % |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for row in metrics:
        lines.append(
            f"| `{row.name}` | {row.before.best_mops:.2f} | {row.after.best_mops:.2f} | {row.best_delta_pct:.2f}% | {row.before.mean_mops:.2f} | {row.after.mean_mops:.2f} | {row.mean_delta_pct:.2f}% |"
        )
    if ratios:
        lines.extend([
            "",
            "## Ratio summary",
            "",
            "| ratio | before | after | delta % |",
            "| --- | ---: | ---: | ---: |",
        ])
        for row in ratios:
            lines.append(f"| `{row.name}` | {row.before.value:.3f} | {row.after.value:.3f} | {row.delta_pct:.2f}% |")
    path.write_text("\n".join(lines) + "\n")


def main() -> int:
    args = parse_args()
    before_bin = Path(args.before_bin)
    after_bin = Path(args.after_bin)
    if not before_bin.is_file():
        raise FileNotFoundError(f"before binary not found: {before_bin}")
    if not after_bin.is_file():
        raise FileNotFoundError(f"after binary not found: {after_bin}")

    before_metric_runs, before_ratio_runs = collect(before_bin, args)
    after_metric_runs, after_ratio_runs = collect(after_bin, args)
    metrics = build_metric_comparisons(before_metric_runs, after_metric_runs)
    ratios = build_ratio_comparisons(before_ratio_runs, after_ratio_runs)
    print_summary(metrics, ratios)

    if args.csv:
        write_csv(Path(args.csv), metrics, ratios)
        print(f"CSV written to: {args.csv}", file=sys.stderr)
    if args.md:
        write_markdown(Path(args.md), args, metrics, ratios)
        print(f"Markdown written to: {args.md}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

