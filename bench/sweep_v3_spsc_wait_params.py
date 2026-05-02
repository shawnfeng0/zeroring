#!/usr/bin/env python3

import argparse
import csv
import re
import statistics
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterable, List, Sequence


METRIC_LINE_RE = re.compile(r"^(?P<name>[a-z0-9_]+),(?P<body>.+)$")
RATIO_LINE_RE = re.compile(r"^(?P<name>[a-z0-9_]+)=(?P<value>[0-9.]+)$")


@dataclass(frozen=True)
class SweepConfig:
    wait_strategy: str
    spin_limit: int
    yield_after: int
    park_us: int

    @property
    def label(self) -> str:
        return (
            f"{self.wait_strategy}:spin={self.spin_limit}:"
            f"yield={self.yield_after}:park_us={self.park_us}"
        )


@dataclass(frozen=True)
class BenchMetric:
    best_mops: float
    mean_mops: float
    median_mops: float


@dataclass(frozen=True)
class SweepResult:
    config: SweepConfig
    metrics: Dict[str, BenchMetric]
    ratios: Dict[str, float]

    @property
    def threaded_compat_ratio(self) -> float:
        return self.ratios.get("batch_threaded_ratio_v3_compat_over_legacy", float("nan"))

    @property
    def compat_ratio(self) -> float:
        return self.ratios.get("batch_ratio_v3_compat_over_legacy", float("nan"))

    @property
    def threaded_compat_best(self) -> float:
        metric = self.metrics.get("v3_batch_threaded_compat")
        return metric.best_mops if metric else float("nan")

    @property
    def threaded_compat_mean(self) -> float:
        metric = self.metrics.get("v3_batch_threaded_compat")
        return metric.mean_mops if metric else float("nan")


@dataclass(frozen=True)
class StableComparison:
    config: SweepConfig
    threaded_compat_best_avg: float
    threaded_compat_mean_avg: float
    threaded_compat_ratio_avg: float
    compat_ratio_avg: float
    repetitions: int


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Sweep wait-strategy parameters for v3_spsc_optimizer_bench")
    parser.add_argument("--bench-bin", required=True, help="path to v3_spsc_optimizer_bench")
    parser.add_argument("--iters", type=int, default=1_000_000)
    parser.add_argument("--batch-iters", type=int, default=80_000)
    parser.add_argument("--batch-size", type=int, default=64)
    parser.add_argument("--capacity", type=int, default=4096)
    parser.add_argument("--runs", type=int, default=2)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--timeout-sec", type=int, default=180)
    parser.add_argument("--top-k", type=int, default=4, help="number of top configs to re-run in stable mode")
    parser.add_argument("--stable-repetitions", type=int, default=3)
    parser.add_argument("--stable-iters", type=int, default=2_000_000)
    parser.add_argument("--stable-batch-iters", type=int, default=100_000)
    parser.add_argument("--stable-runs", type=int, default=3)
    parser.add_argument("--stable-warmup", type=int, default=1)
    parser.add_argument("--csv", help="optional output csv path")
    parser.add_argument("--md", help="optional output markdown path")
    return parser.parse_args()


def build_configs() -> List[SweepConfig]:
    configs: List[SweepConfig] = []
    configs.extend(
        SweepConfig(wait_strategy="busyspin", spin_limit=64, yield_after=0, park_us=0)
        for _ in range(1)
    )
    configs.extend(
        SweepConfig(wait_strategy="yield", spin_limit=64, yield_after=0, park_us=0)
        for _ in range(1)
    )
    configs.extend(
        SweepConfig(wait_strategy="park", spin_limit=64, yield_after=0, park_us=park_us)
        for park_us in (0, 1, 5, 50)
    )
    for spin_limit in (16, 64, 256, 1024):
        for yield_after in (0, 32, 128):
            for park_us in (0, 1, 5, 50):
                configs.append(
                    SweepConfig(
                        wait_strategy="hybrid",
                        spin_limit=spin_limit,
                        yield_after=yield_after,
                        park_us=park_us,
                    )
                )
    # Deduplicate while preserving order.
    deduped: List[SweepConfig] = []
    seen = set()
    for cfg in configs:
        if cfg in seen:
            continue
        seen.add(cfg)
        deduped.append(cfg)
    return deduped


def default_config() -> SweepConfig:
    return SweepConfig(wait_strategy="hybrid", spin_limit=64, yield_after=0, park_us=50)


def parse_metric_body(body: str) -> Dict[str, float]:
    fields: Dict[str, float] = {}
    for part in body.split(","):
        if "=" not in part:
            continue
        key, value = part.split("=", 1)
        try:
            fields[key] = float(value)
        except ValueError:
            continue
    return fields


def parse_output(stdout: str) -> tuple[Dict[str, BenchMetric], Dict[str, float]]:
    metrics: Dict[str, BenchMetric] = {}
    ratios: Dict[str, float] = {}
    for raw_line in stdout.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        ratio_match = RATIO_LINE_RE.match(line)
        if ratio_match:
            ratios[ratio_match.group("name")] = float(ratio_match.group("value"))
            continue
        metric_match = METRIC_LINE_RE.match(line)
        if metric_match:
            fields = parse_metric_body(metric_match.group("body"))
            if "best_mops" not in fields:
                continue
            metrics[metric_match.group("name")] = BenchMetric(
                best_mops=fields["best_mops"],
                mean_mops=fields.get("mean_mops", fields["best_mops"]),
                median_mops=fields.get("median_mops", fields.get("mean_mops", fields["best_mops"])),
            )
    if not metrics:
        raise RuntimeError("failed to parse any benchmark metrics")
    return metrics, ratios


def run_bench(
    bench_bin: Path,
    timeout_sec: int,
    config: SweepConfig,
    *,
    iters: int,
    batch_iters: int,
    batch_size: int,
    capacity: int,
    runs: int,
    warmup: int,
) -> SweepResult:
    cmd = [
        "timeout",
        str(timeout_sec),
        str(bench_bin),
        f"--iters={iters}",
        f"--batch-iters={batch_iters}",
        f"--batch-size={batch_size}",
        f"--capacity={capacity}",
        f"--runs={runs}",
        f"--warmup={warmup}",
        f"--wait-strategy={config.wait_strategy}",
        f"--spin-limit={config.spin_limit}",
        f"--yield-after={config.yield_after}",
        f"--park-us={config.park_us}",
    ]
    completed = subprocess.run(cmd, capture_output=True, text=True, check=True)
    metrics, ratios = parse_output(completed.stdout)
    return SweepResult(config=config, metrics=metrics, ratios=ratios)


def rank_results(results: Sequence[SweepResult]) -> List[SweepResult]:
    def key(result: SweepResult) -> tuple[float, float, float, float]:
        return (
            result.threaded_compat_ratio,
            result.threaded_compat_mean,
            result.compat_ratio,
            result.metrics.get("v3_batch_fast", BenchMetric(0.0, 0.0, 0.0)).mean_mops,
        )

    return sorted(results, key=key, reverse=True)


def stable_compare(
    bench_bin: Path,
    timeout_sec: int,
    configs: Iterable[SweepConfig],
    args: argparse.Namespace,
) -> List[StableComparison]:
    comparisons: List[StableComparison] = []
    for config in configs:
        runs: List[SweepResult] = []
        for index in range(args.stable_repetitions):
            print(f"[stable {index + 1}/{args.stable_repetitions}] {config.label}", file=sys.stderr)
            runs.append(
                run_bench(
                    bench_bin,
                    timeout_sec,
                    config,
                    iters=args.stable_iters,
                    batch_iters=args.stable_batch_iters,
                    batch_size=args.batch_size,
                    capacity=args.capacity,
                    runs=args.stable_runs,
                    warmup=args.stable_warmup,
                )
            )
        comparisons.append(
            StableComparison(
                config=config,
                threaded_compat_best_avg=statistics.mean(r.threaded_compat_best for r in runs),
                threaded_compat_mean_avg=statistics.mean(r.threaded_compat_mean for r in runs),
                threaded_compat_ratio_avg=statistics.mean(r.threaded_compat_ratio for r in runs),
                compat_ratio_avg=statistics.mean(r.compat_ratio for r in runs),
                repetitions=args.stable_repetitions,
            )
        )
    comparisons.sort(
        key=lambda c: (
            c.threaded_compat_ratio_avg,
            c.threaded_compat_mean_avg,
            c.compat_ratio_avg,
        ),
        reverse=True,
    )
    return comparisons


def print_quick_results(results: Sequence[SweepResult]) -> None:
    print(
        "phase,label,threaded_compat_ratio,threaded_compat_best,threaded_compat_mean,compat_ratio,v3_batch_fast_mean"
    )
    for result in results:
        fast_mean = result.metrics.get("v3_batch_fast", BenchMetric(0.0, 0.0, 0.0)).mean_mops
        print(
            f"quick,{result.config.label},{result.threaded_compat_ratio:.3f},{result.threaded_compat_best:.2f},"
            f"{result.threaded_compat_mean:.2f},{result.compat_ratio:.3f},{fast_mean:.2f}"
        )


def print_stable_results(results: Sequence[StableComparison]) -> None:
    for result in results:
        print(
            f"stable,{result.config.label},{result.threaded_compat_ratio_avg:.3f},{result.threaded_compat_best_avg:.2f},"
            f"{result.threaded_compat_mean_avg:.2f},{result.compat_ratio_avg:.3f},"
            f"repetitions={result.repetitions}"
        )


def write_csv(path: Path, quick: Sequence[SweepResult], stable: Sequence[StableComparison]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "phase",
                "label",
                "wait_strategy",
                "spin_limit",
                "yield_after",
                "park_us",
                "threaded_compat_ratio",
                "threaded_compat_best",
                "threaded_compat_mean",
                "compat_ratio",
                "v3_batch_fast_mean",
                "repetitions",
            ]
        )
        for result in quick:
            writer.writerow(
                [
                    "quick",
                    result.config.label,
                    result.config.wait_strategy,
                    result.config.spin_limit,
                    result.config.yield_after,
                    result.config.park_us,
                    f"{result.threaded_compat_ratio:.3f}",
                    f"{result.threaded_compat_best:.2f}",
                    f"{result.threaded_compat_mean:.2f}",
                    f"{result.compat_ratio:.3f}",
                    f"{result.metrics.get('v3_batch_fast', BenchMetric(0.0, 0.0, 0.0)).mean_mops:.2f}",
                    1,
                ]
            )
        for result in stable:
            writer.writerow(
                [
                    "stable",
                    result.config.label,
                    result.config.wait_strategy,
                    result.config.spin_limit,
                    result.config.yield_after,
                    result.config.park_us,
                    f"{result.threaded_compat_ratio_avg:.3f}",
                    f"{result.threaded_compat_best_avg:.2f}",
                    f"{result.threaded_compat_mean_avg:.2f}",
                    f"{result.compat_ratio_avg:.3f}",
                    "",
                    result.repetitions,
                ]
            )


def write_markdown(path: Path, args: argparse.Namespace, quick: Sequence[SweepResult], stable: Sequence[StableComparison]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [
        "# v3 SPSC wait-parameter sweep",
        "",
        "## Quick sweep command",
        "",
        "```bash",
        f"python3 bench/sweep_v3_spsc_wait_params.py --bench-bin={args.bench_bin} --iters={args.iters} --batch-iters={args.batch_iters} --batch-size={args.batch_size} --capacity={args.capacity} --runs={args.runs} --warmup={args.warmup} --top-k={args.top_k} --stable-repetitions={args.stable_repetitions} --stable-iters={args.stable_iters} --stable-batch-iters={args.stable_batch_iters} --stable-runs={args.stable_runs} --stable-warmup={args.stable_warmup}",
        "```",
        "",
        "## Top quick sweep results",
        "",
        "| label | threaded compat ratio | threaded compat best Mops | threaded compat mean Mops | compat ratio | fast mean Mops |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for result in list(quick)[:10]:
        fast_mean = result.metrics.get("v3_batch_fast", BenchMetric(0.0, 0.0, 0.0)).mean_mops
        lines.append(
            f"| `{result.config.label}` | {result.threaded_compat_ratio:.3f} | {result.threaded_compat_best:.2f} | {result.threaded_compat_mean:.2f} | {result.compat_ratio:.3f} | {fast_mean:.2f} |"
        )
    if stable:
        lines.extend(
            [
                "",
                "## Stable re-check",
                "",
                "| label | threaded compat ratio avg | threaded compat best avg | threaded compat mean avg | compat ratio avg | repetitions |",
                "| --- | ---: | ---: | ---: | ---: | ---: |",
            ]
        )
        for result in stable:
            lines.append(
                f"| `{result.config.label}` | {result.threaded_compat_ratio_avg:.3f} | {result.threaded_compat_best_avg:.2f} | {result.threaded_compat_mean_avg:.2f} | {result.compat_ratio_avg:.3f} | {result.repetitions} |"
            )
    path.write_text("\n".join(lines) + "\n")


def main() -> int:
    args = parse_args()
    bench_bin = Path(args.bench_bin)
    if not bench_bin.is_file():
        raise FileNotFoundError(f"benchmark binary not found: {bench_bin}")

    configs = build_configs()
    quick_results: List[SweepResult] = []
    for index, config in enumerate(configs, 1):
        print(f"[quick {index}/{len(configs)}] {config.label}", file=sys.stderr)
        quick_results.append(
            run_bench(
                bench_bin,
                args.timeout_sec,
                config,
                iters=args.iters,
                batch_iters=args.batch_iters,
                batch_size=args.batch_size,
                capacity=args.capacity,
                runs=args.runs,
                warmup=args.warmup,
            )
        )

    ranked = rank_results(quick_results)
    top_configs = [result.config for result in ranked[: args.top_k]]
    shipped_default = default_config()
    if shipped_default not in top_configs:
        top_configs.append(shipped_default)
    stable_results = stable_compare(bench_bin, args.timeout_sec, top_configs, args)

    print_quick_results(ranked)
    print_stable_results(stable_results)

    if args.csv:
        write_csv(Path(args.csv), ranked, stable_results)
        print(f"CSV written to: {args.csv}", file=sys.stderr)
    if args.md:
        write_markdown(Path(args.md), args, ranked, stable_results)
        print(f"Markdown written to: {args.md}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

