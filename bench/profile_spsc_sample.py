#!/usr/bin/env python3
"""Run v3_spsc_optimizer_bench and collect macOS `sample` profiles.

This is a fallback profiler when Instruments/xctrace is unavailable.
It captures multiple samples and emits a markdown hotspot summary.
"""

from __future__ import annotations

import argparse
import datetime as dt
import pathlib
import re
import subprocess
import sys
import time
from collections import Counter
from typing import Iterable


def parse_args() -> argparse.Namespace:
    repo_root = pathlib.Path(__file__).resolve().parents[1]
    default_bin = repo_root / "build" / "bench" / "v3_spsc_optimizer_bench"
    default_out = repo_root / "bench" / "results" / "spsc_profiles"

    parser = argparse.ArgumentParser(description="Profile threaded compat hotspots with macOS sample")
    parser.add_argument("--bench-bin", default=str(default_bin), help="Path to v3_spsc_optimizer_bench")
    parser.add_argument("--iters", type=int, default=12_000_000)
    parser.add_argument("--batch-iters", type=int, default=600_000)
    parser.add_argument("--batch-size", type=int, default=64)
    parser.add_argument("--capacity", type=int, default=4096)
    parser.add_argument("--samples", type=int, default=3, help="Number of sample captures")
    parser.add_argument(
        "--min-samples",
        type=int,
        default=0,
        help="Minimum sample files required; 0 means use --samples",
    )
    parser.add_argument("--sample-seconds", type=int, default=12)
    parser.add_argument("--sample-delay", type=int, default=3, help="Delay before each capture")
    parser.add_argument(
        "--max-restarts",
        type=int,
        default=2,
        help="Maximum benchmark restarts when sample count is below --min-samples",
    )
    parser.add_argument(
        "--restart-growth",
        type=float,
        default=2.0,
        help="Multiplier applied to iters/batch-iters after each restart",
    )
    parser.add_argument("--out-dir", default=str(default_out))
    return parser.parse_args()


def run_cmd(cmd: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, text=True, capture_output=True, **kwargs)


def parse_sample_counts(sample_file: pathlib.Path) -> Counter[str]:
    counts: Counter[str] = Counter()
    # Summary-table line example:
    #   zeroring::...::try_pop(int&)  (in v3_spsc_optimizer_bench)        152
    line_re = re.compile(r"^\s*(.*?)\s+\(in [^)]+\)\s+(\d+)\s*$")

    for line in sample_file.read_text(errors="ignore").splitlines():
        m = line_re.match(line)
        if not m:
            continue
        symbol = m.group(1).strip()
        counts[symbol] += int(m.group(2))
    return counts


def category_totals(symbol_counts: Counter[str]) -> Counter[str]:
    categories: dict[str, Iterable[str]] = {
        "scheduler_wait": (
            "_pthread_join",
            "__ulock_wait",
            "swtch_pri",
            "mach_msg",
            "std::thread::join",
        ),
        "spin_backoff": (
            "SpinBackoff",
            "PauseBriefly",
            "yield",
            "atomic_signal_fence",
            "pause",
        ),
        "atomic_ops": (
            "std::__atomic_base",
            "std::__cxx_atomic",
        ),
        "v3_queue_path": (
            "zeroring::v3::Queue",
        ),
        "legacy_queue_path": (
            "zeroring::spsc::",
        ),
    }

    totals: Counter[str] = Counter()
    for symbol, count in symbol_counts.items():
        for name, keys in categories.items():
            if any(k in symbol for k in keys):
                totals[name] += count
                break
    return totals


def write_report(
    report_path: pathlib.Path,
    attempt_cmds: list[list[str]],
    bench_out_paths: list[pathlib.Path],
    sample_files: list[pathlib.Path],
    all_counts: Counter[str],
    cat_counts: Counter[str],
    target_samples: int,
) -> None:
    top_symbols = all_counts.most_common(30)
    total = sum(all_counts.values()) or 1

    lines: list[str] = []
    lines.append("# SPSC Sample Profiling Report")
    lines.append("")
    lines.append(f"- Generated: `{dt.datetime.now().isoformat(timespec='seconds')}`")
    lines.append(f"- Collected samples: `{len(sample_files)}` / target `{target_samples}`")
    lines.append(
        f"- Benchmark outputs: {', '.join(f'`{p}`' for p in bench_out_paths)}"
    )
    lines.append(f"- Sample files: {', '.join(f'`{p}`' for p in sample_files)}")
    lines.append("")
    lines.append("## Benchmark Commands")
    lines.append("")
    for idx, cmd in enumerate(attempt_cmds, start=1):
        lines.append(f"### Attempt {idx}")
        lines.append("")
        lines.append("```bash")
        for token in cmd:
            lines.append(token)
        lines.append("```")
        lines.append("")
    lines.append("")
    lines.append("## Category Split")
    lines.append("")
    for name, count in cat_counts.most_common():
        lines.append(f"- `{name}`: {count} samples ({count * 100.0 / total:.1f}%)")
    lines.append("")
    lines.append("## Top Symbols")
    lines.append("")
    lines.append("| Symbol | Samples | Share |")
    lines.append("|---|---:|---:|")
    for sym, count in top_symbols:
        lines.append(f"| `{sym}` | {count} | {count * 100.0 / total:.1f}% |")

    report_path.write_text("\n".join(lines) + "\n")


def main() -> int:
    args = parse_args()

    bench_bin = pathlib.Path(args.bench_bin).resolve()
    out_dir = pathlib.Path(args.out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    if args.samples <= 0:
        print("error: --samples must be > 0", file=sys.stderr)
        return 2
    if args.sample_seconds <= 0:
        print("error: --sample-seconds must be > 0", file=sys.stderr)
        return 2
    if args.sample_delay < 0:
        print("error: --sample-delay must be >= 0", file=sys.stderr)
        return 2
    if args.max_restarts < 0:
        print("error: --max-restarts must be >= 0", file=sys.stderr)
        return 2
    if args.restart_growth < 1.0:
        print("error: --restart-growth must be >= 1.0", file=sys.stderr)
        return 2

    if not bench_bin.exists():
        print(f"error: bench binary not found: {bench_bin}", file=sys.stderr)
        return 2

    if run_cmd(["which", "sample"]).returncode != 0:
        print("error: `sample` command not available", file=sys.stderr)
        return 2

    ts = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    target_samples = max(args.samples, args.min_samples)
    current_iters = args.iters
    current_batch_iters = args.batch_iters

    sample_files: list[pathlib.Path] = []
    bench_out_paths: list[pathlib.Path] = []
    attempt_cmds: list[list[str]] = []

    attempt = 0
    while attempt <= args.max_restarts and len(sample_files) < target_samples:
        attempt_tag = f"{ts}_a{attempt + 1}"
        bench_out = out_dir / f"bench_{attempt_tag}.out"
        bench_out_paths.append(bench_out)

        bench_cmd = [
            str(bench_bin),
            f"--iters={current_iters}",
            f"--batch-iters={current_batch_iters}",
            f"--batch-size={args.batch_size}",
            f"--capacity={args.capacity}",
        ]
        attempt_cmds.append(bench_cmd)

        with bench_out.open("w") as fout:
            proc = subprocess.Popen(bench_cmd, stdout=fout, stderr=subprocess.STDOUT)
            local_index = 0
            while local_index < args.samples and len(sample_files) < target_samples:
                time.sleep(args.sample_delay)
                if proc.poll() is not None:
                    break

                local_index += 1
                sample_path = out_dir / f"sample_{attempt_tag}_{local_index}.txt"
                sample_cmd = ["sample", str(proc.pid), str(args.sample_seconds), "-file", str(sample_path)]
                sample_ret = run_cmd(sample_cmd)
                if sample_ret.returncode == 0 and sample_path.exists():
                    sample_files.append(sample_path)

            proc.wait()

        if len(sample_files) >= target_samples:
            break
        if attempt >= args.max_restarts:
            break

        next_iters = int(current_iters * args.restart_growth)
        next_batch_iters = int(current_batch_iters * args.restart_growth)
        current_iters = max(current_iters + 1, next_iters)
        current_batch_iters = max(current_batch_iters + 1, next_batch_iters)
        attempt += 1

    all_counts: Counter[str] = Counter()
    for f in sample_files:
        all_counts.update(parse_sample_counts(f))

    cat_counts = category_totals(all_counts)
    report = out_dir / f"report_{ts}.md"
    write_report(
        report,
        attempt_cmds,
        bench_out_paths,
        sample_files,
        all_counts,
        cat_counts,
        target_samples,
    )

    print(f"bench_outputs={','.join(str(p) for p in bench_out_paths)}")
    print(f"samples={len(sample_files)}")
    print(f"target_samples={target_samples}")
    print(f"report={report}")

    if len(sample_files) < target_samples:
        print("warning: sample target not reached", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

