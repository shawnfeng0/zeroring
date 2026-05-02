#!/usr/bin/env python3

import argparse
import collections
import subprocess
import time
from pathlib import Path
from typing import Counter, Iterable


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Profile selected v3_spsc_optimizer_bench cases with macOS sample")
    parser.add_argument("--bench-bin", required=True)
    parser.add_argument("--only", required=True, help="comma-separated metric names for --only")
    parser.add_argument("--iters", type=int, default=5_000_000)
    parser.add_argument("--batch-iters", type=int, default=200_000)
    parser.add_argument("--batch-size", type=int, default=64)
    parser.add_argument("--capacity", type=int, default=4096)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--wait-strategy", default="hybrid")
    parser.add_argument("--spin-limit", type=int, default=64)
    parser.add_argument("--yield-after", type=int, default=0)
    parser.add_argument("--park-us", type=int, default=50)
    parser.add_argument("--sample-seconds", type=int, default=8)
    parser.add_argument("--startup-delay-ms", type=int, default=300)
    parser.add_argument("--output-prefix", default="bench/results/v3_spsc_sample_profile")
    return parser.parse_args()


def bench_command(args: argparse.Namespace) -> list[str]:
    return [
        str(Path(args.bench_bin)),
        f"--iters={args.iters}",
        f"--batch-iters={args.batch_iters}",
        f"--batch-size={args.batch_size}",
        f"--capacity={args.capacity}",
        f"--runs={args.runs}",
        f"--warmup={args.warmup}",
        f"--wait-strategy={args.wait_strategy}",
        f"--spin-limit={args.spin_limit}",
        f"--yield-after={args.yield_after}",
        f"--park-us={args.park_us}",
        f"--only={args.only}",
    ]


def extract_hot_functions(sample_text: str) -> Counter[str]:
    counter: Counter[str] = collections.Counter()
    for raw in sample_text.splitlines():
        line = raw.strip()
        if "zeroring::v3::Queue" in line:
            name = line
            if " + " in name:
                name = name.split(" + ", 1)[0].strip()
            counter[name] += 1
            continue
        if "SpinBackoff" in line or "PauseBriefly" in line or "std::__1::this_thread::yield" in line:
            name = line
            if " + " in name:
                name = name.split(" + ", 1)[0].strip()
            counter[name] += 1
    return counter


def write_summary_markdown(
    path: Path,
    cmd: Iterable[str],
    sample_file: Path,
    hot: Counter[str],
    note: str = "",
) -> None:
    lines = [
        "# v3 SPSC sample profile",
        "",
        "## Bench command",
        "",
        "```bash",
        " ".join(cmd),
        "```",
        "",
        "## Sample artifact",
        "",
        f"- `{sample_file}`",
    ]
    if note:
        lines.extend(["", "## Note", "", f"- {note}"])
    lines.extend([
        "",
        "## Hot function line counts (heuristic)",
        "",
        "| function line | count |",
        "| --- | ---: |",
    ])
    for name, count in hot.most_common(20):
        lines.append(f"| `{name}` | {count} |")
    path.write_text("\n".join(lines) + "\n")


def run_sample_with_retry(pid: int, seconds: int, out_file: Path) -> tuple[bool, str]:
    attempts = 0
    last_stderr = ""
    last_code = -1
    while attempts < 8:
      attempts += 1
      completed = subprocess.run(
          ["sample", str(pid), str(seconds), "-file", str(out_file)],
          capture_output=True,
          text=True,
      )
      if completed.returncode == 0:
          return True, ""
      last_code = completed.returncode
      last_stderr = completed.stderr.strip()
      # Give the target a moment to transition into a stable running state.
      time.sleep(0.1)
    return False, f"sample failed after retries: pid={pid}, returncode={last_code}, stderr={last_stderr}"


def main() -> int:
    args = parse_args()
    bench_bin = Path(args.bench_bin)
    if not bench_bin.is_file():
        raise FileNotFoundError(f"benchmark binary not found: {bench_bin}")

    out_prefix = Path(args.output_prefix)
    out_prefix.parent.mkdir(parents=True, exist_ok=True)
    timestamp = time.strftime("%Y%m%d_%H%M%S")
    bench_out = out_prefix.parent / f"{out_prefix.name}_{timestamp}_bench.txt"
    sample_out = out_prefix.parent / f"{out_prefix.name}_{timestamp}_sample.txt"
    summary_out = out_prefix.parent / f"{out_prefix.name}_{timestamp}.md"

    cmd = bench_command(args)
    with bench_out.open("w") as bench_file:
        process = subprocess.Popen(cmd, stdout=bench_file, stderr=subprocess.STDOUT, text=True)
        sample_ok = False
        sample_note = ""
        try:
            time.sleep(max(0.0, args.startup_delay_ms / 1000.0))
            sample_ok, sample_note = run_sample_with_retry(process.pid, args.sample_seconds, sample_out)
        finally:
            process.wait(timeout=max(5, args.sample_seconds + 30))

    note = ""
    hot: Counter[str] = collections.Counter()
    if sample_ok and sample_out.is_file():
        sample_text = sample_out.read_text(errors="ignore")
        hot = extract_hot_functions(sample_text)
    else:
        note = (
            sample_note +
            " ; sample may require additional privileges (for example sudo/task_for_pid access)."
        )
    write_summary_markdown(summary_out, cmd, sample_out, hot, note)

    print(f"bench_output={bench_out}")
    print(f"sample_output={sample_out}")
    print(f"summary_output={summary_out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

