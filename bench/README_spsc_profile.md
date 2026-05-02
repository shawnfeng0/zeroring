# SPSC Profiling Helper

This helper profiles `v3_spsc_optimizer_bench` on macOS without requiring Instruments.

## Script

- `bench/profile_spsc_sample.py`

## What it does

1. Runs `build/bench/v3_spsc_optimizer_bench` with configurable args.
2. Captures one or more `sample` snapshots while the benchmark is running.
3. If needed, automatically restarts with longer workload until a minimum sample target is reached.
4. Aggregates symbol counts and emits a markdown hotspot report.

## Quick Start

```bash
cd /Users/shawn.feng/CLionProjects/zeroring
python3 bench/profile_spsc_sample.py --iters=2000000 --batch-iters=100000 --samples=2 --sample-seconds=6 --sample-delay=2
```

## Stable-Sample Example (recommended)

```bash
cd /Users/shawn.feng/CLionProjects/zeroring
python3 bench/profile_spsc_sample.py --iters=3000000 --batch-iters=150000 --samples=2 --min-samples=5 --max-restarts=3 --restart-growth=1.8 --sample-seconds=6 --sample-delay=1
```

This asks for at least 5 sample files. If the benchmark exits early, the script reruns with larger `iters`/`batch-iters` until the target is reached or restart limit is hit.

Outputs go to:

- `bench/results/spsc_profiles/bench_<timestamp>.out`
- `bench/results/spsc_profiles/sample_<timestamp>_<n>.txt`
- `bench/results/spsc_profiles/report_<timestamp>.md`

## Long Run Example

```bash
cd /Users/shawn.feng/CLionProjects/zeroring
python3 bench/profile_spsc_sample.py --iters=12000000 --batch-iters=600000 --samples=3 --sample-seconds=12 --sample-delay=3
```

## Notes

- This is a practical fallback when `xctrace` is unavailable.
- If full Xcode is installed later, use Instruments/xctrace for deeper scheduler and timeline views.
- New options:
  - `--min-samples`: required minimum sample files (`0` means same as `--samples`).
  - `--max-restarts`: how many automatic benchmark restarts are allowed.
  - `--restart-growth`: multiplier used to extend workload after each restart.

