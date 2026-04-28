# zeroring benchmark

This benchmark compares these queues under a fixed matrix:

- `zeroring::spsc::Mq`
- `zeroring::mpmc::SlotMq` (fixed-slot, single-element optimized)
- `zeroring::mpmc::VarSlotMq` (shared-arena, variable-size packet optimized)
- `rigtorp::MPMCQueue`
- `moodycamel::BlockingConcurrentQueue` (`concurrentqueue`)

- payload sizes: `16`, `64`, `256` bytes
- thread configs: `1x1`, `4x1`, `4x4` (`producers x consumers`)

Notes:

- `SPSC` only supports `1x1`, so other configs are reported as `SKIP_UNSUPPORTED_CONFIG`.
- External baselines are included as control groups; they are excellent real-world references even if their internals are not identical to `zeroring`.

## Build

```bash
cmake -S . -B build -DZERORING_BUILD_BENCHMARKS=ON
cmake --build build -j4
```

## Run

```bash
./build/bench/zeroring_bench
```

Optional arguments:

- `--messages=<N>` messages per producer (default: `100000`)
- `--capacity=<N>` queue capacity in elements (default: `65536`)
- `--sample-stride=<N>` sample one latency every `N` messages (default: `64`)
- `--csv=<path>` write results to CSV file

`bench/run_bench.sh` also generates a Markdown comparison table next to the CSV via `bench/format_bench_results.py`.

Example:

```bash
./build/bench/zeroring_bench --messages=50000 --csv=bench/results.csv
```

## SlotMq wrap on/off comparison

This run compares `SlotMq` bipbuffer wrap mode (`wrap_on`) versus partial-tail mode (`wrap_off`) for:

- reserve sizes: `2`, `4`, `8`
- thread configs: `4x4`, `8x8`

```bash
./build/bench/slotmq_wrap_compare --messages=120000 --csv=bench/results/slotmq_wrap_compare.csv
```

## VarSlotMq vs SlotMq comparison

This run compares `VarSlotMq` (shared arena + variable-size packet reservation) against `SlotMq` with wrap enabled:

- reserve sizes: `2`, `4`, `8`
- thread configs: `4x4`, `8x8`

```bash
./build/bench/varslot_compare --messages=120000 --csv=bench/results/varslot_compare.csv
```

## Focused notify optimization comparison

When changing queue wakeup policy, the full matrix can be noisy. This helper script repeatedly runs two
`zeroring_bench` binaries and reports averaged results only for:

- queues: `mpmc_slot`, `mpmc_varslot`
- payloads: `16`, `64`, `256`
- thread configs: `4x4`, `8x8`, `16x16`

Example:

```bash
python3 bench/compare_notify_focus.py \
  --before-bin=/tmp/zeroring_perf_head/build/bench/zeroring_bench \
  --after-bin=./build/bench/zeroring_bench \
  --messages=50000 \
  --sample-stride=50000 \
  --repetitions=3 \
  --csv=bench/results/notify_focus_compare.csv
```

This is intended for before/after comparisons of wakeup and wait-strategy changes without modifying the main benchmark executable.

