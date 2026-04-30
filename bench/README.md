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

## SlotMq 256B 1x1 capacity sweep

This focused microbenchmark isolates the `256B 1x1` case and compares `SlotMq` against `rigtorp::MPMCQueue`
across a fuller default capacity sweep:

- default capacities: `256, 512, 1024, ..., 65536`
- topology: `1x1`
- payload size: `256B`

```bash
./build/bench/slotmq_microbench
```

Optional arguments:

- `--messages=<N>` messages per run (default: `2500000`)
- `--capacities=<a,b,c>` override the capacity sweep with a comma-separated list

## SPSC wait strategy comparison

This focused benchmark compares the default blocking `LiteNotifier` wait path against the no-notify spin/yield path for `zeroring::spsc::Mq`:

- modes:
  - `notify_on`: default blocking/wakeup behavior
  - `notify_off`: syscall-free spin/yield waiting and no hot-path notifier calls
- payload sizes: `16B`, `64B`, `256B`
- default capacities: `1024`, `65536`

```bash
./build/bench/spsc_wait_strategy_compare --messages=1000000
```

Optional arguments:

- `--messages=<N>` messages per case (default: `1000000`)
- `--sample-stride=<N>` sample one latency every `N` messages (default: `64`)
- `--capacities=<a,b,c>` override the capacity sweep

## SlotMq wrap on/off comparison

This run compares `SlotMq` bipbuffer wrap mode (`wrap_on`) versus partial-tail mode (`wrap_off`) for:

- reserve sizes: `2`, `4`, `8`
- thread configs: `4x4`, `8x8`

```bash
./build/bench/slotmq_wrap_compare --messages=120000 --csv=bench/results/slotmq_wrap_compare.csv
```

## SlotMq multislot notify comparison

This run focuses on the exact workload family that stresses `SlotMq::CreateWithPayload(...) + ReserveOrWait(2..N)` waiting paths:

- reserve sizes: `2`, `4`, `8`
- queue capacities: `32`, `64`, `128`
- thread configs: `4x4`, `8x8`
- modes:
  - `notify_on`: normal blocking/wakeup behavior
  - `notify_off`: spin/yield-only control group

```bash
./build/bench/slotmq_notify_compare --messages=40000 --csv=bench/results/slotmq_notify_compare.csv
```

Optional arguments:

- `--sample-stride=<N>` sample one latency every `N` messages
- `--reserve-sizes=<a,b,c>` override the default reserve-size matrix
- `--capacities=<a,b,c>` override the default queue-capacity matrix
- `--configs=<PxC,...>` override the default thread matrix
- `--notify-on-only` skip the `notify_off` control group when doing before/after comparisons against another build

## VarSlotMq vs SlotMq comparison

This run compares `VarSlotMq` (shared arena + variable-size packet reservation) against `SlotMq` with wrap enabled:

- reserve sizes: `2`, `4`, `8`
- thread configs: `4x4`, `8x8`

```bash
./build/bench/varslot_compare --messages=120000 --csv=bench/results/varslot_compare.csv
```

## Producer claim contention comparison

This focused benchmark isolates producer-side claim pressure for `SlotMq` and `VarSlotMq` by using non-blocking
`Reserve()` loops and reporting reserve retry counts in addition to throughput/latency:

- queues: `SlotMq`, `VarSlotMq`
- default reserve sizes: `1,2,4,8,16,32`
- default configs: `1x1`, `4x1`, `4x4`, `8x1`, `8x8`, `16x1`
- extra metrics: `reserve_attempts`, `reserve_failures`, `failures_per_message`

```bash
./build/bench/producer_claim_compare --messages=50000 --csv=bench/results/producer_claim_compare.csv
```

Optional arguments:

- `--messages=<N>` messages per producer (default: `50000`)
- `--capacity=<N>` queue capacity in payload elements (default: `32768`)
- `--sample-stride=<N>` sample one latency every `N` messages (default: `256`)
- `--reserve-sizes=<a,b,c>` override the reserve-size matrix
- `--configs=<PxC,...>` override the producer/consumer matrix

## Logging-style `VarSlotMq` vs `SlotMq` comparison

This run narrows the scope to async-logging style workloads: one committed log record per reservation, medium payloads, and producer-heavy thread layouts.

- fixed record sizes: `64B`, `128B`, `256B`
- default configs: `4x1`, `8x1`, `8x2`, `16x1`
- metrics: records/s, MiB/s, `p50`, `p99`

```bash
./build/bench/logging_compare --messages=40000 --csv=bench/results/logging_compare.csv
python3 bench/format_logging_results.py bench/results/logging_compare.csv
```

Optional arguments:

- `--capacity=<N>` queue slot/descriptors per run (default: `8192`)
- `--sample-stride=<N>` sample one latency every `N` messages (default: `32`)
- `--configs=<PxC,...>` override the default logging matrix

## Mixed-size logging comparison

This run models variable-size log messages with either a repeating or weighted-random size distribution:

- default repeat pattern: `64B -> 128B -> 256B`
- optional random-weighted mode via `--distribution=random --sizes=... --weights=...`
- `SlotMq` uses one fixed slot per log message, sized to the largest configured message in `--sizes`
- `VarSlotMq` reserves the exact word count for each message
- metrics include both logical throughput and reserved-byte throughput so wasted slot space is visible

```bash
./build/bench/logging_variable_compare --messages=25000 --csv=bench/results/logging_variable_compare.csv
python3 bench/format_logging_variable_results.py bench/results/logging_variable_compare.csv
```

Optional arguments:

- `--capacity=<N>` queue slot/descriptors per run (default: `8192`)
- `--sample-stride=<N>` sample one latency every `N` messages (default: `32`)
- `--configs=<PxC,...>` override the default mixed-size matrix
- `--distribution=repeat|random` choose repeat or weighted-random size selection
- `--sizes=<a,b,c>` comma-separated message sizes in bytes (default: `64,128,256`)
- `--weights=<a,b,c>` comma-separated weights for random mode (default: `1,1,1`)

Example random-weighted run (roughly `70% 64B`, `20% 128B`, `10% 256B`):

```bash
./build/bench/logging_variable_compare \
  --distribution=random \
  --sizes=64,128,256 \
  --weights=70,20,10 \
  --messages=25000 \
  --csv=bench/results/logging_variable_compare_random.csv
python3 bench/format_logging_variable_results.py bench/results/logging_variable_compare_random.csv
```

More log-like small-message-heavy run (roughly `85% 64B`, `10% 128B`, `5% 256B`):

```bash
./build/bench/logging_variable_compare \
  --distribution=random \
  --sizes=64,128,256 \
  --weights=85,10,5 \
  --messages=25000 \
  --csv=bench/results/logging_variable_compare_smallheavy.csv
python3 bench/format_logging_variable_results.py bench/results/logging_variable_compare_smallheavy.csv
```

128B-centric run with occasional larger records (roughly `90% 128B`, `8% 256B`, `2% 512B`):

```bash
./build/bench/logging_variable_compare \
  --distribution=random \
  --sizes=128,256,512 \
  --weights=90,8,2 \
  --messages=25000 \
  --csv=bench/results/logging_variable_compare_128center.csv
python3 bench/format_logging_variable_results.py bench/results/logging_variable_compare_128center.csv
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

