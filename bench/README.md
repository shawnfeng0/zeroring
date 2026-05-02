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

## v3 MPMC adapter overhead comparison

This run compares direct MPMC queue APIs versus `v3` trait adapters to quantify
semantic-layer overhead:

- queues: `SlotMq` / `VarSlotMq`
- modes: `direct` and `v3`
- default configs: `1x1`, `4x1`, `4x4`
- metric: throughput (`msg/s`)

```bash
./build/bench/v3_mpmc_adapter_compare --messages=200000 --csv=bench/results/v3_mpmc_adapter_compare.csv
```

Optional arguments:

- `--capacity=<N>` queue capacity (default: `65536`)
- `--configs=<PxC,...>` config matrix override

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

## Focused v3 SPSC micro-optimization comparison

When changing only the `v3` SPSC hot path, the full project matrix is overkill and too noisy.
This pair of helper scripts creates an apples-to-apples source tree before the micro-optimization patch,
then compares the focused `v3_spsc_optimizer_bench` binary before/after:

- optimization scope:
  - deadline-check throttling in `reserve_for` / `read_for` / `pop_for`
  - `try_emplace` `nothrow` fast path
  - `SharedState` cacheline layout isolation
- benchmark scope:
  - `legacy_push_pop`, `v3_push_pop`
  - `legacy_push_pop_threaded`, `v3_push_pop_threaded`
  - `legacy_batch`, `v3_batch_compat`, `v3_batch_fast`
  - `legacy_batch_threaded`, `v3_batch_threaded_compat`, `v3_batch_threaded_fast`

Example:

```bash
python3 bench/prepare_v3_spsc_pre_micro_source.py \
  --src=/path/to/zeroring \
  --dst=/tmp/zeroring_v3_spsc_pre_micro

cmake -S /tmp/zeroring_v3_spsc_pre_micro -B /tmp/zeroring_v3_spsc_pre_micro/build -DZERORING_BUILD_BENCHMARKS=ON
cmake --build /tmp/zeroring_v3_spsc_pre_micro/build --target v3_spsc_optimizer_bench -j8

cmake --build build --target v3_spsc_optimizer_bench -j8

python3 bench/compare_v3_spsc_focus.py \
  --before-bin=/tmp/zeroring_v3_spsc_pre_micro/build/bench/v3_spsc_optimizer_bench \
  --after-bin=./build/bench/v3_spsc_optimizer_bench \
  --iters=2000000 \
  --batch-iters=100000 \
  --batch-size=64 \
  --capacity=4096 \
  --runs=3 \
  --warmup=1 \
  --repetitions=3 \
  --csv=bench/results/v3_spsc_micro_opt_compare.csv \
  --md=bench/results/v3_spsc_micro_opt_compare.md
```

This is the recommended path when you want to validate a low-risk `v3` SPSC hot-path tweak without conflating it with unrelated repo-wide changes.

## v3 SPSC wait-parameter sweep

When `threaded compat` throughput is noisy, use the wait-parameter sweep before changing queue logic.
This helper scans `wait_strategy`, `spin_limit`, `yield_after`, and `park_us`, then re-runs the top candidates in a longer stable pass.

```bash
python3 bench/sweep_v3_spsc_wait_params.py \
  --bench-bin=./build/bench/v3_spsc_optimizer_bench \
  --iters=400000 \
  --batch-iters=30000 \
  --runs=1 \
  --warmup=0 \
  --top-k=5 \
  --stable-repetitions=3 \
  --stable-iters=1500000 \
  --stable-batch-iters=80000 \
  --stable-runs=3 \
  --stable-warmup=1 \
  --csv=bench/results/v3_spsc_wait_sweep.csv \
  --md=bench/results/v3_spsc_wait_sweep.md
```

The script always includes the shipped default config in the stable re-check set, so the final report can make a direct before/after recommendation.

Current policy after the `2026-05-02` scans:

- keep the public shipped default conservative: `hybrid + spin=64 + yield=0 + park=50us`
- use the sweep report to identify host-specific candidate configs for local tuning
- do **not** change library defaults based on short-run sweep data alone; require follow-up profiling (`xctrace` or `sample`) plus CPU/throughput/stability evidence

In other words: treat `bench/results/v3_spsc_wait_sweep_20260502.{csv,md}` as a tuning guide, not as automatic proof that one new global default should ship everywhere.

## Focused v3 SPSC case profiling (`sample`)

For `threaded compat` hotspot work, `v3_spsc_optimizer_bench` now supports selecting only the relevant cases:

```bash
./build/bench/v3_spsc_optimizer_bench \
  --only=legacy_batch_threaded,v3_batch_threaded_compat
```

This keeps profiling runs short and avoids unrelated benchmark noise.

Use the helper below to run the selected case and attach macOS `sample` automatically:

```bash
python3 bench/profile_v3_spsc_case_with_sample.py \
  --bench-bin=./build/bench/v3_spsc_optimizer_bench \
  --only=legacy_batch_threaded,v3_batch_threaded_compat \
  --iters=2000000 \
  --batch-iters=120000 \
  --runs=2 \
  --warmup=1 \
  --sample-seconds=4 \
  --output-prefix=bench/results/v3_spsc_threaded_compat_profile
```

If `sample` cannot attach due `task_for_pid` restrictions, the script still saves benchmark output and emits a summary note with the exact error.

