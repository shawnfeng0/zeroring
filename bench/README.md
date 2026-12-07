# zeroring Benchmarks

Benchmarks covering every active `zeroring` engine and RTOS backend.

## Build

```bash
cmake -S . -B build -DZERORING_BUILD_BENCHMARKS=ON
cmake --build build -j4
```

## Primary Suite: `scenario_selection_bench`

Comprehensive side-by-side comparison across Scenarios `1`–`8` (1P1C fixed/RTT/var, 4P1C MPSC logging, 2P2C/3P3C MPMC work queues, reliable broadcast & Kafka hybrid, drop-oldest broadcast, `LatestBuffer` / `ZeroCopyBroadcast`, cold blocking wakeup & notify overhead, and non-trivial/move-only C++ objects):

```bash
./build/bench/scenario_selection_bench             # full suite
./build/bench/scenario_selection_bench 3A          # filter by prefix (e.g. 1A, 2A, 3A, 4, 5A, 7A, 8C)
```

## External Baseline Comparisons (`zeroring_bench`, `mpsc_logging_bench`)

Compares `SpscRing`, `MpscRing`, `ShardedMpscRing`, and `MpmcRing` against `rigtorp::MPMCQueue` and `moodycamel::ConcurrentQueue`:

```bash
./build/bench/zeroring_bench --messages=100000 --csv=bench/results.csv
./build/bench/mpsc_logging_bench --messages=100000 --capacity=4096
```

## Focused Microbenchmarks

- **`spsc_optimizer_bench`**: `SpscRing` single-thread & threaded push/pop and batch throughput (`--only=...`, `--wait-strategy=...`, `--csv=...`).
- **`spsc_wait_strategy_compare`**: `notify_on` vs `notify_off` wait strategy comparison for `SpscRing`.
- **`logging_compare`**: Fixed-size (`64B`/`128B`/`256B`) async logging comparison (`MpscRing` vs `MpmcRing`).
- **`logging_variable_compare`**: Variable-size (`repeat` or weighted `random`) logging throughput and reserved-byte efficiency for `MpmcRing`.
- **`producer_claim_compare`**: Producer reservation contention (`reserve_attempts`, `reserve_failures`) across reserve sizes (`1..32`) and thread topologies (`1x1..16x1`).

## Single-Core ARM Cortex-M3 RTOS Benchmarks

Four standalone QEMU Cortex-M3 (`mps2-an385`) RTOS benchmark projects comparing `zeroring` native semaphore `Eventcount` backends against OS native queues and mutex rings:

- `bench/rtos_zephyr_bench/` (Zephyr RTOS v3.7)
- `bench/rtos_nuttx_bench/` (Apache NuttX)
- `bench/rtos_freertos_bench/` (FreeRTOS V11.1)
- `bench/rtos_rtx5_bench/` (Keil RTX5 / CMSIS-RTOS2)
