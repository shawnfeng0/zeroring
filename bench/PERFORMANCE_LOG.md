# Performance Log

This file is the long-term performance changelog for `zeroring`.

## Update Rule

After any performance-related code change (optimization or strategy switch), append one new record to this file.

Each record should include:

1. Date and short change summary.
2. Benchmark command(s).
3. Result file path(s).
4. Key metrics (throughput and p99).
5. Comparison against a previous baseline and a short conclusion.

## Record Template

```markdown
## YYYY-MM-DD - <change title>

- Change:
- Scope:
- Command:
  - `...`
- Result files:
  - `...`
- Key metrics:
  - `...`
- Baseline comparison:
  - `...`
- Conclusion:
  - `...`
```

---

## 2026-04-26 - SlotMq hot-path locality and turn computation optimization

- Change:
  - Removed per-slot metadata cacheline padding (`SlotMeta` packing) to improve metadata scan locality.
  - Replaced `turn = sequence / capacity` with bit-shift form `turn = sequence >> shift`.
- Scope:
  - SlotMq microbench focus on `1x1` short-message path.
- Command:
  - Session microbench run (interactive runs; no standalone CSV artifact was kept for this step).
- Result files:
  - Session benchmark notes (same conversation timeline).
- Key metrics:
  - `1x1` throughput improved from about `7.7M msg/s` to about `28M-33M msg/s` after metadata packing.
  - After turn shift optimization, `1x1` reached about `36.8M msg/s`.
- Baseline comparison:
  - Compared to pre-optimization SlotMq baseline in the same session.
  - Net gain was about `4x+` on the hot path.
- Conclusion:
  - Metadata cache behavior and integer-division removal were the most impactful early SlotMq optimizations.

## 2026-04-26 - MPMC core optimization timeline snapshot

- Change:
  - Recorded multi-stage MPMC optimization progression (API refactor, zeroing removal, metadata/buffer mapping updates).
- Scope:
  - Payload `16/64/256B`, configs `1x1/4x1/4x4`, messages per producer `50000`.
- Command:
  - Historical comparison run set (see recorded artifact).
- Result files:
  - `bench/results/mpmc_optimization_compare_20260426.md`
  - `bench/results/mpmc_optimization_compare_20260426.csv`
- Key metrics:
  - Baseline stage (`0cf66b3`) average throughput: `7.61M msg/s`.
  - Latest recorded stage (`89e65d0`) average throughput: `7.75M msg/s`.
  - `64B 4x4` case moved from `3.88M` to `3.32M` in this timeline (trade-off under this refactor set).
- Baseline comparison:
  - Latest stage vs baseline: about `+1.8%` average throughput.
- Conclusion:
  - MPMC mainline optimizations in this period produced small net gains with case-by-case trade-offs.

## 2026-04-26 - SlotMq patch set consolidation (batch reserve/backoff tuning phase)

- Change:
  - Consolidated SlotMq contention/backoff and reservation-path improvements into patch-run comparison set.
- Scope:
  - Payload `16/64/256B`, configs `1x1/4x1/4x4`.
- Command:
  - Patch runs stored as `run1/run2/run3` summaries.
- Result files:
  - `bench/results/slot_patch_runs/summary.txt`
  - `bench/results/slot_patch_runs/run1.csv`
  - `bench/results/slot_patch_runs/run2.csv`
  - `bench/results/slot_patch_runs/run3.csv`
- Key metrics:
  - `mpmc_slot` average throughput: `13.42M msg/s`.
  - Representative cases:
    - `16B 4x4`: `11.89M msg/s`
    - `64B 4x4`: `14.55M msg/s`
    - `256B 4x4`: `6.90M msg/s`
- Baseline comparison:
  - In the same report, `mpmc_slot` average throughput exceeded `rigtorp` (`7.72M`) and `mpmc` (`5.83M`).
- Conclusion:
  - This patch set established SlotMq as the strongest queue in the project benchmark matrix for the compared cases.

## 2026-04-27 - High-contention matrix stabilization (8x8 and 16x16)

- Change:
  - Extended matrix to high contention (`8x8`, `16x16`) and stabilized behavior under heavy scheduler pressure.
- Scope:
  - Payload `16/64/256B`, configs include `1x1/4x1/4x4/8x8/16x16`.
- Command:
  - `./build/bench/zeroring_bench --messages=50000 --csv=bench/results/bench_results_20260427_002032.csv`
- Result files:
  - `bench/results/bench_results_20260427_002032.md`
  - `bench/results/bench_results_20260427_002032.csv`
- Key metrics:
  - Queue summary for `mpmc_slot` average throughput: `12.80M msg/s` (15 valid cases).
  - `16x16` throughput:
    - `16B`: `11.61M msg/s`
    - `64B`: `10.47M msg/s`
    - `256B`: `11.86M msg/s`
- Baseline comparison:
  - Compared to earlier low-contention-only matrices, SlotMq maintained strong throughput after adding high-contention configurations.
- Conclusion:
  - High-thread-count scenarios stayed within the same performance band, indicating the contention-path fixes were effective.

## 2026-04-27 - SlotMq wrap policy benchmark and regression check

- Change:
  - Added configurable `wrap` policy for `SlotMq` reserve behavior (`wrap_on` / `wrap_off`), with `wrap_on` as default.
  - Added `SlotMq` edge-case tests for capacity bound and wrap-off behavior.
- Scope:
  - `size=2/4/8`
  - `4x4` and `8x8` thread configs
  - Throughput and p99 latency
- Command:
  - `timeout 180 ./build/bench/slotmq_wrap_compare --messages=120000 --capacity=65536 --sample-stride=32 --csv=bench/results/slotmq_wrap_compare_20260427.csv`
  - `timeout 240 ./build/bench/zeroring_bench --messages=100000 --capacity=65536 --sample-stride=64 --csv=bench/results/current_runs/bench_current_20260427.csv`
- Result files:
  - `bench/results/slotmq_wrap_compare_20260427.csv`
  - `bench/results/current_runs/bench_current_20260427.csv`
  - Baseline reference: `bench/results/slot_patch_runs/summary.txt`
- Key metrics (wrap compare):
  - `size=4, 4x4`: `wrap_on 17.01M msg/s, p99 1753.62 us` vs `wrap_off 16.22M msg/s, p99 4421.46 us`
  - `size=4, 8x8`: `wrap_on 10.50M msg/s, p99 8495.50 us` vs `wrap_off 8.15M msg/s, p99 19846.17 us`
  - `size=8, 4x4`: `wrap_on 21.85M msg/s, p99 4229.12 us` vs `wrap_off 26.52M msg/s, p99 2550.38 us`
  - `size=8, 8x8`: `wrap_on 17.54M msg/s, p99 5612.08 us` vs `wrap_off 15.42M msg/s, p99 4458.46 us`
- Baseline comparison (`mpmc_slot`, payload `16/64/256`, configs `1x1/4x1/4x4`):
  - Previous average throughput: `13.42M msg/s` (`slot_patch_runs/summary.txt`)
  - Current average throughput: `13.57M msg/s` (`bench_current_20260427.csv`)
  - Delta: `+1.1%`
- Conclusion:
  - Overall throughput level remains stable with slight gain.
  - `wrap_on` is consistently better for `size=4` under contention and remains the default.
  - `size=8` behavior is workload-dependent; if tail-latency is primary in `4x4`, `wrap_off` can be considered.

## 2026-04-27 - VarSlotMq prototype benchmark (vs SlotMq)

- Change:
  - Added `VarSlotMq` prototype (`payload` forward growth + tail-indexed metadata in one arena).
  - Added dedicated comparison runner `bench/varslot_compare.cpp`.
- Scope:
  - reserve size `2/4/8`
  - thread configs `4x4` and `8x8`
  - Throughput and p99 latency
- Command:
  - `timeout 180 ./build/bench/varslot_compare --messages=5000 --capacity=65536 --sample-stride=16 --csv=bench/results/varslot_compare_20260427_5000.csv`
- Result files:
  - `bench/results/varslot_compare_20260427_5000.csv`
- Key metrics:
  - `size=2, 4x4`: `slotmq 5.09M msg/s, p99 44.17 us` vs `varslotmq 0.048M msg/s, p99 414410.62 us`
  - `size=4, 4x4`: `slotmq 7.58M msg/s, p99 639.08 us` vs `varslotmq 1.21M msg/s, p99 14302.83 us`
  - `size=8, 8x8`: `slotmq 7.89M msg/s, p99 1230.67 us` vs `varslotmq 0.042M msg/s, p99 938149.04 us`
- Baseline comparison:
  - Against current `SlotMq` wrap-on path, this prototype is slower in all tested cases.
  - Regression is most severe for `size=2` and high contention.
- Conclusion:
  - `VarSlotMq` confirms semantic feasibility but is not performance-ready.
  - Primary bottlenecks are likely reservation serialization and release ordering waits in the prototype path.

## 2026-04-27 - VarSlotMq optimization pass #1 (release/help + lock-free ReserveOrWait)

- Change:
  - Replaced strict blocking release wait with cooperative release advancement (`released` flag + `release_seq` help loop).
  - Added producer fast path in `ReserveOrWait`: metadata `fetch_add` claim + payload CAS claim (removed global reservation lock from the hot wait path).
- Scope:
  - reserve size `2/4/8`
  - thread configs `4x4` and `8x8`
  - Throughput and p99 latency
- Command:
  - `timeout 180 ./build/bench/varslot_compare --messages=5000 --capacity=65536 --sample-stride=16 --csv=bench/results/varslot_compare_20260427_5000_opt2.csv`
- Result files:
  - `bench/results/varslot_compare_20260427_5000_opt2.csv`
- Key metrics:
  - `size=2, 4x4`: `slotmq 5.93M` vs `varslotmq 6.76M msg/s`
  - `size=4, 8x8`: `slotmq 6.95M` vs `varslotmq 9.92M msg/s`
  - `size=8, 8x8`: `slotmq 9.08M` vs `varslotmq 15.07M msg/s`
- Baseline comparison:
  - vs previous prototype run (`varslot_compare_20260427_5000.csv`), throughput improved by orders of magnitude in the worst cases.
  - Throughput is now in the same band as `SlotMq` and often higher under this matrix.
- Conclusion:
  - The key bottlenecks were synchronization strategy, not data layout.
  - Next tuning should target p99 for small batches (`size=2`) where `VarSlotMq` latency still trails `SlotMq`.

## 2026-04-27 - VarSlotMq optimization pass #2 (low-latency backoff + tiny-batch ordered path)

- Change:
  - Tuned backoff to avoid 1ms sleep fallback in hot contention loops.
  - Added hybrid reservation strategy: `size<=2` uses ordered `Reserve` path to reduce out-of-order claim HOL effects; larger sizes keep lock-free `ReserveOrWait` fast path.
- Scope:
  - reserve size `2/4/8`
  - thread configs `4x4` and `8x8`
  - Throughput and p99 latency
- Command:
  - `timeout 180 ./build/bench/varslot_compare --messages=5000 --capacity=65536 --sample-stride=16 --csv=bench/results/varslot_compare_20260427_5000_opt4.csv`
- Result files:
  - `bench/results/varslot_compare_20260427_5000_opt4.csv`
- Key metrics:
  - `size=2, 4x4`: `slotmq 6.14M, p99 77.54 us` vs `varslotmq 4.11M, p99 36.33 us`
  - `size=2, 8x8`: `slotmq 3.65M, p99 127.00 us` vs `varslotmq 3.18M, p99 129.62 us`
  - `size=8, 8x8`: `slotmq 8.78M, p99 992.08 us` vs `varslotmq 15.97M, p99 1208.00 us`
- Baseline comparison:
  - vs pass #1 (`varslot_compare_20260427_5000_opt2.csv`), `size=2` p99 improved significantly while preserving near-slot throughput.
  - `size=4/8` keeps strong throughput advantage for `VarSlotMq` in contention-heavy configs.
- Conclusion:
  - Hybrid path balances latency and throughput better across mixed packet sizes.
  - `VarSlotMq` now reaches SlotMq-level performance envelope, with workload-dependent trade-offs (small batch latency vs max throughput).

## 2026-04-27 - VarSlotMq optimization pass #3 (size=2 throughput recovery)

- Change:
  - Narrowed ordered reservation path from `size<=2` to `size==1`.
  - `size=2` now uses lock-free reserve/claim fast path again.
- Scope:
  - reserve size `2/4/8`
  - thread configs `4x4` and `8x8`
  - Throughput and p99 latency
- Command:
  - `timeout 180 ./build/bench/varslot_compare --messages=5000 --capacity=65536 --sample-stride=16 --csv=bench/results/varslot_compare_20260427_5000_opt5.csv`
- Result files:
  - `bench/results/varslot_compare_20260427_5000_opt5.csv`
- Key metrics:
  - `size=2, 4x4`: `slotmq 6.61M` vs `varslotmq 6.99M msg/s`
  - `size=2, 8x8`: `slotmq 3.93M` vs `varslotmq 5.67M msg/s`
  - `size=4, 8x8`: `slotmq 6.40M` vs `varslotmq 9.37M msg/s`
- Baseline comparison:
  - vs pass #2 (`opt4`), `size=2` throughput improved substantially and stays in/above SlotMq band.
  - trade-off remains on p99 for very small batches where SlotMq is still lower latency.
- Conclusion:
  - This pass meets the primary goal of pushing VarSlotMq throughput to SlotMq-level (and often above) across the tested matrix.
  - Next steps should target small-batch p99 specifically without regressing current throughput gains.

## 2026-04-27 - VarSlotMq p99 optimization pass #4 (ordered tiny-batch reservation)

- Change:
  - Changed tiny-batch producer wait path from `size==1` ordered reservation to `size<=2` ordered reservation in `ReserveOrWait` / `ReserveOrWaitFor`.
  - Goal: reduce tail-latency spikes caused by out-of-order sequence claims under contention for 2-element reservations.
- Scope:
  - reserve size `2/4/8`
  - thread configs `4x4` and `8x8`
  - Throughput and p99 latency
- Command:
  - `timeout 180 ./build/bench/varslot_compare --messages=5000 --capacity=65536 --sample-stride=16 --csv=bench/results/current_runs/varslot_current_after_p99_opt.csv`
  - `timeout 180 ./build/bench/varslot_compare --messages=5000 --capacity=65536 --sample-stride=16 --csv=bench/results/current_runs/varslot_current_after_p99_opt_run2.csv`
  - `timeout 180 ./build/bench/varslot_compare --messages=5000 --capacity=65536 --sample-stride=16 --csv=bench/results/current_runs/varslot_current_after_p99_opt_run3.csv`
- Result files:
  - Baseline: `bench/results/current_runs/varslot_current_latest.csv`
  - Post-change: `bench/results/current_runs/varslot_current_after_p99_opt.csv`
  - Post-change: `bench/results/current_runs/varslot_current_after_p99_opt_run2.csv`
  - Post-change: `bench/results/current_runs/varslot_current_after_p99_opt_run3.csv`
- Key metrics (size=2 p99 focus):
  - Baseline (`varslotmq`):
    - `2, 4x4`: `1193.96 us`
    - `2, 8x8`: `2980.67 us`
  - Post-change run #1 (`varslot_current_after_p99_opt.csv`):
    - `2, 4x4`: `84.71 us`
    - `2, 8x8`: `822.46 us`
  - Post-change run #2 (`varslot_current_after_p99_opt_run2.csv`):
    - `2, 4x4`: `26.83 us`
    - `2, 8x8`: `356.54 us`
  - Post-change run #3 (`varslot_current_after_p99_opt_run3.csv`):
    - `2, 4x4`: `579.54 us`
    - `2, 8x8`: `507.62 us`
- Baseline comparison:
  - `size=2` p99 improved across all three post-change runs versus baseline.
  - Throughput impact is workload-dependent; p99 improvement is traded against some small-batch throughput in parts of the matrix.
- Conclusion:
  - Ordered reservation for `size<=2` effectively reduces worst-case tail latency for tiny-batch VarSlot workloads.
  - For latency-sensitive tiny batches, this trade-off is favorable; further tuning should recover part of the `size=2` throughput loss.

## 2026-04-28 - Current `SlotMq` vs `VarSlotMq` selection snapshot and notify benchmark helper

- Change:
  - Added a focused notify-comparison helper script: `bench/compare_notify_focus.py`.
  - Captured a fresh comparison between the current `SlotMq` and `VarSlotMq` implementations under both the general one-message benchmark matrix and the dedicated multi-reservation comparison runner.
- Scope:
  - General matrix: payload `16/64/256B`, configs `1x1/4x1/4x4/8x8/16x16`, one message per reservation.
  - Dedicated comparison: reserve size `1..8`, configs `4x4` and `8x8`, fixed `64B` message type, notifications disabled for queue-core throughput comparison.
  - Notify helper artifact: averaged before/after comparison for the commit-side read wakeup optimization.
- Command:
  - `timeout 60 ./build/bench/zeroring_bench --messages=20000 --sample-stride=20000 --csv=bench/results/slot_vs_varslot_matrix_20260428.csv`
  - `timeout 120 ./build/bench/varslot_compare --messages=15000 --capacity=65536 --sample-stride=256 --configs=4x4,8x8 --reserve-min=1 --reserve-max=8 --reserve-step=1 --csv=bench/results/varslot_compare_20260428.csv`
  - `python3 ./bench/compare_notify_focus.py --before-bin=/tmp/zeroring_perf_head/build/bench/zeroring_bench --after-bin=./build/bench/zeroring_bench --messages=5000 --sample-stride=5000 --repetitions=2 --csv=bench/results/notify_focus_compare_20260428.csv`
- Result files:
  - `bench/results/slot_vs_varslot_matrix_20260428.csv`
  - `bench/results/varslot_compare_20260428.csv`
  - `bench/results/notify_focus_compare_20260428.csv`
- Key metrics:
  - General matrix (`ReserveOrWait(1)`): `SlotMq` remains the stronger default queue.
    - `16B 4x4`: `slot 8.88M msg/s` vs `varslot 4.91M`
    - `64B 8x8`: `slot 10.42M msg/s` vs `varslot 3.46M`
    - `256B 16x16`: `slot 9.63M msg/s` vs `varslot 2.42M`
  - Dedicated multi-reservation comparison (`64B`, notify disabled): `VarSlotMq` overtakes `SlotMq` once reserve sizes become truly batched.
    - `4x4, size=1`: `slot 7.36M` vs `varslot 4.58M`
    - `4x4, size=4`: `slot 12.33M` vs `varslot 17.42M`
    - `8x8, size=2`: `slot 5.30M` vs `varslot 7.93M`
    - `8x8, size=6`: `slot 11.62M` vs `varslot 15.54M`
  - Focused notify helper: the previously landed commit-side read wakeup optimization remains directionally positive for `SlotMq` under high contention, while release-side follow-up experiments did not show a stable enough gain to keep.
- Baseline comparison:
  - Relative to the project’s current mainline behavior, the fresh comparison clarifies the queue-family split:
    - `SlotMq` is the best default for fixed-size, single-message workloads.
    - `VarSlotMq` becomes attractive when the workload can consistently amortize reservation cost across batches (`size >= 2~4`).
- Conclusion:
  - Treat `SlotMq` as the general-purpose MPMC choice.
  - Switch to `VarSlotMq` when your producers naturally emit bursts / packets / batched reservations and you are optimizing for throughput more than for the cleanest `p99`.

## 2026-04-29 - Logging-style `SlotMq` vs `VarSlotMq` benchmark

- Change:
  - Added `bench/logging_compare.cpp` for producer-heavy async-logging style workloads.
  - Added `bench/format_logging_results.py` to generate a Markdown recommendation report from the CSV output.
- Scope:
  - Fixed log record sizes `64B`, `128B`, `256B`.
  - Producer-heavy configs `4x1`, `8x1`, `8x2`, `16x1`.
  - Metrics: records/s, MiB/s, `p50`, `p99`.
- Command:
  - `timeout 240 ./build/bench/logging_compare --messages=25000 --capacity=8192 --sample-stride=32 --csv=bench/results/logging_compare_20260429.csv`
  - `python3 bench/format_logging_results.py bench/results/logging_compare_20260429.csv bench/results/logging_compare_20260429.md`
- Result files:
  - `bench/results/logging_compare_20260429.csv`
  - `bench/results/logging_compare_20260429.md`
- Key metrics:
  - Queue summary:
    - `slotmq`: avg `9.51M records/s`, avg `1395.62 MiB/s`, avg `p99 1128.72 us`, throughput wins `12/12`.
    - `varslotmq`: avg `4.08M records/s`, avg `586.55 MiB/s`, avg `p99 2128.88 us`, throughput wins `0/12`.
  - Representative cases:
    - `64B, 4x1`: `slotmq 12.48M records/s, p99 30.62 us` vs `varslotmq 5.52M, p99 7.21 us`
    - `128B, 8x2`: `slotmq 10.31M, p99 1343.92 us` vs `varslotmq 3.67M, p99 76.38 us`
    - `256B, 8x1`: `slotmq 12.85M, p99 241.50 us` vs `varslotmq 3.81M, p99 168.92 us`
- Baseline comparison:
  - This logging-style matrix is stricter than the earlier general queue matrix because every producer emits exactly one log record per reservation.
  - Under that constraint, the previous project guidance is reinforced: `SlotMq` is the stronger default when the logging pipeline is fundamentally one-record-per-enqueue.
- Conclusion:
  - For async logging with one committed record per reservation, prefer `SlotMq`.
  - Keep `VarSlotMq` for pipelines that may later aggregate records into packet-style batches; it is not the best default for the fixed-record logging path.

## 2026-04-29 - Mixed-size logging benchmark (`64B/128B/256B` pattern)

- Change:
  - Added `bench/logging_variable_compare.cpp` for variable-size log-message workloads.
  - Added `bench/format_logging_variable_results.py` to summarize logical-throughput vs reserved-byte-throughput.
- Scope:
  - Repeating message-size pattern: `64B`, `128B`, `256B`.
  - `SlotMq` uses fixed `256B` slots; `VarSlotMq` reserves exact word counts.
  - Producer-heavy configs `4x1`, `8x1`, `8x2`, `16x1`.
- Command:
  - `timeout 240 ./build/bench/logging_variable_compare --messages=25000 --capacity=8192 --sample-stride=32 --csv=bench/results/logging_variable_compare_20260429.csv`
  - `python3 bench/format_logging_variable_results.py bench/results/logging_variable_compare_20260429.csv bench/results/logging_variable_compare_20260429.md`
- Result files:
  - `bench/results/logging_variable_compare_20260429.csv`
  - `bench/results/logging_variable_compare_20260429.md`
- Key metrics:
  - Queue summary:
    - `slotmq`: avg `4.64M msg/s`, avg logical `661.21 MiB/s`, avg reserved `1133.50 MiB/s`, avg `p99 2283.92 us`, logical-throughput wins `3/4`.
    - `varslotmq`: avg `3.58M msg/s`, avg logical `509.77 MiB/s`, avg reserved `509.77 MiB/s`, avg `p99 1846.76 us`, logical-throughput wins `1/4`.
  - Representative cases:
    - `4x1`: `varslotmq 726.81 logical MiB/s` vs `slotmq 662.55` (VarSlot wins the low-contention mixed-size case)
    - `8x1`: `slotmq 712.04 logical MiB/s` vs `varslotmq 500.09`
    - `16x1`: `slotmq 623.75 logical MiB/s` vs `varslotmq 332.28`
- Baseline comparison:
  - Compared with the fixed-size logging benchmark above, mixed-size reservations improve `VarSlotMq` relative standing because it no longer pays the same wasted-slot overhead as `SlotMq` on `64B` and `128B` messages.
  - Even so, the current implementation still leaves `SlotMq` ahead in most producer-heavy cases.
- Conclusion:
  - Mixed message sizes narrow the gap, and `VarSlotMq` can win at low contention when byte-precise reservations matter.
  - For the current implementation, `SlotMq` remains the default recommendation unless memory efficiency or future burst/batch semantics are more important than raw throughput.

## 2026-04-29 - Weighted-random mixed-size logging benchmark (`70/20/10`)

- Change:
  - Extended `bench/logging_variable_compare.cpp` to support `repeat` and `random` size distributions with configurable `--sizes` / `--weights`.
- Scope:
  - Random-weighted message sizes: `64B/128B/256B = 70%/20%/10%`.
  - Producer-heavy configs `4x1`, `8x1`, `8x2`, `16x1`.
  - Compared logical throughput, reserved-byte throughput, and latency.
- Command:
  - `timeout 240 ./build/bench/logging_variable_compare --distribution=random --sizes=64,128,256 --weights=70,20,10 --messages=25000 --capacity=8192 --sample-stride=32 --csv=bench/results/logging_variable_compare_random_20260429.csv`
  - `python3 bench/format_logging_variable_results.py bench/results/logging_variable_compare_random_20260429.csv bench/results/logging_variable_compare_random_20260429.md`
- Result files:
  - `bench/results/logging_variable_compare_random_20260429.csv`
  - `bench/results/logging_variable_compare_random_20260429.md`
- Key metrics:
  - Queue summary:
    - `slotmq`: avg `4.89M msg/s`, avg logical `448.09 MiB/s`, avg reserved `1193.50 MiB/s`, avg `p99 2114.74 us`, logical-throughput wins `3/4`.
    - `varslotmq`: avg `3.81M msg/s`, avg logical `349.13 MiB/s`, avg reserved `349.13 MiB/s`, avg `p99 1660.71 us`, logical-throughput wins `1/4`.
  - Representative cases:
    - `4x1`: `varslotmq 494.26 logical MiB/s` vs `slotmq 486.77` (VarSlot wins the lowest-contention random-weighted case)
    - `8x2`: `slotmq 441.40 logical MiB/s` vs `varslotmq 329.07`
    - `16x1`: `slotmq 417.80 logical MiB/s` vs `varslotmq 237.53`
- Baseline comparison:
  - Versus the equal-cycle `64/128/256` repeat pattern, skewing traffic toward `64B` improves `VarSlotMq`'s space-efficiency case but does not flip the overall winner.
  - `SlotMq` still dominates most producer-heavy configs, even while paying a higher reserved-byte cost.
- Conclusion:
  - Randomized variable-size logging narrows the throughput gap slightly, but `SlotMq` remains the pragmatic default under current implementation quality.
  - `VarSlotMq` is most attractive when byte-precise reservation and low-contention producer layouts matter more than absolute throughput.

## 2026-04-29 - Small-message-heavy random logging benchmark (`85/10/5`)

- Change:
  - Reused the weighted-random distribution support in `bench/logging_variable_compare.cpp` to model a more log-like small-message-heavy traffic mix.
- Scope:
  - Random-weighted message sizes: `64B/128B/256B = 85%/10%/5%`.
  - Producer-heavy configs `4x1`, `8x1`, `8x2`, `16x1`.
  - Compared logical throughput, reserved-byte throughput, and latency.
- Command:
  - `timeout 240 ./build/bench/logging_variable_compare --distribution=random --sizes=64,128,256 --weights=85,10,5 --messages=25000 --capacity=8192 --sample-stride=32 --csv=bench/results/logging_variable_compare_smallheavy_20260429.csv`
  - `python3 bench/format_logging_variable_results.py bench/results/logging_variable_compare_smallheavy_20260429.csv bench/results/logging_variable_compare_smallheavy_20260429.md`
- Result files:
  - `bench/results/logging_variable_compare_smallheavy_20260429.csv`
  - `bench/results/logging_variable_compare_smallheavy_20260429.md`
- Key metrics:
  - Queue summary:
    - `slotmq`: avg `5.57M msg/s`, avg logical `425.75 MiB/s`, avg reserved `1360.82 MiB/s`, avg `p99 1885.05 us`, logical-throughput wins `4/4`.
    - `varslotmq`: avg `3.70M msg/s`, avg logical `282.42 MiB/s`, avg reserved `282.42 MiB/s`, avg `p99 1477.68 us`, logical-throughput wins `0/4`.
  - Representative cases:
    - `4x1`: `slotmq 537.67 logical MiB/s` vs `varslotmq 392.01`
    - `8x2`: `slotmq 385.81 logical MiB/s` vs `varslotmq 273.81`
    - `16x1`: `slotmq 358.02 logical MiB/s` vs `varslotmq 195.87`
- Baseline comparison:
  - Versus the `70/20/10` run above, pushing the mix even harder toward `64B` does **not** help `VarSlotMq` enough to reclaim the low-contention win.
  - In this more logging-like skew, `SlotMq` wins every tested configuration despite spending far more reserved bytes.
- Conclusion:
  - If your real-world log stream is dominated by small records, current `SlotMq` throughput still outweighs its slot waste.
  - `VarSlotMq` remains a space-efficiency and future-batching option, not the default throughput choice for a small-message-heavy logger.

## 2026-04-29 - 128B-centric random logging benchmark (`90/8/2`)

- Change:
  - Extended `bench/logging_variable_compare.cpp` so `SlotMq` fixed-slot size is chosen from the largest configured message (`256/512/1024` dispatch), enabling realistic occasional-large-record profiles.
- Scope:
  - Random-weighted message sizes: `128B/256B/512B = 90%/8%/2%`.
  - Producer-heavy configs `4x1`, `8x1`, `8x2`, `16x1`.
  - Compared logical throughput, reserved-byte throughput, and latency.
- Command:
  - `timeout 240 ./build/bench/logging_variable_compare --distribution=random --sizes=128,256,512 --weights=90,8,2 --messages=25000 --capacity=8192 --sample-stride=32 --csv=bench/results/logging_variable_compare_128center_20260429.csv`
  - `python3 bench/format_logging_variable_results.py bench/results/logging_variable_compare_128center_20260429.csv bench/results/logging_variable_compare_128center_20260429.md`
- Result files:
  - `bench/results/logging_variable_compare_128center_20260429.csv`
  - `bench/results/logging_variable_compare_128center_20260429.md`
- Key metrics:
  - Queue summary:
    - `slotmq`: avg `4.96M msg/s`, avg logical `690.72 MiB/s`, avg reserved `2423.39 MiB/s`, avg `p99 2014.43 us`, logical-throughput wins `3/4`.
    - `varslotmq`: avg `3.74M msg/s`, avg logical `521.06 MiB/s`, avg reserved `521.06 MiB/s`, avg `p99 4107.81 us`, logical-throughput wins `1/4`.
  - Representative cases:
    - `4x1`: `varslotmq 770.06 logical MiB/s` vs `slotmq 682.70` (VarSlot wins the lowest-contention 128B-centric case)
    - `8x2`: `slotmq 749.64 logical MiB/s` vs `varslotmq 418.78`
    - `16x1`: `slotmq 584.32 logical MiB/s` vs `varslotmq 372.98`
- Baseline comparison:
  - Relative to the earlier `64/128/256`-dominant profiles, moving the center of gravity to `128B` improves the absolute logical throughput of both queues.
  - `VarSlotMq` still benefits at `4x1`, but once producer pressure rises, `SlotMq` regains a clear lead despite paying for `512B` fixed slots.
- Conclusion:
  - For a more realistic “logs are usually around 128 bytes, occasionally larger” workload, `SlotMq` is still the safer throughput default.
  - `VarSlotMq` remains worth considering only when low-contention producer layouts and byte-precise reservation are more important than sustained producer-heavy throughput.

## 2026-04-29 - VarSlotMq metadata packing (`SlotMeta 24B -> 16B`)

- Change:
  - Removed the unused `pad` field from `VarSlotMq::SlotMeta`.
  - Folded the `released` flag into the high bit of `payload_offset`.
  - Resulting metadata size changed from `24B` to `16B` per descriptor.
- Scope:
  - Logging-style variable-size workloads with producer-heavy layouts.
  - Follow-up focused on the previously discussed small-buffer cases (`32KB` / `64KB`).
- Command:
  - Interactive current-vs-baseline comparison using `Release` `logging_variable_compare` binaries from the main working tree and a clean `HEAD` worktree.
  - Representative reproduction commands are captured in `docs/varslot_meta_pack_20260429.md`.
- Result files:
  - `docs/varslot_meta_pack_20260429.md`
- Key metrics:
  - Longer verification runs for `varslotmq` showed small positive throughput deltas in the representative producer-heavy cases:
    - `smallheavy_32kb`: about `+3.84%` average (`16x1`, `32x1`)
    - `128center_32kb`: about `+2.62%` average (`16x1`, `32x1`)
    - `128center_64kb`: about `+1.46%` average (`16x1`, `32x1`)
  - Main/TSAN validation in the same session remained green (`43/43` tests passed in both builds).
- Baseline comparison:
  - Against the clean pre-change `HEAD`, no stable throughput regression was reproduced.
  - A short full matrix showed noticeable noise, so the conclusion is based primarily on the longer reruns.
- Conclusion:
  - This metadata packing pass appears to be a net win: materially lower metadata footprint, preserved correctness, and throughput that is roughly flat to modestly improved (`~+1%` to `+4%`) in the targeted logging-style small-buffer scenarios.

## 2026-05-01 - v3 SPSC lockfree hot-path alignment and dual-mode benchmark (`compat` vs `fast`)

- Change:
  - Reworked `v3` SPSC lockfree hot paths to better align with legacy `spsc::Mq` behavior while preserving v3 API semantics.
  - Added dual-mode batch benchmark output:
    - `compat`: `reserve/read` API path (semantic alignment comparison)
    - `fast`: trivial-type bulk path (`try_push_batch/try_pop_batch`) for throughput ceiling.
  - Hotspot-driven optimizations in this phase include:
    - trivial `try_push` direct commit path
    - per-endpoint pinned state (`hot_reservation_` / `hot_batch_`) to avoid per-op state churn
    - consumer cached-`last_` behavior aligned closer to legacy
    - architecture-aware spin relax (`yield`/`pause`) in backoff loops.
- Scope:
  - `bench/v3_spsc_optimizer_bench.cpp`
  - `include/zeroring/queue/v3_spsc_lockfree_impl.h`
  - payload type: `int`
  - scenarios: push/pop, batch, threaded push/pop, threaded batch
- Command:
  - `cmake --build build --target zeroring_tests v3_spsc_optimizer_bench -j8`
  - `cd build && ctest --output-on-failure`
  - `./bench/v3_spsc_optimizer_bench --iters=4000000 --batch-iters=200000 --batch-size=64 --capacity=4096`
- Result files:
  - Session benchmark output (no dedicated CSV artifact generated by this bench tool).
- Key metrics (best Mops, long run):
  - `legacy_push_pop=16.05`, `v3_push_pop=39.80`
  - `legacy_push_pop_threaded=20.42`, `v3_push_pop_threaded=46.55`
  - `legacy_batch=594.15`, `v3_batch_compat=602.05`, `v3_batch_fast=1674.21`
  - `legacy_batch_threaded=752.56`, `v3_batch_threaded_compat=773.77`, `v3_batch_threaded_fast=2204.44`
- Baseline comparison:
  - vs legacy (`spsc::Mq`) under `compat` path:
    - `batch_ratio_v3_compat_over_legacy=1.013`
    - `batch_threaded_ratio_v3_compat_over_legacy=1.028`
  - vs legacy under `fast` path:
    - `batch_ratio_v3_fast_over_legacy=2.818`
    - `batch_threaded_ratio_v3_fast_over_legacy=2.929`
- Conclusion:
  - v3 SPSC now reaches and slightly exceeds legacy throughput on the semantic-aligned batch path (`compat`) in both single-thread and threaded benchmark modes.
  - bulk fast path provides a significantly higher throughput ceiling while keeping `compat` numbers visible for apples-to-apples tracking.

## 2026-05-02 - v3 SPSC wait-loop clock throttling + noexcept emplace fast path + counter layout isolation

- Change:
  - Added timeout deadline-check throttling for spin/yield phases in `reserve_for` / `read_for` / `pop_for` to reduce `steady_clock::now()` overhead.
  - Added `std::is_nothrow_constructible_v<T, Args...>` fast path in `Producer::try_emplace` to avoid unnecessary exception scaffolding.
  - Reordered and aligned hot shared counters to isolate `in/out/last/closed` cache lines more explicitly.
- Scope:
  - `include/zeroring/queue/v3_spsc_lockfree_impl.h`
  - `bench/v3_spsc_optimizer_bench.cpp`
  - payload type: `int`
  - scenarios: push/pop, batch, threaded push/pop, threaded batch
- Command:
  - `cmake --build /Users/shawn.feng/CLionProjects/zeroring/build --target v3_spsc_optimizer_bench -j8`
  - `timeout 180 /Users/shawn.feng/CLionProjects/zeroring/build/bench/v3_spsc_optimizer_bench --iters=2000000 --batch-iters=100000 --batch-size=64 --capacity=4096 --runs=3 --warmup=1`
- Result files:
  - Session benchmark output (no CSV path provided in this run).
- Key metrics (best Mops):
  - `legacy_push_pop=16.37`, `v3_push_pop=44.61`
  - `legacy_push_pop_threaded=17.28`, `v3_push_pop_threaded=33.71`
  - `legacy_batch=618.78`, `v3_batch_compat=622.94`, `v3_batch_fast=1792.82`
  - `legacy_batch_threaded=890.69`, `v3_batch_threaded_compat=796.54`, `v3_batch_threaded_fast=2300.06`
- Baseline comparison:
  - `batch_ratio_v3_compat_over_legacy=1.007` (single-thread compat stays above legacy in this run).
  - `batch_threaded_ratio_v3_compat_over_legacy=0.894` (threaded compat below legacy in this short sample; variance remains high).
  - `batch_ratio_v3_fast_over_legacy=2.897`, `batch_threaded_ratio_v3_fast_over_legacy=2.582`.
- Conclusion:
  - This pass preserves/improves single-thread compat and keeps strong fast-path headroom.
  - Threaded compat is still noisy and did not clear the `>=1.0` gate in this sample; next action should be longer multi-run profiling/tuning rather than further blind micro-changes.

## 2026-05-02 - v3 SPSC micro-optimization package apples-to-apples before/after compare

- Change:
  - Added focused reproduction helpers:
    - `bench/prepare_v3_spsc_pre_micro_source.py`
    - `bench/compare_v3_spsc_focus.py`
  - Compared the current workspace against a temporary source tree with only the three micro-optimizations reverted, avoiding unrelated historical drift.
- Scope:
  - `include/zeroring/queue/v3_spsc_lockfree_impl.h`
  - `bench/v3_spsc_optimizer_bench.cpp`
  - payload type: `int`
  - repeated focused comparison (`repetitions=3`) with internal `runs=3`
- Command:
  - `python3 bench/prepare_v3_spsc_pre_micro_source.py --src=/Users/shawn.feng/CLionProjects/zeroring --dst=/tmp/zeroring_v3_spsc_pre_micro_current`
  - `cmake -S /tmp/zeroring_v3_spsc_pre_micro_current -B /tmp/zeroring_v3_spsc_pre_micro_current/build -DZERORING_BUILD_BENCHMARKS=ON`
  - `cmake --build /tmp/zeroring_v3_spsc_pre_micro_current/build --target v3_spsc_optimizer_bench -j8`
  - `cmake --build /Users/shawn.feng/CLionProjects/zeroring/build --target v3_spsc_optimizer_bench -j8`
  - `python3 bench/compare_v3_spsc_focus.py --before-bin=/tmp/zeroring_v3_spsc_pre_micro_current/build/bench/v3_spsc_optimizer_bench --after-bin=/Users/shawn.feng/CLionProjects/zeroring/build/bench/v3_spsc_optimizer_bench --iters=2000000 --batch-iters=100000 --batch-size=64 --capacity=4096 --runs=3 --warmup=1 --repetitions=3 --csv=bench/results/v3_spsc_micro_opt_compare_20260502.csv --md=bench/results/v3_spsc_micro_opt_compare_20260502.md`
- Result files:
  - `bench/results/v3_spsc_micro_opt_compare_20260502.csv`
  - `bench/results/v3_spsc_micro_opt_compare_20260502.md`
- Key metrics (after vs pre-micro baseline, averaged over external repetitions):
  - `v3_push_pop`: best `44.00 -> 44.02` (`+0.04%`), mean `43.49 -> 43.72` (`+0.54%`)
  - `v3_batch_compat`: best `628.39 -> 629.33` (`+0.15%`), mean `621.51 -> 621.51` (`~0%`)
  - `v3_batch_fast`: best `1726.09 -> 1777.46` (`+2.98%`), mean `1711.60 -> 1749.55` (`+2.22%`)
  - `v3_batch_threaded_fast`: best `2029.95 -> 2342.20` (`+15.38%`), mean `1958.84 -> 2327.81` (`+18.84%`)
  - `v3_push_pop_threaded`: best `44.11 -> 39.86` (`-9.64%`), mean `41.68 -> 37.33` (`-10.42%`)
  - `v3_batch_threaded_compat`: best `792.68 -> 730.83` (`-7.80%`), mean `716.67 -> 714.82` (`-0.26%`)
- Baseline comparison:
  - semantic-aligned single-thread path stayed flat-to-slightly-positive:
    - `batch_ratio_v3_compat_over_legacy: 1.015 -> 1.034`
    - `push_pop_ratio_v3_over_legacy: 2.732 -> 2.737`
  - fast-path throughput improved materially:
    - `batch_ratio_v3_fast_over_legacy: 2.788 -> 2.921`
    - `batch_threaded_ratio_v3_fast_over_legacy: 2.305 -> 2.684`
  - threaded compat still did not stabilize:
    - `batch_threaded_ratio_v3_compat_over_legacy: 0.903 -> 0.837`
    - `push_pop_threaded_ratio_v3_over_legacy: 2.171 -> 2.024`
- Conclusion:
  - As a minimal-risk package, these changes are safe and useful for single-thread / bulk-fast paths.
  - They are **not** a complete fix for `threaded compat`; the next step should be profiling and wait-parameter scanning, not more blind hot-path edits.

## 2026-05-02 - v3 SPSC wait-parameter sweep (default retune deferred)

- Change:
  - Added `bench/sweep_v3_spsc_wait_params.py` to scan `wait_strategy`, `spin_limit`, `yield_after`, and `park_us`.
  - Rebuilt and re-ran the sweep after fixing producer-side `out.load(..., acquire)` ordering in the SPSC path.
  - Decision after the reruns: **keep shipped defaults conservative** (`64 / 0 / 50us`) until profiling explains the remaining threaded variance.
- Scope:
  - `include/zeroring/queue/v3_queue.h`
  - `bench/v3_spsc_optimizer_bench.cpp`
  - `bench/sweep_v3_spsc_wait_params.py`
  - focus metric: `v3_batch_threaded_compat`
- Command:
  - `python3 bench/sweep_v3_spsc_wait_params.py --bench-bin=/Users/shawn.feng/CLionProjects/zeroring/build/bench/v3_spsc_optimizer_bench --iters=400000 --batch-iters=30000 --batch-size=64 --capacity=4096 --runs=1 --warmup=0 --top-k=5 --stable-repetitions=3 --stable-iters=1500000 --stable-batch-iters=80000 --stable-runs=3 --stable-warmup=1 --csv=bench/results/v3_spsc_wait_sweep_20260502.csv --md=bench/results/v3_spsc_wait_sweep_20260502.md`
- Result files:
  - `bench/results/v3_spsc_wait_sweep_20260502.csv`
  - `bench/results/v3_spsc_wait_sweep_20260502.md`
- Key metrics:
  - Quick scan can overestimate winners heavily; several short-run ratios above `1.4~1.9` collapsed under stable re-check.
  - Final post-fix stable re-check on this host included:
    - shipped default `hybrid:spin=64:yield=0:park_us=50`: `threaded_compat_ratio_avg=0.864`, then `0.844` on a later rerun
    - candidate `hybrid:spin=1024:yield=128:park_us=50`: `threaded_compat_ratio_avg=0.821` on the final sweep rerun
    - one aggressive candidate `hybrid:spin=64:yield=0:park_us=0`: `threaded_compat_ratio_avg=1.059`, but this effectively removes the sleep phase and materially changes CPU behavior
  - Direct long-run pairwise compares also varied significantly, reinforcing that this is now a profiling problem rather than a pure parameter-search problem.
- Baseline comparison:
  - Parameter tuning clearly moves the needle, but the winner is not stable enough across reruns to justify a global default change.
  - Aggressive low-park / no-park candidates can improve threaded compat, but they trade away the lower-CPU intent of the shipped hybrid default.
- Conclusion:
  - Wait-parameter tuning is a real lever for `threaded compat`, but after the correctness fix the measurement remained too unstable to lock in a new shipped default responsibly.
  - The repository keeps the conservative public default (`64 / 0 / 50us`) and treats sweep winners as host-local tuning candidates only.
  - Next step should be function-level profiling (`xctrace` or `sample`) to explain the remaining gap instead of more blind parameter edits.

## 2026-05-02 - v3 SPSC threaded-compat follow-up (acquire fix + focused profiling tooling)

- Change:
  - Strengthened producer-side reclamation refresh loads from `out.load(relaxed)` to `out.load(acquire)` in SPSC reserve/push-batch paths to respect release/acquire reuse ordering.
  - Added `--only=<a,b,c>` support to `v3_spsc_optimizer_bench` for case-focused runs.
  - Added `bench/profile_v3_spsc_case_with_sample.py` for one-command `sample` capture against selected `v3` cases.
- Scope:
  - `include/zeroring/queue/v3_spsc_lockfree_impl.h`
  - `bench/v3_spsc_optimizer_bench.cpp`
  - `bench/profile_v3_spsc_case_with_sample.py`
- Command:
  - `cmake --build /Users/shawn.feng/CLionProjects/zeroring/build_tsan --target zeroring_tests -j8`
  - `timeout 240 ctest --test-dir /Users/shawn.feng/CLionProjects/zeroring/build_tsan --output-on-failure`
  - `./build/bench/v3_spsc_optimizer_bench --iters=200000 --batch-iters=10000 --runs=1 --warmup=0 --only=legacy_batch_threaded,v3_batch_threaded_compat`
  - `python3 bench/profile_v3_spsc_case_with_sample.py --bench-bin=./build/bench/v3_spsc_optimizer_bench --only=legacy_batch_threaded,v3_batch_threaded_compat --iters=2000000 --batch-iters=120000 --runs=2 --warmup=1 --sample-seconds=2 --output-prefix=bench/results/v3_spsc_threaded_compat_profile`
- Result files:
  - `bench/results/v3_spsc_threaded_compat_profile_20260502_121321_bench.txt`
  - `bench/results/v3_spsc_threaded_compat_profile_20260502_121321.md`
- Key metrics / validation:
  - TSAN regression returned to green: `76/76` passed after the acquire-ordering fix.
  - Focused benchmark path now reports direct compat ratio under `--only` selection.
  - On this host, `sample` attach for `v3_spsc_optimizer_bench` currently fails with `task_for_pid`-style permission error; helper records the failure note instead of dropping artifacts.
- Conclusion:
  - Correctness ordering in SPSC slot reuse is now explicit and TSAN-clean.
  - Benchmark/profiling loop is now much tighter (`--only` + profile helper), so further threaded-compat optimization can proceed with less measurement noise once process-attach permissions are resolved.

## 2026-07-02 - VarSlot Producer Optimizations (Space Pre-check & Unified Tail Cache)

- Change:
  - Added a capacity pre-check in `VarSlotProducerV2::Reserve` inside the metadata loop, preventing producers from advancing `prod_seq_` to create tombstones when the payload area is fully saturated. This completely cures "tombstone storm" cascading performance degradation.
  - Optimized `payload_tail_` atomic loads under the CAS loop: unified size-based special-casing and utilized a single `tail_refreshed` reload strategy, eliminating up to 11 atomic load-acquire operations under heavy contention.
  - Increased CAS retry limit to 32 attempts on the hot path to raise success probability under high concurrency.
- Scope:
  - `include/zeroring/queue/mpmc_varslot_ring.h`
- Command:
  - `./build/bench/logging_compare`
  - `./build/bench/producer_claim_compare`
- Validation:
  - Unit tests: `115/115` passed on release and TSAN builds.
  - Relacy: Correctness verified under lockfree-fast mode.
- Key metrics:
  - Under deep capacity exhaustion/contention (`logging_compare 64B, 8x1` config):
    - Throughput increased **8.7x** from `435,038` to `3,772,717` RPS.
    - P99 latency reduced **2,160x** from `54.6` ms to `25.17` us.
  - Under heavy multi-producer concurrent claim contention (`producer_claim_compare`):
    - `varslotmq,2,4,4` throughput increased **+62.3%** (`10.06M` -> `16.32M` msg/s).
    - `varslotmq,16,4,4` throughput increased **+63.0%** (`19.20M` -> `31.30M` msg/s).
    - `varslotmq,32,16,1` throughput increased from `46.90M` to `49.97M` msg/s, exceeding both SlotMQ and old baseline limits.
- Conclusion:
  - Disallowing metadata sequences on capacity exhaustion and removing redundant dirty cache lines in the retry loop successfully restores VarSlotMQ to peak baseline performance across all shapes, delivering massive speedups under contention.

## 2026-07-02 - VarSlot Reserve precheck narrowing follow-up

- Change:
  - Temporarily narrowed the early payload capacity precheck in `VarSlotProducerV2::Reserve` so it only ran for larger reservation sizes, while keeping the bounded internal retry logic added in the previous step.
  - After benchmarking, the narrowing did not show a clear enough win to justify keeping it.
  - Rolled the narrowing back so the early capacity precheck once again applies to all reservation sizes.
- Scope:
  - `include/zeroring/queue/mpmc_varslot_ring.h`
  - `bench/PERFORMANCE_LOG.md`
- Command:
  - `./build/bench/producer_claim_compare | grep '^varslotmq'`
  - `./build/bench/logging_compare | grep '^varslotmq'`
- Validation:
  - The corrected `MpmcVarSlotRingV2Test` pressure coverage remained green in release, TSAN, and Relacy validation from the prior step.
- Key metrics / observations:
  - Producer-heavy cases remained mixed rather than showing a consistent across-the-board improvement.
  - Logging-style contention did not produce a convincing enough gain to offset the extra branch/shape complexity of the narrowed precheck.
- Conclusion:
  - The safe decision is to keep the already-validated internal retry/tombstone avoidance logic, but drop the size-gated precheck narrowing.
  - Next optimization work should move back to the real hot shapes (`reserve=8/16/32`, especially producer-heavy `16x1` and `8x8`) instead of continuing to micro-tune this layer.



