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

