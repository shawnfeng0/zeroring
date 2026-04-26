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

