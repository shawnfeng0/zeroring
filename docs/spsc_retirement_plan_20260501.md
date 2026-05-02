# SPSC Consolidation and Legacy Retirement Plan (2026-05-01)

## Goal

Converge to one SPSC implementation (`v3::Queue<T, traits::spsc_fixed>`) while keeping risk controlled and performance non-regressive.

## Current Status Snapshot

- `v3` lockfree algorithm is aligned to the legacy bip-buffer model (`in/out/last` counters).
- Dual benchmark view is available:
  - `compat` path: API-semantic aligned comparison (`reserve/read` flow)
  - `fast` path: trivial-type bulk ceiling (`try_push_batch/try_pop_batch`)
- Recent long-run benchmark indicates `compat` reached parity or slightly exceeded legacy in batch scenarios.

## Why Not Delete Legacy Immediately

- Legacy is still a valuable oracle for:
  - behavior parity checks
  - quick rollback anchor if regressions appear
  - side-by-side perf triage under scheduler noise

## Phased Plan

### Phase 1: Freeze Legacy (now)

- No new features in `include/zeroring/queue/spsc_ring.h`.
- Only correctness fixes allowed.
- Keep existing legacy tests and benchmark lanes.

### Phase 2: Default to v3

- New call sites should use v3 SPSC APIs.
- Keep benchmark output with both legacy and v3 compat metrics.
- Track parity on long-run parameters before removal decisions.

### Phase 3: Decommission Legacy

- Remove direct includes/usages of `spsc_ring.h` from non-benchmark paths.
- Migrate remaining semantic assertions to v3-specific tests.
- Remove legacy benchmark lanes after stability window closes.

## Gate Criteria

Legacy can be retired only if all gates are met:

1. Correctness gate
   - `zeroring_tests` consistently green on mainline.
2. Performance gate
   - Long-run params reproduce:
     - `batch_ratio_v3_compat_over_legacy >= 1.0`
     - `batch_threaded_ratio_v3_compat_over_legacy >= 1.0`
3. Adoption gate
   - No production/default code path requires `spsc_ring.h`.
4. Documentation gate
   - Latest comparison data captured in `bench/PERFORMANCE_LOG.md`.

## Standard Regression Commands

```bash
cd /Users/shawn.feng/CLionProjects/zeroring
cmake --build build --target zeroring_tests v3_spsc_optimizer_bench -j8
```

```bash
cd /Users/shawn.feng/CLionProjects/zeroring/build
ctest --output-on-failure
```

Short-run:

```bash
cd /Users/shawn.feng/CLionProjects/zeroring/build
./bench/v3_spsc_optimizer_bench --iters=2000000 --batch-iters=100000 --batch-size=64 --capacity=4096
```

Long-run (decision gate):

```bash
cd /Users/shawn.feng/CLionProjects/zeroring/build
./bench/v3_spsc_optimizer_bench --iters=4000000 --batch-iters=200000 --batch-size=64 --capacity=4096
```

## Residual Risk Notes

- Threaded results are sensitive to scheduler and core topology.
- Use repeated long runs and compare medians, not a single best sample.
- Keep legacy lanes until parity is stable across multiple runs, not one run.

