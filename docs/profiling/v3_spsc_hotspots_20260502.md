# V3 SPSC Hotspots and Rationale (2026-05-02)

## Why this document exists

This note records the profiling evidence behind recent hot-path edits in
`include/zeroring/queue/v3_spsc_lockfree_impl.h`, so future readers can answer
"why was this changed" without relying on chat history.

## Scope

- Target: `bench/v3_spsc_optimizer_bench.cpp`
- Focus: `spsc_fixed` fast batch push/pop path and wrap handling
- Platform sampled: macOS (Apple Silicon)

## Tool availability observed during this run

- `xctrace`: available via `/Applications/Xcode.app/Contents/Developer/usr/bin/xctrace`
- `sample`: available via `/usr/bin/sample`
- `dtrace`: unavailable in this environment (SIP enabled)

## Profiling commands used

```bash
# 1) Build profiling binary
cmake -S . -B build_profile \
  -DZERORING_BUILD_BENCHMARKS=ON \
  -DCMAKE_BUILD_TYPE=RelWithDebInfo \
  "-DCMAKE_CXX_FLAGS=-fno-omit-frame-pointer"
cmake --build build_profile --target v3_spsc_optimizer_bench -j"$(sysctl -n hw.logicalcpu)"

# 2) xctrace capture
/Applications/Xcode.app/Contents/Developer/usr/bin/xctrace record \
  --template 'Time Profiler' \
  --output /tmp/zeroring_v3spsc.trace \
  --launch -- ./build_profile/bench/v3_spsc_optimizer_bench \
  --iters=2000000 --runs=3 --warmup=1

# 3) sample capture (text call graph)
./build_profile/bench/v3_spsc_optimizer_bench --iters=5000000 --runs=10 --warmup=2 > /tmp/bench_output.txt 2>&1 &
BENCH_PID=$!
sleep 1
sample "$BENCH_PID" 8 1 -f /tmp/zeroring_sample.txt
wait "$BENCH_PID"
```

## Evidence snapshot (from `/tmp/zeroring_sample.txt`)

Representative lines from the call graph:

- `RunV3BatchFast(...): v3_spsc_optimizer_bench.cpp:437/442`
  - `DYLD-STUB$$memcpy`
  - `_platform_memmove`
- `RunV3BatchCompat(...): v3_spsc_optimizer_bench.cpp:382`
  - `Queue<...>::Producer::reserve(unsigned long)`
  - samples map to `v3_spsc_lockfree_impl.h:672/680/695`

Interpretation: copy path (`memcpy`/`memmove`) and reserve/wrap checks were the
main actionable hotspots in active CPU time.

## Code changes and rationale

### 1) Prefer compiler builtins for hot-path copies

- File: `include/zeroring/queue/v3_spsc_lockfree_impl.h`
- Areas: `try_push_batch`, `try_pop_batch`
- Change: `std::memcpy(...)` -> `__builtin_memcpy(...)`
- Why: encourage direct codegen/inlining on fixed-size hot paths and reduce call
  stub overhead seen as `DYLD-STUB$$memcpy` in samples.

### 2) Avoid duplicate acquire load on wrap path in producer fast batch

- File: `include/zeroring/queue/v3_spsc_lockfree_impl.h`
- Function: `Queue<T, traits::spsc_fixed>::Producer::try_push_batch`
- Change: track `out_is_fresh`; if `s.out` was already loaded with acquire in
  free-space recheck, skip a second acquire load in wrap-space check.
- Why: remove redundant synchronization/barrier work on wrap slow path.

### 3) Add prefetch after acquire refresh on consumer batch pop

- File: `include/zeroring/queue/v3_spsc_lockfree_impl.h`
- Function: `Queue<T, traits::spsc_fixed>::Consumer::try_pop_batch`
- Change: add `__builtin_prefetch(SlotPtr(s, cur & s.mask), 0, 1)` after
  `s.in.load(std::memory_order_acquire)` when queue transitions from observed
  empty to non-empty.
- Why: hide cross-core cache transfer latency before batch copy.

## Safety/validation performed

- Build target validated: `v3_spsc_optimizer_bench`
- Test binary validated: `build_profile/tests/zeroring_tests`
- Test run used timeout and passed in prior run: `76 tests`, `76 passed`

## Reproducibility and retention

Temporary artifacts from this run:

- `/tmp/zeroring_v3spsc.trace`
- `/tmp/zeroring_sample.txt`

These are not version-controlled and can be cleaned by the OS. Keep this doc as
long-term rationale; if needed, attach future trace exports under
`docs/profiling/artifacts/`.

## Suggested commit message

```text
perf(v3-spsc): document profiling rationale for batch fast-path changes

- add docs/profiling/v3_spsc_hotspots_20260502.md
- record tools, commands, and call-graph evidence used on 2026-05-02
- map each hot-path change in v3_spsc_lockfree_impl.h to its profiling reason
- note validation status (bench build + zeroring_tests pass)
```

