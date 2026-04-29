# 2026-04-29 - VarSlotMq metadata packing follow-up

## Change

Compressed `VarSlotMq::SlotMeta` from `24B` to `16B` by:

- removing the unused `pad` field
- folding `released` into the high bit of `payload_offset`

This preserves the main queue protocol fields (`turn`, `payload_offset`, `size`, `claimed`) while reducing metadata footprint by `8B` per descriptor.

## Validation status

- Main build full test suite: `43/43` passed
- TSAN build full test suite: `43/43` passed

## Benchmark intent

Measure whether the metadata shrink changes producer-heavy logging-style throughput, especially for the previously discussed small-buffer scenarios (`32KB` / `64KB`).

## Benchmark method

Comparison style:

- **baseline**: clean `HEAD` worktree
- **current**: working tree with metadata packing change
- benchmark binary: `logging_variable_compare`
- focus queue: `varslotmq`
- workload families:
  - `smallheavy`: `64B/128B/256B = 85%/10%/5%`
  - `128center`: `128B/256B/512B = 90%/8%/2%`
- configs checked:
  - matrix sweep: `8x1`, `16x1`, `24x1`, `32x1`
  - longer verification reruns: `16x1`, `32x1`

## Commands used in-session

Build comparison binaries:

```bash
cmake -S . -B build_release_perf -DCMAKE_BUILD_TYPE=Release -DZERORING_BUILD_BENCHMARKS=ON \
  -DFETCHCONTENT_SOURCE_DIR_MOODYCAMEL_CONCURRENTQUEUE=build/_deps/moodycamel_concurrentqueue-src \
  -DFETCHCONTENT_SOURCE_DIR_RIGTORP_MPMC=build/_deps/rigtorp_mpmc-src \
  -DFETCHCONTENT_SOURCE_DIR_GOOGLETEST=build/_deps/googletest-src
cmake --build build_release_perf -j4 --target logging_variable_compare
```

Representative reproduction commands:

```bash
# 32KB-ish small-message-heavy run
./build_release_perf/bench/logging_variable_compare \
  --distribution=random \
  --sizes=64,128,256 \
  --weights=85,10,5 \
  --messages=30000 \
  --sample-stride=30000 \
  --configs=16x1,32x1 \
  --capacity=128

# 64KB-ish 128B-centric run
./build_release_perf/bench/logging_variable_compare \
  --distribution=random \
  --sizes=128,256,512 \
  --weights=90,8,2 \
  --messages=30000 \
  --sample-stride=30000 \
  --configs=16x1,32x1 \
  --capacity=128
```

## Key results

### Longer verification runs (most trustworthy)

| workload | config | baseline msg/s | current msg/s | delta |
|---|---:|---:|---:|---:|
| `smallheavy_32kb` | `16x1` | `2.91M` | `3.03M` | `+4.10%` |
| `smallheavy_32kb` | `32x1` | `2.83M` | `2.93M` | `+3.57%` |
| `128center_32kb` | `16x1` | `2.88M` | `2.90M` | `+0.71%` |
| `128center_32kb` | `32x1` | `2.72M` | `2.84M` | `+4.52%` |
| `128center_64kb` | `16x1` | `2.93M` | `2.95M` | `+0.70%` |
| `128center_64kb` | `32x1` | `2.79M` | `2.85M` | `+2.22%` |

Average deltas from the longer reruns:

- `smallheavy_32kb`: `+3.84%`
- `128center_32kb`: `+2.62%`
- `128center_64kb`: `+1.46%`

### Short full-matrix sweep note

A shorter full matrix (`8x1/16x1/24x1/32x1`, `10000` messages, `2` repetitions) showed noticeably higher run-to-run noise, including implausibly large swings in the `slotmq` control rows. That sweep was still useful as a smoke check, but not strong enough to overturn the longer verification runs.

## Conclusion

Most credible measurement from this session:

- **no stable throughput regression was observed**
- `VarSlotMq` throughput is **roughly flat to modestly better** after metadata packing
- realistic gain band for the tested producer-heavy small-buffer workloads is about **`+1%` to `+4%`**

So this change looks like a good trade:

- metadata footprint improves materially (`24B -> 16B`)
- correctness checks stayed green
- throughput did not regress and likely improved slightly

