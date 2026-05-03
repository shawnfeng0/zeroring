# VarSlotMqV2 performance check (2026-05-03)

## Goal

Verify `VarSlotMqV2` throughput is close to `VarSlotMq` after the one-budget sizing and test integration changes.

## What changed for fair comparison

`bench/varslot_compare.cpp` now creates `VarSlotMqV2` with an adjusted total budget so effective payload room is comparable to `VarSlotMq::CreateWithLayout(payload=capacity, meta=capacity)`.

Formula used in benchmark factory:

```
meta_elements = ceil(queue_capacity * Queue::kMetaBytesPerDescriptor / sizeof(Message))
v2_total_capacity = queue_capacity + meta_elements
```

## Repro commands

```bash
cd /Users/shawn.feng/CLionProjects/zeroring
cmake --build build -j4 --target varslot_compare
```

```bash
cd /Users/shawn.feng/CLionProjects/zeroring
./build/bench/varslot_compare \
  --messages=80000 \
  --sample-stride=64 \
  --reserve-min=1 \
  --reserve-max=16 \
  --reserve-step=5 \
  --configs=4x1,8x1,8x8 \
  --capacity=65536 \
  --csv=/tmp/varslot_v2_perf_a.csv

./build/bench/varslot_compare \
  --messages=80000 \
  --sample-stride=64 \
  --reserve-min=1 \
  --reserve-max=16 \
  --reserve-step=5 \
  --configs=4x1,8x1,8x8 \
  --capacity=65536 \
  --csv=/tmp/varslot_v2_perf_b.csv

./build/bench/varslot_compare \
  --messages=80000 \
  --sample-stride=64 \
  --reserve-min=1 \
  --reserve-max=16 \
  --reserve-step=5 \
  --configs=4x1,8x1,8x8 \
  --capacity=65536 \
  --csv=/tmp/varslot_v2_perf_c.csv
```

```bash
cd /Users/shawn.feng/CLionProjects/zeroring
python3 bench/analyze_varslot_v2_perf_multi.py \
  /tmp/varslot_v2_perf_a.csv \
  /tmp/varslot_v2_perf_b.csv \
  /tmp/varslot_v2_perf_c.csv
```

## Aggregated result (throughput delta, V2 vs V1)

- cases: `12`
- mean of case means: `-1.18%`
- worst case mean: `-10.98%`
- best case mean: `+14.52%`

Interpretation:

- Overall average is close (`~1%` below baseline), i.e. broadly in the same performance band.
- Some individual high-contention cases still fluctuate more; this benchmark family has known run-to-run noise.

## Analysis scripts

- `bench/analyze_varslot_v2_perf.py`
- `bench/analyze_varslot_v2_perf_multi.py`

