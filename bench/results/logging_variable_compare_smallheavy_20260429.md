# Variable-size logging benchmark report

- generated at: `2026-04-29 11:13:37`
- source csv: `logging_variable_compare_smallheavy_20260429.csv`
- messages per producer: `25000`
- message-size pattern: `64-128-256-random-64x85_128x10_256x5` bytes
- workload: mixed-size log messages where `SlotMq` uses fixed `256B` slots and `VarSlotMq` reserves exact word counts

## Queue summary

| queue | valid cases | avg msg/s | avg logical MiB/s | avg reserved MiB/s | avg p99 (us) | logical-throughput wins |
|---|---:|---:|---:|---:|---:|---:|
| slotmq | 4 | 5,573,915.55 | 425.75 | 1,360.82 | 1,885.05 | 4 |
| varslotmq | 4 | 3,697,298.58 | 282.42 | 282.42 | 1,477.68 | 0 |

## Per-case ranking

### pattern `64-128-256-random-64x85_128x10_256x5`, config `4x1`

| queue | msg/s | logical MiB/s | reserved MiB/s | vs best logical | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|---:|
| slotmq | 7,039,072.55 | 537.67 | 1,718.52 | +0.00% | 1,169.88 | 1,263.79 |
| varslotmq | 5,132,174.80 | 392.01 | 392.01 | -27.09% | 0.54 | 4.88 |

### pattern `64-128-256-random-64x85_128x10_256x5`, config `8x1`

| queue | msg/s | logical MiB/s | reserved MiB/s | vs best logical | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|---:|
| slotmq | 5,515,947.98 | 421.49 | 1,346.67 | +0.00% | 1,488.08 | 1,581.12 |
| varslotmq | 3,506,944.14 | 267.98 | 267.98 | -36.42% | 0.71 | 1,943.54 |

### pattern `64-128-256-random-64x85_128x10_256x5`, config `8x2`

| queue | msg/s | logical MiB/s | reserved MiB/s | vs best logical | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|---:|
| slotmq | 5,049,038.79 | 385.81 | 1,232.68 | +0.00% | 1,559.46 | 1,814.17 |
| varslotmq | 3,583,343.70 | 273.81 | 273.81 | -29.03% | 0.62 | 3.71 |

### pattern `64-128-256-random-64x85_128x10_256x5`, config `16x1`

| queue | msg/s | logical MiB/s | reserved MiB/s | vs best logical | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|---:|
| slotmq | 4,691,602.88 | 358.02 | 1,145.41 | +0.00% | 1,727.33 | 2,881.12 |
| varslotmq | 2,566,731.69 | 195.87 | 195.87 | -45.29% | 646.62 | 3,958.58 |

## Recommendation

- `slotmq` still wins more logical-throughput cases for mixed-size messages (`4` vs `0`).
- Even with slot waste, `SlotMq` remains the simpler and faster default for this mixed-size matrix.
- Re-evaluate `VarSlotMq` only if your pattern shifts toward larger bursts or tighter memory-efficiency goals.
