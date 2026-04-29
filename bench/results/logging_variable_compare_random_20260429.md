# Variable-size logging benchmark report

- generated at: `2026-04-29 11:11:40`
- source csv: `logging_variable_compare_random_20260429.csv`
- messages per producer: `25000`
- message-size pattern: `64-128-256-random-64x70_128x20_256x10` bytes
- workload: mixed-size log messages where `SlotMq` uses fixed `256B` slots and `VarSlotMq` reserves exact word counts

## Queue summary

| queue | valid cases | avg msg/s | avg logical MiB/s | avg reserved MiB/s | avg p99 (us) | logical-throughput wins |
|---|---:|---:|---:|---:|---:|---:|
| slotmq | 4 | 4,888,586.34 | 448.09 | 1,193.50 | 2,114.74 | 3 |
| varslotmq | 4 | 3,808,446.17 | 349.13 | 349.13 | 1,660.71 | 1 |

## Per-case ranking

### pattern `64-128-256-random-64x70_128x20_256x10`, config `4x1`

| queue | msg/s | logical MiB/s | reserved MiB/s | vs best logical | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|---:|
| varslotmq | 5,389,116.58 | 494.26 | 494.26 | +0.00% | 1.04 | 71.71 |
| slotmq | 5,307,503.48 | 486.77 | 1,295.78 | -1.52% | 1,508.08 | 1,937.33 |

### pattern `64-128-256-random-64x70_128x20_256x10`, config `8x1`

| queue | msg/s | logical MiB/s | reserved MiB/s | vs best logical | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|---:|
| slotmq | 4,868,524.40 | 446.41 | 1,188.60 | +0.00% | 1,657.83 | 2,033.46 |
| varslotmq | 3,660,760.41 | 335.67 | 335.67 | -24.81% | 13.62 | 2,753.71 |

### pattern `64-128-256-random-64x70_128x20_256x10`, config `8x2`

| queue | msg/s | logical MiB/s | reserved MiB/s | vs best logical | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|---:|
| slotmq | 4,813,820.44 | 441.40 | 1,175.25 | +0.00% | 1,673.00 | 1,863.12 |
| varslotmq | 3,588,817.22 | 329.07 | 329.07 | -25.45% | 0.92 | 216.25 |

### pattern `64-128-256-random-64x70_128x20_256x10`, config `16x1`

| queue | msg/s | logical MiB/s | reserved MiB/s | vs best logical | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|---:|
| slotmq | 4,564,497.06 | 417.80 | 1,114.38 | +0.00% | 1,756.12 | 2,625.04 |
| varslotmq | 2,595,090.47 | 237.53 | 237.53 | -43.15% | 394.62 | 3,601.17 |

## Recommendation

- `slotmq` still wins more logical-throughput cases for mixed-size messages (`3` vs `1`).
- Even with slot waste, `SlotMq` remains the simpler and faster default for this mixed-size matrix.
- Re-evaluate `VarSlotMq` only if your pattern shifts toward larger bursts or tighter memory-efficiency goals.
