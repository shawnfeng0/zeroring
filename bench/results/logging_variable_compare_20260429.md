# Variable-size logging benchmark report

- generated at: `2026-04-29 11:04:57`
- source csv: `logging_variable_compare_20260429.csv`
- messages per producer: `25000`
- message-size pattern: `64-128-256` bytes
- workload: mixed-size log messages where `SlotMq` uses fixed `256B` slots and `VarSlotMq` reserves exact word counts

## Queue summary

| queue | valid cases | avg msg/s | avg logical MiB/s | avg reserved MiB/s | avg p99 (us) | logical-throughput wins |
|---|---:|---:|---:|---:|---:|---:|
| slotmq | 4 | 4,642,831.71 | 661.21 | 1,133.50 | 2,283.92 | 3 |
| varslotmq | 4 | 3,579,514.00 | 509.77 | 509.77 | 1,846.76 | 1 |

## Per-case ranking

### pattern `64-128-256`, config `4x1`

| queue | msg/s | logical MiB/s | reserved MiB/s | vs best logical | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|---:|
| varslotmq | 5,103,483.85 | 726.81 | 726.81 | +0.00% | 2.12 | 171.83 |
| slotmq | 4,652,280.64 | 662.55 | 1,135.81 | -8.84% | 1,150.71 | 2,149.79 |

### pattern `64-128-256`, config `8x1`

| queue | msg/s | logical MiB/s | reserved MiB/s | vs best logical | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|---:|
| slotmq | 4,999,760.51 | 712.04 | 1,220.64 | +0.00% | 1,600.38 | 2,000.38 |
| varslotmq | 3,511,533.91 | 500.09 | 500.09 | -29.77% | 8.75 | 1,483.33 |

### pattern `64-128-256`, config `8x2`

| queue | msg/s | logical MiB/s | reserved MiB/s | vs best logical | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|---:|
| slotmq | 4,539,487.90 | 646.49 | 1,108.27 | +0.00% | 1,773.25 | 2,094.42 |
| varslotmq | 3,369,856.51 | 479.92 | 479.92 | -25.77% | 1.08 | 1,554.50 |

### pattern `64-128-256`, config `16x1`

| queue | msg/s | logical MiB/s | reserved MiB/s | vs best logical | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|---:|
| slotmq | 4,379,797.80 | 623.75 | 1,069.29 | +0.00% | 1,805.12 | 2,891.08 |
| varslotmq | 2,333,181.75 | 332.28 | 332.28 | -46.73% | 1,053.33 | 4,177.38 |

## Recommendation

- `slotmq` still wins more logical-throughput cases for mixed-size messages (`3` vs `1`).
- Even with slot waste, `SlotMq` remains the simpler and faster default for this mixed-size matrix.
- Re-evaluate `VarSlotMq` only if your pattern shifts toward larger bursts or tighter memory-efficiency goals.
