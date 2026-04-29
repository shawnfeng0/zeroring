# Variable-size logging benchmark report

- generated at: `2026-04-29 11:16:16`
- source csv: `logging_variable_compare_128center_20260429.csv`
- messages per producer: `25000`
- message-size pattern: `128-256-512-random-128x90_256x8_512x2` bytes
- workload: mixed-size log messages where `SlotMq` uses fixed slots sized to the largest configured message and `VarSlotMq` reserves exact word counts

## Queue summary

| queue | valid cases | avg msg/s | avg logical MiB/s | avg reserved MiB/s | avg p99 (us) | logical-throughput wins |
|---|---:|---:|---:|---:|---:|---:|
| slotmq | 4 | 4,963,116.04 | 690.72 | 2,423.39 | 2,014.43 | 3 |
| varslotmq | 4 | 3,743,698.45 | 521.06 | 521.06 | 4,107.81 | 1 |

## Per-case ranking

### pattern `128-256-512-random-128x90_256x8_512x2`, config `4x1`

| queue | msg/s | logical MiB/s | reserved MiB/s | vs best logical | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|---:|
| varslotmq | 5,529,915.79 | 770.06 | 770.06 | +0.00% | 0.96 | 746.62 |
| slotmq | 4,902,571.68 | 682.70 | 2,393.83 | -11.34% | 1,359.79 | 1,811.38 |

### pattern `128-256-512-random-128x90_256x8_512x2`, config `8x1`

| queue | msg/s | logical MiB/s | reserved MiB/s | vs best logical | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|---:|
| slotmq | 5,362,277.62 | 746.21 | 2,618.30 | +0.00% | 1,539.25 | 1,553.71 |
| varslotmq | 3,754,141.29 | 522.42 | 522.42 | -29.99% | 0.88 | 1,775.88 |

### pattern `128-256-512-random-128x90_256x8_512x2`, config `8x2`

| queue | msg/s | logical MiB/s | reserved MiB/s | vs best logical | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|---:|
| slotmq | 5,386,945.36 | 749.64 | 2,630.34 | +0.00% | 1,556.08 | 1,628.58 |
| varslotmq | 3,009,387.42 | 418.78 | 418.78 | -44.14% | 40.08 | 10,055.12 |

### pattern `128-256-512-random-128x90_256x8_512x2`, config `16x1`

| queue | msg/s | logical MiB/s | reserved MiB/s | vs best logical | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|---:|
| slotmq | 4,200,669.51 | 584.32 | 2,051.11 | +0.00% | 1,768.33 | 3,064.04 |
| varslotmq | 2,681,349.29 | 372.98 | 372.98 | -36.17% | 1,079.46 | 3,853.62 |

## Recommendation

- `slotmq` still wins more logical-throughput cases for mixed-size messages (`3` vs `1`).
- Even with slot waste, `SlotMq` remains the simpler and faster default for this mixed-size matrix.
- Re-evaluate `VarSlotMq` only if your pattern shifts toward larger bursts or tighter memory-efficiency goals.
