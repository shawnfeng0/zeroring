# Logging benchmark report

- generated at: `2026-04-29 10:34:36`
- source csv: `logging_compare_20260429.csv`
- messages per producer: `25000`
- workload: fixed-size log records (`64B`, `128B`, `256B`) with producer-heavy configs

## Queue summary

| queue | valid cases | avg records/s | avg MiB/s | avg p99 (us) | throughput wins |
|---|---:|---:|---:|---:|---:|
| slotmq | 12 | 9,508,728.13 | 1,395.62 | 1,128.72 | 12 |
| varslotmq | 12 | 4,076,708.10 | 586.55 | 2,128.88 | 0 |

## Per-case ranking

### payload `64B`, config `4x1`

| queue | records/s | MiB/s | vs best | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|
| slotmq | 12,484,979.01 | 762.02 | +0.00% | 3.67 | 30.62 |
| varslotmq | 5,523,628.37 | 337.14 | -55.76% | 0.75 | 7.21 |

### payload `64B`, config `8x1`

| queue | records/s | MiB/s | vs best | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|
| slotmq | 9,006,101.50 | 549.69 | +0.00% | 308.58 | 2,299.12 |
| varslotmq | 3,688,097.59 | 225.10 | -59.05% | 0.67 | 932.25 |

### payload `64B`, config `8x2`

| queue | records/s | MiB/s | vs best | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|
| slotmq | 8,134,421.31 | 496.49 | +0.00% | 1,018.88 | 1,068.25 |
| varslotmq | 3,596,893.16 | 219.54 | -55.78% | 0.79 | 77.54 |

### payload `64B`, config `16x1`

| queue | records/s | MiB/s | vs best | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|
| slotmq | 5,121,764.64 | 312.61 | +0.00% | 1,326.92 | 2,541.00 |
| varslotmq | 2,389,183.57 | 145.82 | -53.35% | 1.79 | 4,059.54 |

### payload `128B`, config `4x1`

| queue | records/s | MiB/s | vs best | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|
| slotmq | 13,077,808.65 | 1,596.41 | +0.00% | 1.12 | 141.00 |
| varslotmq | 7,570,524.16 | 924.14 | -42.11% | 2.67 | 14.08 |

### payload `128B`, config `8x1`

| queue | records/s | MiB/s | vs best | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|
| slotmq | 9,159,378.78 | 1,118.09 | +0.00% | 724.29 | 1,315.00 |
| varslotmq | 3,757,238.58 | 458.65 | -58.98% | 0.83 | 156.83 |

### payload `128B`, config `8x2`

| queue | records/s | MiB/s | vs best | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|
| slotmq | 10,314,905.29 | 1,259.14 | +0.00% | 567.00 | 1,343.92 |
| varslotmq | 3,665,532.34 | 447.45 | -64.46% | 0.79 | 76.38 |

### payload `128B`, config `16x1`

| queue | records/s | MiB/s | vs best | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|
| slotmq | 6,341,560.44 | 774.12 | +0.00% | 1,295.75 | 1,441.58 |
| varslotmq | 2,390,478.72 | 291.81 | -62.30% | 461.88 | 16,141.33 |

### payload `256B`, config `4x1`

| queue | records/s | MiB/s | vs best | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|
| slotmq | 10,085,092.97 | 2,462.18 | +0.00% | 0.79 | 5.54 |
| varslotmq | 6,174,872.26 | 1,507.54 | -38.77% | 0.92 | 9.08 |

### payload `256B`, config `8x1`

| queue | records/s | MiB/s | vs best | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|
| slotmq | 12,845,662.32 | 3,136.15 | +0.00% | 147.96 | 241.50 |
| varslotmq | 3,805,555.16 | 929.09 | -70.37% | 1.00 | 168.92 |

### payload `256B`, config `8x2`

| queue | records/s | MiB/s | vs best | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|
| slotmq | 11,812,651.35 | 2,883.95 | +0.00% | 1.46 | 869.71 |
| varslotmq | 3,766,921.72 | 919.66 | -68.11% | 1.08 | 37.08 |

### payload `256B`, config `16x1`

| queue | records/s | MiB/s | vs best | p50 (us) | p99 (us) |
|---|---:|---:|---:|---:|---:|
| slotmq | 5,720,411.29 | 1,396.58 | +0.00% | 1,198.71 | 2,247.42 |
| varslotmq | 2,591,571.56 | 632.71 | -54.70% | 1,110.29 | 3,866.29 |

## Recommendation

- `slotmq` wins more throughput cases in this logging-style matrix (`12` vs `0`).
- Prefer `SlotMq` for one-log-entry-per-reservation async loggers, especially when tail latency matters.
- Keep `VarSlotMq` as the alternative when your logging pipeline may evolve toward multi-record reservations or packet-style batching.
