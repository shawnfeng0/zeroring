# zeroring benchmark

This benchmark compares `SPSC`, `MPSC`, and `MPMC` queue families under a fixed matrix:

- payload sizes: `16`, `64`, `256` bytes
- thread configs: `1x1`, `4x1`, `4x4` (`producers x consumers`)

Notes:

- `SPSC` only supports `1x1`, so other configs are reported as `SKIP_UNSUPPORTED_CONFIG`.
- `MPSC` supports single-consumer configs (`1x1`, `4x1`).

## Build

```bash
cmake -S . -B build -DZERORING_BUILD_BENCHMARKS=ON
cmake --build build -j4
```

## Run

```bash
./build/bench/zeroring_bench
```

Optional arguments:

- `--messages=<N>` messages per producer (default: `100000`)
- `--capacity=<N>` queue capacity in elements (default: `65536`)
- `--sample-stride=<N>` sample one latency every `N` messages (default: `64`)
- `--csv=<path>` write results to CSV file

Example:

```bash
./build/bench/zeroring_bench --messages=50000 --csv=bench/results.csv
```

