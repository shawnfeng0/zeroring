#!/usr/bin/env bash
set -e

# move to project root
cd "$(dirname "$0")/.."

mkdir -p bench/results
TIMESTAMP=$(date +"%Y%m%d_%H%M%S")
RESULT_CSV="bench/results/bench_results_${TIMESTAMP}.csv"
RESULT_MD="bench/results/bench_results_${TIMESTAMP}.md"

echo "[bench] Configuring CMake..."
cmake -S . -B build -DZERORING_BUILD_BENCHMARKS=ON

echo "[bench] Building..."
cmake --build build -j$(sysctl -n hw.ncpu)

echo "[bench] Running benchmarks..."
./build/bench/zeroring_bench --messages=50000 --csv="${RESULT_CSV}"

echo "[bench] Formatting markdown summary..."
python3 bench/format_bench_results.py "${RESULT_CSV}" "${RESULT_MD}"

echo "[bench] Done! Results saved to ${RESULT_CSV} and ${RESULT_MD}"

