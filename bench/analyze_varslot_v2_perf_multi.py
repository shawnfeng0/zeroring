#!/usr/bin/env python3

import csv
import statistics
import sys
from pathlib import Path


def load(path: Path):
    with path.open("r", newline="") as f:
        return list(csv.DictReader(f))


def key(row):
    return (int(row["reserve_size"]), int(row["producers"]), int(row["consumers"]))


def collect_deltas(paths):
    per_case = {}
    for path in paths:
        rows = load(path)
        base = {key(r): r for r in rows if r["queue"] == "varslotmq"}
        v2 = {key(r): r for r in rows if r["queue"] == "varslotmq_v2"}
        overlap = sorted(set(base) & set(v2))
        for k in overlap:
            b = float(base[k]["throughput_mps"])
            v = float(v2[k]["throughput_mps"])
            d = (v / b - 1.0) * 100.0
            per_case.setdefault(k, []).append(d)
    return per_case


def main() -> int:
    if len(sys.argv) < 2:
        print("usage: analyze_varslot_v2_perf_multi.py <csv1> [csv2 ...]")
        return 2

    paths = [Path(p) for p in sys.argv[1:]]
    for p in paths:
        if not p.exists():
            print(f"missing csv: {p}")
            return 2

    per_case = collect_deltas(paths)
    if not per_case:
        print("no overlapping varslotmq/varslotmq_v2 rows")
        return 2

    print("reserve,config,samples,mean_delta_pct,stdev")
    all_means = []
    for (reserve, producers, consumers) in sorted(per_case):
        vals = per_case[(reserve, producers, consumers)]
        mean = statistics.fmean(vals)
        stdev = statistics.pstdev(vals) if len(vals) > 1 else 0.0
        all_means.append(mean)
        print(f"{reserve},{producers}x{consumers},{len(vals)},{mean:+.2f},{stdev:.2f}")

    print("---")
    print(f"cases={len(all_means)}")
    print(f"mean_of_case_means={statistics.fmean(all_means):+.2f}")
    print(f"worst_case_mean={min(all_means):+.2f}")
    print(f"best_case_mean={max(all_means):+.2f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

