#!/usr/bin/env python3

import csv
import math
import sys
from pathlib import Path


def load_rows(path: Path):
    with path.open("r", newline="") as f:
        return list(csv.DictReader(f))


def to_key(row):
    return (int(row["reserve_size"]), int(row["producers"]), int(row["consumers"]))


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: analyze_varslot_v2_perf.py <csv_path>")
        return 2

    csv_path = Path(sys.argv[1])
    if not csv_path.exists():
        print(f"csv not found: {csv_path}")
        return 2

    rows = load_rows(csv_path)
    base = {to_key(r): r for r in rows if r["queue"] == "varslotmq"}
    v2 = {to_key(r): r for r in rows if r["queue"] == "varslotmq_v2"}

    keys = sorted(set(base.keys()) & set(v2.keys()))
    if not keys:
        print("no overlapping varslotmq/varslotmq_v2 rows found")
        return 2

    deltas = []
    print("reserve,config,base_mps,v2_mps,delta_pct,base_p99_us,v2_p99_us")
    for key in keys:
        b = base[key]
        v = v2[key]
        base_mps = float(b["throughput_mps"])
        v2_mps = float(v["throughput_mps"])
        delta = (v2_mps / base_mps - 1.0) * 100.0 if base_mps > 0 else math.nan
        deltas.append(delta)
        reserve, producers, consumers = key
        print(
            f"{reserve},{producers}x{consumers},{base_mps:.2f},{v2_mps:.2f},{delta:+.2f},"
            f"{float(b['p99_us']):.2f},{float(v['p99_us']):.2f}"
        )

    avg = sum(deltas) / len(deltas)
    mn = min(deltas)
    mx = max(deltas)
    print("---")
    print(f"cases={len(deltas)}")
    print(f"avg_delta_pct={avg:+.2f}")
    print(f"min_delta_pct={mn:+.2f}")
    print(f"max_delta_pct={mx:+.2f}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

