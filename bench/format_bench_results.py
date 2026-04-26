#!/usr/bin/env python3
import csv
import math
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Optional


def fmt_num(value: float) -> str:
    if value is None or math.isnan(value):
        return "-"
    return f"{value:,.2f}"


def fmt_delta(value: Optional[float]) -> str:
    if value is None:
        return "-"
    if math.isnan(value):
        return "-"
    return f"{value:+.2f}%"


def parse_float(text: str) -> float:
    if text == "" or text.lower() == "nan":
        return math.nan
    return float(text)


def load_rows(csv_path: Path):
    rows = []
    with csv_path.open(newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if not row.get("queue"):
                continue
            rows.append(
                {
                    "queue": row["queue"],
                    "payload_bytes": int(row["payload_bytes"]),
                    "producers": int(row["producers"]),
                    "consumers": int(row["consumers"]),
                    "messages_per_producer": int(row["messages_per_producer"]),
                    "total_messages": int(row["total_messages"]),
                    "throughput_mps": parse_float(row["throughput_mps"]),
                    "p50_us": parse_float(row["p50_us"]),
                    "p99_us": parse_float(row["p99_us"]),
                    "status": row["status"],
                }
            )
    return rows


def build_markdown(rows, csv_path: Path) -> str:
    generated_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    ok_rows = [row for row in rows if row["status"] == "OK"]
    skipped_rows = [row for row in rows if row["status"] != "OK"]

    by_queue = defaultdict(list)
    for row in ok_rows:
        by_queue[row["queue"]].append(row["throughput_mps"])

    grouped = defaultdict(list)
    for row in rows:
        grouped[(row["payload_bytes"], row["producers"], row["consumers"])].append(row)

    lines = []
    lines.append("# Benchmark comparison table")
    lines.append("")
    lines.append(f"- generated at: `{generated_at}`")
    lines.append(f"- source csv: `{csv_path.name}`")
    if ok_rows:
        lines.append(f"- messages per producer: `{ok_rows[0]['messages_per_producer']}`")
        lines.append(f"- queue capacity: from benchmark invocation")
    if skipped_rows:
        lines.append(f"- skipped/failed rows preserved below: `{len(skipped_rows)}`")
    lines.append("")

    lines.append("## Queue summary")
    lines.append("")
    lines.append("| queue | valid cases | avg throughput (msg/s) |")
    lines.append("|---|---:|---:|")
    queue_summary = []
    for queue, values in by_queue.items():
        avg = sum(values) / len(values)
        queue_summary.append((avg, queue, len(values)))
    for avg, queue, count in sorted(queue_summary, reverse=True):
        lines.append(f"| {queue} | {count} | {fmt_num(avg)} |")
    lines.append("")

    lines.append("## Per-case ranking")
    lines.append("")
    for payload, producers, consumers in sorted(grouped):
        case_rows = grouped[(payload, producers, consumers)]
        case_rows.sort(key=lambda row: (row["status"] != "OK", -row["throughput_mps"] if row["status"] == "OK" else 0.0, row["queue"]))
        ok_case_rows = [row for row in case_rows if row["status"] == "OK"]
        best = ok_case_rows[0]["throughput_mps"] if ok_case_rows else math.nan

        lines.append(f"### payload `{payload}B`, config `{producers}x{consumers}`")
        lines.append("")
        lines.append("| queue | throughput (msg/s) | vs best | p50 (us) | p99 (us) | status |")
        lines.append("|---|---:|---:|---:|---:|---|")
        for row in case_rows:
            delta = None
            if row["status"] == "OK" and best and not math.isnan(best) and best > 0:
                delta = (row["throughput_mps"] / best - 1.0) * 100.0
            lines.append(
                f"| {row['queue']} | {fmt_num(row['throughput_mps'])} | {fmt_delta(delta)} | "
                f"{fmt_num(row['p50_us'])} | {fmt_num(row['p99_us'])} | {row['status']} |"
            )
        lines.append("")

    if skipped_rows:
        lines.append("## Non-OK rows")
        lines.append("")
        lines.append("| queue | payload | config | status |")
        lines.append("|---|---:|---|---|")
        for row in skipped_rows:
            lines.append(
                f"| {row['queue']} | {row['payload_bytes']} | {row['producers']}x{row['consumers']} | {row['status']} |"
            )
        lines.append("")

    return "\n".join(lines)


def main() -> int:
    if len(sys.argv) not in (2, 3):
        print("usage: format_bench_results.py <results.csv> [results.md]", file=sys.stderr)
        return 2

    csv_path = Path(sys.argv[1])
    md_path = Path(sys.argv[2]) if len(sys.argv) == 3 else csv_path.with_suffix(".md")

    rows = load_rows(csv_path)
    markdown = build_markdown(rows, csv_path)
    md_path.write_text(markdown)
    print(md_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


