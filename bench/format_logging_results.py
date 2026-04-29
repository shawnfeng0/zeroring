#!/usr/bin/env python3
import csv
import math
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path


def fmt_num(value: float) -> str:
    if value is None or math.isnan(value):
        return "-"
    return f"{value:,.2f}"


def fmt_delta(value):
    if value is None or math.isnan(value):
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
                    "total_bytes": int(row["total_bytes"]),
                    "throughput_rps": parse_float(row["throughput_rps"]),
                    "throughput_mib_s": parse_float(row["throughput_mib_s"]),
                    "p50_us": parse_float(row["p50_us"]),
                    "p99_us": parse_float(row["p99_us"]),
                    "status": row["status"],
                }
            )
    return rows


def build_markdown(rows, csv_path: Path) -> str:
    generated_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    ok_rows = [row for row in rows if row["status"] == "OK"]
    grouped = defaultdict(list)
    queue_summary = defaultdict(lambda: {"rps": [], "mib": [], "p99": []})
    wins = defaultdict(int)

    for row in ok_rows:
        grouped[(row["payload_bytes"], row["producers"], row["consumers"])].append(row)
        queue_summary[row["queue"]]["rps"].append(row["throughput_rps"])
        queue_summary[row["queue"]]["mib"].append(row["throughput_mib_s"])
        queue_summary[row["queue"]]["p99"].append(row["p99_us"])

    for case_rows in grouped.values():
        best = max(case_rows, key=lambda row: row["throughput_rps"])
        wins[best["queue"]] += 1

    lines = []
    lines.append("# Logging benchmark report")
    lines.append("")
    lines.append(f"- generated at: `{generated_at}`")
    lines.append(f"- source csv: `{csv_path.name}`")
    if ok_rows:
        lines.append(f"- messages per producer: `{ok_rows[0]['messages_per_producer']}`")
    lines.append("- workload: fixed-size log records (`64B`, `128B`, `256B`) with producer-heavy configs")
    lines.append("")

    lines.append("## Queue summary")
    lines.append("")
    lines.append("| queue | valid cases | avg records/s | avg MiB/s | avg p99 (us) | throughput wins |")
    lines.append("|---|---:|---:|---:|---:|---:|")
    for queue in sorted(queue_summary):
        summary = queue_summary[queue]
        avg_rps = sum(summary["rps"]) / len(summary["rps"])
        avg_mib = sum(summary["mib"]) / len(summary["mib"])
        avg_p99 = sum(summary["p99"]) / len(summary["p99"])
        lines.append(
            f"| {queue} | {len(summary['rps'])} | {fmt_num(avg_rps)} | {fmt_num(avg_mib)} | {fmt_num(avg_p99)} | {wins.get(queue, 0)} |"
        )
    lines.append("")

    lines.append("## Per-case ranking")
    lines.append("")
    for payload, producers, consumers in sorted(grouped):
        case_rows = sorted(grouped[(payload, producers, consumers)], key=lambda row: row["throughput_rps"], reverse=True)
        best = case_rows[0]["throughput_rps"]
        lines.append(f"### payload `{payload}B`, config `{producers}x{consumers}`")
        lines.append("")
        lines.append("| queue | records/s | MiB/s | vs best | p50 (us) | p99 (us) |")
        lines.append("|---|---:|---:|---:|---:|---:|")
        for row in case_rows:
            delta = (row["throughput_rps"] / best - 1.0) * 100.0 if best > 0 else math.nan
            lines.append(
                f"| {row['queue']} | {fmt_num(row['throughput_rps'])} | {fmt_num(row['throughput_mib_s'])} | {fmt_delta(delta)} | {fmt_num(row['p50_us'])} | {fmt_num(row['p99_us'])} |"
            )
        lines.append("")

    if ok_rows:
        slot_wins = wins.get("slotmq", 0)
        var_wins = wins.get("varslotmq", 0)
        lines.append("## Recommendation")
        lines.append("")
        if slot_wins > var_wins:
            lines.append(f"- `slotmq` wins more throughput cases in this logging-style matrix (`{slot_wins}` vs `{var_wins}`).")
            lines.append("- Prefer `SlotMq` for one-log-entry-per-reservation async loggers, especially when tail latency matters.")
            lines.append("- Keep `VarSlotMq` as the alternative when your logging pipeline may evolve toward multi-record reservations or packet-style batching.")
        elif var_wins > slot_wins:
            lines.append(f"- `varslotmq` wins more throughput cases in this logging-style matrix (`{var_wins}` vs `{slot_wins}`).")
            lines.append("- Prefer `VarSlotMq` when sustained append throughput is the primary goal and p99 stays acceptable for your sink thread.")
            lines.append("- Re-check `SlotMq` if your deployment is strictly one-record-per-reservation and latency spikes dominate your SLA.")
        else:
            lines.append(f"- Throughput wins are tied in this matrix (`slotmq {slot_wins}`, `varslotmq {var_wins}`).")
            lines.append("- Pick `SlotMq` for simpler one-record hot paths, and `VarSlotMq` only when future batching flexibility matters.")
        lines.append("")

    return "\n".join(lines)


def main() -> int:
    if len(sys.argv) not in (2, 3):
        print("usage: format_logging_results.py <results.csv> [results.md]", file=sys.stderr)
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

