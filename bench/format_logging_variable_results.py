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
					"pattern": row["pattern"],
					"producers": int(row["producers"]),
					"consumers": int(row["consumers"]),
					"messages_per_producer": int(row["messages_per_producer"]),
					"total_messages": int(row["total_messages"]),
					"total_logical_bytes": int(row["total_logical_bytes"]),
					"total_reserved_bytes": int(row["total_reserved_bytes"]),
					"throughput_msgs_s": parse_float(row["throughput_msgs_s"]),
					"throughput_logical_mib_s": parse_float(row["throughput_logical_mib_s"]),
					"throughput_reserved_mib_s": parse_float(row["throughput_reserved_mib_s"]),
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
	queue_summary = defaultdict(lambda: {"msgs": [], "logical": [], "reserved": [], "p99": []})
	wins = defaultdict(int)

	for row in ok_rows:
		grouped[(row["pattern"], row["producers"], row["consumers"])].append(row)
		queue_summary[row["queue"]]["msgs"].append(row["throughput_msgs_s"])
		queue_summary[row["queue"]]["logical"].append(row["throughput_logical_mib_s"])
		queue_summary[row["queue"]]["reserved"].append(row["throughput_reserved_mib_s"])
		queue_summary[row["queue"]]["p99"].append(row["p99_us"])

	for case_rows in grouped.values():
		best = max(case_rows, key=lambda row: row["throughput_logical_mib_s"])
		wins[best["queue"]] += 1

	lines = []
	lines.append("# Variable-size logging benchmark report")
	lines.append("")
	lines.append(f"- generated at: `{generated_at}`")
	lines.append(f"- source csv: `{csv_path.name}`")
	if ok_rows:
		lines.append(f"- messages per producer: `{ok_rows[0]['messages_per_producer']}`")
		lines.append(f"- message-size pattern: `{ok_rows[0]['pattern']}` bytes")
	lines.append("- workload: mixed-size log messages where `SlotMq` uses fixed slots sized to the largest configured message and `VarSlotMq` reserves exact word counts")
	lines.append("")

	lines.append("## Queue summary")
	lines.append("")
	lines.append("| queue | valid cases | avg msg/s | avg logical MiB/s | avg reserved MiB/s | avg p99 (us) | logical-throughput wins |")
	lines.append("|---|---:|---:|---:|---:|---:|---:|")
	for queue in sorted(queue_summary):
		summary = queue_summary[queue]
		lines.append(
			f"| {queue} | {len(summary['msgs'])} | {fmt_num(sum(summary['msgs']) / len(summary['msgs']))} | "
			f"{fmt_num(sum(summary['logical']) / len(summary['logical']))} | {fmt_num(sum(summary['reserved']) / len(summary['reserved']))} | "
			f"{fmt_num(sum(summary['p99']) / len(summary['p99']))} | {wins.get(queue, 0)} |"
		)
	lines.append("")

	lines.append("## Per-case ranking")
	lines.append("")
	for pattern, producers, consumers in sorted(grouped):
		case_rows = sorted(grouped[(pattern, producers, consumers)], key=lambda row: row["throughput_logical_mib_s"], reverse=True)
		best = case_rows[0]["throughput_logical_mib_s"]
		lines.append(f"### pattern `{pattern}`, config `{producers}x{consumers}`")
		lines.append("")
		lines.append("| queue | msg/s | logical MiB/s | reserved MiB/s | vs best logical | p50 (us) | p99 (us) |")
		lines.append("|---|---:|---:|---:|---:|---:|---:|")
		for row in case_rows:
			delta = (row["throughput_logical_mib_s"] / best - 1.0) * 100.0 if best > 0 else math.nan
			lines.append(
				f"| {row['queue']} | {fmt_num(row['throughput_msgs_s'])} | {fmt_num(row['throughput_logical_mib_s'])} | "
				f"{fmt_num(row['throughput_reserved_mib_s'])} | {fmt_delta(delta)} | {fmt_num(row['p50_us'])} | {fmt_num(row['p99_us'])} |"
			)
		lines.append("")

	if ok_rows:
		slot_wins = wins.get("slotmq", 0)
		var_wins = wins.get("varslotmq", 0)
		lines.append("## Recommendation")
		lines.append("")
		if var_wins > slot_wins:
			lines.append(f"- `varslotmq` wins more logical-throughput cases for mixed-size messages (`{var_wins}` vs `{slot_wins}`).")
			lines.append("- Prefer `VarSlotMq` when log entry sizes vary and you want to avoid paying a fixed `256B` reservation cost for small records.")
			lines.append("- Keep `SlotMq` if the sink path is simpler with fixed slots and the reserved-byte overhead is acceptable.")
		elif slot_wins > var_wins:
			lines.append(f"- `slotmq` still wins more logical-throughput cases for mixed-size messages (`{slot_wins}` vs `{var_wins}`).")
			lines.append("- Even with slot waste, `SlotMq` remains the simpler and faster default for this mixed-size matrix.")
			lines.append("- Re-evaluate `VarSlotMq` only if your pattern shifts toward larger bursts or tighter memory-efficiency goals.")
		else:
			lines.append(f"- Mixed-size logical-throughput wins are tied (`slotmq {slot_wins}`, `varslotmq {var_wins}`).")
			lines.append("- Use `VarSlotMq` for byte-precise reservations; use `SlotMq` for the simplest fixed-slot integration.")
		lines.append("")

	return "\n".join(lines)


def main() -> int:
	if len(sys.argv) not in (2, 3):
		print("usage: format_logging_variable_results.py <results.csv> [results.md]", file=sys.stderr)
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

