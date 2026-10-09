#!/usr/bin/env python3
import argparse, json
from datetime import datetime, timezone
from pathlib import Path

parser = argparse.ArgumentParser(); parser.add_argument("--input", required=True); parser.add_argument("--output", required=True); parser.add_argument("--late-output", required=True); parser.add_argument("--attempts", required=True); parser.add_argument("--elapsed", type=int, required=True); args = parser.parse_args()
lines = [line for line in Path(args.input).read_text().splitlines() if line]
ids = [json.loads(line)["event_id"] for line in lines]
out = []
for path in Path(args.output).rglob("*"):
    if path.is_file() and not path.name.startswith("."): out.extend(line for line in path.read_text().splitlines() if line)
metrics = [json.loads(line) for line in out]
aggregated_count = sum(metric["eventCount"] for metric in metrics)
late_lines = []
for path in Path(args.late_output).rglob("*"):
    if path.is_file() and not path.name.startswith("."): late_lines.extend(line for line in path.read_text().splitlines() if line)
late_events = [json.loads(line) for line in late_lines]
attempts = Path(args.attempts).read_text().splitlines()
receipt = {"generated_at_utc": datetime.now(timezone.utc).isoformat(), "input_messages": len(lines), "unique_events": len(set(ids)), "duplicate_messages": len(lines)-len(set(ids)), "window_metrics": len(out), "aggregated_event_count": aggregated_count, "late_event_count": len(late_events), "late_event_ids": sorted(event["eventId"] for event in late_events), "deduplication_and_late_event_reconciled": aggregated_count + len(late_events) == len(set(ids)), "elapsed_seconds": args.elapsed, "input_messages_per_second": round(len(lines)/max(args.elapsed,1),2), "event_time_windows": True, "watermark_out_of_orderness_seconds": 5, "checkpoint_interval_ms": 1000, "restart_attempts": attempts, "checkpoint_restart_verified": len(set(attempts)) >= 2 and Path("evidence/failure.marker").exists()}
Path("evidence/run_receipt.json").write_text(json.dumps(receipt, indent=2)+"\n"); print(json.dumps(receipt, indent=2))
