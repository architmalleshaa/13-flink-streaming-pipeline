#!/usr/bin/env python3
import argparse, json, random
from datetime import datetime, timezone

parser = argparse.ArgumentParser()
parser.add_argument("--events", type=int, default=200)
parser.add_argument("--duplicate-every", type=int, default=25)
args = parser.parse_args()
rng = random.Random(42)
base = int(datetime(2026, 10, 8, 12, 0, tzinfo=timezone.utc).timestamp() * 1000)
for index in range(args.events):
    event = {"event_id": f"evt-{index:05d}", "vehicle_id": f"vehicle-{index % 5:02d}",
             "event_time_ms": base + index * 1000 - (7000 if index % 17 == 0 else 0),
             "speed_mph": round(35 + rng.random() * 35, 2), "engine_temp_f": round(175 + rng.random() * 50, 2)}
    line = json.dumps(event, separators=(",", ":")); print(line)
    if args.duplicate_every and index and index % args.duplicate_every == 0: print(line)
