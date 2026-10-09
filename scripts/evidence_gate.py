#!/usr/bin/env python3
import argparse
import json
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--check", action="store_true")
args = parser.parse_args()
path = Path(__file__).resolve().parents[1] / "evidence.json"
data = json.loads(path.read_text())
claims = data["claims"]
pending = {name: item for name, item in claims.items() if item["status"] != "verified"}
for name, item in claims.items():
    print(f"{name}: {item['status']}")
if args.check and pending:
    print()
    print("Resume evidence gate is CLOSED.")
    print("Unverified:", ", ".join(pending))
    raise SystemExit(1)
print()
print("Resume evidence gate is OPEN." if not pending else "Project remains planned or in progress.")
