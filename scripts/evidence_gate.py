#!/usr/bin/env python3
import json
from pathlib import Path
path = Path(__file__).resolve().parents[1] / "evidence.json"
data = json.loads(path.read_text())
print("Project:", data["project"])
print("Overall evidence level:", data.get("evidence_level", data.get("status", "unknown")))
for name, item in data["claims"].items():
    level = item.get("evidence_level", item.get("status", "unknown"))
    print(f"{name}: {level}")
print("Evidence levels: planned, implemented, tested_local, verified_live")
