import json
from pathlib import Path

p = Path("data/output/dq_report.json")
r = json.loads(p.read_text())

required = [
    "$schema",
    "run_timestamp",
    "stage",
    "source_record_counts",
    "dq_issues",
    "gold_layer_record_counts",
    "execution_duration_seconds",
]

print("DQ report exists:", p.exists())
print("Required keys:")
for k in required:
    print(k, k in r)

print("\nStage:", r.get("stage"))
print("\nSource counts:")
print(json.dumps(r.get("source_record_counts"), indent=2))

print("\nDQ issues:")
print(json.dumps(r.get("dq_issues"), indent=2))

print("\nGold counts:")
print(json.dumps(r.get("gold_layer_record_counts"), indent=2))
