import json

with open("logs/lifecycle.json") as f:
    data = json.load(f)

total = len(data)
by_status = {}
for e in data:
    by_status.setdefault(e["status"], 0)
    by_status[e["status"]] += 1

failed = [e for e in data if e["status"] == "failed"]
finalized = [e for e in data if e["status"] == "finalized"]

print(f"Total entries : {total}")
print(f"Status counts : {by_status}")
print()

print("=== Failed entries ===")
for e in failed:
    print(f"  {e['bundle_id']}")
    print(f"    failure_type   : {e['failure_type']}")
    print(f"    failure_reason : {e['failure_reason']}")
    print(f"    agent_reasoning: {e['agent_reasoning']}")
    print(f"    agent_decision : {e['agent_decision']}")
    print()

print("=== Sample finalized entry ===")
if finalized:
    e = finalized[0]
    for k, v in e.items():
        print(f"  {k}: {v}")
