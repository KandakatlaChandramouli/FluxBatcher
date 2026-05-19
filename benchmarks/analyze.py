import json
import glob
import csv
import re

rows = []

for path in glob.glob("benchmarks/results/metrics_*.json"):

    m = re.search(r'metrics_(\d+)_(\d+)\.json', path)

    if not m:
        continue

    workers = int(m.group(1))
    batch = int(m.group(2))

    with open(path) as f:
        data = json.load(f)

    rows.append({
        "workers": workers,
        "batch": batch,
        "completed": data.get("completed", 0),
        "dropped": data.get("dropped", 0),
        "queue_depth": data.get("queue_depth", 0),
        "p50_us": data.get("p50_us", 0),
        "p95_us": data.get("p95_us", 0),
        "p99_us": data.get("p99_us", 0),
    })

rows.sort(
    key=lambda x: (x["workers"], x["batch"])
)

with open("benchmarks/analysis/results.csv", "w", newline="") as f:

    writer = csv.DictWriter(
        f,
        fieldnames=rows[0].keys(),
    )

    writer.writeheader()
    writer.writerows(rows)

print("CSV GENERATED")
