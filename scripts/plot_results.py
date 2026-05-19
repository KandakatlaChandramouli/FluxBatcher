import csv
import matplotlib.pyplot as plt

experiments = []
throughput = []
drops = []

p50 = []
p95 = []
p99 = []

with open("benchmarks/results.csv", newline="") as f:

    reader = csv.DictReader(f)

    for row in reader:

        experiments.append(row["workload"])

        throughput.append(float(row["throughput_rps"]))

        drops.append(int(row["dropped"]))

        p50.append(int(row["p50_us"]) / 1000.0)
        p95.append(int(row["p95_us"]) / 1000.0)
        p99.append(int(row["p99_us"]) / 1000.0)

# ------------------------------------------------------------
# Throughput
# ------------------------------------------------------------

plt.figure(figsize=(10, 6))

plt.bar(experiments, throughput)

plt.ylabel("Requests / sec")
plt.title("FluxBatcher Throughput")

plt.xticks(rotation=15)

plt.tight_layout()

plt.savefig("benchmarks/throughput.png")

# ------------------------------------------------------------
# Drops
# ------------------------------------------------------------

plt.figure(figsize=(10, 6))

plt.bar(experiments, drops)

plt.ylabel("Dropped Requests")
plt.title("FluxBatcher Dropped Requests")

plt.xticks(rotation=15)

plt.tight_layout()

plt.savefig("benchmarks/drops.png")

# ------------------------------------------------------------
# Latency
# ------------------------------------------------------------

plt.figure(figsize=(10, 6))

plt.plot(experiments, p50, marker='o', label="P50")
plt.plot(experiments, p95, marker='o', label="P95")
plt.plot(experiments, p99, marker='o', label="P99")

plt.ylabel("Latency (ms)")
plt.title("FluxBatcher Tail Latency")

plt.legend()

plt.xticks(rotation=15)

plt.tight_layout()

plt.savefig("benchmarks/latency.png")

print("generated:")
print(" - benchmarks/throughput.png")
print(" - benchmarks/drops.png")
print(" - benchmarks/latency.png")
