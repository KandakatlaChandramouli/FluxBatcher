import pandas as pd
import matplotlib.pyplot as plt

df = pd.read_csv("benchmarks/analysis/results.csv")

# Throughput plot
plt.figure(figsize=(10,6))

for batch in sorted(df["batch"].unique()):

    subset = df[df["batch"] == batch]

    plt.plot(
        subset["workers"],
        subset["completed"],
        marker='o',
        label=f"batch={batch}",
    )

plt.xlabel("Workers")
plt.ylabel("Completed Requests")
plt.title("FluxBatcher Throughput Scaling")
plt.legend()

plt.savefig(
    "benchmarks/plots/throughput_scaling.png"
)

# P99 latency plot
plt.figure(figsize=(10,6))

for batch in sorted(df["batch"].unique()):

    subset = df[df["batch"] == batch]

    plt.plot(
        subset["workers"],
        subset["p99_us"],
        marker='o',
        label=f"batch={batch}",
    )

plt.xlabel("Workers")
plt.ylabel("P99 Latency (µs)")
plt.title("FluxBatcher P99 Scaling")
plt.legend()

plt.savefig(
    "benchmarks/plots/p99_scaling.png"
)

print("PLOTS GENERATED")
