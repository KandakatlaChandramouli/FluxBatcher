import pandas as pd
import seaborn as sns
import matplotlib.pyplot as plt

sns.set_theme(style="whitegrid")
sns.set_context("talk")

data = [
[1,8,199],[1,16,197],[1,32,251],[1,64,2082],
[2,8,2080],[2,16,1111],[2,32,227],[2,64,173],
[4,8,134],[4,16,120],[4,32,2080],[4,64,2082],
[8,8,999],[8,16,207],[8,32,173],[8,64,119],
[16,8,215],[16,16,2078],[16,32,1871],[16,64,1095]
]

df = pd.DataFrame(data, columns=["Workers","Batch","P99"])

pivot = df.pivot(
    index="Workers",
    columns="Batch",
    values="P99"
)

plt.figure(figsize=(12,8))

sns.heatmap(
    pivot,
    annot=True,
    fmt=".0f",
    cmap="magma_r",
    linewidths=1,
    cbar_kws={"label":"P99 Latency (µs)"}
)

plt.title(
    "FluxBatcher P99 Latency Heatmap",
    fontsize=22,
    weight="bold"
)

plt.tight_layout()

plt.savefig(
    "latency_heatmap.png",
    dpi=600,
    bbox_inches="tight"
)
