import pandas as pd
import seaborn as sns
import matplotlib.pyplot as plt

sns.set_theme(style="whitegrid")
sns.set_context("talk")

data = [
["1x8",790944,199],
["1x16",813984,197],
["1x32",702400,251],
["1x64",668832,2082],
["2x8",672640,2080],
["2x16",714528,1111],
["2x32",739584,227],
["2x64",777504,173],
["4x8",841696,134],
["4x16",785472,120],
["4x32",663264,2080],
["4x64",654272,2082],
["8x8",705024,999],
["8x16",794560,207],
["8x32",766560,173],
["8x64",821792,119],
["16x8",771648,215],
["16x16",667040,2078],
["16x32",700704,1871],
["16x64",739872,1095],
]

df = pd.DataFrame(
    data,
    columns=["Config","Throughput","P99"]
)

plt.figure(figsize=(12,8))

sns.scatterplot(
    data=df,
    x="P99",
    y="Throughput",
    s=250
)

for _,row in df.iterrows():
    plt.text(
        row["P99"],
        row["Throughput"],
        row["Config"]
    )

plt.title(
    "FluxBatcher Throughput vs Latency",
    fontsize=22,
    weight="bold"
)

plt.xlabel("P99 Latency (µs)")
plt.ylabel("Completed Requests")

plt.tight_layout()

plt.savefig(
    "pareto_frontier.png",
    dpi=600,
    bbox_inches="tight"
)
