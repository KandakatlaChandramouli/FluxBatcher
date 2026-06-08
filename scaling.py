import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns

sns.set_theme(style="whitegrid")
sns.set_context("talk")

data = [
[1,8,790944],
[1,16,813984],
[1,32,702400],
[1,64,668832],

[2,8,672640],
[2,16,714528],
[2,32,739584],
[2,64,777504],

[4,8,841696],
[4,16,785472],
[4,32,663264],
[4,64,654272],

[8,8,705024],
[8,16,794560],
[8,32,766560],
[8,64,821792],

[16,8,771648],
[16,16,667040],
[16,32,700704],
[16,64,739872]
]

df = pd.DataFrame(
    data,
    columns=["Workers","Batch","Throughput"]
)

plt.figure(figsize=(14,8))

sns.lineplot(
    data=df,
    x="Workers",
    y="Throughput",
    hue="Batch",
    marker="o"
)

plt.title(
    "FluxBatcher Throughput Scaling",
    fontsize=22,
    weight="bold"
)

plt.tight_layout()

plt.savefig(
    "scaling.png",
    dpi=600
)
