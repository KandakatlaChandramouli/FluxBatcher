import pandas as pd
import matplotlib.pyplot as plt

data = [
[1,8,790944,199],
[1,16,813984,197],
[1,32,702400,251],
[1,64,668832,2082],
[2,8,672640,2080],
[2,16,714528,1111],
[2,32,739584,227],
[2,64,777504,173],
[4,8,841696,134],
[4,16,785472,120],
[4,32,663264,2080],
[4,64,654272,2082],
[8,8,705024,999],
[8,16,794560,207],
[8,32,766560,173],
[8,64,821792,119],
[16,8,771648,215],
[16,16,667040,2078],
[16,32,700704,1871],
[16,64,739872,1095],
]

df = pd.DataFrame(
    data,
    columns=["workers","batch","throughput","p99"]
)

pivot = df.pivot(
    index="workers",
    columns="batch",
    values="throughput"
)

plt.figure(figsize=(8,6))
plt.imshow(pivot)

plt.colorbar(label="Completed Requests")

plt.xticks(
    range(len(pivot.columns)),
    pivot.columns
)

plt.yticks(
    range(len(pivot.index)),
    pivot.index
)

plt.xlabel("Batch Size")
plt.ylabel("Workers")

plt.title("FluxBatcher Throughput Heatmap")

plt.tight_layout()

plt.savefig("throughput_heatmap.png",dpi=300)
