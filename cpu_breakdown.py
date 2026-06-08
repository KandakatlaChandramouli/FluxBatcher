import pandas as pd
import seaborn as sns
import matplotlib.pyplot as plt

sns.set_theme(style="whitegrid")
sns.set_context("talk")

data = {
    "Component":[
        "RingBuffer",
        "Dispatcher",
        "Atomic",
        "Inference",
        "Channels",
        "Other"
    ],
    "CPU":[
        20,
        38,
        12,
        6,
        8,
        16
    ]
}

df = pd.DataFrame(data)

plt.figure(figsize=(12,8))

sns.barplot(
    data=df,
    x="CPU",
    y="Component"
)

plt.title(
    "FluxBatcher CPU Hotspot Breakdown",
    fontsize=22,
    weight="bold"
)

plt.xlabel("CPU Usage (%)")

plt.tight_layout()

plt.savefig(
    "cpu_breakdown.png",
    dpi=600
)
