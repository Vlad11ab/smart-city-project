
import csv
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path("results/partitions")
PLOTS = ROOT / "plots"
PLOTS.mkdir(exist_ok=True)

with (ROOT / "summary.csv").open() as f:
    rows = list(csv.DictReader(f))

rows.sort(key=lambda r: int(r["partitions"]))
partitions = [int(r["partitions"]) for r in rows]


def values(metric):
    pairs = [
        r[metric].split("+/-")
        for r in rows
    ]

    means = [float(p[0]) for p in pairs]
    errors = [float(p[1]) for p in pairs]

    return means, errors


def plot(metric, ylabel, title, filename):
    means, errors = values(metric)

    fig, ax = plt.subplots(figsize=(8, 5))

    ax.errorbar(
        partitions,
        means,
        yerr=errors,
        marker="o",
        linewidth=2,
        capsize=5,
        color="steelblue"
    )

    ax.set_xticks(partitions)
    ax.set_xlabel("Partitions per topic")
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.grid(alpha=0.25)

    fig.tight_layout()
    fig.savefig(PLOTS / filename, dpi=300)
    plt.close(fig)


plot(
    "throughput",
    "Throughput (messages/s)",
    "Throughput vs. Kafka partitions",
    "01_partition_throughput.png"
)

plot(
    "mean_ms",
    "Mean latency (ms)",
    "Mean latency vs. Kafka partitions",
    "02_partition_mean_latency.png"
)

plot(
    "p95_ms",
    "P95 latency (ms)",
    "P95 latency vs. Kafka partitions",
    "03_partition_p95.png"
)

plot(
    "p99_ms",
    "P99 latency (ms)",
    "P99 latency vs. Kafka partitions",
    "04_partition_p99.png"
)

print("Partition plots generated successfully.")
