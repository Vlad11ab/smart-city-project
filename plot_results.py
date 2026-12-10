
import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt

ROOT = Path("results/experiments")
SOURCE = ROOT / "summary_statistics.csv"
OUTPUT = ROOT / "plots"

OUTPUT.mkdir(parents=True, exist_ok=True)

COLORS = {
    "mqtt": "#2563eb",
    "kafka": "#ea580c",
}

LABELS = {
    "mqtt": "MQTT to Kafka",
    "kafka": "Direct Kafka",
}


def plot_metric(rows, metric, ylabel, title,
                filename, threshold=None):

    fig, ax = plt.subplots(figsize=(8, 5))

    for mode in ["mqtt", "kafka"]:
        selected = sorted(
            [r for r in rows if r["mode"] == mode],
            key=lambda r: int(r["sensors"])
        )

        if not selected:
            continue

        x = [int(r["sensors"]) for r in selected]

        y = [
            float(r[f"{metric}_mean"])
            for r in selected
        ]

        ax.plot(
            x, y,
            marker="o",
            linewidth=2,
            color=COLORS[mode],
            label=LABELS[mode]
        )

        for row, xi, yi in zip(selected, x, y):
            ci = row[f"{metric}_ci95"]

            if ci:
                ax.errorbar(
                    xi, yi,
                    yerr=float(ci),
                    capsize=5,
                    color=COLORS[mode]
                )

    if threshold is not None:
        ax.axhline(
            threshold,
            color="red",
            linestyle="--",
            label="2-second target"
        )

    ax.set_xlabel("Number of sensors")
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.set_xticks([100, 300, 1000])
    ax.grid(True, alpha=0.25)
    ax.legend()

    fig.tight_layout()

    fig.savefig(
        OUTPUT / filename,
        dpi=300,
        bbox_inches="tight"
    )

    plt.close(fig)

    print(f"Saved: {filename}")


def main():
    if not SOURCE.exists():
        print("Run analyze_results.py first.")
        return

    with SOURCE.open(newline="") as file:
        rows = list(csv.DictReader(file))

    plot_metric(
        rows,
        "throughput_msg_s",
        "Throughput (messages/s)",
        "Throughput versus sensor count",
        "01_throughput.png"
    )

    plot_metric(
        rows,
        "mean_ms",
        "Mean latency (ms)",
        "Mean end-to-end latency",
        "02_mean_latency.png"
    )

    plot_metric(
        rows,
        "p50_ms",
        "P50 latency (ms)",
        "Median end-to-end latency",
        "03_p50_latency.png"
    )

    plot_metric(
        rows,
        "p95_ms",
        "P95 latency (ms)",
        "95th percentile end-to-end latency",
        "04_p95_latency.png"
    )

    plot_metric(
        rows,
        "p99_ms",
        "P99 latency (ms)",
        "99th percentile end-to-end latency",
        "05_p99_latency.png"
    )

    plot_metric(
        rows,
        "p95_ms",
        "P95 latency (ms)",
        "P95 latency against the 2-second target",
        "06_latency_target.png",
        threshold=2000
    )

    plot_metric(
        rows,
        "within_2s_pct",
        "Messages within 2 seconds (%)",
        "Messages meeting the latency target",
        "07_latency_compliance.png"
    )

    print("\nAll plots generated successfully.")


if __name__ == "__main__":
    main()

