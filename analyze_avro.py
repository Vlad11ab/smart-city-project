import csv
import math
import statistics as st
from pathlib import Path

import matplotlib.pyplot as plt

ROOT = Path("results/avro")
BASE = Path("results/experiments")

METRICS = [
    "throughput", "mean_ms",
    "p50_ms", "p95_ms", "p99_ms"
]


def percentile(values, p):
    values = sorted(values)
    return values[math.ceil(len(values) * p) - 1]


def ci95(values):
    if len(values) != 5:
        raise ValueError("Expected five repetitions")
    return 2.776 * st.stdev(values) / math.sqrt(5)


def load_runs(folder, avro=False):
    runs = []

    with (folder / "manifest.csv").open() as f:
        manifest = list(csv.DictReader(f))

    for entry in manifest:
        if entry["mode"] != "mqtt":
            continue

        if int(entry["sensors"]) != 1000:
            continue

        path = folder / (entry["run_id"] + ".csv")

        with path.open() as f:
            rows = list(csv.DictReader(f))

        latency = [float(r["e2e_ms"]) for r in rows]

        result = {
            "repetition": int(entry["repetition"]),
            "samples": len(rows),
            "throughput": len(rows) / float(entry["duration_s"]),
            "mean_ms": st.mean(latency),
            "p50_ms": percentile(latency, 0.50),
            "p95_ms": percentile(latency, 0.95),
            "p99_ms": percentile(latency, 0.99),
            "within_2s": 100 * sum(
                x <= 2000 for x in latency
            ) / len(latency),
        }

        if avro:
            result["json_bytes"] = sum(
                int(r["json_bytes"]) for r in rows
            )
            result["avro_bytes"] = sum(
                int(r["avro_bytes"]) for r in rows
            )

        runs.append(result)

    if sorted(r["repetition"] for r in runs) != list(range(1, 6)):
        raise ValueError("Expected repetitions 1-5")

    return runs


def main():
    json_runs = load_runs(BASE)
    avro_runs = load_runs(ROOT, avro=True)

    plots = ROOT / "plots"
    plots.mkdir(parents=True, exist_ok=True)

    summary = []

    for metric in METRICS:
        j = [r[metric] for r in json_runs]
        a = [r[metric] for r in avro_runs]

        means = [st.mean(j), st.mean(a)]
        errors = [ci95(j), ci95(a)]

        summary.append([
            metric,
            means[0], errors[0],
            means[1], errors[1]
        ])

        plt.figure(figsize=(7, 5))
        plt.bar(
            ["JSON", "Avro"], means,
            yerr=errors, capsize=6,
            color=["steelblue", "darkorange"]
        )
        plt.title(f"JSON vs Avro - {metric}")
        plt.ylabel(
            "Messages/s" if metric == "throughput"
            else "Latency (ms)"
        )
        plt.tight_layout()
        plt.savefig(plots / f"{metric}.png", dpi=300)
        plt.close()

    samples = sum(r["samples"] for r in avro_runs)
    json_bytes = sum(r["json_bytes"] for r in avro_runs)
    avro_bytes = sum(r["avro_bytes"] for r in avro_runs)

    json_mean = json_bytes / samples
    avro_mean = avro_bytes / samples
    reduction = 100 * (1 - avro_bytes / json_bytes)

    with (ROOT / "summary.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            "metric", "json_mean", "json_ci95",
            "avro_mean", "avro_ci95"
        ])
        writer.writerows(summary)

    with (ROOT / "payload_summary.csv").open(
        "w", newline=""
    ) as f:
        writer = csv.writer(f)
        writer.writerow([
            "samples", "json_mean_bytes",
            "avro_mean_bytes", "reduction_pct"
        ])
        writer.writerow([
            samples, json_mean, avro_mean, reduction
        ])

    plt.figure(figsize=(7, 5))
    plt.bar(
        ["JSON", "Avro"],
        [json_mean, avro_mean],
        color=["steelblue", "darkorange"]
    )
    plt.ylabel("Mean payload size (bytes)")
    plt.title("JSON vs Avro payload size")
    plt.tight_layout()
    plt.savefig(plots / "payload_size.png", dpi=300)
    plt.close()

    print("Samples:", samples)
    print(f"JSON: {json_mean:.2f} bytes")
    print(f"Avro: {avro_mean:.2f} bytes")
    print(f"Reduction: {reduction:.2f}%")

    for name, j, jc, a, ac in summary:
        print(
            f"{name}: JSON={j:.2f} +/- {jc:.2f}, "
            f"Avro={a:.2f} +/- {ac:.2f}"
        )

    print("Avro analysis completed.")


if __name__ == "__main__":
    main()

