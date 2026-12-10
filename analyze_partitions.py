import csv
import math
import statistics
from pathlib import Path

configs = {
    3: Path("results/partitions/p3"),
    6: Path("results/experiments"),
    12: Path("results/partitions/p12"),
}


def percentile(values, p):
    values = sorted(values)
    return values[math.ceil(p * len(values)) - 1]


def summary(values):
    avg = statistics.mean(values)
    ci = 2.776 * statistics.stdev(values) / math.sqrt(5)
    return f"{avg:.2f} +/- {ci:.2f}"


output = []

for partitions, folder in configs.items():
    throughput = []
    means = []
    p50 = []
    p95 = []
    p99 = []
    compliance = []
    total = 0

    with (folder / "manifest.csv").open() as f:
        runs = list(csv.DictReader(f))

    runs = [
        r for r in runs
        if r["mode"] == "mqtt"
        and int(r["sensors"]) == 1000
    ]

    assert len(runs) == 5

    for run in runs:
        path = folder / (run["run_id"] + ".csv")

        with path.open() as f:
            values = [
                float(row["e2e_ms"])
                for row in csv.DictReader(f)
            ]

        total += len(values)

        throughput.append(
            len(values) / float(run["duration_s"])
        )
        means.append(statistics.mean(values))
        p50.append(percentile(values, 0.50))
        p95.append(percentile(values, 0.95))
        p99.append(percentile(values, 0.99))
        compliance.append(
            100 * sum(v <= 2000 for v in values)
            / len(values)
        )

    row = [
        partitions,
        total,
        summary(throughput),
        summary(means),
        summary(p50),
        summary(p95),
        summary(p99),
        summary(compliance),
    ]

    output.append(row)

    print(f"\nPartitions: {partitions}")
    print(f"Samples: {total}")
    print(f"Throughput: {row[2]} msg/s")
    print(f"Mean latency: {row[3]} ms")
    print(f"P50: {row[4]} ms")
    print(f"P95: {row[5]} ms")
    print(f"P99: {row[6]} ms")
    print(f"Within 2s: {row[7]} %")

with open(
    "results/partitions/summary.csv", "w", newline=""
) as f:
    writer = csv.writer(f)
    writer.writerow([
        "partitions", "samples", "throughput",
        "mean_ms", "p50_ms", "p95_ms", "p99_ms",
        "within_2s_pct"
    ])
    writer.writerows(output)

print("\nPartition analysis completed.")

