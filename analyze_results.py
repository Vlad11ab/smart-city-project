
import csv
import math
import statistics as st
from pathlib import Path
from collections import defaultdict

ROOT = Path("results/experiments")
MANIFEST = ROOT / "manifest.csv"


def percentile(values, p):
    values = sorted(values)
    index = max(0, math.ceil(p * len(values)) - 1)
    return values[index]


def confidence_interval(values):
    n = len(values)
    if n < 2:
        return None

    t_values = {
        2: 12.706,
        3: 4.303,
        4: 3.182,
        5: 2.776,
    }

    t = t_values.get(n, 2.776)
    return t * st.stdev(values) / math.sqrt(n)


def analyze_run(run):
    path = ROOT / f"{run['run_id']}.csv"

    latency = []
    device_bridge = []
    bridge_kafka = []
    device_kafka = []
    kafka_consumer = []
    consumer_influx = []

    devices = set()
    seen = set()
    duplicates = 0

    with path.open(newline="") as file:
        for row in csv.DictReader(file):
            device = row["device_id"]
            seq = int(row["seq"])
            key = (device, seq)

            devices.add(device)

            if key in seen:
                duplicates += 1

            seen.add(key)

            latency.append(float(row["e2e_ms"]))

            td = int(row["ts_device_ms"])
            tc = int(row["ts_consumed_ms"])
            tw = int(row["ts_written_ms"])

            consumer_influx.append(tw - tc)

            if row["ts_bridge_ms"]:
                tb = int(row["ts_bridge_ms"])
                device_bridge.append(tb - td)

            if row["ts_kafka_append_ms"]:
                tk = int(row["ts_kafka_append_ms"])

                device_kafka.append(tk - td)
                kafka_consumer.append(tc - tk)

                if row["ts_bridge_ms"]:
                    bridge_kafka.append(tk - tb)

    def average(values):
        return round(st.mean(values), 3) if values else ""

    return {
        "run_id": run["run_id"],
        "mode": run["mode"],
        "sensors": int(run["sensors"]),
        "repetition": int(run["repetition"]),
        "samples": len(latency),
        "unique_devices": len(devices),
        "duplicates": duplicates,
        "throughput_msg_s": round(
            len(latency) / float(run["duration_s"]), 3
        ),
        "mean_ms": average(latency),
        "p50_ms": percentile(latency, 0.50),
        "p95_ms": percentile(latency, 0.95),
        "p99_ms": percentile(latency, 0.99),
        "min_ms": min(latency),
        "max_ms": max(latency),
        "within_2s_pct": round(
            100 * sum(x <= 2000 for x in latency)
            / len(latency), 3
        ),
        "device_bridge_mean_ms": average(device_bridge),
        "bridge_kafka_mean_ms": average(bridge_kafka),
        "device_kafka_mean_ms": average(device_kafka),
        "kafka_consumer_mean_ms": average(kafka_consumer),
        "consumer_influx_mean_ms": average(consumer_influx),
    }


def save_csv(path, rows):
    if not rows:
        return

    with path.open("w", newline="") as file:
        writer = csv.DictWriter(
            file, fieldnames=list(rows[0].keys())
        )
        writer.writeheader()
        writer.writerows(rows)


def main():
    if not MANIFEST.exists():
        print("No completed experiments yet.")
        return

    with MANIFEST.open(newline="") as file:
        runs = list(csv.DictReader(file))

    results = []

    for run in runs:
        result = analyze_run(run)
        results.append(result)

        print(
            f"{result['mode']:5} | "
            f"{result['sensors']:4} sensors | "
            f"R{result['repetition']} | "
            f"{result['throughput_msg_s']:.2f} msg/s | "
            f"Mean={result['mean_ms']:.2f} ms | "
            f"P95={result['p95_ms']:.0f} ms"
        )

    if not results:
        print("No completed runs.")
        return

    save_csv(ROOT / "run_statistics.csv", results)

    groups = defaultdict(list)

    for result in results:
        key = (result["mode"], result["sensors"])
        groups[key].append(result)

    summary = []

    metrics = [
        "throughput_msg_s",
        "mean_ms",
        "p50_ms",
        "p95_ms",
        "p99_ms",
        "within_2s_pct",
    ]

    for (mode, sensors), rows in sorted(groups.items()):
        entry = {
            "mode": mode,
            "sensors": sensors,
            "repetitions": len(rows),
            "total_samples": sum(
                r["samples"] for r in rows
            ),
            "total_duplicates": sum(
                r["duplicates"] for r in rows
            ),
        }

        for metric in metrics:
            values = [r[metric] for r in rows]
            ci = confidence_interval(values)

            entry[f"{metric}_mean"] = round(
                st.mean(values), 3
            )

            entry[f"{metric}_ci95"] = (
                round(ci, 3) if ci is not None else ""
            )

        summary.append(entry)

    save_csv(ROOT / "summary_statistics.csv", summary)

    print("\n===== SUMMARY =====")

    for row in summary:
        print(
            f"{row['mode']:5} | "
            f"{row['sensors']:4} sensors | "
            f"Runs={row['repetitions']} | "
            f"Throughput="
            f"{row['throughput_msg_s_mean']:.2f} msg/s | "
            f"Mean="
            f"{row['mean_ms_mean']:.2f} ms | "
            f"P95="
            f"{row['p95_ms_mean']:.2f} ms"
        )

    print("\nSaved run_statistics.csv")
    print("Saved summary_statistics.csv")


if __name__ == "__main__":
    main()

