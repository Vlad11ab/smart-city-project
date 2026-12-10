
import csv
import statistics
import math
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path("results/fault")
PLOTS = ROOT / "plots"
PLOTS.mkdir(exist_ok=True)

MODES = ["at_most_once", "at_least_once"]
LABELS = ["At-most-once", "At-least-once"]

rows = []
queues = {}

for mode in MODES:
    for rep in range(1, 6):
        candidates = sorted(
            p for p in ROOT.glob(f"{mode}_r{rep}_*")
            if (p / "summary.csv").exists()
        )

        if not candidates:
            raise RuntimeError(f"Missing {mode} r{rep}")

        folder = candidates[-1]

        with (folder / "summary.csv").open() as f:
            data = next(csv.DictReader(f))

        with (folder / "queue.csv").open() as f:
            queue = [
                (float(r["elapsed_s"]), int(r["queued"]))
                for r in csv.DictReader(f)
            ]

        queues[(mode, rep)] = queue
        peak = max(q for t, q in queue)

        rows.append({
            "mode": mode,
            "repetition": rep,
            "source": folder.name,
            "input_unique": int(data["input_unique"]),
            "received_unique": int(data["received_unique"]),
            "missing": int(data["missing"]),
            "duplicates": int(data["duplicates"]),
            "missing_pct": float(data["missing_pct"]),
            "peak_queue": peak
        })

with (ROOT / "run_statistics.csv").open("w") as f:
    writer = csv.DictWriter(f, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)


def mean_ci(values):
    mean = statistics.mean(values)
    ci = 2.776 * statistics.stdev(values) / math.sqrt(len(values))
    return round(mean, 4), round(ci, 4)


summary = []

for mode in MODES:
    group = [r for r in rows if r["mode"] == mode]

    result = {
        "mode": mode,
        "repetitions": len(group),
        "total_input": sum(r["input_unique"] for r in group),
        "total_received": sum(r["received_unique"] for r in group),
        "total_missing": sum(r["missing"] for r in group),
        "total_duplicates": sum(r["duplicates"] for r in group)
    }

    for metric in ["missing", "duplicates", "missing_pct", "peak_queue"]:
        mean, ci = mean_ci([r[metric] for r in group])
        result[f"{metric}_mean"] = mean
        result[f"{metric}_ci95"] = ci

    summary.append(result)

with (ROOT / "summary_statistics.csv").open("w") as f:
    writer = csv.DictWriter(f, fieldnames=list(summary[0]))
    writer.writeheader()
    writer.writerows(summary)


def plot_metric(metric, ylabel, title, filename):
    fig, ax = plt.subplots(figsize=(8, 5))

    x = list(range(1, 6))

    for mode, label, offset, color in zip(
        MODES, LABELS, [-0.18, 0.18], ["steelblue", "darkorange"]
    ):
        group = [r for r in rows if r["mode"] == mode]

        ax.bar(
            [i + offset for i in x],
            [r[metric] for r in group],
            width=0.36,
            label=label,
            color=color
        )

    ax.set_xticks(x)
    ax.set_xlabel("Repetition")
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.legend()
    ax.grid(axis="y", alpha=0.25)

    fig.tight_layout()
    fig.savefig(PLOTS / filename, dpi=300)
    plt.close(fig)


plot_metric(
    "missing",
    "Missing messages",
    "Message loss during Kafka interruption",
    "01_message_loss.png"
)

plot_metric(
    "duplicates",
    "Duplicate messages",
    "Duplicate messages during fault experiments",
    "02_duplicate_messages.png"
)

fig, ax = plt.subplots(figsize=(9, 5))

for mode, label in zip(MODES, LABELS):
    queue = queues[(mode, 4)]

    ax.plot(
        [t for t, q in queue],
        [q for t, q in queue],
        label=label
    )

ax.axvspan(60, 70, color="gray", alpha=0.2,
           label="Kafka interruption")

ax.set_xlabel("Elapsed time (s)")
ax.set_ylabel("Queued messages")
ax.set_title("SQLite queue recovery - repetition 4")
ax.legend()
ax.grid(alpha=0.25)

fig.tight_layout()
fig.savefig(PLOTS / "03_queue_recovery.png", dpi=300)
plt.close(fig)

print("Fault analysis completed.")

for result in summary:
    print(result)

