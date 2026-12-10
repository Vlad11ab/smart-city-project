
import os
import csv
import time
import sqlite3
import subprocess
from pathlib import Path
from datetime import datetime

DURATION = 120
WARMUP = 20
REPETITIONS = 5

SENSOR_COUNTS = [100, 300, 1000]
MODES = ["mqtt", "kafka"]

RESULTS = Path("results")
OUTPUT = RESULTS / "experiments"
OUTPUT.mkdir(parents=True, exist_ok=True)

MANIFEST = OUTPUT / "manifest.csv"


def command(args, env=None):
    subprocess.run(args, env=env, check=True)


def stop_publisher():
    command(["docker", "compose", "stop", "publishers"])


def wait_for_queue():
    deadline = time.monotonic() + 120

    while time.monotonic() < deadline:
        with sqlite3.connect("bridge_queue.sqlite3") as db:
            queued = db.execute(
                "SELECT COUNT(*) FROM outbox"
            ).fetchone()[0]

        if queued == 0:
            time.sleep(10)

            with sqlite3.connect("bridge_queue.sqlite3") as db:
                queued = db.execute(
                    "SELECT COUNT(*) FROM outbox"
                ).fetchone()[0]

            if queued == 0:
                return

        time.sleep(2)

    raise RuntimeError("Bridge queue did not drain")


def latest_csv():
    return max(
        RESULTS.glob("consumer_*.csv"),
        key=lambda p: p.stat().st_mtime,
    )


def run_experiment(mode, sensors, repetition):
    run_id = (
        f"{mode}_{sensors}_r{repetition}_"
        f"{datetime.now():%Y%m%d_%H%M%S}"
    )

    print(f"\n===== {run_id} =====", flush=True)

    stop_publisher()
    wait_for_queue()

    source = latest_csv()
    position = source.stat().st_size

    env = os.environ.copy()
    env["PUBLISH_MODE"] = mode
    env["SENSOR_COUNT"] = str(sensors)
    env["SEED"] = str(repetition)

    command([
        "docker", "compose", "up", "-d",
        "--no-deps", "--force-recreate", "publishers"
    ], env=env)

    print("Warm-up: 20 seconds", flush=True)
    time.sleep(WARMUP)

    start_ms = time.time_ns() // 1_000_000

    print("Measurement: 120 seconds", flush=True)
    time.sleep(DURATION)

    end_ms = time.time_ns() // 1_000_000

    stop_publisher()
    wait_for_queue()

    log_path = OUTPUT / f"{run_id}.log"

    with log_path.open("w") as log:
        subprocess.run(
            ["docker", "compose", "logs",
             "--no-color", "publishers"],
            stdout=log,
            stderr=subprocess.STDOUT,
            check=True,
        )

    if latest_csv() != source:
        raise RuntimeError("Consumer CSV changed during run")

    destination = OUTPUT / f"{run_id}.csv"
    count = 0

    with source.open("r", newline="") as src:
        header = next(csv.reader(src))
        src.seek(position)

        with destination.open("w", newline="") as dst:
            writer = csv.writer(dst)
            writer.writerow(header)

            for row in csv.reader(src):
                if len(row) != len(header):
                    continue

                try:
                    device_ms = int(row[5])
                except ValueError:
                    continue

                row_mode = "mqtt" if row[6] else "kafka"

                if (
                    start_ms <= device_ms < end_ms
                    and row_mode == mode
                ):
                    writer.writerow(row)
                    count += 1

    new_manifest = not MANIFEST.exists()

    with MANIFEST.open("a", newline="") as file:
        writer = csv.writer(file)

        if new_manifest:
            writer.writerow([
                "run_id", "mode", "sensors",
                "repetition", "seed", "start_ms",
                "end_ms", "duration_s", "samples"
            ])

        writer.writerow([
            run_id, mode, sensors,
            repetition, repetition, start_ms,
            end_ms, DURATION, count
        ])

    print(f"Saved: {destination}", flush=True)
    print(f"Samples: {count}", flush=True)

    if count == 0:
        raise RuntimeError("No samples collected")


def main():
    try:
        for sensors in SENSOR_COUNTS:
            for repetition in range(1, REPETITIONS + 1):
                for mode in MODES:
                    run_experiment(
                        mode, sensors, repetition
                    )
    finally:
        stop_publisher()


if __name__ == "__main__":
    main()

