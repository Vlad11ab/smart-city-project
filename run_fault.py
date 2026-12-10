import os
import sys
import csv
import time
import signal
import sqlite3
import subprocess
from pathlib import Path
from collections import Counter

ROOT = Path("results/fault")
ROOT.mkdir(parents=True, exist_ok=True)

MODES = ["at_most_once", "at_least_once"]
REPETITIONS = 1


def docker(*args):
    subprocess.run(
        ["docker", *args], check=True
    )


def pending():
    with sqlite3.connect("bridge_queue.sqlite3") as db:
        return db.execute(
            "SELECT COUNT(*) FROM outbox"
        ).fetchone()[0]


def start(script, folder, env):
    with (folder / f"{script}.log").open("w") as log:
        return subprocess.Popen(
            [sys.executable, "-u", script],
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
        )


def stop(process):
    if process.poll() is None:
        process.send_signal(signal.SIGINT)
        try:
            process.wait(timeout=45)
        except subprocess.TimeoutExpired:
            process.terminate()
            process.wait(timeout=10)


def key(row):
    return (
        row["device_id"],
        int(row["seq"]),
        int(row["ts_device"])
        if "ts_device" in row
        else int(row["ts_device_ms"])
    )


def analyze(folder, consumer_csv, start_ms, end_ms):
    with (folder / "input.csv").open() as f:
        sent = Counter(
            key(r) for r in csv.DictReader(f)
            if start_ms <= int(r["ts_device"]) < end_ms
        )

    with consumer_csv.open() as f:
        received = Counter(
            key(r) for r in csv.DictReader(f)
            if start_ms <= int(r["ts_device_ms"]) < end_ms
        )

    matched = sent.keys() & received.keys()
    lost = len(sent.keys() - received.keys())
    duplicates = sum(received[k] - 1 for k in matched)

    result = {
        "input_unique": len(sent),
        "received_unique": len(matched),
        "missing": lost,
        "duplicates": duplicates,
        "missing_pct": round(
            100 * lost / max(1, len(sent)), 4
        ),
    }

    with (folder / "summary.csv").open(
        "w", newline=""
    ) as f:
        writer = csv.DictWriter(
            f, fieldnames=list(result)
        )
        writer.writeheader()
        writer.writerow(result)

    print(result, flush=True)


def run(mode, repetition):
    folder = ROOT / (
        f"{mode}_r{repetition}_"
        + time.strftime("%Y%m%d_%H%M%S")
    )
    folder.mkdir()

    env = os.environ.copy()
    env["TOPIC_PREFIX"] = ""
    env["DELIVERY_MODE"] = mode
    env["FAULT_AUDIT"] = str(folder / "input.csv")

    processes = []
    before = set(Path("results").glob("consumer_*.csv"))

    print(f"\n===== {mode} r{repetition} =====")

    try:
        docker("compose", "stop", "publishers")

        if pending() != 0:
            raise RuntimeError("Outbox not empty")

        processes.append(start("bridge.py", folder, env))
        processes.append(start("consumer.py", folder, env))

        time.sleep(10)

        new_files = (
            set(Path("results").glob("consumer_*.csv"))
            - before
        )

        if len(new_files) != 1:
            raise RuntimeError("Consumer CSV not found")

        consumer_csv = new_files.pop()

        processes.append(
            start("monitor_metrics.py", folder, env)
        )

        time.sleep(5)

        if any(p.poll() is not None for p in processes):
            raise RuntimeError("Service startup failed")

        env.update({
            "PUBLISH_MODE": "mqtt",
            "SENSOR_COUNT": "300",
            "SEED": str(repetition),
        })

        subprocess.run([
            "docker", "compose", "up", "-d",
            "--no-deps", "--force-recreate",
            "publishers"
        ], env=env, check=True)

        print("Warm-up: 20 seconds")
        time.sleep(20)

        start_ms = time.time_ns() // 1000000
        measurement_start = time.monotonic()

        paused = False
        recovered = False

        with (folder / "queue.csv").open(
            "w", newline=""
        ) as f:
            writer = csv.writer(f)
            writer.writerow(["elapsed_s", "queued"])

            while time.monotonic() - measurement_start < 120:
                elapsed = time.monotonic() - measurement_start

                if any(p.poll() is not None for p in processes):
                    raise RuntimeError("Service stopped")

                if elapsed >= 60 and not paused:
                    print("Kafka interruption")
                    docker("pause", "kafka")
                    paused = True

                if elapsed >= 70 and not recovered:
                    docker("unpause", "kafka")
                    recovered = True
                    print("Kafka resumed")

                writer.writerow([
                    round(elapsed, 2), pending()
                ])
                f.flush()
                time.sleep(1)

        end_ms = time.time_ns() // 1000000

        docker("compose", "stop", "publishers")

        print("Waiting for recovery")
        deadline = time.monotonic() + 90

        while pending() > 0:
            if time.monotonic() > deadline:
                raise RuntimeError("Recovery timeout")
            time.sleep(1)

        time.sleep(20)

        if any(p.poll() is not None for p in processes):
            raise RuntimeError("Service stopped")

        with (folder / "publisher.log").open("w") as f:
            subprocess.run(
                ["docker", "compose", "logs", "publishers"],
                stdout=f, stderr=subprocess.STDOUT
            )

        analyze(folder, consumer_csv, start_ms, end_ms)

    finally:
        subprocess.run(
            ["docker", "unpause", "kafka"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL
        )

        subprocess.run([
            "docker", "compose", "stop", "publishers"
        ])

        for process in reversed(processes):
            stop(process)


if __name__ == "__main__":
    for mode in MODES:
        for repetition in range(1, REPETITIONS + 1):
            run(mode, repetition)

    print("\nFault experiments completed.")

