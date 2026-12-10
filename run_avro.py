import os
import time
import sqlite3
import subprocess
from pathlib import Path

import run_experiments as r
from run_partitions import (
    start_process,
    stop_processes,
    check_processes,
)

ROOT = Path("results/avro")
GROUP = "smartcity-avro-group"
PREFIX = "avro."
processes = []


def wait_for_avro():
    deadline = time.monotonic() + 120
    stable = 0

    while time.monotonic() < deadline:
        check_processes(processes)

        with sqlite3.connect(
            "bridge_avro_queue.sqlite3"
        ) as db:
            queued = db.execute(
                "SELECT COUNT(*) FROM outbox"
            ).fetchone()[0]

        output = subprocess.check_output([
            "docker", "exec", "kafka",
            "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server", "kafka:29092",
            "--describe", "--group", GROUP
        ], text=True, timeout=30)

        rows = []

        for line in output.splitlines():
            parts = line.split()

            if (
                len(parts) >= 6
                and parts[0] == GROUP
                and parts[1].startswith(PREFIX)
                and parts[5].isdigit()
            ):
                rows.append(int(parts[5]))

        lag = sum(rows)

        print(
            f"Avro queue={queued}, "
            f"lag={lag}, partitions={len(rows)}",
            flush=True
        )

        if queued == 0 and lag == 0 and len(rows) == 54:
            stable += 1

            if stable >= 2:
                return
        else:
            stable = 0

        time.sleep(5)

    raise RuntimeError("Avro pipeline did not drain")


def main():
    ROOT.mkdir(parents=True, exist_ok=True)

    os.environ["TOPIC_PREFIX"] = PREFIX
    os.environ["DELIVERY_MODE"] = "at_least_once"
    os.environ.pop("FAULT_AUDIT", None)

    env = os.environ.copy()

    r.OUTPUT = ROOT
    r.MANIFEST = ROOT / "manifest.csv"
    r.wait_for_queue = wait_for_avro

    try:
        r.stop_publisher()

        processes.append(
            start_process("bridge_avro.py", ROOT, env)
        )

        processes.append(
            start_process("consumer_avro.py", ROOT, env)
        )

        time.sleep(10)
        check_processes(processes)

        pilot_env = env.copy()
        pilot_env["PUBLISH_MODE"] = "mqtt"
        pilot_env["SENSOR_COUNT"] = "1000"
        pilot_env["SEED"] = "999"

        subprocess.run([
            "docker", "compose", "up", "-d",
            "--no-deps", "--force-recreate",
            "publishers"
        ], env=pilot_env, check=True)

        print("Avro pilot test", flush=True)

        time.sleep(20)
        check_processes(processes)

        r.stop_publisher()
        wait_for_avro()

        for repetition in range(1, 6):
            check_processes(processes)

            print(
                f"\nAVRO REPETITION {repetition}/5",
                flush=True
            )

            r.run_experiment(
                "mqtt", 1000, repetition
            )

            check_processes(processes)

        print(
            "\nAll Avro experiments completed.",
            flush=True
        )

    finally:
        try:
            r.stop_publisher()
        finally:
            stop_processes(processes)


if __name__ == "__main__":
    main()

