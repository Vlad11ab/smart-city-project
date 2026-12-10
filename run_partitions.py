import os
import sys
import time
import signal
import subprocess
from pathlib import Path

import run_matrix as matrix

r = matrix.r
ROOT = Path("results/partitions")
ROOT.mkdir(parents=True, exist_ok=True)


def start_process(script, folder, env):
    with (folder / f"{script}.log").open("a") as log:
        return subprocess.Popen(
            [sys.executable, "-u", script],
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
        )


def stop_processes(processes):
    for process in reversed(processes):
        if process.poll() is None:
            process.send_signal(signal.SIGINT)
            try:
                process.wait(timeout=40)
            except subprocess.TimeoutExpired:
                process.terminate()
                process.wait(timeout=10)


def check_processes(processes):
    for process in processes:
        if process.poll() is not None:
            raise RuntimeError(
                f"Process stopped: {process.args}"
            )


def run_configuration(partitions):
    prefix = f"p{partitions}."
    folder = ROOT / f"p{partitions}"
    folder.mkdir(parents=True, exist_ok=True)

    os.environ["TOPIC_PREFIX"] = prefix
    os.environ["EXPECTED_PARTITIONS"] = str(
        partitions * 9
    )

    env = os.environ.copy()

    r.OUTPUT = folder
    r.MANIFEST = folder / "manifest.csv"

    processes = []

    try:
        r.stop_publisher()

        processes.append(
            start_process("bridge.py", folder, env)
        )

        processes.append(
            start_process("consumer.py", folder, env)
        )

        time.sleep(8)
        check_processes(processes)

        processes.append(
            start_process("monitor_metrics.py", folder, env)
        )

        time.sleep(5)
        check_processes(processes)

        # Initial traffic for consumer offsets.
        pilot_env = env.copy()
        pilot_env["PUBLISH_MODE"] = "mqtt"
        pilot_env["SENSOR_COUNT"] = "1000"
        pilot_env["SEED"] = "999"

        subprocess.run([
            "docker", "compose", "up", "-d",
            "--no-deps", "--force-recreate",
            "publishers"
        ], env=pilot_env, check=True)

        time.sleep(20)
        check_processes(processes)

        r.stop_publisher()
        r.wait_for_queue()

        for repetition in range(1, 6):
            check_processes(processes)

            print(
                f"\nPARTITIONS={partitions} "
                f"REPETITION={repetition}/5",
                flush=True
            )

            r.run_experiment(
                "mqtt", 1000, repetition
            )

            check_processes(processes)

    finally:
        try:
            r.stop_publisher()
        finally:
            stop_processes(processes)


if __name__ == "__main__":
    for partitions in (3, 12):
        run_configuration(partitions)

    print(
        "\nAll partition experiments completed.",
        flush=True
    )

