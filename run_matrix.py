
import time
import subprocess
import run_experiments as r

original_wait = r.wait_for_queue


def wait_for_all():
    original_wait()

    deadline = time.monotonic() + 120

    while time.monotonic() < deadline:
        output = subprocess.check_output([
            "docker", "exec", "kafka",
            "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server", "kafka:29092",
            "--describe",
            "--group", "smartcity-consumer-group-1"
        ], text=True, timeout=30)

        rows = [
            line.split()
            for line in output.splitlines()
            if line.startswith("smartcity-consumer-group-1 ")
        ]

        if len(rows) == 54 and all(
            len(row) >= 6 and row[5].isdigit()
            for row in rows
        ):
            lag = sum(int(row[5]) for row in rows)

            print(f"[Kafka] Total lag: {lag}", flush=True)

            if lag == 0:
                return

        time.sleep(3)

    raise RuntimeError("Kafka lag did not reach zero")


r.wait_for_queue = wait_for_all

if __name__ == "__main__":
    r.main()

