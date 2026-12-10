import os
TOPIC_PREFIX = os.getenv("TOPIC_PREFIX", "")


import csv
import math
import time
import os
from pathlib import Path
from statistics import mean

from confluent_kafka import Consumer, TopicPartition
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS


RESULTS_DIR = Path(__file__).resolve().parent / "results"

INTERVAL = 5

INFLUX_URL = "http://localhost:8086"
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN", "VladLeoMonica")
INFLUX_ORG = "smartcity"
INFLUX_BUCKET = "sensors_data"

GROUP_ID = "smartcity-consumer-group-1"

TOPICS = [
    f"{TOPIC_PREFIX}{domain}.{zone}"
    for domain in ("traffic", "air", "weather")
    for zone in ("z1", "z2", "z3")
]


def percentile(values, p):
    ordered = sorted(values)
    return ordered[math.ceil(p * len(ordered)) - 1]


def get_partitions(consumer):
    metadata = consumer.list_topics(timeout=10)
    partitions = []

    for topic in TOPICS:
        info = metadata.topics.get(topic)

        if info is None or info.error:
            raise RuntimeError(f"Topic indisponibil: {topic}")

        for partition in info.partitions:
            partitions.append(
                TopicPartition(topic, partition)
            )

    return partitions


def get_lag(consumer, partitions):
    committed = consumer.committed(
        partitions,
        timeout=10,
    )

    total_lag = 0

    for partition in committed:
        if partition.error or partition.offset < 0:
            return None

        low, high = consumer.get_watermark_offsets(
            partition,
            timeout=3,
            cached=False,
        )

        total_lag += max(0, high - partition.offset)

    return total_lag


def main():
    csv_path = max(
        RESULTS_DIR.glob("consumer_*.csv"),
        key=lambda p: p.stat().st_mtime,
    )

    kafka = Consumer({
        "bootstrap.servers": "localhost:9092",
        "group.id": GROUP_ID,
        "enable.auto.commit": False,
    })

    influx = InfluxDBClient(
        url=INFLUX_URL,
        token=INFLUX_TOKEN,
        org=INFLUX_ORG,
    )

    write_api = influx.write_api(
        write_options=SYNCHRONOUS
    )

    try:
        partitions = get_partitions(kafka)

        print("[Monitor] Pornit.", flush=True)
        print(f"[CSV] {csv_path}", flush=True)
        print(f"[Kafka] Partitii: {len(partitions)}", flush=True)

        with csv_path.open("r", encoding="utf-8") as file:
            header = next(csv.reader([file.readline()]))
            latency_index = header.index("e2e_ms")

            file.seek(0, os.SEEK_END)

            previous_time = time.monotonic()

            while True:
                time.sleep(INTERVAL)

                values = []

                while True:
                    position = file.tell()
                    line = file.readline()

                    if not line or not line.endswith("\n"):
                        file.seek(position)
                        break

                    row = next(csv.reader([line]))

                    try:
                        values.append(
                            float(row[latency_index])
                        )
                    except (ValueError, IndexError):
                        continue

                current_time = time.monotonic()
                elapsed = current_time - previous_time
                previous_time = current_time

                throughput = len(values) / elapsed

                point = (
                    Point("pipeline_metrics")
                    .field("throughput", float(throughput))
                    .field("sample_count", len(values))
                    .time(time.time_ns(), WritePrecision.NS)
                )

                if values:
                    avg = mean(values)
                    p95 = percentile(values, 0.95)
                    p99 = percentile(values, 0.99)

                    point.field("latency_mean_ms", float(avg))
                    point.field("latency_p95_ms", float(p95))
                    point.field("latency_p99_ms", float(p99))

                    latency_text = (
                        f"Mean={avg:.1f} ms | "
                        f"P95={p95:.1f} ms | "
                        f"P99={p99:.1f} ms"
                    )
                else:
                    latency_text = "Fara mesaje noi"

                try:
                    lag = get_lag(kafka, partitions)
                except Exception as error:
                    print(f"[Kafka] {error}", flush=True)
                    lag = None

                if lag is not None:
                    point.field("consumer_lag", int(lag))

                write_api.write(
                    bucket=INFLUX_BUCKET,
                    org=INFLUX_ORG,
                    record=point,
                )

                print(
                    f"[Metrics] "
                    f"Throughput={throughput:.1f} msg/s | "
                    f"{latency_text} | "
                    f"Lag={lag}",
                    flush=True,
                )

    except KeyboardInterrupt:
        print("\n[Monitor] Oprit.")

    finally:
        kafka.close()
        influx.close()


if __name__ == "__main__":
    main()
