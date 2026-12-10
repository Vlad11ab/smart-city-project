import os
TOPIC_PREFIX = os.getenv("TOPIC_PREFIX", "avro.")

import csv
import json
from extra_experiments.avro_codec import decode_avro
import time
from datetime import datetime
from pathlib import Path

from confluent_kafka import Consumer, KafkaException, TIMESTAMP_LOG_APPEND_TIME
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
from minute_windows import MinuteWindows


BATCH_SIZE = 2000
BATCH_WAIT_SECONDS = 0.2

KAFKA_CONFIG = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "smartcity-avro-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
}

TOPICS = [
    f"{TOPIC_PREFIX}{domain}.{zone}"
    for domain in ("traffic", "air", "weather")
    for zone in ("z1", "z2", "z3")
]

INFLUX_URL = "http://localhost:8086"
INFLUX_TOKEN = "VladLeoMonica"
INFLUX_ORG = "smartcity"
INFLUX_BUCKET = "sensors_data"

RESULTS_DIR = Path(__file__).resolve().parent / "results"


def now_ms():
    return time.time_ns() // 1_000_000


def make_point(event):
    return (
        Point("sensor_raw")
        .tag("zone", event["zone"])
        .tag("device_type", event["device_type"])
        .tag("device_id", event["device_id"])
        .field("value", float(event["value"]))
        .field("seq", int(event["seq"]))
        .time(int(event["ts_device"]), WritePrecision.MS)
    )


def write_batch(write_api, points):
    for attempt in range(1, 4):
        try:
            write_api.write(
                bucket=INFLUX_BUCKET,
                org=INFLUX_ORG,
                record=points,
            )
            return
        except Exception as error:
            print(f"[InfluxDB] Încercarea {attempt}/3 a eșuat: {error}", flush=True)
            if attempt == 3:
                raise
            time.sleep(attempt)


def main():
    RESULTS_DIR.mkdir(exist_ok=True)
    windows = MinuteWindows(RESULTS_DIR / "minute_windows_avro.sqlite3")
    session = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    csv_path = RESULTS_DIR / f"consumer_{session}.csv"

    consumer = Consumer(KAFKA_CONFIG)
    influx = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
    write_api = influx.write_api(write_options=SYNCHRONOUS)

    total_written = 0
    last_status = time.monotonic()

    try:
        consumer.subscribe(TOPICS)

        with csv_path.open("x", newline="", encoding="utf-8") as file:
            audit = csv.writer(file)
            audit.writerow([
                "device_id", "seq", "topic", "partition", "offset",
                "ts_device_ms", "ts_bridge_ms", "ts_kafka_append_ms",
                "ts_consumed_ms", "ts_written_ms", "e2e_ms",
                "json_bytes", "avro_bytes",
            ])

            file.flush()

            print("[Consumer] Pornit. Aștept mesaje din Kafka.", flush=True)
            print(f"[CSV] {csv_path}", flush=True)

            while True:
                messages = consumer.consume(
                    num_messages=BATCH_SIZE,
                    timeout=BATCH_WAIT_SECONDS,
                )
                if not messages:
                    continue

                consumed_at = now_ms()
                points = []
                rows = []
                events = []

                for message in messages:
                    if message.error():
                        raise KafkaException(message.error())

                    event = decode_avro(message.value())
                    events.append(event)
                    points.append(make_point(event))

                    timestamp_type, kafka_ts = message.timestamp()
                    append_at = (
                        kafka_ts
                        if timestamp_type == TIMESTAMP_LOG_APPEND_TIME
                        else ""
                    )

                    rows.append((
                        event["device_id"],
                        int(event["seq"]),
                        message.topic(),
                        message.partition(),
                        message.offset(),
                        int(event["ts_device"]),
                        event.get("ts_bridge", ""),
                        append_at,
                        consumed_at,
                        len(json.dumps(
                            event, separators=(",", ":")
                        ).encode("utf-8")),
                        len(message.value()),
                    ))

                write_batch(write_api, points)
                written_at = now_ms()

                for row in rows:
                    device_ts = row[5]
                    audit.writerow((
                        *row[:9],
                        written_at,
                        written_at - device_ts,
                        row[9],
                        row[10],
                    ))
                file.flush()

                closed, late = windows.process(
                    events,
                    lambda batch: write_batch(write_api, batch),
                )

                if closed:
                    print(
                        f"[Ferestre 1 min] Agregate salvate: {closed}",
                        flush=True,
                    )

                if late:
                    print(
                        f"[Watermark] Citiri sosite după închiderea ferestrei: {late}",
                        flush=True,
                    )

                try:
                    committed = consumer.commit(asynchronous=False)
                    for partition in committed:
                        if partition.error:
                            raise KafkaException(partition.error)

                except KafkaException as error:
                    print(
                        f"[Recovery] Commit failed: {error}",
                        flush=True,
                    )

                    consumer.close()
                    time.sleep(2)

                    consumer = Consumer(KAFKA_CONFIG)
                    consumer.subscribe(TOPICS)

                    print(
                        "[Recovery] Consumer reconnected.",
                        flush=True,
                    )

                total_written += len(points)

                if time.monotonic() - last_status >= 5:
                    print(
                        f"[InfluxDB] Ultimul lot: {len(points)} puncte | "
                        f"Total scrise în sesiune: {total_written}",
                        flush=True,
                    )
                    last_status = time.monotonic()

    except KeyboardInterrupt:
        print("\n[Consumer] Oprit.")
    finally:
        consumer.close()
        influx.close()
        windows.close()


if __name__ == "__main__":
    main()