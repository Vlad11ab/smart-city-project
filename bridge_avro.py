import os
TOPIC_PREFIX = os.getenv("TOPIC_PREFIX", "avro.")

import json
from extra_experiments.avro_codec import encode_avro
import csv
import sqlite3
import threading
import time
from pathlib import Path

import paho.mqtt.client as mqtt
from confluent_kafka import Producer


DB_PATH = Path(__file__).with_name("bridge_avro_queue.sqlite3")
BATCH_SIZE = 200
DELIVERY_MODE = os.getenv("DELIVERY_MODE", "at_least_once")

if DELIVERY_MODE not in ("at_most_once", "at_least_once"):
    raise ValueError("Unsupported delivery mode")


TOPICS = [
    (f"{TOPIC_PREFIX}{domain}.{zone}", 1)
    for domain in ("traffic", "air", "weather")
    for zone in ("z1", "z2", "z3")
]


def open_database():
    db = sqlite3.connect(DB_PATH, timeout=30)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute(
        """
        CREATE TABLE IF NOT EXISTS outbox (
            id INTEGER PRIMARY KEY,
            topic TEXT NOT NULL,
            device_id TEXT NOT NULL,
            payload BLOB NOT NULL
        )
        """
    )
    db.commit()
    return db


def forward_to_kafka(stop_event):
    db = open_database()
    config = {
        "bootstrap.servers": "localhost:9092",
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 30000,
    }

    if DELIVERY_MODE == "at_most_once":
        config.update({
            "acks": "0",
            "enable.idempotence": False,
            "retries": 0,
            "message.timeout.ms": 1000,
        })

    producer = Producer(config)
    print(f"[Delivery] {DELIVERY_MODE}", flush=True)

    try:
        while not stop_event.is_set():
            rows = db.execute(
                "SELECT id, topic, device_id, payload "
                "FROM outbox ORDER BY id LIMIT ?",
                (BATCH_SIZE,),
            ).fetchall()

            if not rows:
                stop_event.wait(0.1)
                continue

            if DELIVERY_MODE == "at_most_once":
                with db:
                    db.executemany(
                        "DELETE FROM outbox WHERE id = ?",
                        [(row[0],) for row in rows],
                    )

            confirmed_ids = []

            def delivery_callback(row_id):
                def on_delivery(error, message):
                    if error is None:
                        confirmed_ids.append((row_id,))
                    else:
                        print(f"[Kafka] Mesaj păstrat pentru reîncercare: {error}",
                              flush=True)
                return on_delivery

            for row_id, topic, device_id, payload in rows:
                producer.produce(
                    topic=topic,
                    key=device_id,
                    value=payload,
                    on_delivery=delivery_callback(row_id),
                )

            # Callback-urile rulează aici. Thread-ul MQTT poate primi în continuare.
            while producer.flush(0.5) > 0 and not stop_event.is_set():
                pass

            if confirmed_ids and DELIVERY_MODE != "at_most_once":
                with db:
                    db.executemany(
                        "DELETE FROM outbox WHERE id = ?", confirmed_ids
                    )

            if len(confirmed_ids) < len(rows):
                stop_event.wait(1)

    finally:
        db.close()


def main():
    db = open_database()
    stop_event = threading.Event()

    audit_path = os.getenv("FAULT_AUDIT")
    audit_file = None
    audit_writer = None

    if audit_path:
        audit_file = open(
            audit_path, "w", newline=""
        )
        audit_writer = csv.writer(audit_file)
        audit_writer.writerow([
            "device_id", "seq", "ts_device",
            "ts_bridge"
        ])
        audit_file.flush()


    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"smart-city-bridge{TOPIC_PREFIX}",
        clean_session=False,
        manual_ack=True,
    )

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            print(f"[MQTT] Conectare respinsa: {reason_code}", flush=True)
            return
        client.subscribe(TOPICS)
        print("[MQTT] Conectat la Mosquitto.", flush=True)

    def on_subscribe(client, userdata, mid, reason_codes, properties):
        if any(code.is_failure for code in reason_codes):
            raise RuntimeError(f"Abonare MQTT respinsa: {reason_codes}")
        print("[MQTT] Abonat la cele 9 topicuri.", flush=True)

    def on_message(client, userdata, message):
        event = json.loads(message.payload)
        event["ts_bridge"] = time.time_ns() // 1_000_000
        payload = encode_avro(event)

        with db:
            db.execute(
                "INSERT INTO outbox(topic, device_id, payload) VALUES (?, ?, ?)",
                (message.topic, event["device_id"], payload),
            )

        if audit_writer is not None:
            audit_writer.writerow([
                event["device_id"],
                event["seq"],
                event["ts_device"],
                event["ts_bridge"],
            ])
            audit_file.flush()

        if message.qos > 0:
            client.ack(message.mid, message.qos)

    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_message = on_message

    worker = threading.Thread(target=forward_to_kafka, args=(stop_event,))
    client.connect("localhost", 1883, keepalive=60)
    worker.start()
    next_status = time.monotonic() + 5

    try:
        while worker.is_alive():
            rc = client.loop(timeout=0.2)
            if rc != mqtt.MQTT_ERR_SUCCESS:
                raise ConnectionError(f"Conexiunea cu Mosquitto s-a intrerupt: {rc}")

            if time.monotonic() >= next_status:
                pending = db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]
                print(f"[Bridge] Mesaje in coada locala: {pending}", flush=True)
                next_status = time.monotonic() + 5

        raise RuntimeError("Workerul Kafka s-a oprit. Verifica eroarea din terminal.")

    except KeyboardInterrupt:
        print("\n[Bridge] Oprire. Mesajele neconfirmate raman pe disc.")
    finally:
        stop_event.set()
        worker.join()
        client.disconnect()

        if audit_file is not None:
            audit_file.close()
        db.close()


if __name__ == "__main__":
    main()