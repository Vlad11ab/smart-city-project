import os
TOPIC_PREFIX = os.getenv("TOPIC_PREFIX", "")


import asyncio
import json
import os
import random
import time
import threading

import paho.mqtt.client as mqtt


MQTT_BROKER = os.getenv("MQTT_BROKER", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
SENSOR_COUNT = int(os.getenv("SENSOR_COUNT", "100"))
SEED = int(os.getenv("SEED", "1"))

MAX_INFLIGHT = 200
MAX_QUEUED = 10000
RETRY_DELAY = 0.05

DOMAINS = ("traffic", "air", "weather")
ZONES = ("z1", "z2", "z3")

RATES = {
    "traffic": 1.0,
    "air": 0.2,
    "weather": 0.5,
}

VALUE_RANGES = {
    "traffic": (10.0, 90.0),
    "air": (15.0, 150.0),
    "weather": (-5.0, 35.0),
}

stats = {
    "generated": 0,
    "accepted": 0,
    "acknowledged": 0,
    "queue_retries": 0,
}

stats_lock = threading.Lock()


def increment(key):
    with stats_lock:
        stats[key] += 1


def on_connect(client, userdata, flags, reason_code, properties):
    print(
        f"[MQTT] Conectare: {reason_code}",
        flush=True,
    )


def on_disconnect(
    client, userdata, disconnect_flags, reason_code, properties
):
    print(
        f"[MQTT] Deconectare: {reason_code}",
        flush=True,
    )


def on_publish(client, userdata, mid, reason_code, properties):
    if not reason_code.is_failure:
        increment("acknowledged")


async def publish_with_retry(client, topic, payload):
    encoded = json.dumps(payload)

    while True:
        if not client.is_connected():
            await asyncio.sleep(0.2)
            continue

        result = client.publish(topic, encoded, qos=1)

        if result.rc == mqtt.MQTT_ERR_SUCCESS:
            increment("accepted")
            return

        if result.rc == mqtt.MQTT_ERR_QUEUE_SIZE:
            increment("queue_retries")
            await asyncio.sleep(RETRY_DELAY)
            continue

        if result.rc == mqtt.MQTT_ERR_NO_CONN:
            # Paho poate retine mesajele QoS 1
            # pentru retransmitere dupa reconectare.
            increment("accepted")
            return

        raise RuntimeError(
            f"Publicarea pe {topic} a esuat: {result.rc}"
        )


async def run_sensor(sensor_num, client):
    domain = DOMAINS[sensor_num % len(DOMAINS)]
    zone = ZONES[(sensor_num // len(DOMAINS)) % len(ZONES)]

    device_id = f"{domain}_{zone}_dev{sensor_num:03d}"
    topic = f"{TOPIC_PREFIX}{domain}.{zone}"
    interval = 1.0 / RATES[domain]
    rng = random.Random(SEED * 100_000 + sensor_num)

    await asyncio.sleep(rng.uniform(0, interval))

    seq = 0

    while True:
        seq += 1

        payload = {
            "zone": zone,
            "device_type": domain,
            "device_id": device_id,
            "seq": seq,
            "ts_device": time.time_ns() // 1_000_000,
            "value": round(rng.uniform(*VALUE_RANGES[domain]), 2),
            "padding": "X" * 50,
        }

        increment("generated")

        await publish_with_retry(client, topic, payload)

        await asyncio.sleep(interval)


async def report_stats():
    previous_ack = 0
    previous_time = time.monotonic()

    while True:
        await asyncio.sleep(5)

        current_time = time.monotonic()

        with stats_lock:
            snapshot = stats.copy()

        ack = snapshot["acknowledged"]
        elapsed = current_time - previous_time
        rate = (ack - previous_ack) / elapsed

        pending = max(0, snapshot["accepted"] - ack)

        print(
            f"[Publisher] "
            f"Generated={snapshot['generated']} | "
            f"Accepted={snapshot['accepted']} | "
            f"ACK={ack} | "
            f"Pending={pending} | "
            f"Retries={snapshot['queue_retries']} | "
            f"Rate={rate:.1f} msg/s",
            flush=True,
        )

        previous_ack = ack
        previous_time = current_time


async def main():
    if SENSOR_COUNT < 1:
        raise ValueError("SENSOR_COUNT trebuie sa fie cel putin 1.")

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)

    client.max_inflight_messages_set(MAX_INFLIGHT)
    client.max_queued_messages_set(MAX_QUEUED)
    client.reconnect_delay_set(min_delay=1, max_delay=10)

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_publish = on_publish

    client.connect_async(
        MQTT_BROKER,
        MQTT_PORT,
        keepalive=60,
    )

    client.loop_start()

    try:
        for _ in range(150):
            if client.is_connected():
                break

            await asyncio.sleep(0.2)
        else:
            raise ConnectionError(
                f"Conectarea la {MQTT_BROKER}:{MQTT_PORT} a expirat."
            )

        print(
            f"MQTT conectat la {MQTT_BROKER}:{MQTT_PORT} | "
            f"senzori={SENSOR_COUNT} | seed={SEED}",
            flush=True,
        )

        print(
            f"[Config] Max inflight={MAX_INFLIGHT} | "
            f"Max queued={MAX_QUEUED}",
            flush=True,
        )

        await asyncio.gather(
            report_stats(),
            *(run_sensor(i, client) for i in range(SENSOR_COUNT))
        )

    finally:
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Senzorii au fost opriti.")
