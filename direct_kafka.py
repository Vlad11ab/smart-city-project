import os
TOPIC_PREFIX = os.getenv("TOPIC_PREFIX", "")


import asyncio
import json
import os
import random
import time

from confluent_kafka import Producer

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
SENSOR_COUNT = int(os.getenv("SENSOR_COUNT", "100"))
SEED = int(os.getenv("SEED", "1"))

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
    "failed": 0,
    "retries": 0,
}


def on_delivery(error, message):
    if error is None:
        stats["acknowledged"] += 1
    else:
        stats["failed"] += 1
        print(f"[Kafka] Delivery error: {error}", flush=True)


async def run_sensor(sensor_num, producer):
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

        encoded = json.dumps(payload).encode()

        stats["generated"] += 1

        while True:
            try:
                producer.produce(
                    topic=topic,
                    key=device_id,
                    value=encoded,
                    on_delivery=on_delivery,
                )

                stats["accepted"] += 1
                break

            except BufferError:
                stats["retries"] += 1
                await asyncio.sleep(0.05)

        await asyncio.sleep(interval)


async def poll_kafka(producer):
    while True:
        producer.poll(0)
        await asyncio.sleep(0.01)


async def report_stats():
    previous_ack = 0
    previous_time = time.monotonic()

    while True:
        await asyncio.sleep(5)

        current_time = time.monotonic()
        ack = stats["acknowledged"]

        rate = (ack - previous_ack) / (
            current_time - previous_time
        )

        pending = max(
            0,
            stats["accepted"] - ack - stats["failed"],
        )

        print(
            f"[Direct Kafka] "
            f"Generated={stats['generated']} | "
            f"Accepted={stats['accepted']} | "
            f"ACK={ack} | "
            f"Pending={pending} | "
            f"Failed={stats['failed']} | "
            f"Retries={stats['retries']} | "
            f"Rate={rate:.1f} msg/s",
            flush=True,
        )

        previous_ack = ack
        previous_time = current_time


async def main():
    if SENSOR_COUNT < 1:
        raise ValueError("SENSOR_COUNT must be positive")

    producer = Producer({
        "bootstrap.servers": KAFKA_BROKER,
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 30000,
    })

    producer.list_topics(timeout=10)

    print(
        f"[Direct Kafka] Broker={KAFKA_BROKER} | "
        f"Sensors={SENSOR_COUNT} | Seed={SEED}",
        flush=True,
    )

    try:
        await asyncio.gather(
            poll_kafka(producer),
            report_stats(),
            *(run_sensor(i, producer)
              for i in range(SENSOR_COUNT)),
        )

    finally:
        remaining = producer.flush(30)
        print(f"[Kafka] Remaining={remaining}", flush=True)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Direct Kafka publisher stopped.")

