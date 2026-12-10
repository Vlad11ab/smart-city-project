from pathlib import Path

p = Path("bridge.py")
s = p.read_text()

s = s.replace(
    "BATCH_SIZE = 200",
    '''BATCH_SIZE = 200
DELIVERY_MODE = os.getenv("DELIVERY_MODE", "at_least_once")

if DELIVERY_MODE not in ("at_most_once", "at_least_once"):
    raise ValueError("Unsupported delivery mode")
'''
)

old = '''    producer = Producer({
        "bootstrap.servers": "localhost:9092",
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 30000,
    })'''

new = '''    config = {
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
    print(f"[Delivery] {DELIVERY_MODE}", flush=True)'''

assert old in s
s = s.replace(old, new, 1)

old = "            confirmed_ids = []"

new = '''            if DELIVERY_MODE == "at_most_once":
                with db:
                    db.executemany(
                        "DELETE FROM outbox WHERE id = ?",
                        [(row[0],) for row in rows],
                    )

            confirmed_ids = []'''

assert old in s
s = s.replace(old, new, 1)

p.write_text(s)
print("Delivery configuration updated.")

