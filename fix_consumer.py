from pathlib import Path

p = Path("consumer.py")
s = p.read_text()

old = """                committed = consumer.commit(asynchronous=False)
                for partition in committed:
                    if partition.error:
                        raise KafkaException(partition.error)"""

new = """                try:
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
                    )"""

assert old in s, "Commit section not found"

s = s.replace(old, new, 1)
p.write_text(s)

print("Consumer recovery configured.")

