from pathlib import Path

files = [
    "consumer.py",
    "bridge.py",
    "direct_kafka.py",
    "publishers.py",
    "monitor_metrics.py",
]

for name in files:
    path = Path(name)
    source = path.read_text()

    if "TOPIC_PREFIX =" in source:
        print(f"Already configured: {name}")
        continue

    if 'f"{domain}.{zone}"' not in source:
        raise RuntimeError(f"Topic pattern not found: {name}")

    source = source.replace(
        'f"{domain}.{zone}"',
        'f"{TOPIC_PREFIX}{domain}.{zone}"'
    )

    source = (
        'import os\n'
        'TOPIC_PREFIX = os.getenv("TOPIC_PREFIX", "")\n\n'
        + source
    )

    path.write_text(source)
    print(f"Updated: {name}")

path = Path("docker-compose.yaml")
source = path.read_text()

if "TOPIC_PREFIX:" not in source:
    source = source.replace(
        '      SEED: "${SEED:-1}"',
        '      SEED: "${SEED:-1}"\n'
        '      TOPIC_PREFIX: "${TOPIC_PREFIX:-}"'
    )
    path.write_text(source)

print("Configuration completed.")

