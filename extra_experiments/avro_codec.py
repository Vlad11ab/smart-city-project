import io
import json
from pathlib import Path
from fastavro import parse_schema, schemaless_writer, schemaless_reader

SCHEMA_PATH = Path(__file__).with_name("sensor.avsc")

with SCHEMA_PATH.open() as f:
    SCHEMA = parse_schema(json.load(f))


def encode_avro(event):
    buffer = io.BytesIO()
    schemaless_writer(buffer, SCHEMA, event)
    return buffer.getvalue()


def decode_avro(payload):
    buffer = io.BytesIO(payload)
    return schemaless_reader(buffer, SCHEMA)


if __name__ == "__main__":
    event = {
        "zone": "z1",
        "device_type": "traffic",
        "device_id": "traffic_z1_dev001",
        "seq": 1,
        "ts_device": 1796930000000,
        "value": 45.5,
        "padding": "x" * 50,
        "ts_bridge": 1796930000020
    }

    json_data = json.dumps(
        event, separators=(",", ":")
    ).encode("utf-8")

    avro_data = encode_avro(event)
    decoded = decode_avro(avro_data)

    assert decoded == event

    reduction = (
        1 - len(avro_data) / len(json_data)
    ) * 100

    print("JSON size:", len(json_data), "bytes")
    print("Avro size:", len(avro_data), "bytes")
    print(f"Size reduction: {reduction:.2f}%")
    print("Avro encoding and decoding OK")

