import json
import time
from confluent_kafka import Consumer
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

KAFKA_CONFIG = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'smartcity-consumer-group-1',
    'auto.offset.reset': 'latest'
}

INFLUX_URL = "http://localhost:8086"
INFLUX_TOKEN = "VladLeoMonica"
INFLUX_ORG = "smartcity"
INFLUX_BUCKET = "sensors_data"

TOPICS = [
    f"{domain}.{zone}"
    for domain in ["traffic", "air", "weather"]
    for zone in ["z1", "z2", "z3"]
]

def main():
    influx_client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
    write_api = influx_client.write_api(write_options=SYNCHRONOUS)
    
    consumer = Consumer(KAFKA_CONFIG)
    consumer.subscribe(TOPICS)
    print("Pornim Consumer-ul... Asteptam mesaje...\n")
    
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None: continue
            if msg.error(): continue
                
            data = json.loads(msg.value().decode('utf-8'))
            
            raw_point = (
                Point("sensor_raw")
                .tag("zone", data["zone"])
                .tag("device_type", data["device_type"])
                .tag("device_id", data["device_id"])
                .field("value", float(data["value"]))
                .field("seq", int(data["seq"]))
                .time(data["ts_device"], WritePrecision.MS)
            )
            
            write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=raw_point)
            
            ts_written = int(time.time() * 1000)
            e2e_latency_ms = ts_written - data["ts_device"]
            
            print(f"[InfluxDB] Salvat {data['device_id']} | Val: {data['value']} | Latenta E2E: {e2e_latency_ms} ms")
            
    except KeyboardInterrupt:
        print("\nOprim Consumer-ul...")
    finally:
        consumer.close()
        influx_client.close()

if __name__ == "__main__":
    main()