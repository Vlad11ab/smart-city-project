import asyncio
import json
import random
import time
import paho.mqtt.client as mqtt

MQTT_BROKER = "localhost"
MQTT_PORT = 1883

RATES = {
    "traffic": 1.0,
    "air": 0.2,
    "weather": 0.5
}
ZONES = ["z1", "z2", "z3"]

async def run_sensor(sensor_num: int, mqtt_client: mqtt.Client):
    domains = ["traffic", "air", "weather"]
    device_type = domains[sensor_num % 3]
    zone = ZONES[sensor_num % 3]
    device_id = f"{device_type}_{zone}_dev{sensor_num:02d}"
    topic = f"{device_type}.{zone}"
    sleep_interval = 1.0 / RATES[device_type]
    seq = 0
    
    while True:
        seq += 1
        if device_type == "traffic":
            value = round(random.uniform(10.0, 90.0), 2)
        elif device_type == "air":
            value = round(random.uniform(15.0, 150.0), 2)
        else:
            value = round(random.uniform(-5.0, 35.0), 2)
            
        payload = {
            "zone": zone,
            "device_type": device_type,
            "device_id": device_id,
            "seq": seq,
            "ts_device": int(time.time() * 1000),
            "value": value,
            "padding": "X" * 50
        }
        
        mqtt_client.publish(topic, json.dumps(payload), qos=1)
        print(f"[Trimis pe {topic}] Senzor: {device_id} | Seq: {seq} | Valoare: {value}")
        await asyncio.sleep(sleep_interval)

async def main():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    client.loop_start()
    print("Pornim 10 senzori simultan (Faza P0)... Apasa Ctrl+C pentru a opri.\n")
    
    tasks = [run_sensor(i, client) for i in range(1, 101)]
    await asyncio.gather(*tasks)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nSenzorii au fost opriti.")