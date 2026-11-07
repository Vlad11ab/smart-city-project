import json
import time
import paho.mqtt.client as mqtt
from confluent_kafka import Producer

MQTT_BROKER = "localhost"
MQTT_PORT = 1883
KAFKA_BROKER = "localhost:9092"

kafka_producer = Producer({'bootstrap.servers': KAFKA_BROKER})

def on_connect(client, userdata, flags, reason_code, properties):
    print("[Bridge] Conectat la Mosquitto! Ascult toate topicurile...")
    client.subscribe("#", qos=1)

def on_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode('utf-8'))
        payload["ts_bridge"] = int(time.time() * 1000)
        
        kafka_producer.produce(
            topic=msg.topic,
            key=payload["device_id"].encode('utf-8'),
            value=json.dumps(payload).encode('utf-8')
        )
        kafka_producer.poll(0)
        print(f"[Bridge] Mutat in Kafka -> Senzor: {payload['device_id']} | Seq: {payload['seq']}")
    except Exception as e:
        print(f"[Eroare Bridge] {e}")

def main():
    mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    mqtt_client.on_connect = on_connect
    mqtt_client.on_message = on_message
    
    mqtt_client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    print("Pornim Bridge-ul... Apasa Ctrl+C pentru a opri.\n")
    
    try:
        mqtt_client.loop_forever()
    except KeyboardInterrupt:
        kafka_producer.flush()

if __name__ == "__main__":
    main()