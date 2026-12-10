# Smart City Streaming Platform

## Data Communications — 2026–2027

**Project 7:** Smart-city streaming platform: MQTT → Kafka, delivery semantics and fault tolerance

**Group:** 441G

**Team members:**
- Breazu Vladut-Alin
- Vitan Monica-Maria-Gabriela
- Peia Leonard-Andrei

## 1. Project Overview

This project implements a smart city monitoring platform that simulates IoT sensors and processes their data in real time.

The system collects traffic, air quality and weather measurements from three geographical zones. It uses MQTT, Apache Kafka, InfluxDB and Grafana to provide data collection, streaming, storage, aggregation and visualization.

The project also evaluates system scalability, end-to-end latency, throughput and fault tolerance.

## 2. System Architecture

The platform supports two data transmission paths:

**MQTT to Kafka:**

```text
IoT Sensors
    |
    v
Mosquitto MQTT Broker
    |
    v
MQTT-Kafka Bridge
    |
    v
Apache Kafka
    |
    v
Python Consumer
    |
    v
InfluxDB
    |
    v
Grafana Dashboard
```

**Direct Kafka:**

```text
IoT Sensors
    |
    v
Apache Kafka
    |
    v
Python Consumer
    |
    v
InfluxDB
    |
    v
Grafana Dashboard
```

The MQTT-Kafka bridge uses a persistent SQLite queue to buffer messages during temporary Kafka outages.

## 3. Technologies

- Python
- Docker and Docker Compose
- Eclipse Mosquitto
- Apache Kafka
- InfluxDB
- Grafana
- SQLite
- Matplotlib
- Linux Traffic Control (netem)

## 4. Sensor Configuration

| Sensor type | Frequency | Simulated values |
|---|---:|---|
| Traffic | 1 Hz | 10–90 km/h |
| Air quality | 0.2 Hz | AQI 15–150 |
| Weather | 0.5 Hz | -5–35 °C |

The sensors are distributed across three zones: z1, z2 and z3.

The experimental configurations use 100, 300 and 1000 simulated sensors.

Each message includes a device identifier, device type, zone, sequence number, timestamp and measurement value.

## 5. Kafka Configuration

The system uses nine Kafka topics:

- traffic.z1, traffic.z2, traffic.z3
- air.z1, air.z2, air.z3
- weather.z1, weather.z2, weather.z3

Each topic has six partitions, resulting in 54 partitions.

The implemented Kafka producers use acknowledgements from all required replicas and producer idempotence. The MQTT publisher uses QoS 1.

The consumer commits Kafka offsets after processing the corresponding batch.

## 6. Project Structure

```text
smart-city-project/
├── bridge.py
├── consumer.py
├── publishers.py
├── direct_kafka.py
├── minute_windows.py
├── monitor_metrics.py
├── run_experiments.py
├── run_matrix.py
├── analyze_results.py
├── plot_results.py
├── docker-compose.yaml
├── dockerfile
├── requirements.txt
├── mosquitto_config/
├── docs/
├── results/
└── README.md
```

## 7. Installation

### Requirements

- Docker Desktop or Docker Engine
- Docker Compose
- Python 3
- Git

Clone the repository:

```bash
git clone https://github.com/Vlad11ab/smart-city-project.git
cd smart-city-project
```

Create a Python virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Start the infrastructure:

```bash
docker compose up -d mosquitto kafka influxdb grafana
```

Build the sensor publisher:

```bash
docker compose build publishers
```

## 8. Running the Platform

Start the following Python components in separate terminals from the project directory.

MQTT-Kafka bridge:

```bash
.venv/bin/python -u bridge.py
```

Kafka consumer:

```bash
.venv/bin/python -u consumer.py
```

Performance monitoring:

```bash
.venv/bin/python -u monitor_metrics.py
```

Start the MQTT sensor publisher:

```bash
PUBLISH_MODE=mqtt SENSOR_COUNT=100 SEED=1 docker compose up -d --no-deps --force-recreate publishers
```

Alternatively, start the Direct Kafka publisher:

```bash
PUBLISH_MODE=kafka SENSOR_COUNT=100 SEED=1 docker compose up -d --no-deps --force-recreate publishers
```

Stop the sensor publisher:

```bash
docker compose stop publishers
```

Only one publisher mode should be active during an experiment.

## 9. Service Endpoints

| Service | Address |
|---|---|
| MQTT | localhost:1883 |
| Kafka | localhost:9092 |
| InfluxDB | http://localhost:8086 |
| Grafana | http://localhost:3000 |

The Grafana data source must be configured using the InfluxDB organization, bucket and authentication settings defined by the project configuration.

## 10. Data Processing

The Kafka consumer stores raw sensor measurements in InfluxDB.

The platform also implements one-minute event-time aggregation using SQLite for persistent window state.

A 60-second allowed-lateness interval is used to handle delayed events.

The aggregated measurements include the mean sensor value and the number of samples in each window.

## 11. Experimental Methodology

The main experimental matrix consists of:

- Three sensor counts: 100, 300 and 1000.
- Two transmission paths: MQTT to Kafka and Direct Kafka.
- Five repetitions for each configuration.
- Twenty seconds of warm-up.
- 120 seconds of measurement per run.
- Network emulation with 20 ms delay and 1% packet loss.

The main matrix contains 30 experimental runs.

The automation checks the SQLite bridge queue and Kafka consumer lag between runs.

Start the experimental matrix:

```bash
.venv/bin/python -u run_matrix.py
```

The bridge, consumer and monitoring processes must remain active during the experiments.

## 12. Performance Metrics

The platform collects the following metrics:

- Consumer throughput in messages per second.
- Mean end-to-end latency.
- P50, P95 and P99 latency.
- Minimum and maximum latency.
- Kafka consumer lag.
- Duplicate records within individual experimental runs.
- Percentage of messages delivered within two seconds.
- Mean latency for individual pipeline segments.
- 95% confidence intervals across repeated experiments.

Generate statistical results:

```bash
.venv/bin/python analyze_results.py
```

Generate comparative plots:

```bash
.venv/bin/python plot_results.py
```

Experimental outputs are stored in the `results/experiments/` directory.

## 13. Fault Tolerance

The MQTT-Kafka bridge uses a persistent SQLite outbox to store incoming messages before forwarding them to Kafka.

Messages are removed from the outbox after successful Kafka delivery confirmation.

This mechanism allows the bridge to buffer messages during temporary Kafka unavailability and forward them after recovery.

Kafka producer idempotence and MQTT QoS 1 improve delivery reliability but do not guarantee exactly-once processing across the complete pipeline.

## 14. Grafana Dashboard

The monitoring dashboard provides visualizations for:

- Average traffic speed by zone.
- Simulated air quality by zone.
- Average temperature by zone.
- Traffic averages over different time intervals.
- Individual traffic sensor measurements.
- Kafka consumer lag.
- End-to-end latency.
- Consumer throughput.

## 15. Limitations

The platform uses simulated sensor data and a single Kafka broker.

The current implementation does not guarantee end-to-end exactly-once delivery.

Exact message loss requires additional source-side tracking.

Experimental conclusions are limited to the tested configurations and available measurements.

## 16. Repository

https://github.com/Vlad11ab/smart-city-project

Developed as part of the Data Communications course, academic year 2026–2027.

##Experimental Evaluation

The experimental evaluation includes four main categories:

- MQTT versus Direct Kafka: 30 experiments.
- Kafka partition scaling (3, 6 and 12 partitions): 10 additional experiments.
- Fault tolerance: 10 experiments.
- JSON versus Avro serialization: 5 planned experiments.

Each configuration is evaluated using five repetitions.

### Experimental Scripts

| Script | Purpose |
|---|---|
| `run_matrix.py` | Core experimental matrix |
| `run_partitions.py` | Partition scaling experiments |
| `run_fault.py` | Kafka interruption experiments |
| `run_avro.py` | Avro serialization experiments |
| `analyze_results.py` | Core statistical analysis |
| `analyze_partitions.py` | Partition statistical analysis |
| `analyze_fault.py` | Fault tolerance analysis |
| `analyze_avro.py` | JSON and Avro comparison |
| `plot_results.py` | Core performance graphs |
| `plot_partitions.py` | Partition performance graphs |

### Fault Tolerance Results

The fault tolerance experiments use 300 simulated sensors and a 10-second Kafka interruption implemented using Docker pause and unpause.

| Metric | At-most-once | At-least-once |
|---|---:|---:|
| Input messages | 102415 | 102440 |
| Missing messages | 1707 | 0 |
| Duplicate messages | 66 | 242 |
| Mean missing percentage | 1.6663% | 0% |

At-least-once delivery showed better message preservation under the tested conditions, with the trade-off of possible duplicate messages.

### Partition Scaling Results

Six partitions per topic provided the lowest observed mean, P95 and P99 latency at 1000 sensors. Increasing the number of partitions to twelve did not improve throughput at the tested load.

### Avro Serialization

The Avro implementation uses a predefined schema and binary serialization between the MQTT bridge and Kafka consumer. MQTT publishers continue to use JSON.

The comparison measures payload size, throughput and end-to-end latency.

### Limitations

- Exactly-once transactional delivery was not implemented.
- Kafka operates with a single broker and replication factor 1.
- Fault experiments simulate temporary broker unavailability rather than permanent broker failure.
- Message preservation is evaluated relative to messages received by the MQTT bridge.
- Avro payload measurements exclude network protocol overhead.
- The Avro experiments do not run the separate metrics monitor used in the original JSON experiments.
- Results are specific to the tested hardware, workload and configuration.

### Experimental Data

Experimental summaries, measurement files and graphs are provided in `docs/experimental_results/`.