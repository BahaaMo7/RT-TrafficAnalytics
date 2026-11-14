# Real-Time Traffic Analytics Platform

A complete end-to-end distributed data streaming pipeline that simulates urban vehicular traffic, ingests high-throughput events via Apache Kafka, and computes real-time windowed aggregations and anomaly alerts using PySpark Structured Streaming.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Stage1 ["Stage 1: Traffic Simulator"]
        SIM["Python Generator\n(main.py)"] -->|JSON Events| PROD["Kafka Producer\n(localhost:9092)"]
    end

    subgraph Stage2 ["Stage 2: Message Broker"]
        KAFKA["Apache Kafka (KRaft)\nTopic: traffic-events\nTopic: traffic-alerts"]
    end

    subgraph Stage3 ["Stage 3: Stream Analytics (PySpark)"]
        KAFKA -->|ReadStream| SPARK["Spark Structured Streaming\n(spark-streaming container)"]
        SPARK -->|Raw Archive| BRONZE[("Bronze Layer\ndata/bronze/")]
        SPARK -->|1-Min Aggregations| GOLD[("Gold Layer (Parquet)\ndata/gold/")]
        SPARK -->|Anomalies| ALERTS[("Alerts (JSON)\ndata/alerts/")]
        SPARK -->|Publish Alerts| KAFKA
    end

    subgraph Stage4 ["Stage 4: Monitoring & Downstream"]
        DASH["Unified Dashboard\n(dashboard.py)"] -->|Inspects| KAFKA
        DASH -->|Reads| BRONZE
        DASH -->|Reads| GOLD
        DASH -->|Reads| ALERTS
    end

    PROD --> KAFKA
```

---

## Pipeline Components

### 1. Traffic Simulator (`src/`)
- Generates realistic vehicle sensor telemetry across multiple road segments (`Road_A` through `Road_G`).
- Simulates four dynamic traffic patterns: **Normal**, **Increasing Traffic**, **Heavy Traffic**, and **Clearing**.
- Enforces strict schema validation (types, boundaries, UUIDs) and exports local CSV backups.
- Publishes serialized events to Kafka topic `traffic-events`.

### 2. Kafka Message Broker (`docker-compose.yml`)
- Runs **Apache Kafka** in KRaft mode (no ZooKeeper dependency).
- Configured with dual listeners:
  - `localhost:9092`: Accessible to host Python applications (Simulator, Dashboard).
  - `kafka-local:29092`: Accessible to Docker containers on the internal bridge network.
- Automated topic provisioning via `kafka-init` for `traffic-events` and `traffic-alerts`.

### 3. Stream Analytics Engine (`streaming/`)
Implements the Medallion Architecture using PySpark Structured Streaming:
- **Bronze Layer (`data/bronze/`)**: Preserves the exact raw string payload alongside Kafka metadata (partition, offset, ingest timestamp), partitioned by `ingest_date=YYYY-MM-DD`.
- **Silver Layer (In-Memory)**: Parses JSON with schema enforcement, converts ISO strings to event timestamps, and defensively filters corrupt/null records.
- **Gold Layer (`data/gold/`)**: Computes 1-minute tumbling window aggregations with a 2-minute watermark delay, computing vehicle counts, speed statistics (avg, min, max), unique vehicle estimates, and vehicle class breakdowns saved in **Parquet** format.
- **Anomaly Detection (`data/alerts/`)**: Evaluates real-time events and writes alerts to both local JSON storage and Kafka topic `traffic-alerts`:
  - **Congestion**: Average speed < 25 km/h with > 10 vehicles in a 1-minute window.
  - **High Speed**: Speed > 120 km/h (`WARNING`) and > 160 km/h (`CRITICAL`).
  - **Near Standstill**: Speed < 5 km/h for motorized vehicles (excludes bicycles).

---

## Project Structure

```text
traffic data simulation 1/
├── docker-compose.yml       # Kafka, topic init, and Spark streaming services
├── Dockerfile.spark         # PySpark container image with Kafka SQL connector
├── dashboard.py             # Unified CLI dashboard for inspecting all pipeline stages
├── main.py                  # Simulator entry point (produces to CSV & Kafka)
├── requirements.txt         # Host Python dependencies
├── data/                    # Generated data and outputs (git-ignored)
│   ├── traffic_events.csv   # Simulator CSV output
│   ├── bronze/              # Raw ingested JSON partitioned by date
│   ├── gold/                # Aggregated 1-minute traffic KPIs in Parquet
│   ├── alerts/              # Detected anomaly JSONs (congestion, high_speed, standstill)
│   └── checkpoints/         # Spark Structured Streaming state checkpoints
├── src/                     # Traffic generator and validator source code
│   ├── config.py            # Simulation parameters and scenarios
│   ├── generator.py         # Vehicle fleet and event generation logic
│   ├── validator.py         # Data quality and schema validation
│   ├── exporter.py          # Local CSV file exporter
│   └── producer.py          # Kafka event producer
├── streaming/               # Stream analytics engine (runs inside Spark container)
│   ├── schemas.py           # StructType schema and domain constants
│   ├── spark_config.py      # Thresholds, paths, and SparkSession factory
│   ├── bronze_stream.py     # Bronze layer raw ingest stream
│   ├── silver_gold_stream.py# Silver parsing and Gold windowed Parquet stream
│   ├── alert_stream.py      # Congestion, high-speed, and standstill alert streams
│   ├── stream_processor.py  # Orchestrator running all 8 streaming queries
│   └── view_gold.py         # In-container Parquet/JSON viewer script
└── tests/                   # Automated unit test suite
    ├── test_generator.py
    ├── test_validator.py
    ├── test_exporter.py
    └── test_streaming.py    # PySpark streaming logic unit tests
```

---

## Prerequisites

1. **Docker Desktop**: Installed and running.
2. **Python 3.10+**: Installed on your host machine.

---

## Quickstart Guide

### 1. Install Host Dependencies

```bash
pip install -r requirements.txt
```

*(Core dependencies: `pandas`, `pyarrow`, `kafka-python-ng`, `pytest`)*

### 2. Start Infrastructure & Streaming Engine

From the project root directory:

```bash
docker compose up -d
```

Verify that all containers are healthy:

```bash
docker compose ps
```

You should see:
- `kafka-local` (Up, healthy)
- `kafka-init` (Exited 0 - topics created)
- `spark-streaming` (Up - all 8 queries active)

### 3. Start the Traffic Simulator

In a terminal, start generating traffic events:

```bash
python main.py
```

Events will stream continuously to Kafka topic `traffic-events`. Press `Ctrl + C` at any time to stop.

### 4. Monitor the Pipeline Live

Open a second terminal to view live statistics across all 5 stages:

```bash
# View complete status across all stages
python dashboard.py

# Live watch mode (auto-refreshes every 3 seconds)
python dashboard.py --watch --interval 3

# Inspect a single stage
python dashboard.py --stage gold
python dashboard.py --stage alerts
```

### 5. Alternative: Inspect Inside Docker

You can also run Spark's internal output viewer directly within the container:

```bash
docker exec spark-streaming /opt/spark/bin/spark-submit streaming/view_gold.py
```

To consume raw Kafka alerts:

```bash
docker exec -it kafka-local /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic traffic-alerts --from-beginning
```

---

## Running Automated Tests

Run the full test suite using `pytest`:

```bash
pytest -v
```

All 20 simulator, validation, and exporter tests will run. PySpark streaming unit tests in `tests/test_streaming.py` run in batch mode using synthetic mock DataFrames.

---

## Stopping the System

To stop the containers:

```bash
docker compose down
```

> Output datasets in `data/` and Kafka volumes are preserved across restarts. To reset the pipeline from scratch, stop the containers and delete the contents of `data/`.

---

## Output Data Schemas

### Gold Layer (`data/gold/*.parquet`)
Aggregated over 1-minute tumbling windows on event time:

| Column | Type | Description |
|---|---|---|
| `road` | String | Monitored road segment (`Road_A` – `Road_G`) |
| `window_start` | Timestamp | Window start time |
| `window_end` | Timestamp | Window end time |
| `vehicle_count` | Long | Total observations in window |
| `avg_speed` | Double | Mean speed (km/h) |
| `min_speed` | Double | Minimum observed speed |
| `max_speed` | Double | Maximum observed speed |
| `unique_vehicles` | Long | Estimated distinct vehicles |
| `car_count` | Long | Passenger cars |
| `truck_count` | Long | Freight trucks |
| `bus_count` | Long | Transit buses |
| `motorcycle_count` | Long | Motorcycles |
| `bicycle_count` | Long | Bicycles |

### Anomaly Alerts (`data/alerts/` & Kafka `traffic-alerts`)
- **Congestion Alert**: Triggered when `avg_speed < 25.0 km/h` and `vehicle_count > 10`.
- **High Speed Alert**: Triggered when individual vehicle `speed > 120.0 km/h` (`WARNING`) or `> 160.0 km/h` (`CRITICAL`).
- **Near Standstill Alert**: Triggered when motorized vehicle `speed < 5.0 km/h`.
