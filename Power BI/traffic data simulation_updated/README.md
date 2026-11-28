# Real-Time Traffic Analytics Platform

An end-to-end local distributed data engineering pipeline simulating urban traffic, streaming telemetry through Apache Kafka, computing live KPIs and anomaly alerts via PySpark Structured Streaming, and persisting structured Medallion layers into a MinIO Data Lake with a DuckDB/FastAPI access layer.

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
        SPARK -->|Publish Alerts| KAFKA
    end

    subgraph Stage4 ["Stage 4: Data Lake Storage (MinIO + DuckDB)"]
        MINIO[("MinIO S3 Data Lake\nBucket: traffic-lake\nBronze | Silver | Gold | Alerts\nAPI :9000 | UI :9001")]
        API["lake-api\nFastAPI + DuckDB\nREST Access :8000"]
        MINIO -->|S3 Parquet Scans| API
    end

    subgraph Downstream ["Stages 5 & 6 (Ready to Plug In)"]
        PBI["Stage 5: Power BI / BI Tool\n(Web Connector / S3)"]
        DASH["Unified Dashboard\n(dashboard.py)"]
        ALERTS_APP["Stage 6: Alert Consumers\n(Kafka + Webhook)"]
    end

    PROD --> KAFKA
    SPARK -->|"s3a://traffic-lake/*"| MINIO
    API -->|"HTTP JSON / CSV"| PBI
    MINIO --> DASH
    KAFKA --> DASH
    KAFKA --> ALERTS_APP
```

---

## Pipeline Components

### 1. Traffic Simulator (`src/`)
- Generates realistic vehicle sensor telemetry across seven road segments (`Road_A` – `Road_G`).
- Simulates four traffic scenarios: **Normal**, **Increasing Traffic**, **Heavy Traffic**, and **Clearing**.
- Validates schema boundaries, archives local CSV backups (`data/traffic_events.csv`), and produces JSON events to Kafka topic `traffic-events`.

### 2. Kafka Message Broker (`docker-compose.yml`)
- Runs **Apache Kafka** in KRaft mode with dual listeners (`localhost:9092` for host scripts, `kafka-local:29092` for internal Docker containers).
- `kafka-init` automatically provisions `traffic-events` and `traffic-alerts` on startup.

### 3. Stream Analytics Engine (`streaming/`)
Runs 9 concurrent PySpark Structured Streaming queries (with Hadoop `hadoop-aws:3.3.4` S3A integration):
- **Bronze Stream**: Writes raw JSON payloads with Kafka partition/offset metadata to `s3a://traffic-lake/bronze/ingest_date=YYYY-MM-DD/`.
- **Silver Stream**: Parses, validates, casts types, filters malformed records, and persists cleaned telemetry Parquet to `s3a://traffic-lake/silver/event_date=YYYY-MM-DD/`.
- **Gold Stream**: Aggregates 1-minute tumbling windows (2-minute watermark) per road into Snappy Parquet at `s3a://traffic-lake/gold/window_date=YYYY-MM-DD/`.
- **Anomaly Dual-Sink Streams (6 queries)**: Detects **Congestion**, **High Speed** (`WARNING`/`CRITICAL`), and **Near Standstill** (excluding bicycles), publishing simultaneously to `s3a://traffic-lake/alerts/{type}/` and Kafka topic `traffic-alerts`.

### 4. Local Data Lake & Access Layer (`minio`, `minio-init`, `datalake/`, `lake-api`)
- **`minio-datalake`**: S3-compatible object storage (ADLS Gen2 local equivalent) using `ghcr.io/coollabsio/minio:latest` with persistent `minio-data` volume and Web Console UI on port `9001`.
- **`minio-init`**: Provisioner container (`cgr.dev/chainguard/minio-client:latest-dev`) that creates the `traffic-lake` bucket and a least-privilege read-only IAM account (`bi_reader`) for BI consumers.
- **`lake-api` (`datalake/`)**: Lightweight FastAPI + DuckDB SQL microservice exposing zero-copy Parquet queries over HTTP (`http://localhost:8000`, Swagger UI at `/docs`) for Stage 5 (Power BI) and Stage 6 (Alerts).

---

## Project Structure

```text
traffic data simulation 1/
├── docker-compose.yml        # Kafka, MinIO, Provisioners, Spark Streaming, Lake API
├── Dockerfile.spark          # PySpark 3.4.0 image with Kafka + Hadoop S3A connectors
├── Dockerfile.lake-api       # Lightweight FastAPI + DuckDB SQL-over-S3 service
├── dashboard.py              # Unified CLI dashboard across Kafka, Simulator & MinIO
├── main.py                   # Simulator entry point
├── requirements.txt          # Host Python dependencies
├── data/                     # Host CSV output & Spark checkpoints (git-ignored)
├── src/                      # Simulator, validator, exporter, Kafka producer
├── streaming/                # PySpark Structured Streaming modules
│   ├── schemas.py
│   ├── spark_config.py
│   ├── bronze_stream.py
│   ├── silver_gold_stream.py
│   ├── alert_stream.py
│   ├── stream_processor.py
│   └── view_gold.py
├── datalake/                 # Data Lake governance client & DuckDB REST API
│   ├── lake_client.py
│   ├── query_engine.py
│   └── api.py
└── tests/                    # Automated unit test suite
    ├── test_generator.py
    ├── test_validator.py
    ├── test_exporter.py
    ├── test_streaming.py
    └── test_datalake.py
```

---

## Service Endpoints & Credentials

| Service | Host URL | Docker Internal URL | Credentials |
|---|---|---|---|
| **Kafka Broker** | `localhost:9092` | `kafka-local:29092` | — |
| **MinIO S3 API** | `http://localhost:9000` | `http://minio-datalake:9000` | Admin: `minioadmin` / `minioadmin123` |
| **MinIO Web Console** | `http://localhost:9001` | — | Admin: `minioadmin` / `minioadmin123` |
| **BI Read-Only User** | `http://localhost:9000` | `http://minio-datalake:9000` | `bi_reader` / `bi_reader_pass` |
| **Data Lake REST API** | `http://localhost:8000` | `http://datalake-api:8000` | Interactive docs: `/docs` |

---

## Quickstart Guide

### 1. Prerequisites
- **Docker Desktop** installed and running
- **Python 3.10+** installed on host

### 2. Install Host Dependencies

```bash
pip install -r requirements.txt
```

### 3. Start the Full 4-Stage Stack

From the project root directory:

```bash
docker compose up -d --build
```

Verify all 6 services started cleanly:

```bash
docker compose ps -a
```

Expected status: `kafka-local` (healthy), `kafka-init` (Exited 0), `minio-datalake` (healthy), `minio-init` (Exited 0), `spark-streaming` (Up), `datalake-api` (Up).

### 4. Start the Traffic Simulator

```bash
python main.py
```

> **Watermark Note:** Bronze JSON and Silver Parquet appear within ~30 seconds. Gold 1-minute windows use a 2-minute watermark in `append` mode, so let `main.py` run for ~3 minutes of simulated time before Gold Parquet rows commit to MinIO.

### 5. Monitor & Inspect Data Lake Outputs

```bash
# Unified CLI Dashboard (queries Kafka + MinIO directly)
python dashboard.py

# Live auto-refreshing monitor
python dashboard.py --watch --interval 3

# Inspect a single layer
python dashboard.py --stage datalake
python dashboard.py --stage gold
```

- **MinIO Web Console**: `http://localhost:9001` (`minioadmin` / `minioadmin123`) → browse bucket `traffic-lake`.
- **Data Lake REST API (Swagger UI)**: `http://localhost:8000/docs`.
- **Inspect via Spark inside container**:
  ```bash
  docker exec spark-streaming /opt/spark/bin/spark-submit streaming/view_gold.py
  ```

---

## Connecting Downstream Stages (Handoff Guide)

### Stage 5 — Power BI Desktop
1. Open Power BI Desktop → **Get Data → Web**.
2. Connect directly to any live CSV or JSON endpoint served by `lake-api`:
   - Gold 1-minute road windows: `http://localhost:8000/gold/windows?format=csv`
   - Per-road KPI summary: `http://localhost:8000/gold/summary?format=csv`
   - Anomaly alerts table: `http://localhost:8000/alerts?format=csv`
3. Alternatively, connect directly to MinIO S3 (`http://localhost:9000`, bucket `traffic-lake`) using the read-only credentials `bi_reader` / `bi_reader_pass`.

### Stage 6 — Alerts & Integration
- **Real-time push**: Subscribe a consumer to Kafka topic `traffic-alerts` on `localhost:9092` (host) or `kafka-local:29092` (Docker).
- **HTTP polling / audit**: Query `GET http://localhost:8000/alerts?severity=CRITICAL` or read JSON files under `s3://traffic-lake/alerts/`.

---

## Output Data Schemas

### Gold Layer (`s3a://traffic-lake/gold/window_date=YYYY-MM-DD/*.parquet`)

| Column | Type | Description |
|---|---|---|
| `road` | String | Road segment (`Road_A` – `Road_G`) |
| `window_start` / `window_end` | Timestamp | 1-minute tumbling window bounds |
| `vehicle_count` | Long | Total observations in window |
| `avg_speed` / `min_speed` / `max_speed` | Double | Speed KPIs (km/h) |
| `unique_vehicles` | Long | Estimated distinct vehicles |
| `car_count` / `truck_count` / `bus_count` / `motorcycle_count` / `bicycle_count` | Long | Breakdown by vehicle class |
| `window_date` | String | Hive partition date (`YYYY-MM-DD`) |

### Anomaly Alerts (`s3a://traffic-lake/alerts/{type}/` & Kafka `traffic-alerts`)
- **Congestion**: `avg_speed < 25.0 km/h` AND `vehicle_count > 10` (`severity: HIGH`).
- **High Speed**: `speed > 120.0 km/h` (`WARNING`) or `> 160.0 km/h` (`CRITICAL`).
- **Near Standstill**: Motorized vehicle `speed < 5.0 km/h` (`severity: WARNING`, excludes bicycles).

---

## Running Tests & Resetting

Run all automated tests:

```bash
pytest -v
```

Stop containers (volumes and Data Lake objects persist across restarts):

```bash
docker compose down
```

Full clean reset (wipes MinIO bucket, Kafka topics, and Spark checkpoints together — **always reset both MinIO and `data/checkpoints` together** so Spark's `_spark_metadata` batch IDs stay in sync):

```bash
docker compose down -v
# Then delete data/checkpoints before restarting
```
