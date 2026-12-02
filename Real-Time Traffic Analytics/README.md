# Real-Time Traffic Analytics Platform

An end-to-end local distributed data engineering pipeline simulating urban traffic, streaming telemetry through Apache Kafka, computing live KPIs and anomaly alerts via PySpark Structured Streaming, persisting structured Medallion layers into a MinIO Data Lake with a DuckDB/FastAPI access layer, and powering both a Power BI dashboard and Discord/Telegram alert notifications.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Stage1 ["Stage 1: Traffic Simulator"]
        SIM["Python Generator\n(main.py)"] -->|JSON Events| PROD["Kafka Producer\n(localhost:9092)"]
    end

    subgraph Stage2 ["Stage 2: Message Broker"]
        KAFKA["Apache Kafka 3.9 (KRaft)\nTopic: traffic-events\nTopic: traffic-alerts"]
    end

    subgraph Stage3 ["Stage 3: Stream Analytics (PySpark)"]
        KAFKA -->|ReadStream| SPARK["Spark Structured Streaming\n(spark-streaming container)"]
        SPARK -->|Publish Alerts| KAFKA
    end

    subgraph Stage4 ["Stage 4: Data Lake Storage (MinIO)"]
        MINIO[("MinIO S3 Data Lake\nBucket: traffic-lake\nBronze | Silver | Gold | Alerts\nAPI :9000 | UI :9001")]
    end

    subgraph Stage45 ["Stage 4.5: Data Warehouse (PostgreSQL)"]
        ETL["warehouse-etl\nIncremental MinIO -> PG\n(30s Idempotent Sync)"]
        PG[("PostgreSQL 16 DW\nSchema: dw (Star Schema)\nFacts, Dims & Views (:5432)")]
        API["lake-api\nFastAPI Serving Layer\nREST Access :8000"]
        ETL -->|UPSERT| PG
        PG --> API
    end

    subgraph Stage5 ["Stage 5: Visualization"]
        PBI["Power BI Desktop\n(powerbi/Project_Depi.pbix)"]
        DASH["Unified CLI Dashboard\n(dashboard.py)"]
    end

    subgraph Stage6 ["Stage 6: Alerts & Integration"]
        ALERTS_APP["alerts/alert_consumer.py\nDiscord + Telegram + Audit Log"]
    end

    PROD --> KAFKA
    SPARK -->|"s3a://traffic-lake/*"| MINIO
    MINIO -->|"Gold Parquet & Alerts"| ETL
    PG -->|"Native PostgreSQL (DirectQuery)"| PBI
    API -->|"HTTP JSON / CSV"| PBI
    MINIO --> DASH
    PG --> DASH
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
- Runs **Apache Kafka 3.9.0** in KRaft mode with dual listeners (`localhost:9092` for host scripts, `kafka-local:29092` for internal Docker containers).
- `kafka-init` automatically provisions `traffic-events` and `traffic-alerts` on startup.

### 3. Stream Analytics Engine (`streaming/`)
Runs 9 concurrent PySpark Structured Streaming queries (with Hadoop `hadoop-aws:3.3.4` S3A integration):
- **Bronze Stream**: Writes raw JSON payloads with Kafka partition/offset metadata to `s3a://traffic-lake/bronze/ingest_date=YYYY-MM-DD/`.
- **Silver Stream**: Parses, validates, casts types, filters malformed records, and persists cleaned telemetry Parquet to `s3a://traffic-lake/silver/event_date=YYYY-MM-DD/`.
- **Gold Stream**: Aggregates 1-minute tumbling windows (2-minute watermark) per road into Snappy Parquet at `s3a://traffic-lake/gold/window_date=YYYY-MM-DD/`.
- **Anomaly Dual-Sink Streams (6 queries)**: Detects **Congestion**, **High Speed** (`WARNING`/`CRITICAL`), and **Near Standstill** (excluding bicycles), publishing simultaneously to `s3a://traffic-lake/alerts/{type}/` and Kafka topic `traffic-alerts`.

### 4. Local Data Lake & Access Layer (`minio`, `minio-init`, `datalake/`, `lake-api`)
- **`minio-datalake`**: S3-compatible object storage (ADLS Gen2 local equivalent) using `ghcr.io/coollabsio/minio:latest` with persistent `minio-data` volume and Web Console UI on port `9001`.
- **`minio-init`**: Provisioner container that creates the `traffic-lake` bucket and a least-privilege read-only IAM account (`bi_reader`) with the scoped `traffic-lake-readonly` policy.
- **`lake-api` (`datalake/`)**: FastAPI serving layer (`http://localhost:8000`, Swagger UI at `/docs`) querying PostgreSQL Data Warehouse views first when available and falling back seamlessly to MinIO + DuckDB.

### 4.5. Data Warehouse Serving Layer (`postgres-dw`, `warehouse-etl`, `warehouse/`)
- **`traffic-warehouse` (`postgres:16-alpine`)**: Relational Star Schema Data Warehouse (`traffic_dw`, schema `dw`) with dimension tables (`dim_road`, `dim_date`, `dim_time`, `dim_alert_type`), fact tables (`fact_traffic_windows`, `fact_alerts`), 5 Power BI views (`vw_gold_windows`, `vw_gold_summary`, `vw_alerts`, `vw_hourly_traffic_trends`, `vw_vehicle_mix`), `etl_watermarks`, and read-only `bi_user` grants.
- **`warehouse-etl`**: Idempotent incremental sync service promoting new MinIO Gold Parquet & Alert JSON objects into PostgreSQL every 30 seconds (`--once` supported for single-pass syncs).

### 5. Power BI Dashboard (`powerbi/`)
- Interactive Power BI report ([`powerbi/Project_Depi.pbix`](powerbi/Project_Depi.pbix) & [`powerbi/Project_Depi.pbip`](powerbi/Project_Depi.pbip)) supporting both **native PostgreSQL DirectQuery/Import** (`localhost:5432`) and `lake-api` HTTP CSV/JSON endpoints. See [`powerbi/README.md`](powerbi/README.md).

### 6. Real-Time Alerts & Integration (`alerts/`)
- Kafka consumer ([`alerts/alert_consumer.py`](alerts/alert_consumer.py)) subscribing to `traffic-alerts`, enforcing per-(type, road, severity) cooldown rate limiting, logging audit events to `data/alerts_log.jsonl`, and pushing formatted notifications to **Discord** and **Telegram**. See [`alerts/README.md`](alerts/README.md).

---

## Project Structure

```text
Real-Time Traffic Analytics/
├── .env.example              # Safe secret template for Stage 6 Discord/Telegram keys
├── .gitignore                # Ignores data/, .env, alerts_log.jsonl, __pycache__/
├── docker-compose.yml        # Kafka 3.9, MinIO, Spark Streaming, PostgreSQL DW, ETL, Lake API
├── Dockerfile.spark          # PySpark 3.4.0 image with Kafka + Hadoop S3A connectors
├── Dockerfile.warehouse-etl  # Lightweight MinIO -> PostgreSQL incremental ETL loader
├── Dockerfile.lake-api       # FastAPI serving layer (PostgreSQL DW + MinIO DuckDB fallback)
├── dashboard.py              # Unified CLI dashboard across Kafka, Simulator, MinIO & DW
├── main.py                   # Simulator entry point
├── requirements.txt          # Host Python dependencies
├── data/                     # Host CSV output, alert logs & Spark checkpoints (git-ignored)
├── src/                      # Stage 1–2: Simulator, validator, exporter, Kafka producer
├── streaming/                # Stage 3: PySpark Structured Streaming modules
│   ├── schemas.py
│   ├── spark_config.py
│   ├── bronze_stream.py
│   ├── silver_gold_stream.py
│   ├── alert_stream.py
│   ├── stream_processor.py
│   └── view_gold.py
├── datalake/                 # Stage 4: MinIO client, local cache query engine & FastAPI
│   ├── lake_client.py
│   ├── query_engine.py
│   └── api.py
├── warehouse/                # Stage 4.5: PostgreSQL Star Schema DDL, DW client & ETL
│   ├── init.sql
│   ├── db.py
│   └── etl_loader.py
├── powerbi/                  # Stage 5: Power BI dashboard (.pbix) & guide
│   ├── Project_Depi.pbix
│   └── README.md
├── alerts/                   # Stage 6: Real-time Discord/Telegram alert service & injector
│   ├── alert_consumer.py
│   ├── inject_test_events.py
│   └── README.md
└── tests/                    # Automated unit test suite
    ├── test_generator.py
    ├── test_validator.py
    ├── test_exporter.py
    ├── test_streaming.py
    ├── test_datalake.py
    ├── test_warehouse.py
    └── test_alerts.py
```

---

## Service Endpoints & Credentials

| Service | Host URL | Docker Internal URL | Credentials |
|---|---|---|---|
| **Kafka Broker** | `localhost:9092` | `kafka-local:29092` | — |
| **MinIO S3 API** | `http://localhost:9000` | `http://minio-datalake:9000` | Admin: `minioadmin` / `minioadmin123` |
| **MinIO Web Console** | `http://localhost:9001` | — | Admin: `minioadmin` / `minioadmin123` |
| **BI Read-Only User (MinIO)** | `http://localhost:9000` | `http://minio-datalake:9000` | `bi_reader` / `bi_reader_pass` |
| **PostgreSQL DW (Power BI)** | `localhost:5432` | `traffic-warehouse:5432` | DB: `traffic_dw` · BI Read-Only: `bi_user` / `bi_user_pass` · Admin: `dw_admin` / `dw_admin_pass` |
| **Data Lake & DW REST API** | `http://localhost:8000` | `http://datalake-api:8000` | Interactive docs: `/docs` |

---

## Quickstart Guide

### 1. Prerequisites
- **Docker Desktop** installed and running
- **Python 3.10+** installed on host

### 2. Install Host Dependencies & Configure Secrets (Optional for Stage 6)

```bash
pip install -r requirements.txt
# Optional (for Discord/Telegram alerts): copy .env.example to .env and fill in keys
```

### 3. Start the Infrastructure Stack

From the `Real-Time Traffic Analytics` directory:

```bash
docker compose up -d --build
```

Expected `docker compose ps -a` status: `kafka-local` (healthy), `kafka-init` (Exited 0), `minio-datalake` (healthy), `minio-init` (Exited 0), `spark-streaming` (Up), `traffic-warehouse` (healthy), `warehouse-etl` (Up), `datalake-api` (Up).

### 4. Run Simulator, Alert Consumer & Monitor

```bash
# Terminal 1: Generate live traffic events
python main.py

# Terminal 2: Real-time Discord/Telegram alert notifier
python alerts/alert_consumer.py

# Terminal 3: Unified CLI dashboard
python dashboard.py --watch --interval 3
```

> **Watermark Note:** Bronze JSON and Silver Parquet appear within ~30 seconds. Gold 1-minute windows use a 2-minute watermark in `append` mode, so let `python main.py` run for ~3 minutes before Gold Parquet rows commit to MinIO.

### 5. Open Power BI & Inspect Outputs
- **Power BI Desktop**: Open [`powerbi/Project_Depi.pbix`](powerbi/Project_Depi.pbix) (or [`powerbi/Project_Depi.pbip`](powerbi/Project_Depi.pbip)) and click **Refresh**.
- **MinIO Web Console**: `http://localhost:9001` (`minioadmin` / `minioadmin123`) → bucket `traffic-lake`.
- **Data Lake REST API (Swagger UI)**: `http://localhost:8000/docs`.
- **Inspect via Spark inside container**:
  ```bash
  docker exec spark-streaming /opt/spark/bin/spark-submit streaming/view_gold.py
  ```

---

## Running Tests & Resetting

Run all automated tests:

```bash
pytest -v
```

Test Stage 6 alert injector & offline alert test:

```bash
python alerts/alert_consumer.py --test
python alerts/inject_test_events.py speed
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
