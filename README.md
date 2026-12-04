<div align="center">

# Real-Time Traffic Analytics Platform

**End-to-end streaming data engineering platform converting live vehicle telemetry into a Medallion Data Lake, a Star-Schema Data Warehouse, Power BI dashboards, and sub-second chat alerts.**

*Digital Egypt Pioneers Initiative (DEPI) — Data Engineering Track*

[![Python](https://img.shields.io/badge/Python-3.10+-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9%20KRaft-231F20?style=flat-square&logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![PySpark](https://img.shields.io/badge/PySpark-3.4%20Streaming-E25A1C?style=flat-square&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![MinIO](https://img.shields.io/badge/MinIO-S3%20Medallion-C72E49?style=flat-square&logo=minio&logoColor=white)](https://min.io/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16%20Star%20DW-4169E1?style=flat-square&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-DuckDB%20Fallback-009688?style=flat-square&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Power BI](https://img.shields.io/badge/Power%20BI-DAX%20%26%20SQL-F2C811?style=flat-square&logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)
[![Docker](https://img.shields.io/badge/Docker-8%20Containers-2496ED?style=flat-square&logo=docker&logoColor=white)](https://www.docker.com/)
[![Tests](https://img.shields.io/badge/Tests-37%2F37%20Passing-16A34A?style=flat-square&logo=pytest&logoColor=white)](Real-Time%20Traffic%20Analytics/tests/)

[Architecture](#-architecture) • [Pipeline Stages](#-pipeline-stages) • [Quick Start](#-quick-start) • [Documentation](#-documentation-suite) • [Team](#-team)

</div>

---

## ✨ Key Highlights

- **Single-Command Local Cloud Stack:** 8 orchestrated Docker containers mirroring Microsoft Azure (`Event Hubs → Kafka KRaft`, `Stream Analytics → PySpark`, `ADLS Gen2 → MinIO`, `Synapse → PostgreSQL 16`, `Logic Apps → Alert Consumer`) with zero cloud billing blockers.
- **Two-Speed Streaming Analytics:** One Kafka stream fans out into **9 concurrent PySpark queries** — delivering stateless speeding/standstill alerts in **`0.50–0.96 s`** while sealing watermarked 1-minute Gold Parquet KPIs with 100% accuracy.
- **Lakehouse + Star Schema Serving:** Immutable 4-zone MinIO Data Lake (`Bronze / Silver / Gold / Alerts`) synced every 30 s via idempotent **SHA-256 + `ON CONFLICT`** ETL into a PostgreSQL 16 Star Schema (`4 dims · 2 facts · 5 views`), backed by FastAPI with automatic DuckDB failover.
- **Defense-in-Depth Security & QA:** Scoped read-only roles at every storage boundary (`bi_reader` IAM on MinIO, `SELECT`-only `bi_user` on PostgreSQL) and **37 passing host unit tests** (+6 containerized PySpark tests).

<details>
<summary><strong>🖼️ View Project Infographic</strong></summary>
<br />
<p align="center">
  <img src="Project_Infographic.png" alt="Real-Time Traffic Analytics Infographic" width="100%" />
</p>
</details>

---

## 🏗️ Architecture

```mermaid
flowchart LR
    subgraph S1 ["Stage 1 · Simulation"]
        SIM["Python Simulator<br/>main.py + DataValidator"]
    end

    subgraph S2 ["Stage 2 · Ingestion"]
        KAFKA["Apache Kafka 3.9 (KRaft)<br/>traffic-events · traffic-alerts"]
    end

    subgraph S3 ["Stage 3 · Stream Processing"]
        SPARK["PySpark 3.4 Streaming<br/>9 Concurrent Queries (30s)"]
    end

    subgraph S4 ["Stage 4 · Medallion Data Lake"]
        MINIO[("MinIO S3 (:9000)<br/>Bronze · Silver · Gold · Alerts")]
    end

    subgraph S45 ["Stage 4.5 · Data Warehouse & API"]
        ETL["warehouse-etl<br/>30s Idempotent Sync"]
        PG[("PostgreSQL 16 DW (:5432)<br/>Star Schema (dw)")]
        API["lake-api · FastAPI (:8000)<br/>DW Primary + DuckDB Fallback"]
        ETL -->|UPSERT| PG
        PG --> API
    end

    subgraph S56 ["Stages 5 & 6 · BI & Live Alerts"]
        PBI["Power BI Desktop<br/>Native SQL & REST CSV"]
        ALERTS["Alert Consumer<br/>Discord · Telegram · JSONL"]
    end

    SIM -->|Validated JSON| KAFKA
    KAFKA -->|ReadStream| SPARK
    SPARK -->|Anomaly Stream| KAFKA
    SPARK -->|s3a:// Parquet & NDJSON| MINIO
    MINIO -->|Gold & Alerts| ETL
    MINIO -.->|Fallback Cache| API
    PG -->|bi_user SQL| PBI
    API -->|CSV / JSON| PBI
    KAFKA -->|traffic-alerts| ALERTS
```

---

## ⚙️ Pipeline Stages

| Stage | Stack & Modules | What It Does | Verified Proof |
| :---: | :--- | :--- | :--- |
| **1** | **Python**, `DataValidator` (`src/`) | Simulates 150 vehicles across 7 corridors (`Road_A`–`Road_G`) and 4 cycling traffic regimes; validates batches of 5 (schema, UTC, enums, speed `0–200`, no booleans/dups) + CSV backup. | **16/16** unit tests passing |
| **2** | **Apache Kafka 3.9** (KRaft, `kafka-init`) | Zero-ZooKeeper broker with dual listeners (`:9092` host / `:29092` Docker) and 2 auto-provisioned topics decoupling ingestion, processing, and alerting. | Absorbs **3×** rush-hour bursts |
| **3** | **PySpark 3.4** (`streaming/`) | Single Kafka read driving **9 concurrent sinks**: Bronze NDJSON, Silver Parquet, Gold 1-min windowed KPIs (2-min watermark, HLL++ unique vehicles), and 3 dual-sink anomaly rules. | **0.50–0.96 s** hot alert lag |
| **4** | **MinIO S3**, **FastAPI**, **DuckDB** (`datalake/`) | 4-zone Medallion lake (`s3://traffic-lake`) with `bi_reader` read-only IAM; REST API (`/docs`) routes to PostgreSQL first with atomic-cache DuckDB fallback. | Zero-downtime failover |
| **4.5** | **PostgreSQL 16**, **Python ETL** (`warehouse/`) | Star Schema (`4 dims, 2 facts, 5 views`) synced every 30 s via `etl_watermarks`, SHA-256 `alert_hash`, and atomic `ON CONFLICT` upserts (`bi_user` read-only). | **100%** idempotent · ~60 MB RAM |
| **5** | **Power BI Desktop** ([`powerbi/`](Real-Time%20Traffic%20Analytics/powerbi/README.md)) | 2-page report: Page 2 Executive Overview (native PostgreSQL Star Schema, 5 DAX measures) & Page 1 Legacy REST CSV view (`Project_Depi.pbix` / `.pbip`). | **`53.2 km/h`** weighted vs. `62.1` |
| **6** | **Discord & Telegram** ([`alerts/`](Real-Time%20Traffic%20Analytics/alerts/README.md)) | Independent Kafka consumer pushing formatted alerts with **120 s cooldown** rate limiting and JSONL audit logging; secrets isolated in `.env`. | Live `170` & `2 km/h` proofs |

---

## 🚀 Quick Start

**Prerequisites:** Docker Desktop (running) and Python 3.10+.

### 1. Install Dependencies & Launch the 8-Container Stack

```bash
cd "Real-Time Traffic Analytics"
pip install -r requirements.txt
# Optional for Stage 6 chat alerts: copy .env.example to .env and add Discord/Telegram keys

docker compose up -d --build
```

Verify all 8 services (`kafka-local`, `minio-datalake`, `traffic-warehouse` healthy; `kafka-init`, `minio-init` exited `0`; `spark-streaming`, `warehouse-etl`, `datalake-api` up) with `docker compose ps -a`.

### 2. Run the Live Pipeline

```bash
# Terminal 1 — Start live traffic simulation
python main.py

# Terminal 2 — Start real-time Discord/Telegram alert consumer
python alerts/alert_consumer.py

# Terminal 3 — Unified CLI monitor (Kafka + MinIO + PostgreSQL)
python dashboard.py --watch --interval 3
```

> [!NOTE]
> **Watermark Timing:** Bronze JSON, Silver Parquet, and per-event alerts appear immediately/within 30 s. Gold 1-minute KPIs use a 2-minute event-time watermark in `append` mode, so allow ~3 minutes of `main.py` traffic for the first Gold windows to commit and sync to PostgreSQL.

### 3. Test, Inspect & Reset

```bash
# Run full automated test suite (37 host tests)
pytest -v

# Fire deterministic test anomalies into Kafka -> PySpark -> Discord & Power BI
python alerts/inject_test_events.py speed
python alerts/inject_test_events.py stand

# Stop stack (preserves data volumes)
docker compose down

# Full clean reset (always clear data/checkpoints alongside volumes)
docker compose down -v
```

- **Power BI:** Open [`Real-Time Traffic Analytics/powerbi/Project_Depi.pbix`](Real-Time%20Traffic%20Analytics/powerbi/Project_Depi.pbix) and click **Refresh**.
- **MinIO Console:** `http://localhost:9001` · **FastAPI Swagger UI:** `http://localhost:8000/docs`.

---

<details>
<summary><strong>🔌 Service Endpoints & Credentials</strong></summary>
<br />

| Service | Host Endpoint | Docker Internal | Credentials / Role |
| :--- | :--- | :--- | :--- |
| **Apache Kafka (KRaft)** | `localhost:9092` | `kafka-local:29092` | Topics: `traffic-events`, `traffic-alerts` |
| **MinIO S3 API & Console** | `:9000` / `:9001` | `minio-datalake:9000` | Admin: `minioadmin` / `minioadmin123` · RO: `bi_reader` / `bi_reader_pass` |
| **PostgreSQL 16 DW** | `localhost:5432` | `traffic-warehouse:5432` | DB: `traffic_dw` · RO: `bi_user` / `bi_user_pass` · Admin: `dw_admin` / `dw_admin_pass` |
| **FastAPI Serving Layer** | `http://localhost:8000` | `datalake-api:8000` | OpenAPI docs at `/docs` · Health check at `/health` |

</details>

<details>
<summary><strong>📂 Repository Structure</strong></summary>
<br />

```text
team-project/
├── README.md                                        # Project overview & quickstart
├── Project_Infographic.png / .pdf                   # Single-page visual architecture summary
├── Final_Presentation.pdf                           # 12-slide final defense presentation
├── Project_Proposal.pdf                             # DEPI Proposal & scope definition
├── Project_Planning_and_Management.pdf              # Schedule, WBS, roles & risk register
├── Literature_Review.pdf                            # Streaming & lakehouse survey
├── Requirements_Gathering.pdf                       # Functional (FR) & Non-Functional (NFR) specs
├── System_Analysis_and_Design.pdf                   # Architecture, ERD, Medallion & Star Schema
├── Testing_and_Final_Report.pdf                     # Test evidence, latency & live verification
├── User_Manual.pdf                                  # Deployment, operations & troubleshooting guide
└── Real-Time Traffic Analytics/                     # Full source code & Docker stack
    ├── docker-compose.yml                           # 8-service local cloud-parity stack
    ├── Dockerfile.{spark,warehouse-etl,lake-api}    # Custom service images
    ├── main.py · dashboard.py · consumer.py         # Simulator, CLI monitor & Kafka debug tool
    ├── src/                                         # Stage 1–2: Generator, validator, CSV & Kafka producer
    ├── streaming/                                   # Stage 3: PySpark Bronze/Silver/Gold & alert streams
    ├── datalake/                                    # Stage 4: MinIO client, DuckDB fallback & FastAPI
    ├── warehouse/                                   # Stage 4.5: PostgreSQL Star Schema DDL & 30s ETL
    ├── powerbi/                                     # Stage 5: Project_Depi.pbix / .pbip & setup guide
    ├── alerts/                                      # Stage 6: Discord/Telegram consumer & test injector
    └── tests/                                       # 37 automated host unit tests (+6 Spark tests)
```

</details>

---

## 📚 Documentation Suite

| Document | Focus |
| :--- | :--- |
| [Project Proposal](Project_Proposal.pdf) | Problem statement, objectives, scope boundaries, and technology stack |
| [Project Planning & Management](Project_Planning_and_Management.pdf) | WBS, milestones, team responsibilities, and risk mitigation |
| [Literature Review](Literature_Review.pdf) | Comparative analysis of streaming, lakehouse, and BI architectures |
| [Requirements Gathering](Requirements_Gathering.pdf) | Functional (`FR-01`–`FR-14`) and non-functional (`NFR-01`–`NFR-08`) specs |
| [System Analysis & Design](System_Analysis_and_Design.pdf) | End-to-end architecture, data contracts, Medallion zones, and Star Schema |
| [Testing & Final Report](Testing_and_Final_Report.pdf) | Automated test suite (`37/37`), live latency proofs, and security audit |
| [User Manual](User_Manual.pdf) | Step-by-step installation, operations, Power BI refresh, and reset runbook |
| [Final Presentation](Final_Presentation.pdf) & [Infographic](Project_Infographic.pdf) | Executive defense deck and visual system summary ([Consolidated 3-Doc Bundle](Real_Time_Traffic_Analytics_All_Three_Documents.pdf)) |

---

## 👥 Team

| Team Member | Stage & Responsibility |
| :--- | :--- |
| **Menna Muhammed** | Stage 1 — Traffic Data Simulation (`src/` generator, validator & CSV exporter) |
| **Habiba Ayman** | Stage 2 — Streaming Ingestion (`Apache Kafka 3.9` KRaft broker & topics) |
| **Bahaa Mohamed** | Stage 3 — Stream Processing & Real-Time Analytics (`PySpark 3.4` 9-query fan-out) |
| **Mahmoud Gamal** | Stages 4 & 4.5 — Medallion Data Lake (`MinIO`, `FastAPI`, `DuckDB`) & `PostgreSQL 16` Star Schema DW |
| **Eman Samaha** | Stage 5 — Business Intelligence & Visualization (`Power BI` Star Schema & DAX) |
| **Batoul Elnahas** | Stage 6 — Real-Time Alerts (`Discord` & `Telegram` consumer, cooldown & audit logging) |

---

> [!IMPORTANT]
> **Scope Transparency:** Telemetry is produced by a deterministic Python simulator rather than municipal roadside cameras; anomaly detection is rule-based (verified live), and ML congestion forecasting (`FR-14`) is scoped as future work.
