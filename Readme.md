# Vietnam Telecom Quality Monitor

End-to-end data platform for monitoring mobile telecom network quality (4G/5G), modeled after real-world systems used by Vietnamese carriers. Built on a **Medallion Lakehouse** architecture with full streaming and batch pipelines.

> **Project goal:** Demonstrate full-stack Data Engineering capabilities — ingestion, transformation, serving, and alerting — in a **self-hosted Docker** environment (suitable for labs/portfolios; production deployments require additional security hardening, secret management, and monitoring).

---

## Architecture Overview

```
BTS Simulator (Python)
       │
       ▼ JSON events (~30 stations, 0.5–2s interval)
 Kafka + KSQLDB ──── Schema Registry
       │
       ▼ Kafka Consumer (batch 500 records / 30s)
  MinIO (S3-compatible)
  ├── Bronze/  raw NDJSON, partitioned by year/month/day/hour
  ├── Silver/  cleaned Parquet (PySpark), partitioned by date/hour
  └── Gold/    Star Schema (dbt → PostgreSQL)
                    │
         ┌──────────┴──────────┐
         ▼                     ▼
      FastAPI              Superset
   REST + Swagger         Dashboard
         │
         ▼ (≥1 CRITICAL anomaly per SQL rule)
    Telegram Bot
         (alert, if token is configured)

Orchestration: Apache Airflow DAG (daily 02:00 UTC)
Deployment:    Docker Compose (network `telecom_monitor_net`)
```

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Ingestion | Python, Apache Kafka 7.5, KSQLDB, Schema Registry |
| Storage | MinIO (S3-compatible), Parquet, NDJSON |
| Processing | Apache Spark 3.5 (PySpark) |
| Transformation | dbt Core |
| Serving DB | PostgreSQL 16 |
| API | FastAPI, SQLAlchemy async, asyncpg |
| Dashboard | Apache Superset 3.1 |
| Orchestration | Apache Airflow 2.8 |
| Alerting | Telegram Bot API |
| Deployment | Docker Compose |

## Data Pipeline

### Streaming layer (real-time)
```
BTS Simulator → Kafka topic [bts.kpi.raw]
                      ↓
              KSQLDB STREAM (filter + enrich)
                      ↓
              KSQLDB TABLE (1-min window aggregate)
```

### Batch layer (daily)
```
Bronze (raw NDJSON)
    → PySpark job: clean, validate, convert to Parquet  → Silver
    → dbt models: dim_station, dim_time, fact_kpi       → Gold (PostgreSQL)
    → dbt tests: not_null, unique, range checks
```

The `medallion_pipeline` DAG runs the PySpark step with `SPARK_MASTER=local[*]` **inside the Airflow container**. The `spark-master` / `spark-worker` services in Compose are for manual `spark-submit` runs (see the manual pipeline section); they are not invoked by the DAG by default.

### Serving layer
```
Gold layer → FastAPI (/kpi, /stations, /anomalies)
           → Superset (dashboard configured against Postgres `telecom_dw`)
           → Telegram: when GET /anomalies/ finds at least one CRITICAL record
             (rules: high_latency, packet_loss, low_throughput on gold.fact_kpi)
           → GET /kpi/degraded?threshold_pct=… — stations by pct_degraded (default 10%),
             for reporting; does not send Telegram automatically
```

## Medallion Architecture

```
┌─────────────────────────────────────────────────┐
│                   MinIO                         │
│                                                 │
│  Bronze/                                        │
│  └── year=YYYY/month=MM/day=DD/hour=HH/         │
│      └── <epoch_ms>.ndjson  (raw, NDJSON)      │
│                                                 │
│  Silver/                                        │
│  └── date_partition=YYYY-MM-DD/hour_partition=HH│
│      └── part-*.parquet  (clean, typed)        │
└─────────────────────────────────────────────────┘

PostgreSQL (Gold)
├── gold.dim_station   — 30 stations, SCD Type 1
├── gold.dim_time      — hourly grain, traffic_period
└── gold.fact_kpi      — hourly aggregates per station
    ├── avg/max/p95 latency
    ├── avg packet loss
    ├── avg throughput
    └── pct_normal / pct_degraded
```

## Star Schema (Gold Layer)

```
         dim_station          dim_time
         ┌──────────┐        ┌──────────────┐
         │station_id│        │time_hour     │
         │province  │        │date_day      │
         │network_type        │hour_of_day  │
         │region_name│        │traffic_period│
         └────┬─────┘        └──────┬───────┘
              │                     │
              └──────┬──────────────┘
                     ▼
               fact_kpi
          ┌─────────────────┐
          │station_id (FK)  │
          │time_hour (FK)   │
          │event_count      │
          │avg_latency_ms   │
          │p95_latency_ms   │
          │avg_packet_loss  │
          │avg_throughput   │
          │pct_degraded     │
          └─────────────────┘
```

## Simulated KPI Metrics

| Metric | Normal range | Degraded threshold | Distribution |
|--------|--------------|--------------------|-------------|
| Latency (ms) | 20–80 | > 150 | Log-normal |
| Packet loss (%) | 0–1.5 | > 3.0 | Exponential |
| Throughput 4G (Mbps) | 30–90 | < 20 | Normal |
| Throughput 5G (Mbps) | 100–300 | < 80 | Normal |
| Signal strength (dBm) | -90 to -50 | — | Uniform |

There is a 5% probability per station of entering a "degraded" state at any time, producing realistic anomaly data for the dashboard and rule-based alerts.

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/health` | System health check |
| GET | `/kpi/summary` | KPIs by date range, filter by province/network type |
| GET | `/kpi/station/{id}` | KPI history for one station |
| GET | `/kpi/degraded` | Stations with high `pct_degraded` (query param `threshold_pct`, default 10%) |
| GET | `/stations/` | List all BTS stations |
| GET | `/anomalies/` | Scan anomalies on Gold (latest hour); if CRITICAL exists, enqueue Telegram send |
| POST | `/anomalies/test-alert` | Send a test Telegram message (trusted environments only) |

Swagger UI: `http://localhost:8000/docs`

## Service ports (host)

| Service | Host port | Notes |
|---------|-----------|-------|
| FastAPI | 8000 | API + `/docs` |
| Kafka UI | 8080 | Optional: `docker compose up -d kafka-ui` |
| Schema Registry | 8081 | |
| Airflow Web UI | 8082 | Default user/password in `docker-compose` |
| KSQLDB | 8088 | REST / CLI |
| Superset | **8089** | Maps `8089→8088` in a separate compose file; do **not** use 8088 for Superset |
| MinIO API / Console | 9000 / 9001 | |
| PostgreSQL | 5432 | |
| pgAdmin | 5051 | |

## Quick Start

### Prerequisites
- Docker & Docker Compose v2+
- 8GB RAM (recommended), 4 CPU cores
- Linux host (or equivalent VM)

### 1. Clone and configure

```bash
git clone <repository-url> vietnam_telecom_quality_monitor
cd vietnam_telecom_quality_monitor
```

Create a **`.env`** file at the repository root (Compose substitutes variables from it). Minimum for Telegram alerts when running the `api` service:

```bash
# .env — example
TELEGRAM_TOKEN=your_bot_token
TELEGRAM_CHAT_ID=your_chat_id
```

You can add `KAFKA_BROKER`, `SCHEMA_REGISTRY_URL`, etc. if you run the simulator/consumer **outside** Docker and point them at `localhost` (see comments in the sample `.env` in the repo).

### 2. Start the stack

```bash
# Phase 1: Streaming + apply ksql/init.sql automatically (ksql-init runs once)
docker compose up -d zookeeper kafka schema-registry ksqldb-server ksql-init simulator

# Phase 2: Storage + consumer + Spark (for manual spark-submit as needed)
docker compose up -d minio spark-master spark-worker postgres bronze-consumer
# spark-master/worker: for manual spark-submit; the default DAG uses PySpark local[*] in Airflow

# Phase 3: API + Airflow + Superset (Superset uses an external network matching the main compose)
docker compose up -d api airflow-webserver airflow-scheduler
docker compose -f superset/docker-compose-superset.yml up -d
```

If `ksql-init` already completed and you changed `ksql/init.sql`, re-run manually:

```bash
docker compose run --rm ksqldb-init
# or
docker compose exec ksqldb-cli ksql http://ksqldb-server:8088 -f /etc/ksqldb/init.sql
```

### 3. Verify the system

```bash
# Kafka / KSQL
docker compose exec ksqldb-cli ksql http://ksqldb-server:8088
# In KSQL CLI: SELECT * FROM bts_kpi_enriched EMIT CHANGES LIMIT 5;

# MinIO Console
# http://localhost:9001 — minioadmin / minioadmin (default demo)

curl -s http://localhost:8000/health

# Superset — note port 8089 (8088 is KSQLDB)
# http://localhost:8089 — admin / admin (created by Superset compose)

# Airflow
# http://localhost:8082 — admin / admin (created by airflow-init)
```

### 4. Manual batch pipeline

```bash
# Bronze → Silver (PySpark on worker — example: yesterday, GNU date)
docker compose exec spark-worker spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4 \
  /app/bronze_to_silver.py "$(date -d yesterday +%F)"

# Silver → Gold (dbt in scheduler or webserver container)
docker compose exec airflow-scheduler bash -c \
  "cd /opt/dbt_project && dbt run --target prod --profiles-dir /opt/dbt_project && dbt test --target prod --profiles-dir /opt/dbt_project"
```

## Project Structure

```
vietnam_telecom_quality_monitor/
├── simulator/                 # BTS generator (Kafka + Schema Registry)
├── ksql/
│   └── init.sql               # KSQLDB STREAM / TABLE
├── bronze/                    # Consumer → MinIO Bronze
├── spark/
│   └── bronze_to_silver.py    # PySpark Bronze → Silver (+ staging PG)
├── dbt_project/               # staging + marts + tests
├── api/                       # FastAPI (routers, services, config)
├── airflow/
│   ├── Dockerfile
│   └── dags/medallion_pipeline.py
├── superset/
│   └── docker-compose-superset.yml
├── postgres/
│   └── init.sql               # Schema / user for DW
├── note/                      # project_plan, phase1–4 docs, workflow PNGs
├── docker-compose.yml
├── Readme.md
└── .env                       # Do not commit secrets; create locally
```

## Data Lineage

```
simulator (producer)
    └─[produce]─► kafka: bts.kpi.raw
                      └─[ksqldb stream]─► bts_kpi_enriched
                                              └─[bronze consumer]─► minio: bronze/
                                                                 └─[pyspark]─► minio: silver/
                                                                                   └─[dbt]─► pg: gold.*
                                                                                                 ├─[fastapi]─► /kpi/*, /stations, /anomalies
                                                                                                 ├─[superset]─► dashboard
                                                                                                 └─[telegram]─► optional alert
```

## Key Design Decisions

**Why Medallion instead of loading straight into the database?**
The Bronze layer keeps raw data untransformed — allowing reprocessing when schemas change or bugs are found in transformation logic. The Silver layer separates cleaning logic from business logic (dbt). This is a standard pattern in production data platforms.

**Why daily batch instead of end-to-end streaming?**
Hourly KPI aggregation does not require sub-minute latency. Daily batch reduces operational complexity, simplifies retries on failure, and fits reporting use cases. KSQLDB streaming supports near–real-time observation on the Kafka stream.

**Why dbt instead of raw SQL only?**
dbt automatically produces lineage, runs tests, and makes materializations explicit (view/table), with documentation generated from models.

## Monitoring & Observability

- **Airflow UI** (`http://localhost:8082`): DAG history, task logs
- **MinIO Console** (`http://localhost:9001`): buckets, objects
- **Superset** (`http://localhost:8089`): KPI dashboards
- **Kafka UI** (`http://localhost:8080`): if the `kafka-ui` service is enabled
- **FastAPI / uvicorn**: `api` container logs
- **Telegram**: when a **CRITICAL** anomaly exists after `GET /anomalies/` (or when the DAG calls this endpoint at the end of the pipeline)

## Performance Notes

With 30 BTS stations × ~1 event/second:
- Kafka throughput: ~30 msg/s (light; can scale much higher)
- Bronze: batches of 500 records / max 30s → hourly-partitioned NDJSON files
- Silver Parquet: better compression than raw NDJSON
- Gold: on the order of hundreds of rows/day (30 stations × 24 hours); simple queries are typically very fast on Postgres

## License

There is no `LICENSE` file in the repository yet. If you open-source the code, add a license file (for example MIT) and update this section to match the terms you choose.
