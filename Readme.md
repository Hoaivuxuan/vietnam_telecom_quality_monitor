# Vietnam Telecom Quality Monitor

End-to-end data platform giám sát chất lượng mạng viễn thông di động (4G/5G), mô phỏng hệ thống thực tế của các nhà mạng Việt Nam. Xây dựng trên kiến trúc **Medallion Lakehouse** với pipeline streaming + batch đầy đủ.

> **Mục tiêu dự án:** Thể hiện năng lực Data Engineering full stack — ingestion, transformation, serving và cảnh báo — trên **môi trường Docker self-hosted** (phù hợp lab/portfolio; triển khai production cần hardening bảo mật, secret management và giám sát thêm).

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
         ▼ (≥1 anomaly CRITICAL theo rule SQL)
    Telegram Bot
         (alert, nếu đã cấu hình token)

Orchestration: Apache Airflow DAG (daily 02:00 UTC)
Deployment:    Docker Compose (mạng `telecom_monitor_net`)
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

DAG `medallion_pipeline` chạy bước PySpark với `SPARK_MASTER=local[*]` **bên trong container Airflow**. Các service `spark-master` / `spark-worker` trong Compose phục vụ chạy tay `spark-submit` (xem mục pipeline thủ công), không được DAG gọi mặc định.

### Serving layer
```
Gold layer → FastAPI (/kpi, /stations, /anomalies)
           → Superset (dashboard tự cấu hình trên Postgres `telecom_dw`)
           → Telegram: khi GET /anomalies/ phát hiện ít nhất một bản ghi severity CRITICAL
             (rule: high_latency, packet_loss, low_throughput trên gold.fact_kpi)
           → GET /kpi/degraded?threshold_pct=… — danh sách trạm theo pct_degraded (mặc định 10%),
             dùng cho báo cáo; không tự gửi Telegram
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

5% xác suất mỗi trạm vào trạng thái "degraded" tại bất kỳ thời điểm nào, tạo dữ liệu anomaly realistic cho dashboard và rule-based alert.

## API Endpoints

| Method | Endpoint | Mô tả |
|--------|----------|-------|
| GET | `/health` | System health check |
| GET | `/kpi/summary` | KPI theo date range, filter tỉnh/loại mạng |
| GET | `/kpi/station/{id}` | Lịch sử KPI một trạm |
| GET | `/kpi/degraded` | Trạm có `pct_degraded` cao (query param `threshold_pct`, mặc định 10%) |
| GET | `/stations/` | Danh sách tất cả trạm BTS |
| GET | `/anomalies/` | Quét anomaly trên Gold (giờ gần nhất), có CRITICAL thì enqueue gửi Telegram |
| POST | `/anomalies/test-alert` | Gửi tin test Telegram (chỉ dùng trong môi trường tin cậy) |

Swagger UI: `http://localhost:8000/docs`

## Cổng dịch vụ (host)

| Dịch vụ | Cổng host | Ghi chú |
|---------|-----------|---------|
| FastAPI | 8000 | API + `/docs` |
| Kafka UI | 8080 | Tùy chọn: `docker compose up -d kafka-ui` |
| Schema Registry | 8081 | |
| Airflow Web UI | 8082 | user/pass mặc định trong `docker-compose` |
| KSQLDB | 8088 | REST / CLI |
| Superset | **8089** | Map `8089→8088` trong compose riêng; **không** dùng 8088 cho Superset |
| MinIO API / Console | 9000 / 9001 | |
| PostgreSQL | 5432 | |
| pgAdmin | 5051 | |

## Quick Start

### Prerequisites
- Docker & Docker Compose v2+
- 8GB RAM (khuyến nghị), 4 CPU cores
- Linux host (hoặc VM tương đương)

### 1. Clone và cấu hình

```bash
git clone <repository-url> vietnam_telecom_quality_monitor
cd vietnam_telecom_quality_monitor
```

Tạo file **`.env`** ở thư mục gốc (Compose tự đọc để substitute biến). Tối thiểu cho cảnh báo Telegram khi chạy service `api`:

```bash
# .env — ví dụ
TELEGRAM_TOKEN=your_bot_token
TELEGRAM_CHAT_ID=your_chat_id
```

Có thể thêm biến `KAFKA_BROKER`, `SCHEMA_REGISTRY_URL`, … nếu chạy simulator/consumer **ngoài** Docker và trỏ về `localhost` (xem comment trong `.env` mẫu trong repo).

### 2. Khởi động stack

```bash
# Phase 1: Streaming + áp dụng ksql/init.sql tự động (ksql-init chạy một lần)
docker compose up -d zookeeper kafka schema-registry ksqldb-server ksql-init simulator

# Phase 2: Storage + consumer + Spark (tuỳ theo nhu cầu spark-submit tay)
docker compose up -d minio spark-master spark-worker postgres bronze-consumer
# spark-master/worker: dùng khi chạy spark-submit tay; DAG mặc định dùng PySpark local[*] trong Airflow

# Phase 3: API + Airflow + Superset (Superset dùng network external trùng compose gốc)
docker compose up -d api airflow-webserver airflow-scheduler
docker compose -f superset/docker-compose-superset.yml up -d
```

Nếu `ksql-init` đã chạy xong trước đó và bạn chỉnh `ksql/init.sql`, hãy chạy lại thủ công:

```bash
docker compose run --rm ksqldb-init
# hoặc
docker compose exec ksqldb-cli ksql http://ksqldb-server:8088 -f /etc/ksqldb/init.sql
```

### 3. Kiểm tra hệ thống

```bash
# Kafka / KSQL
docker compose exec ksqldb-cli ksql http://ksqldb-server:8088
# Trong KSQL CLI: SELECT * FROM bts_kpi_enriched EMIT CHANGES LIMIT 5;

# MinIO Console
# http://localhost:9001 — minioadmin / minioadmin (mặc định demo)

curl -s http://localhost:8000/health

# Superset — lưu ý cổng 8089 (8088 là KSQLDB)
# http://localhost:8089 — admin / admin (tạo bởi compose Superset)

# Airflow
# http://localhost:8082 — admin / admin (tạo bởi airflow-init)
```

### 4. Pipeline batch thủ công

```bash
# Bronze → Silver (PySpark trên worker — ví dụ ngày hôm qua, GNU date)
docker compose exec spark-worker spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4 \
  /app/bronze_to_silver.py "$(date -d yesterday +%F)"

# Silver → Gold (dbt trong container scheduler hoặc webserver)
docker compose exec airflow-scheduler bash -c \
  "cd /opt/dbt_project && dbt run --target prod --profiles-dir /opt/dbt_project && dbt test --target prod --profiles-dir /opt/dbt_project"
```

## Project Structure

```
vietnam_telecom_quality_monitor/
├── simulator/                 # BTS generator (Kafka + Schema Registry)
├── ksql/
│   └── init.sql               # STREAM / TABLE ksqlDB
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
│   └── init.sql               # Schema / user cho DW
├── note/
├── project_plan.md
├── phase1.md … phase4.md      # Tài liệu theo phase
├── docker-compose.yml
├── Readme.md
└── .env                       # Không commit secret; tạo local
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

**Tại sao Medallion thay vì load thẳng vào DB?**
Bronze layer giữ nguyên raw data không transform — cho phép reprocess khi schema thay đổi hoặc phát hiện bug trong transformation logic. Silver layer tách riêng cleaning logic khỏi business logic (dbt). Đây là pattern chuẩn trong production data platforms.

**Tại sao batch daily thay vì streaming toàn bộ?**
KPI aggregation theo giờ không cần latency sub-minute. Batch daily giảm phức tạp vận hành, dễ retry khi lỗi, và phù hợp với reporting use case. KSQLDB streaming phục vụ quan sát gần real-time trên luồng Kafka.

**Tại sao dbt thay vì viết SQL thuần?**
dbt tự động tạo lineage, chạy tests, và materialization rõ ràng (view/table), kèm documentation sinh ra từ model.

## Monitoring & Observability

- **Airflow UI** (`http://localhost:8082`): lịch sử DAG, log task
- **MinIO Console** (`http://localhost:9001`): bucket, object
- **Superset** (`http://localhost:8089`): dashboard KPI
- **Kafka UI** (`http://localhost:8080`): nếu đã bật service `kafka-ui`
- **FastAPI / uvicorn**: log container `api`
- **Telegram**: khi có anomaly **CRITICAL** sau lần gọi `GET /anomalies/` (hoặc khi DAG gọi endpoint này ở cuối pipeline)

## Performance Notes

Với 30 BTS stations × ~1 event/giây:
- Kafka throughput: ~30 msg/s (nhẹ; có thể scale lớn hơn nhiều)
- Bronze: batch 500 bản ghi / tối đa 30s → file NDJSON theo partition giờ
- Silver Parquet: nén tốt hơn NDJSON thô
- Gold: cỡ hàng trăm dòng/ngày (30 trạm × 24 giờ), truy vấn đơn giản thường rất nhanh trên Postgres

## License

Chưa có file `LICENSE` trong repo. Nếu công khai mã nguồn, hãy thêm file license (ví dụ MIT) và cập nhật mục này cho đúng điều khoản bạn chọn.
