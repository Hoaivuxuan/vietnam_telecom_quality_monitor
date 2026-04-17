Bắt đầu với kiến trúc Phase 2 trước khi đi vào code.
![](workflow2.png)


Dưới đây là toàn bộ code Phase 2:

---

## Cấu trúc thư mục bổ sung

```
telecom-quality-monitor/
├── ...phase1...
├── bronze/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── consumer.py          # Kafka → MinIO Bronze
├── spark/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── bronze_to_silver.py  # PySpark transformation
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── models/
│   │   ├── staging/
│   │   │   └── stg_kpi.sql
│   │   ├── marts/
│   │   │   ├── dim_station.sql
│   │   │   ├── dim_time.sql
│   │   │   └── fact_kpi.sql
│   │   └── schema.yml       # dbt tests
│   └── macros/
├── airflow/
│   ├── dags/
│   │   └── medallion_pipeline.py
│   └── Dockerfile
└── docker-compose.yml       # updated
```

---

## Task 1 — Bronze Layer: Kafka Consumer → MinIO

`bronze/consumer.py`:
```python
import json
import logging
from datetime import datetime, timezone
from confluent_kafka import Consumer, KafkaError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField
import boto3
from botocore.client import Config
from config import (KAFKA_BROKER, SCHEMA_REGISTRY_URL, TOPIC_NAME,
                    MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY,
                    BRONZE_BUCKET)

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

BATCH_SIZE   = 500    # flush sau mỗi 500 records
BATCH_SECS   = 30     # hoặc sau 30 giây, tuỳ cái nào đến trước

def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
    )

def partition_path(ts: str) -> str:
    """Trả về path dạng year=2025/month=04/day=14/hour=10/"""
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    return (f"year={dt.year}/month={dt.month:02d}/"
            f"day={dt.day:02d}/hour={dt.hour:02d}/")

def flush_batch(s3, records: list[dict]):
    """Gom records cùng partition vào một file NDJSON, upload MinIO."""
    if not records:
        return

    # Group theo partition path để tránh tạo quá nhiều file nhỏ
    buckets: dict[str, list] = {}
    for r in records:
        path = partition_path(r["timestamp"])
        buckets.setdefault(path, []).append(r)

    now_ts = int(datetime.now(timezone.utc).timestamp() * 1000)
    for path, rows in buckets.items():
        key = f"{path}{now_ts}.ndjson"
        body = "\n".join(json.dumps(r) for r in rows)
        s3.put_object(Bucket=BRONZE_BUCKET, Key=key, Body=body.encode())
        logger.info(f"Flushed {len(rows)} records → s3://{BRONZE_BUCKET}/{key}")

def main():
    sr_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    deserializer = JSONDeserializer(None, schema_registry_client=sr_client)

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BROKER,
        "group.id": "bronze-consumer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,   # commit thủ công sau khi flush xong
    })
    consumer.subscribe([TOPIC_NAME])

    s3 = get_s3_client()

    # Tạo bucket nếu chưa tồn tại
    try:
        s3.create_bucket(Bucket=BRONZE_BUCKET)
    except s3.exceptions.BucketAlreadyOwnedByYou:
        pass

    batch: list[dict] = []
    last_flush = datetime.now(timezone.utc)

    logger.info("Bronze consumer started, waiting for messages...")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                pass
            elif msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error(f"Kafka error: {msg.error()}")
            else:
                record = deserializer(
                    msg.value(),
                    SerializationContext(msg.topic(), MessageField.VALUE)
                )
                batch.append(record)

            elapsed = (datetime.now(timezone.utc) - last_flush).total_seconds()
            if len(batch) >= BATCH_SIZE or (batch and elapsed >= BATCH_SECS):
                flush_batch(s3, batch)
                consumer.commit()
                batch.clear()
                last_flush = datetime.now(timezone.utc)

    except KeyboardInterrupt:
        logger.info("Shutting down, flushing remaining batch...")
        flush_batch(s3, batch)
        consumer.commit()
    finally:
        consumer.close()

if __name__ == "__main__":
    main()
```

`bronze/config.py`:
```python
import os

KAFKA_BROKER         = os.getenv("KAFKA_BROKER",        "kafka:9092")
SCHEMA_REGISTRY_URL  = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
TOPIC_NAME           = os.getenv("KAFKA_TOPIC",         "bts.kpi.raw")

MINIO_ENDPOINT       = os.getenv("MINIO_ENDPOINT",    "http://minio:9000")
MINIO_ACCESS_KEY     = os.getenv("MINIO_ACCESS_KEY",  "minioadmin")
MINIO_SECRET_KEY     = os.getenv("MINIO_SECRET_KEY",  "minioadmin")
BRONZE_BUCKET        = os.getenv("BRONZE_BUCKET",     "bronze")
```

`bronze/requirements.txt`:
```
confluent-kafka[json,schemaregistry]==2.3.0
boto3==1.34.0
```

---

## Task 2 — Silver Layer: PySpark Transformation

`spark/bronze_to_silver.py`:
```python
"""
Chạy bởi Airflow. Đọc Bronze (NDJSON), clean, standardize, ghi Silver (Parquet).
"""
import sys
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType,
                                DoubleType, IntegerType, TimestampType)

# --- Schema khai báo rõ ràng để catch lỗi sớm ---
BRONZE_SCHEMA = StructType([
    StructField("station_id",           StringType(),  True),
    StructField("province",             StringType(),  True),
    StructField("network_type",         StringType(),  True),
    StructField("timestamp",            StringType(),  True),
    StructField("latency_ms",           DoubleType(),  True),
    StructField("packet_loss_pct",      DoubleType(),  True),
    StructField("throughput_mbps",      DoubleType(),  True),
    StructField("signal_strength_dbm",  DoubleType(),  True),
    StructField("connected_users",      IntegerType(), True),
    StructField("quality_status",       StringType(),  True),
])

MINIO_ENDPOINT   = "http://minio:9000"
BRONZE_PATH      = "s3a://bronze"
SILVER_PATH      = "s3a://silver"

def build_spark() -> SparkSession:
    return (SparkSession.builder
        .appName("bronze-to-silver")
        .config("spark.hadoop.fs.s3a.endpoint",               MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key",             "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key",             "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access",      "true")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # Ghi Parquet với snappy compression
        .config("spark.sql.parquet.compression.codec",        "snappy")
        .getOrCreate())

def get_bronze_path(run_date: datetime) -> str:
    """Chỉ đọc partition của ngày cần xử lý (incremental)."""
    return (f"{BRONZE_PATH}/year={run_date.year}/"
            f"month={run_date.month:02d}/day={run_date.day:02d}/")

def get_silver_path(run_date: datetime) -> str:
    return (f"{SILVER_PATH}/year={run_date.year}/"
            f"month={run_date.month:02d}/day={run_date.day:02d}/")

def transform(spark: SparkSession, run_date: datetime):
    bronze_path = get_bronze_path(run_date)
    silver_path = get_silver_path(run_date)

    print(f"Reading bronze: {bronze_path}")
    df = spark.read.schema(BRONZE_SCHEMA).json(bronze_path)

    raw_count = df.count()
    print(f"Raw records: {raw_count:,}")

    df_clean = (df
        # 1. Parse timestamp → proper TimestampType
        .withColumn("event_time",
            F.to_timestamp("timestamp", "yyyy-MM-dd'T'HH:mm:ssXXX"))

        # 2. Drop bản ghi thiếu fields quan trọng
        .dropna(subset=["station_id", "event_time", "latency_ms"])

        # 3. Filter outliers — giá trị ngoài range vật lý
        .filter(
            (F.col("latency_ms").between(0, 1000)) &
            (F.col("packet_loss_pct").between(0, 100)) &
            (F.col("throughput_mbps") > 0) &
            (F.col("signal_strength_dbm").between(-140, -20))
        )

        # 4. Standardize province name (trim + title case)
        .withColumn("province",
            F.initcap(F.trim(F.col("province"))))

        # 5. Thêm cột derived hữu ích cho downstream
        .withColumn("date_partition", F.to_date("event_time"))
        .withColumn("hour_partition", F.hour("event_time"))

        # 6. Round số thực để tránh floating point noise
        .withColumn("latency_ms",          F.round("latency_ms", 2))
        .withColumn("packet_loss_pct",     F.round("packet_loss_pct", 3))
        .withColumn("throughput_mbps",     F.round("throughput_mbps", 2))
        .withColumn("signal_strength_dbm", F.round("signal_strength_dbm", 1))

        # 7. Drop cột raw timestamp string — đã có event_time
        .drop("timestamp")
    )

    clean_count = df_clean.count()
    dropped     = raw_count - clean_count
    print(f"Clean records: {clean_count:,} | Dropped: {dropped:,} "
          f"({dropped/raw_count*100:.1f}%)")

    # Ghi Parquet, partition theo date + hour để query nhanh hơn
    (df_clean
        .write
        .mode("overwrite")
        .partitionBy("date_partition", "hour_partition")
        .parquet(silver_path))

    print(f"Written to: {silver_path}")

def main():
    # Airflow truyền ngày qua argument, mặc định là hôm qua
    if len(sys.argv) > 1:
        run_date = datetime.strptime(sys.argv[1], "%Y-%m-%d")
    else:
        run_date = datetime.utcnow() - timedelta(days=1)

    print(f"Processing date: {run_date.date()}")
    spark = build_spark()
    try:
        transform(spark, run_date)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
```

---

## Task 3 — Gold Layer: dbt Star Schema

`dbt_project/dbt_project.yml`:
```yaml
name: telecom_monitor
version: "1.0.0"
profile: telecom_monitor

model-paths: ["models"]
test-paths:  ["tests"]
macro-paths: ["macros"]

models:
  telecom_monitor:
    staging:
      materialized: view
    marts:
      materialized: table
```

`dbt_project/profiles.yml`:
```yaml
telecom_monitor:
  target: prod
  outputs:
    prod:
      type: postgres
      host:     "{{ env_var('PG_HOST', 'postgres') }}"
      port:     5432
      user:     "{{ env_var('PG_USER', 'telecom') }}"
      password: "{{ env_var('PG_PASSWORD', 'telecom123') }}"
      dbname:   telecom_dw
      schema:   gold
      threads:  4
```

`dbt_project/models/staging/stg_kpi.sql`:
```sql
{{
  config(materialized='view')
}}

SELECT
    station_id,
    province,
    network_type,
    event_time,
    date_partition,
    hour_partition,
    latency_ms,
    packet_loss_pct,
    throughput_mbps,
    signal_strength_dbm,
    connected_users,
    quality_status
FROM {{ source('silver', 'bts_kpi') }}
WHERE event_time IS NOT NULL
```

`dbt_project/models/marts/dim_station.sql`:
```sql
{{
  config(
    materialized = 'table',
    unique_key   = 'station_id'
  )
}}

SELECT DISTINCT
    station_id,
    province,
    network_type,
    -- Tách region từ station_id: BTS_HN_001 → HN
    SPLIT_PART(station_id, '_', 2)         AS region_code,
    CASE SPLIT_PART(station_id, '_', 2)
        WHEN 'HN'  THEN 'Miền Bắc'
        WHEN 'HCM' THEN 'Miền Nam'
        WHEN 'DN'  THEN 'Miền Trung'
        ELSE 'Khác'
    END                                     AS region_name,
    CURRENT_TIMESTAMP                       AS updated_at
FROM {{ ref('stg_kpi') }}
```

`dbt_project/models/marts/dim_time.sql`:
```sql
{{
  config(materialized='table')
}}

SELECT DISTINCT
    DATE_TRUNC('hour', event_time)          AS time_hour,
    DATE(event_time)                        AS date_day,
    EXTRACT(HOUR  FROM event_time)::INT     AS hour_of_day,
    EXTRACT(DOW   FROM event_time)::INT     AS day_of_week,
    EXTRACT(MONTH FROM event_time)::INT     AS month_num,
    EXTRACT(YEAR  FROM event_time)::INT     AS year_num,
    TO_CHAR(event_time, 'Day')              AS day_name,
    CASE
        WHEN EXTRACT(DOW FROM event_time) IN (0, 6) THEN TRUE
        ELSE FALSE
    END                                     AS is_weekend,
    -- Giờ cao điểm mạng viễn thông
    CASE
        WHEN EXTRACT(HOUR FROM event_time) BETWEEN 7  AND 9  THEN 'morning_peak'
        WHEN EXTRACT(HOUR FROM event_time) BETWEEN 17 AND 20 THEN 'evening_peak'
        ELSE 'off_peak'
    END                                     AS traffic_period
FROM {{ ref('stg_kpi') }}
```

`dbt_project/models/marts/fact_kpi.sql`:
```sql
{{
  config(
    materialized    = 'table',
    partition_by    = 'date_day',
    indexes         = [{'columns': ['station_id', 'time_hour']}]
  )
}}

SELECT
    -- Keys
    kpi.station_id,
    dt.time_hour,
    dt.date_day,

    -- Dimensions (denorm nhẹ để query nhanh)
    st.province,
    st.network_type,
    st.region_name,
    dt.hour_of_day,
    dt.traffic_period,
    dt.is_weekend,

    -- Metrics — aggregate theo giờ
    COUNT(*)                                AS event_count,
    ROUND(AVG(kpi.latency_ms)::NUMERIC, 2)         AS avg_latency_ms,
    ROUND(MAX(kpi.latency_ms)::NUMERIC, 2)         AS max_latency_ms,
    ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP
        (ORDER BY kpi.latency_ms)::NUMERIC, 2)     AS p95_latency_ms,
    ROUND(AVG(kpi.packet_loss_pct)::NUMERIC, 3)    AS avg_packet_loss_pct,
    ROUND(AVG(kpi.throughput_mbps)::NUMERIC, 2)    AS avg_throughput_mbps,
    ROUND(AVG(kpi.connected_users)::NUMERIC, 0)    AS avg_connected_users,

    -- Tỷ lệ chất lượng
    ROUND(
        100.0 * SUM(CASE WHEN kpi.quality_status = 'NORMAL'   THEN 1 ELSE 0 END) / COUNT(*),
    2)                                             AS pct_normal,
    ROUND(
        100.0 * SUM(CASE WHEN kpi.quality_status = 'DEGRADED' THEN 1 ELSE 0 END) / COUNT(*),
    2)                                             AS pct_degraded,

    CURRENT_TIMESTAMP                              AS loaded_at

FROM {{ ref('stg_kpi') }}         AS kpi
JOIN {{ ref('dim_station') }}     AS st USING (station_id)
JOIN {{ ref('dim_time') }}        AS dt ON DATE_TRUNC('hour', kpi.event_time) = dt.time_hour

GROUP BY
    kpi.station_id, dt.time_hour, dt.date_day,
    st.province, st.network_type, st.region_name,
    dt.hour_of_day, dt.traffic_period, dt.is_weekend
```

`dbt_project/models/schema.yml` — dbt tests:
```yaml
version: 2

sources:
  - name: silver
    schema: silver_external
    tables:
      - name: bts_kpi

models:
  - name: dim_station
    columns:
      - name: station_id
        tests: [unique, not_null]
      - name: network_type
        tests:
          - accepted_values:
              values: ["4G", "5G"]

  - name: dim_time
    columns:
      - name: time_hour
        tests: [unique, not_null]

  - name: fact_kpi
    columns:
      - name: avg_latency_ms
        tests:
          - dbt_utils.expression_is_true:
              expression: ">= 0"
      - name: pct_degraded
        tests:
          - dbt_utils.expression_is_true:
              expression: "BETWEEN 0 AND 100"
      - name: event_count
        tests:
          - not_null
          - dbt_utils.expression_is_true:
              expression: "> 0"
```

---

## Task 4 — Airflow DAG Orchestration

`airflow/dags/medallion_pipeline.py`:
```python
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.telegram.operators.telegram import TelegramOperator
from airflow.utils.dates import days_ago

DEFAULT_ARGS = {
    "owner":            "larry",
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
}

def check_bronze_data(**context):
    """Kiểm tra Bronze layer có data cho ngày hôm qua không."""
    import boto3
    from botocore.client import Config
    from airflow.exceptions import AirflowSkipException

    run_date = context["data_interval_start"]
    prefix   = (f"year={run_date.year}/month={run_date.month:02d}/"
                f"day={run_date.day:02d}/")

    s3 = boto3.client(
        "s3",
        endpoint_url="http://minio:9000",
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin",
        config=Config(signature_version="s3v4"),
    )
    resp = s3.list_objects_v2(Bucket="bronze", Prefix=prefix, MaxKeys=1)
    if resp.get("KeyCount", 0) == 0:
        raise AirflowSkipException(f"No bronze data for {run_date.date()}")

    print(f"Bronze data confirmed for {run_date.date()}")

with DAG(
    dag_id="medallion_pipeline",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 2 * * *",   # chạy 2:00 sáng mỗi ngày
    start_date=days_ago(1),
    catchup=False,
    tags=["phase2", "medallion"],
) as dag:

    # 1. Kiểm tra Bronze có data không
    check_bronze = PythonOperator(
        task_id="check_bronze_data",
        python_callable=check_bronze_data,
    )

    # 2. Chạy PySpark Bronze → Silver
    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=(
            "docker exec spark-worker "
            "spark-submit "
            "--master spark://spark-master:7077 "
            "--packages org.apache.hadoop:hadoop-aws:3.3.4 "
            "/app/bronze_to_silver.py {{ ds }}"
        ),
    )

    # 3. Chạy dbt Silver → Gold
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            "cd /opt/dbt_project && "
            "dbt run --target prod --vars '{run_date: {{ ds }}}'"
        ),
    )

    # 4. dbt test — kiểm tra chất lượng dữ liệu Gold
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/dbt_project && dbt test --target prod",
    )

    # 5. Alert Telegram nếu pipeline thành công
    notify_success = TelegramOperator(
        task_id="notify_success",
        telegram_conn_id="telegram_bot",
        chat_id="{{ var.value.telegram_chat_id }}",
        text=(
            "Pipeline {{ ds }} hoàn thành\n"
            "Silver + Gold layer đã cập nhật"
        ),
        trigger_rule="all_success",
    )

    # 6. Alert Telegram nếu có lỗi
    notify_failure = TelegramOperator(
        task_id="notify_failure",
        telegram_conn_id="telegram_bot",
        chat_id="{{ var.value.telegram_chat_id }}",
        text="ALERT: Pipeline {{ ds }} failed. Check Airflow logs.",
        trigger_rule="one_failed",
    )

    check_bronze >> bronze_to_silver >> dbt_run >> dbt_test
    dbt_test >> [notify_success, notify_failure]
```

---

## Task 5 — Docker Compose update

Thêm vào `docker-compose.yml` các services mới:

```yaml
  minio:
    image: minio/minio:RELEASE.2024-01-01T00-00-00Z
    command: server /data --console-address ":9001"
    ports:
      - "9000:9000"
      - "9001:9001"      # MinIO Console UI
    environment:
      MINIO_ROOT_USER:     minioadmin
      MINIO_ROOT_PASSWORD: minioadmin
    volumes:
      - minio-data:/data

  spark-master:
    image: bitnami/spark:3.5
    environment:
      SPARK_MODE: master
    ports:
      - "8080:8080"
      - "7077:7077"

  spark-worker:
    image: bitnami/spark:3.5
    depends_on: [spark-master]
    environment:
      SPARK_MODE:              worker
      SPARK_MASTER_URL:        spark://spark-master:7077
      SPARK_WORKER_MEMORY:     2G
      SPARK_WORKER_CORES:      2
    volumes:
      - ./spark:/app

  postgres:
    image: postgres:16
    ports:
      - "5432:5432"
    environment:
      POSTGRES_DB:       telecom_dw
      POSTGRES_USER:     telecom
      POSTGRES_PASSWORD: telecom123
    volumes:
      - postgres-data:/var/lib/postgresql/data

  bronze-consumer:
    build: ./bronze
    depends_on: [kafka, schema-registry, minio]
    environment:
      KAFKA_BROKER:        kafka:9092
      SCHEMA_REGISTRY_URL: http://schema-registry:8081
      KAFKA_TOPIC:         bts.kpi.raw
      MINIO_ENDPOINT:      http://minio:9000
      MINIO_ACCESS_KEY:    minioadmin
      MINIO_SECRET_KEY:    minioadmin
      BRONZE_BUCKET:       bronze
    restart: unless-stopped

  airflow:
    image: apache/airflow:2.8.0
    depends_on: [postgres]
    ports:
      - "8082:8080"
    environment:
      AIRFLOW__CORE__EXECUTOR:                    LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN:        postgresql+psycopg2://telecom:telecom123@postgres/telecom_dw
      AIRFLOW__CORE__LOAD_EXAMPLES:               "false"
      AIRFLOW__WEBSERVER__SECRET_KEY:             "change-me-in-prod"
    volumes:
      - ./airflow/dags:/opt/airflow/dags
      - ./dbt_project:/opt/dbt_project
    command: >
      bash -c "airflow db init &&
               airflow users create --username admin --password admin
                 --firstname Admin --lastname User
                 --role Admin --email admin@example.com &&
               airflow scheduler & airflow webserver"

volumes:
  minio-data:
  postgres-data:
  # ...existing volumes
```

---

## Thứ tự khởi động & kiểm tra

```bash
# 1. Start toàn bộ
docker compose up -d

# 2. Kiểm tra Bronze consumer đang ghi MinIO
# Vào MinIO Console: http://localhost:9001 (minioadmin/minioadmin)
# Xem bucket "bronze" có file NDJSON xuất hiện không

# 3. Chạy Spark job thủ công lần đầu (test trước khi giao Airflow)
docker exec spark-worker spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4 \
  /app/bronze_to_silver.py 2025-04-14

# 4. Kiểm tra Silver layer trên MinIO
# bucket "silver" có file .parquet không

# 5. Chạy dbt thủ công
docker exec airflow bash -c "cd /opt/dbt_project && dbt run && dbt test"

# 6. Kiểm tra Gold layer trên PostgreSQL
docker exec postgres psql -U telecom -d telecom_dw -c \
  "SELECT station_id, avg_latency_ms, pct_degraded
   FROM gold.fact_kpi
   ORDER BY loaded_at DESC LIMIT 10;"

# 7. Bật Airflow DAG
# Vào http://localhost:8082 (admin/admin)
# Toggle ON dag "medallion_pipeline"
```

---

Phase 2 hoàn thành khi `gold.fact_kpi` có dữ liệu và `dbt test` pass toàn bộ.