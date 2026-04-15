"""
Đọc Bronze (NDJSON trên MinIO), chuẩn hóa, ghi Silver (Parquet) + bảng Postgres cho dbt.
Chạy từ Airflow (local[*]) hoặc spark-submit lên cluster (--master spark://...).
"""
from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta

import psycopg2
from psycopg2.extras import execute_batch
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

BRONZE_SCHEMA = StructType(
    [
        StructField("station_id", StringType(), True),
        StructField("province", StringType(), True),
        StructField("network_type", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("latency_ms", DoubleType(), True),
        StructField("packet_loss_pct", DoubleType(), True),
        StructField("throughput_mbps", DoubleType(), True),
        StructField("signal_strength_dbm", DoubleType(), True),
        StructField("connected_users", IntegerType(), True),
        StructField("quality_status", StringType(), True),
    ]
)

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET = os.getenv("MINIO_SECRET_KEY", "minioadmin")
BRONZE_PATH = os.getenv("BRONZE_PATH", "s3a://bronze")
SILVER_PATH = os.getenv("SILVER_PATH", "s3a://silver")
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")

PG_HOST = os.getenv("PG_HOST", "postgres")
PG_PORT = os.getenv("PG_PORT", "5432")
PG_DB = os.getenv("PG_DB", "telecom_dw")
PG_USER = os.getenv("PG_USER", "telecom")
PG_PASSWORD = os.getenv("PG_PASSWORD", "telecom123")
PG_SILVER_SCHEMA = os.getenv("PG_SILVER_SCHEMA", "silver")
PG_SILVER_TABLE = os.getenv("PG_SILVER_TABLE", "bts_kpi")

SILVER_PG_COLUMNS = [
    "station_id",
    "province",
    "network_type",
    "event_time",
    "date_partition",
    "hour_partition",
    "latency_ms",
    "packet_loss_pct",
    "throughput_mbps",
    "signal_strength_dbm",
    "connected_users",
    "quality_status",
]


def delete_silver_partition_for_date(run_date: datetime) -> None:
    d = run_date.date()
    conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'DELETE FROM "{PG_SILVER_SCHEMA}"."{PG_SILVER_TABLE}" '
                "WHERE date_partition = %s",
                (d,),
            )
        conn.commit()
    finally:
        conn.close()


def build_spark() -> SparkSession:
    packages = "org.apache.hadoop:hadoop-aws:3.3.4"
    return (
        SparkSession.builder.appName("bronze-to-silver")
        .master(SPARK_MASTER)
        .config("spark.jars.packages", packages)
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem",
        )
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def get_bronze_path(run_date: datetime) -> str:
    return (
        f"{BRONZE_PATH}/year={run_date.year}/"
        f"month={run_date.month:02d}/day={run_date.day:02d}/"
    )


def get_silver_path(run_date: datetime) -> str:
    return (
        f"{SILVER_PATH}/year={run_date.year}/"
        f"month={run_date.month:02d}/day={run_date.day:02d}/"
    )


def append_silver_to_postgres(df_clean) -> None:
    """Ghi Silver vào Postgres (tránh lỗi Spark JDBC với bảng có hour_partition)."""
    rows = df_clean.select(*SILVER_PG_COLUMNS).collect()
    if not rows:
        return
    cols_sql = ",".join(f'"{c}"' for c in SILVER_PG_COLUMNS)
    placeholders = ",".join(["%s"] * len(SILVER_PG_COLUMNS))
    sql = (
        f'INSERT INTO "{PG_SILVER_SCHEMA}"."{PG_SILVER_TABLE}" '
        f"({cols_sql}) VALUES ({placeholders})"
    )
    data = [tuple(row[c] for c in SILVER_PG_COLUMNS) for row in rows]
    conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )
    try:
        with conn.cursor() as cur:
            execute_batch(cur, sql, data, page_size=500)
        conn.commit()
    finally:
        conn.close()


def transform(spark: SparkSession, run_date: datetime):
    bronze_path = get_bronze_path(run_date)
    silver_path = get_silver_path(run_date)

    print(f"Reading bronze: {bronze_path}")
    df = spark.read.schema(BRONZE_SCHEMA).json(bronze_path)

    raw_count = df.count()
    print(f"Raw records: {raw_count:,}")
    if raw_count == 0:
        print("Không có bản ghi Bronze cho ngày này — bỏ qua ghi Silver/Postgres.")
        return

    df_clean = (
        df.withColumn(
            "event_time",
            F.to_timestamp("timestamp", "yyyy-MM-dd'T'HH:mm:ssXXX"),
        )
        .dropna(subset=["station_id", "event_time", "latency_ms"])
        .filter(
            (F.col("latency_ms").between(0, 1000))
            & (F.col("packet_loss_pct").between(0, 100))
            & (F.col("throughput_mbps") > 0)
            & (F.col("signal_strength_dbm").between(-140, -20))
        )
        .withColumn("province", F.initcap(F.trim(F.col("province"))))
        .withColumn("date_partition", F.to_date("event_time"))
        .withColumn("hour_partition", F.hour("event_time"))
        .withColumn("latency_ms", F.round("latency_ms", 2))
        .withColumn("packet_loss_pct", F.round("packet_loss_pct", 3))
        .withColumn("throughput_mbps", F.round("throughput_mbps", 2))
        .withColumn("signal_strength_dbm", F.round("signal_strength_dbm", 1))
        .drop("timestamp")
    )

    clean_count = df_clean.count()
    dropped = raw_count - clean_count
    pct = (dropped / raw_count * 100) if raw_count else 0.0
    print(f"Clean records: {clean_count:,} | Dropped: {dropped:,} ({pct:.1f}%)")

    (
        df_clean.write.mode("overwrite")
        .partitionBy("date_partition", "hour_partition")
        .parquet(silver_path)
    )
    print(f"Written Parquet to: {silver_path}")

    delete_silver_partition_for_date(run_date)
    append_silver_to_postgres(df_clean)
    print(
        f"Đã INSERT Postgres → {PG_SILVER_SCHEMA}.{PG_SILVER_TABLE} "
        f"(date_partition={run_date.date()}, {clean_count:,} rows)"
    )


def main():
    if len(sys.argv) > 1:
        run_date = datetime.strptime(sys.argv[1], "%Y-%m-%d")
    else:
        run_date = datetime.utcnow() - timedelta(days=1)

    print(f"Processing date: {run_date.date()} | SPARK_MASTER={SPARK_MASTER}")
    spark = build_spark()
    try:
        transform(spark, run_date)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
