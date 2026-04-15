"""DAG medallion: kiểm tra Bronze → PySpark Silver (MinIO + Postgres) → dbt Gold."""

from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

DEFAULT_ARGS = {
    "owner": "telecom_monitor",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


def check_bronze_data(**context):
    import boto3
    from botocore.client import Config

    run_date = context["data_interval_start"]
    prefix = (
        f"year={run_date.year}/month={run_date.month:02d}/"
        f"day={run_date.day:02d}/"
    )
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


def trigger_anomaly_api_scan(**context):
    """Gọi FastAPI Phase 3 để quét anomaly (và có thể gửi Telegram nếu CRITICAL)."""
    import urllib.error
    import urllib.request

    url = "http://api:8000/anomalies/"
    try:
        with urllib.request.urlopen(url, timeout=120) as resp:
            body = resp.read()
        print(f"Anomaly API OK ({resp.status}), {len(body)} bytes")
    except urllib.error.URLError as e:
        raise RuntimeError(f"Anomaly API unreachable: {e}") from e


with DAG(
    dag_id="medallion_pipeline",
    default_args=DEFAULT_ARGS,
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2026, 4, 1, tz="UTC"),
    catchup=False,
    tags=["phase2", "phase3", "medallion"],
) as dag:
    check_bronze = PythonOperator(
        task_id="check_bronze_data",
        python_callable=check_bronze_data,
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command="python /opt/spark-jobs/bronze_to_silver.py {{ ds }}",
        env={
            "SPARK_MASTER": "local[*]",
            "MINIO_ENDPOINT": "http://minio:9000",
            "PG_HOST": "postgres",
        },
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/dbt_project && dbt run --target prod --profiles-dir /opt/dbt_project",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/dbt_project && dbt test --target prod --profiles-dir /opt/dbt_project",
    )

    check_anomalies = PythonOperator(
        task_id="check_anomalies",
        python_callable=trigger_anomaly_api_scan,
    )

    notify_success = BashOperator(
        task_id="notify_success",
        bash_command="echo 'Medallion pipeline completed (including anomaly scan).'",
    )

    check_bronze >> bronze_to_silver >> dbt_run >> dbt_test >> check_anomalies >> notify_success
