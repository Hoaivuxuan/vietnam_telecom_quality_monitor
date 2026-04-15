FROM apache/airflow:2.8.0-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

USER airflow
RUN pip install --no-cache-dir \
    pyspark==3.5.1 \
    psycopg2-binary==2.9.9 \
    boto3 \
    dbt-postgres==1.7.14

COPY --chown=airflow:root spark/bronze_to_silver.py /opt/spark-jobs/bronze_to_silver.py
COPY --chown=airflow:root dbt_project /opt/dbt_project

WORKDIR /opt/dbt_project
RUN dbt deps --project-dir /opt/dbt_project --profiles-dir /opt/dbt_project

WORKDIR /opt/airflow
