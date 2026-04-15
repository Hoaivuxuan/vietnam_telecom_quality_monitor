import json
import logging
from datetime import datetime, timezone

from botocore.exceptions import ClientError
from confluent_kafka import Consumer, KafkaError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext
import boto3
from botocore.client import Config

from config import (
    BRONZE_BUCKET,
    SILVER_BUCKET,
    KAFKA_BROKER,
    KPI_VALUE_SCHEMA,
    MINIO_ACCESS_KEY,
    MINIO_ENDPOINT,
    MINIO_SECRET_KEY,
    SCHEMA_REGISTRY_URL,
    TOPIC_NAME,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

BATCH_SIZE = 500
BATCH_SECS = 30


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
    )


def partition_path(ts: str) -> str:
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    return (
        f"year={dt.year}/month={dt.month:02d}/"
        f"day={dt.day:02d}/hour={dt.hour:02d}/"
    )


def derive_quality_status(latency_ms: float | None, packet_loss_pct: float | None) -> str:
    lat = float(latency_ms or 0)
    pl = float(packet_loss_pct or 0)
    if lat > 120 or pl > 2.0:
        return "DEGRADED"
    return "NORMAL"


def normalize_record(raw: dict, station_id: str | None) -> dict | None:
    if not station_id:
        return None
    ts = raw.get("EVENT_TS")
    if not ts:
        return None
    return {
        "station_id": station_id,
        "province": raw.get("PROVINCE"),
        "network_type": raw.get("NETWORK_TYPE"),
        "timestamp": ts,
        "latency_ms": raw.get("LATENCY_MS"),
        "packet_loss_pct": raw.get("PACKET_LOSS_PCT"),
        "throughput_mbps": raw.get("THROUGHPUT_MBPS"),
        "signal_strength_dbm": raw.get("SIGNAL_STRENGTH_DBM"),
        "connected_users": raw.get("CONNECTED_USERS"),
        "quality_status": derive_quality_status(
            raw.get("LATENCY_MS"), raw.get("PACKET_LOSS_PCT")
        ),
    }


def flush_batch(s3, records: list[dict]):
    if not records:
        return
    buckets: dict[str, list] = {}
    for r in records:
        path = partition_path(r["timestamp"])
        buckets.setdefault(path, []).append(r)

    now_ts = int(datetime.now(timezone.utc).timestamp() * 1000)
    for path, rows in buckets.items():
        key = f"{path}{now_ts}.ndjson"
        body = "\n".join(json.dumps(r) for r in rows)
        s3.put_object(Bucket=BRONZE_BUCKET, Key=key, Body=body.encode())
        logger.info("Flushed %s records → s3://%s/%s", len(rows), BRONZE_BUCKET, key)


def main():
    sr_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    deserializer = JSONDeserializer(
        KPI_VALUE_SCHEMA,
        schema_registry_client=sr_client,
        from_dict=lambda d, ctx: d,
    )

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BROKER,
            "group.id": "bronze-consumer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TOPIC_NAME])

    s3 = get_s3_client()
    for bucket in (BRONZE_BUCKET, SILVER_BUCKET):
        try:
            s3.create_bucket(Bucket=bucket)
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code", "")
            if code not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                raise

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
                    logger.error("Kafka error: %s", msg.error())
            else:
                raw = deserializer(
                    msg.value(),
                    SerializationContext(msg.topic(), MessageField.VALUE),
                )
                key_bytes = msg.key()
                station_id = key_bytes.decode("utf-8") if key_bytes else None
                rec = normalize_record(raw, station_id)
                if rec:
                    batch.append(rec)

            elapsed = (datetime.now(timezone.utc) - last_flush).total_seconds()
            if batch and (len(batch) >= BATCH_SIZE or elapsed >= BATCH_SECS):
                flush_batch(s3, batch)
                consumer.commit(asynchronous=False)
                batch.clear()
                last_flush = datetime.now(timezone.utc)

    except KeyboardInterrupt:
        logger.info("Shutting down, flushing remaining batch...")
        flush_batch(s3, batch)
        consumer.commit(asynchronous=False)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
