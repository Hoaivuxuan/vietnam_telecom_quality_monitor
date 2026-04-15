import os

# Khớp simulator/producer.py (Schema Registry JSON) — confluent-kafka 2.3 không cho JSONDeserializer(schema=None).
KPI_VALUE_SCHEMA = (
    '{"title":"BtsKpiRawValue","type":"object","properties":{'
    '"THROUGHPUT_MBPS":{"connect.index":5,"oneOf":[{"type":"null"},{"type":"number","connect.type":"float64"}]},'
    '"NETWORK_TYPE":{"connect.index":1,"oneOf":[{"type":"null"},{"type":"string"}]},'
    '"PACKET_LOSS_PCT":{"connect.index":4,"oneOf":[{"type":"null"},{"type":"number","connect.type":"float64"}]},'
    '"LATENCY_MS":{"connect.index":3,"oneOf":[{"type":"null"},{"type":"number","connect.type":"float64"}]},'
    '"SIGNAL_STRENGTH_DBM":{"connect.index":6,"oneOf":[{"type":"null"},{"type":"number","connect.type":"float64"}]},'
    '"CONNECTED_USERS":{"connect.index":7,"oneOf":[{"type":"null"},{"type":"integer","connect.type":"int32"}]},'
    '"PROVINCE":{"connect.index":0,"oneOf":[{"type":"null"},{"type":"string"}]},'
    '"EVENT_TS":{"connect.index":2,"oneOf":[{"type":"null"},{"type":"string"}]}'
    "}}"
)

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "bts.kpi.raw")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
BRONZE_BUCKET = os.getenv("BRONZE_BUCKET", "bronze")
SILVER_BUCKET = os.getenv("SILVER_BUCKET", "silver")
