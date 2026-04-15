import os

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "bts.kpi.raw")
