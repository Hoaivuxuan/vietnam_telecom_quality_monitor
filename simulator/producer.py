import logging
import random
import time

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from config import KAFKA_BROKER, SCHEMA_REGISTRY_URL, TOPIC_NAME
from generator import STATIONS, generate_kpi
from models import BTSKpiEvent

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# Phải khớp schema JSON_SR mà ksqlDB đăng ký cho VALUE (key = station_id nằm Kafka message key).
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


def event_to_ksql_value(event: BTSKpiEvent) -> dict:
    return {
        "PROVINCE": event.province,
        "NETWORK_TYPE": event.network_type,
        "EVENT_TS": event.event_ts,
        "LATENCY_MS": event.latency_ms,
        "PACKET_LOSS_PCT": event.packet_loss_pct,
        "THROUGHPUT_MBPS": event.throughput_mbps,
        "SIGNAL_STRENGTH_DBM": event.signal_strength_dbm,
        "CONNECTED_USERS": event.connected_users,
    }


def delivery_report(err, msg):
    if err:
        logger.error("Delivery failed: %s", err)
    else:
        logger.debug("Delivered to %s [%s]", msg.topic(), msg.partition())


def main():
    sr_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    json_serializer = JSONSerializer(
        KPI_VALUE_SCHEMA,
        sr_client,
        lambda obj, ctx: event_to_ksql_value(obj),
    )
    producer = Producer({"bootstrap.servers": KAFKA_BROKER})

    logger.info("Starting BTS simulator — %s stations", len(STATIONS))

    while True:
        for station in STATIONS:
            event = generate_kpi(station)
            producer.produce(
                topic=TOPIC_NAME,
                key=event.station_id,
                value=json_serializer(
                    event,
                    SerializationContext(TOPIC_NAME, MessageField.VALUE),
                ),
                on_delivery=delivery_report,
            )
        producer.poll(0)
        interval = random.uniform(0.5, 2.0)
        time.sleep(interval)


if __name__ == "__main__":
    main()
