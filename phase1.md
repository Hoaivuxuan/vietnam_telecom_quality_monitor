Bắt đầu với kiến trúc tổng quan của Phase 1 để có bức tranh rõ ràng trước, sau đó đi vào từng task cụ thể với code đầy đủ.

![Workflow](workflow.png)

Click vào bất kỳ component nào để hỏi thêm. Bây giờ đi vào từng task:

---

## Task 1 — Cấu trúc thư mục dự án

```
telecom-quality-monitor/
├── docker-compose.yml
├── .env
├── simulator/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── config.py
│   ├── models.py          # Pydantic schema
│   ├── generator.py       # Sinh KPI data
│   └── producer.py        # Kafka producer
├── ksql/
│   └── init.sql           # STREAM + TABLE definitions
└── README.md
```

---

## Task 2 — BTS Data Simulator

Đây là phần quan trọng nhất để data trông "realistic". Latency phân phối log-normal, packet loss theo Poisson — đúng với đặc tính mạng viễn thông thực tế.

`simulator/models.py`:
```python
from pydantic import BaseModel
from datetime import datetime

class BTSKpiEvent(BaseModel):
    station_id: str
    province: str
    network_type: str          # "4G" | "5G"
    timestamp: str             # ISO 8601
    latency_ms: float          # log-normal ~20-80ms
    packet_loss_pct: float     # 0.0 - 5.0
    throughput_mbps: float     # 10 - 500
    signal_strength_dbm: float # -120 to -50
    connected_users: int
```

`simulator/generator.py`:
```python
import numpy as np
import random
from datetime import datetime, timezone
from models import BTSKpiEvent

STATIONS = [
    {"id": f"BTS_HN_{i:03d}", "province": "Ha Noi",
     "network": random.choice(["4G", "5G"])}
    for i in range(1, 21)
] + [
    {"id": f"BTS_HCM_{i:03d}", "province": "Ho Chi Minh",
     "network": random.choice(["4G", "5G"])}
    for i in range(1, 11)
]

def generate_kpi(station: dict) -> BTSKpiEvent:
    # Latency: log-normal, mean ~35ms, thỉnh thoảng spike
    is_degraded = random.random() < 0.05   # 5% xác suất trạm bị lỗi
    latency = (
        np.random.lognormal(mean=4.5, sigma=0.8)  # spike ~100-300ms
        if is_degraded
        else np.random.lognormal(mean=3.4, sigma=0.3)  # bình thường ~20-50ms
    )

    # Packet loss tương quan với degradation
    packet_loss = (
        np.random.exponential(scale=2.0)
        if is_degraded
        else abs(np.random.normal(0.3, 0.2))
    )

    # Throughput: 5G cao hơn 4G
    base_throughput = 200 if station["network"] == "5G" else 60
    throughput = abs(np.random.normal(base_throughput, base_throughput * 0.25))

    return BTSKpiEvent(
        station_id=station["id"],
        province=station["province"],
        network_type=station["network"],
        timestamp=datetime.now(timezone.utc).isoformat(),
        latency_ms=round(min(latency, 500.0), 2),
        packet_loss_pct=round(min(packet_loss, 10.0), 3),
        throughput_mbps=round(throughput, 2),
        signal_strength_dbm=round(np.random.uniform(-110, -50), 1),
        connected_users=int(np.random.poisson(lam=150))
    )
```

---

## Task 3 — Kafka Producer

`simulator/producer.py`:
```python
import time
import random
import logging
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONSerializer
from confluent_kafka.serialization import SerializationContext, MessageField
from generator import generate_kpi, STATIONS
from config import KAFKA_BROKER, SCHEMA_REGISTRY_URL, TOPIC_NAME

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# JSON Schema để đăng ký với Schema Registry
KPI_SCHEMA = """{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "BTSKpiEvent",
  "type": "object",
  "properties": {
    "station_id":           {"type": "string"},
    "province":             {"type": "string"},
    "network_type":         {"type": "string"},
    "timestamp":            {"type": "string"},
    "latency_ms":           {"type": "number"},
    "packet_loss_pct":      {"type": "number"},
    "throughput_mbps":      {"type": "number"},
    "signal_strength_dbm":  {"type": "number"},
    "connected_users":      {"type": "integer"}
  },
  "required": ["station_id", "timestamp", "latency_ms"]
}"""

def delivery_report(err, msg):
    if err:
        logger.error(f"Delivery failed: {err}")
    else:
        logger.debug(f"Delivered to {msg.topic()} [{msg.partition()}]")

def main():
    sr_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    json_serializer = JSONSerializer(
        KPI_SCHEMA, sr_client, lambda obj, _: obj.model_dump()
    )
    producer = Producer({"bootstrap.servers": KAFKA_BROKER})

    logger.info(f"Starting BTS simulator — {len(STATIONS)} stations")

    while True:
        # Mỗi vòng lặp: sinh event cho tất cả các trạm, interval ngẫu nhiên
        for station in STATIONS:
            event = generate_kpi(station)
            producer.produce(
                topic=TOPIC_NAME,
                key=event.station_id,
                value=json_serializer(
                    event,
                    SerializationContext(TOPIC_NAME, MessageField.VALUE)
                ),
                on_delivery=delivery_report,
            )
        producer.poll(0)
        interval = random.uniform(0.5, 2.0)  # 0.5-2 giây/batch
        time.sleep(interval)

if __name__ == "__main__":
    main()
```

`simulator/config.py`:
```python
import os

KAFKA_BROKER         = os.getenv("KAFKA_BROKER", "kafka:9092")
SCHEMA_REGISTRY_URL  = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
TOPIC_NAME           = os.getenv("KAFKA_TOPIC", "bts.kpi.raw")
```

---

## Task 4 — KSQLDB Streams

`ksql/init.sql`:
```sql
-- 1. Stream thô từ Kafka topic
CREATE STREAM bts_kpi_raw (
    station_id          VARCHAR KEY,
    province            VARCHAR,
    network_type        VARCHAR,
    timestamp           VARCHAR,
    latency_ms          DOUBLE,
    packet_loss_pct     DOUBLE,
    throughput_mbps     DOUBLE,
    signal_strength_dbm DOUBLE,
    connected_users     INT
) WITH (
    KAFKA_TOPIC = 'bts.kpi.raw',
    VALUE_FORMAT = 'JSON_SR',
    TIMESTAMP = 'timestamp',
    TIMESTAMP_FORMAT = 'yyyy-MM-dd''T''HH:mm:ssX'
);

-- 2. Stream đã enrich + filter bản ghi hợp lệ
CREATE STREAM bts_kpi_enriched AS
SELECT
    station_id,
    province,
    network_type,
    timestamp,
    latency_ms,
    packet_loss_pct,
    throughput_mbps,
    signal_strength_dbm,
    connected_users,
    -- Phân loại chất lượng ngay tại streaming layer
    CASE
        WHEN latency_ms > 150 OR packet_loss_pct > 3.0 THEN 'DEGRADED'
        WHEN latency_ms > 80  OR packet_loss_pct > 1.5 THEN 'WARNING'
        ELSE 'NORMAL'
    END AS quality_status,
    ROWTIME AS event_time_ms
FROM bts_kpi_raw
WHERE latency_ms IS NOT NULL
  AND latency_ms BETWEEN 0 AND 1000
  AND packet_loss_pct BETWEEN 0 AND 10
EMIT CHANGES;

-- 3. Aggregation theo cửa sổ 1 phút — để monitor real-time
CREATE TABLE bts_kpi_1min AS
SELECT
    station_id,
    network_type,
    COUNT(*) AS event_count,
    AVG(latency_ms) AS avg_latency,
    MAX(latency_ms) AS max_latency,
    AVG(packet_loss_pct) AS avg_packet_loss,
    AVG(throughput_mbps) AS avg_throughput
FROM bts_kpi_enriched
WINDOW TUMBLING (SIZE 1 MINUTE)
GROUP BY station_id, network_type
EMIT FINAL;
```

---

## Task 5 — Docker Compose

`docker-compose.yml`:
```yaml
version: "3.8"

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
    volumes:
      - zookeeper-data:/var/lib/zookeeper/data

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    depends_on: [zookeeper]
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,PLAINTEXT_HOST://localhost:29092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
    volumes:
      - kafka-data:/var/lib/kafka/data

  schema-registry:
    image: confluentinc/cp-schema-registry:7.5.0
    depends_on: [kafka]
    ports:
      - "8081:8081"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: kafka:9092

  ksqldb-server:
    image: confluentinc/cp-ksqldb-server:7.5.0
    depends_on: [kafka, schema-registry]
    ports:
      - "8088:8088"
    environment:
      KSQL_BOOTSTRAP_SERVERS: kafka:9092
      KSQL_KSQL_SCHEMA_REGISTRY_URL: http://schema-registry:8081
      KSQL_KSQL_LOGGING_PROCESSING_STREAM_AUTO_CREATE: "true"
      KSQL_KSQL_LOGGING_PROCESSING_TOPIC_AUTO_CREATE: "true"
    volumes:
      - ./ksql:/etc/ksqldb

  ksqldb-cli:
    image: confluentinc/cp-ksqldb-cli:7.5.0
    depends_on: [ksqldb-server]
    entrypoint: /bin/sh
    tty: true

  simulator:
    build: ./simulator
    depends_on: [kafka, schema-registry]
    environment:
      KAFKA_BROKER: kafka:9092
      SCHEMA_REGISTRY_URL: http://schema-registry:8081
      KAFKA_TOPIC: bts.kpi.raw
    restart: unless-stopped

volumes:
  zookeeper-data:
  kafka-data:
```

`simulator/Dockerfile`:
```dockerfile
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
CMD ["python", "producer.py"]
```

`simulator/requirements.txt`:
```
confluent-kafka[avro,json,schemaregistry]==2.3.0
pydantic==2.5.0
numpy==1.26.0
faker==20.0.0
```

---

## Thứ tự thực hiện & kiểm tra

Sau khi có đủ code, chạy theo thứ tự này:

```bash
# 1. Khởi động toàn bộ stack (lần đầu mất ~2 phút pull image)
docker compose up -d zookeeper kafka schema-registry

# 2. Đợi Kafka sẵn sàng (~30 giây), rồi chạy KSQLDB
docker compose up -d ksqldb-server ksqldb-cli

# 3. Khởi tạo KSQLDB streams
docker compose exec ksqldb-cli ksql http://ksqldb-server:8088 \
  <<< "$(cat ksql/init.sql)"

# 4. Chạy simulator
docker compose up -d simulator

# 5. Kiểm tra data đang chảy
docker compose exec ksqldb-cli ksql http://ksqldb-server:8088
# Trong KSQL CLI:
# > SELECT * FROM bts_kpi_enriched EMIT CHANGES LIMIT 10;
# > SELECT quality_status, COUNT(*) FROM bts_kpi_enriched
#     GROUP BY quality_status EMIT CHANGES;
```

---

Sau khi `SELECT * FROM bts_kpi_enriched EMIT CHANGES` hiển thị dữ liệu chảy liên tục là Phase 1 hoàn thành. Muốn mình đi tiếp vào Phase 2 (Medallion Lakehouse) không?