-- Stream thô từ Kafka topic (JSON Schema Registry)
CREATE STREAM IF NOT EXISTS bts_kpi_raw (
    station_id          VARCHAR KEY,
    province            VARCHAR,
    network_type        VARCHAR,
    event_ts            VARCHAR,
    latency_ms          DOUBLE,
    packet_loss_pct     DOUBLE,
    throughput_mbps     DOUBLE,
    signal_strength_dbm DOUBLE,
    connected_users     INT
) WITH (
    KAFKA_TOPIC = 'bts.kpi.raw',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'JSON_SR',
    TIMESTAMP = 'event_ts',
    TIMESTAMP_FORMAT = 'yyyy-MM-dd''T''HH:mm:ss''Z'''
);

-- Enrich + phân loại chất lượng (chạy lần đầu; chạy lại cần DROP STREAM trước)
CREATE STREAM bts_kpi_enriched AS
SELECT
    station_id,
    province,
    network_type,
    event_ts,
    latency_ms,
    packet_loss_pct,
    throughput_mbps,
    signal_strength_dbm,
    connected_users,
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

-- Aggregation cửa sổ 1 phút (GROUP BY một cột KEY để tương thích KEY_FORMAT=KAFKA)
CREATE TABLE bts_kpi_1min AS
SELECT
    station_id,
    LATEST_BY_OFFSET(network_type) AS network_type,
    COUNT(*) AS event_count,
    AVG(latency_ms) AS avg_latency,
    MAX(latency_ms) AS max_latency,
    AVG(packet_loss_pct) AS avg_packet_loss,
    AVG(throughput_mbps) AS avg_throughput
FROM bts_kpi_enriched
WINDOW TUMBLING (SIZE 1 MINUTE)
GROUP BY station_id
EMIT FINAL;
