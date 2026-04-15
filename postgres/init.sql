CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS silver.bts_kpi (
    station_id TEXT,
    province TEXT,
    network_type TEXT,
    event_time TIMESTAMPTZ,
    date_partition DATE,
    hour_partition INTEGER,
    latency_ms DOUBLE PRECISION,
    packet_loss_pct DOUBLE PRECISION,
    throughput_mbps DOUBLE PRECISION,
    signal_strength_dbm DOUBLE PRECISION,
    connected_users INTEGER,
    quality_status TEXT
);

CREATE INDEX IF NOT EXISTS idx_bts_kpi_date ON silver.bts_kpi (date_partition);
