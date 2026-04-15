{{ config(materialized="view") }}

SELECT
    station_id,
    province,
    network_type,
    event_time,
    date_partition,
    hour_partition,
    latency_ms,
    packet_loss_pct,
    throughput_mbps,
    signal_strength_dbm,
    connected_users,
    quality_status
FROM {{ source("silver", "bts_kpi") }}
WHERE event_time IS NOT NULL
