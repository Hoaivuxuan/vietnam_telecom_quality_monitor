{{ config(
    materialized="table",
    indexes=[
        {"columns": ["station_id", "time_hour"]},
        {"columns": ["date_day"]},
    ],
) }}

SELECT
    kpi.station_id,
    dt.time_hour,
    dt.date_day,
    st.province,
    st.network_type,
    st.region_name,
    dt.hour_of_day,
    dt.traffic_period,
    dt.is_weekend,
    COUNT(*) AS event_count,
    ROUND(AVG(kpi.latency_ms)::NUMERIC, 2) AS avg_latency_ms,
    ROUND(MAX(kpi.latency_ms)::NUMERIC, 2) AS max_latency_ms,
    ROUND(
        (PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY kpi.latency_ms))::NUMERIC,
        2
    ) AS p95_latency_ms,
    ROUND(AVG(kpi.packet_loss_pct)::NUMERIC, 3) AS avg_packet_loss_pct,
    ROUND(AVG(kpi.throughput_mbps)::NUMERIC, 2) AS avg_throughput_mbps,
    ROUND(AVG(kpi.connected_users)::NUMERIC, 0) AS avg_connected_users,
    ROUND(
        100.0
        * SUM(CASE WHEN kpi.quality_status = 'NORMAL' THEN 1 ELSE 0 END)
        / NULLIF(COUNT(*), 0),
        2
    ) AS pct_normal,
    ROUND(
        100.0
        * SUM(CASE WHEN kpi.quality_status = 'DEGRADED' THEN 1 ELSE 0 END)
        / NULLIF(COUNT(*), 0),
        2
    ) AS pct_degraded,
    CURRENT_TIMESTAMP AS loaded_at
FROM {{ ref("stg_kpi") }} AS kpi
JOIN {{ ref("dim_station") }} AS st USING (station_id)
JOIN {{ ref("dim_time") }} AS dt
    ON DATE_TRUNC('hour', kpi.event_time) = dt.time_hour
GROUP BY
    kpi.station_id,
    dt.time_hour,
    dt.date_day,
    st.province,
    st.network_type,
    st.region_name,
    dt.hour_of_day,
    dt.traffic_period,
    dt.is_weekend
