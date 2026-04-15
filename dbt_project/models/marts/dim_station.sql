{{ config(materialized="table", unique_key="station_id") }}

SELECT DISTINCT ON (station_id)
    station_id,
    province,
    network_type,
    SPLIT_PART(station_id, '_', 2) AS region_code,
    CASE SPLIT_PART(station_id, '_', 2)
        WHEN 'HN' THEN 'Miền Bắc'
        WHEN 'HCM' THEN 'Miền Nam'
        WHEN 'DN' THEN 'Miền Trung'
        ELSE 'Khác'
    END AS region_name,
    CURRENT_TIMESTAMP AS updated_at
FROM {{ ref("stg_kpi") }}
ORDER BY station_id, event_time DESC
