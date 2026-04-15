{{ config(materialized="table") }}

SELECT DISTINCT
    DATE_TRUNC('hour', event_time) AS time_hour,
    DATE(event_time) AS date_day,
    EXTRACT(HOUR FROM event_time)::INT AS hour_of_day,
    EXTRACT(DOW FROM event_time)::INT AS day_of_week,
    EXTRACT(MONTH FROM event_time)::INT AS month_num,
    EXTRACT(YEAR FROM event_time)::INT AS year_num,
    TO_CHAR(event_time, 'Day') AS day_name,
    CASE
        WHEN EXTRACT(DOW FROM event_time) IN (0, 6) THEN TRUE
        ELSE FALSE
    END AS is_weekend,
    CASE
        WHEN EXTRACT(HOUR FROM event_time) BETWEEN 7 AND 9 THEN 'morning_peak'
        WHEN EXTRACT(HOUR FROM event_time) BETWEEN 17 AND 20 THEN 'evening_peak'
        ELSE 'off_peak'
    END AS traffic_period
FROM {{ ref("stg_kpi") }}
