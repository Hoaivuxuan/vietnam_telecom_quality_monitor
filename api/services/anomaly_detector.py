from dataclasses import dataclass

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass
class AnomalyRule:
    name: str
    metric: str
    warning: float
    critical: float
    window_h: int = 1


RULES = [
    AnomalyRule("high_latency", "avg_latency_ms", warning=80, critical=150),
    AnomalyRule("packet_loss", "avg_packet_loss_pct", warning=1.5, critical=3.0),
    AnomalyRule("low_throughput", "avg_throughput_mbps", warning=20.0, critical=10.0),
]


async def detect_anomalies(db: AsyncSession) -> list[dict]:
    """
    Chạy tất cả rules trên dữ liệu giờ gần nhất.
    Trả về list anomaly events đã được phân loại severity.
    """
    anomalies: list[dict] = []

    for rule in RULES:
        is_low_threshold = "low" in rule.name

        if is_low_threshold:
            severity_expr = f"""
                CASE
                    WHEN {rule.metric} <= CAST(:critical AS DOUBLE PRECISION) THEN 'CRITICAL'
                    WHEN {rule.metric} <= CAST(:warning AS DOUBLE PRECISION)  THEN 'WARNING'
                END
            """
            filter_expr = f"{rule.metric} <= CAST(:warning AS DOUBLE PRECISION)"
        else:
            severity_expr = f"""
                CASE
                    WHEN {rule.metric} >= CAST(:critical AS DOUBLE PRECISION) THEN 'CRITICAL'
                    WHEN {rule.metric} >= CAST(:warning AS DOUBLE PRECISION)  THEN 'WARNING'
                END
            """
            filter_expr = f"{rule.metric} >= CAST(:warning AS DOUBLE PRECISION)"

        sql = text(f"""
            SELECT
                station_id,
                province,
                NOW()               AS detected_at,
                CAST(:anomaly_type AS TEXT)             AS anomaly_type,
                {rule.metric}       AS metric_value,
                CAST(:warning AS DOUBLE PRECISION)      AS threshold,
                {severity_expr}     AS severity
            FROM gold.fact_kpi
            WHERE date_day >= CURRENT_DATE - 1
              AND hour_of_day = EXTRACT(HOUR FROM NOW() - INTERVAL '1 hour')
              AND {filter_expr}
            ORDER BY {rule.metric} {'ASC' if is_low_threshold else 'DESC'}
            LIMIT 20
        """)

        result = await db.execute(
            sql,
            {
                "anomaly_type": rule.name,
                "warning": rule.warning,
                "critical": rule.critical,
            },
        )
        anomalies.extend([dict(row._mapping) for row in result])

    return anomalies
