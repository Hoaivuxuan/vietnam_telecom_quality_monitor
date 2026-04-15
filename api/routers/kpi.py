from datetime import date, timedelta
from typing import Optional

from fastapi import APIRouter, Depends, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_db
from schemas import KpiSummaryResponse

router = APIRouter(prefix="/kpi", tags=["KPI"])


@router.get("/summary", response_model=list[KpiSummaryResponse])
async def get_kpi_summary(
    from_date: date = Query(default_factory=lambda: date.today() - timedelta(days=1)),
    to_date: date = Query(default_factory=date.today),
    province: Optional[str] = None,
    network_type: Optional[str] = None,
    limit: int = Query(default=100, le=1000),
    db: AsyncSession = Depends(get_db),
):
    """Lấy KPI summary theo khoảng thời gian, có thể filter theo tỉnh/loại mạng."""
    filters = ["f.date_day BETWEEN :from_date AND :to_date"]
    params: dict = {"from_date": from_date, "to_date": to_date, "limit": limit}

    if province:
        filters.append("f.province ILIKE :province")
        params["province"] = f"%{province}%"
    if network_type:
        filters.append("f.network_type = :network_type")
        params["network_type"] = network_type.upper()

    where = " AND ".join(filters)
    sql = text(f"""
        SELECT station_id, province, network_type, region_name,
               date_day, hour_of_day, traffic_period, event_count,
               avg_latency_ms, max_latency_ms, p95_latency_ms,
               avg_packet_loss_pct, avg_throughput_mbps,
               avg_connected_users, pct_normal, pct_degraded
        FROM gold.fact_kpi f
        WHERE {where}
        ORDER BY date_day DESC, hour_of_day DESC
        LIMIT :limit
    """)
    result = await db.execute(sql, params)
    return [dict(row._mapping) for row in result]


@router.get("/station/{station_id}", response_model=list[KpiSummaryResponse])
async def get_station_kpi(
    station_id: str,
    days: int = Query(default=7, le=30),
    db: AsyncSession = Depends(get_db),
):
    """Lịch sử KPI của một trạm BTS cụ thể."""
    sql = text("""
        SELECT station_id, province, network_type, region_name,
               date_day, hour_of_day, traffic_period, event_count,
               avg_latency_ms, max_latency_ms, p95_latency_ms,
               avg_packet_loss_pct, avg_throughput_mbps,
               avg_connected_users, pct_normal, pct_degraded
        FROM gold.fact_kpi
        WHERE station_id = :station_id
          AND date_day >= CURRENT_DATE - :days
        ORDER BY date_day DESC, hour_of_day DESC
    """)
    result = await db.execute(sql, {"station_id": station_id, "days": days})
    return [dict(row._mapping) for row in result]


@router.get("/degraded", response_model=list[KpiSummaryResponse])
async def get_degraded_stations(
    threshold_pct: float = Query(default=10.0, description="% degraded tối thiểu"),
    db: AsyncSession = Depends(get_db),
):
    """Các trạm có tỷ lệ DEGRADED cao nhất trong 24 giờ qua."""
    sql = text("""
        SELECT station_id, province, network_type, region_name,
               date_day, hour_of_day, traffic_period, event_count,
               avg_latency_ms, max_latency_ms, p95_latency_ms,
               avg_packet_loss_pct, avg_throughput_mbps,
               avg_connected_users, pct_normal, pct_degraded
        FROM gold.fact_kpi
        WHERE date_day >= CURRENT_DATE - 1
          AND pct_degraded >= :threshold_pct
        ORDER BY pct_degraded DESC
        LIMIT 50
    """)
    result = await db.execute(sql, {"threshold_pct": threshold_pct})
    return [dict(row._mapping) for row in result]
