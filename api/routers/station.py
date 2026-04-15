from typing import Optional

from fastapi import APIRouter, Depends
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_db
from schemas import StationResponse

router = APIRouter(prefix="/stations", tags=["Stations"])


@router.get("/", response_model=list[StationResponse])
async def list_stations(
    province: Optional[str] = None,
    network_type: Optional[str] = None,
    db: AsyncSession = Depends(get_db),
):
    filters = ["1=1"]
    params: dict = {}
    if province:
        filters.append("province ILIKE :province")
        params["province"] = f"%{province}%"
    if network_type:
        filters.append("network_type = :network_type")
        params["network_type"] = network_type.upper()

    sql = text(f"""
        SELECT station_id, province, network_type, region_code, region_name
        FROM gold.dim_station
        WHERE {' AND '.join(filters)}
        ORDER BY region_name, station_id
    """)
    result = await db.execute(sql, params)
    return [dict(row._mapping) for row in result]
