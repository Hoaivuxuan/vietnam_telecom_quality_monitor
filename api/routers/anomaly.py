from datetime import datetime, timezone

from fastapi import APIRouter, BackgroundTasks, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_db
from schemas import AnomalyResponse
from services.anomaly_detector import detect_anomalies
from services.telegram_notifier import send_anomaly_alert

router = APIRouter(prefix="/anomalies", tags=["Anomalies"])


@router.get("/", response_model=list[AnomalyResponse])
async def get_anomalies(
    background_tasks: BackgroundTasks,
    db: AsyncSession = Depends(get_db),
):
    """
    Detect anomalies real-time từ Gold layer.
    Nếu có anomaly CRITICAL → trigger Telegram alert ở background.
    """
    anomalies = await detect_anomalies(db)

    has_critical = any(a.get("severity") == "CRITICAL" for a in anomalies)
    if has_critical:
        background_tasks.add_task(send_anomaly_alert, anomalies)

    return anomalies


@router.post("/test-alert")
async def test_alert():
    """Endpoint để test Telegram alert đang hoạt động."""
    ok = await send_anomaly_alert(
        [
            {
                "station_id": "BTS_HN_001",
                "province": "Ha Noi",
                "detected_at": datetime.now(timezone.utc),
                "anomaly_type": "high_latency",
                "metric_value": 250.5,
                "threshold": 150.0,
                "severity": "CRITICAL",
            }
        ]
    )
    return {"sent": ok}
