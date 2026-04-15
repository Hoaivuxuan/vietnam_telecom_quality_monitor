from datetime import date, datetime

from pydantic import BaseModel


class KpiSummaryResponse(BaseModel):
    station_id: str
    province: str
    network_type: str
    region_name: str
    date_day: date
    hour_of_day: int
    traffic_period: str
    event_count: int
    avg_latency_ms: float
    max_latency_ms: float
    p95_latency_ms: float
    avg_packet_loss_pct: float
    avg_throughput_mbps: float
    avg_connected_users: float
    pct_normal: float
    pct_degraded: float


class StationResponse(BaseModel):
    station_id: str
    province: str
    network_type: str
    region_code: str
    region_name: str


class AnomalyResponse(BaseModel):
    station_id: str
    province: str
    detected_at: datetime
    anomaly_type: str
    metric_value: float
    threshold: float
    severity: str


class HealthResponse(BaseModel):
    status: str
    version: str = "1.0.0"
    db: str
