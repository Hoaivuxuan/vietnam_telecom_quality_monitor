from pydantic import BaseModel, Field


class BTSKpiEvent(BaseModel):
    station_id: str
    province: str
    network_type: str  # "4G" | "5G"
    event_ts: str = Field(
        ...,
        description="ISO 8601 UTC, ví dụ 2026-04-14T10:30:00Z",
    )
    latency_ms: float
    packet_loss_pct: float
    throughput_mbps: float
    signal_strength_dbm: float
    connected_users: int
