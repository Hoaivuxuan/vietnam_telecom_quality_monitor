import random
from datetime import datetime, timezone

import numpy as np

from models import BTSKpiEvent

STATIONS = [
    {"id": f"BTS_HN_{i:03d}", "province": "Ha Noi", "network": random.choice(["4G", "5G"])}
    for i in range(1, 21)
] + [
    {"id": f"BTS_HCM_{i:03d}", "province": "Ho Chi Minh", "network": random.choice(["4G", "5G"])}
    for i in range(1, 11)
]


def _utc_iso_z() -> str:
    """Chuỗi thời gian tương thích KSQL TIMESTAMP_FORMAT (không microsecond)."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def generate_kpi(station: dict) -> BTSKpiEvent:
    # Latency: log-normal, mean ~35ms, thỉnh thoảng spike
    is_degraded = random.random() < 0.05
    latency = (
        np.random.lognormal(mean=4.5, sigma=0.8)
        if is_degraded
        else np.random.lognormal(mean=3.4, sigma=0.3)
    )

    # Packet loss tương quan với degradation
    packet_loss = (
        np.random.exponential(scale=2.0)
        if is_degraded
        else abs(np.random.normal(0.3, 0.2))
    )

    # Throughput: 5G cao hơn 4G
    base_throughput = 200 if station["network"] == "5G" else 60
    throughput = abs(np.random.normal(base_throughput, base_throughput * 0.25))

    return BTSKpiEvent(
        station_id=station["id"],
        province=station["province"],
        network_type=station["network"],
        event_ts=_utc_iso_z(),
        latency_ms=round(min(float(latency), 500.0), 2),
        packet_loss_pct=round(min(float(packet_loss), 10.0), 3),
        throughput_mbps=round(float(throughput), 2),
        signal_strength_dbm=round(float(np.random.uniform(-110, -50)), 1),
        connected_users=int(np.random.poisson(lam=150)),
    )
