import logging

import httpx

from config import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()


async def send_anomaly_alert(anomalies: list[dict]) -> bool:
    """Gom nhóm anomalies và gửi một tin nhắn duy nhất tránh spam."""
    if not anomalies or not settings.telegram_token:
        return False

    critical = [a for a in anomalies if a.get("severity") == "CRITICAL"]
    warning = [a for a in anomalies if a.get("severity") == "WARNING"]

    lines = ["*Telecom Quality Alert*\n"]

    if critical:
        lines.append(f"🔴 *CRITICAL* ({len(critical)} stations)")
        for a in critical[:5]:
            lines.append(
                f"  • `{a['station_id']}` — {a['anomaly_type']}: "
                f"{float(a['metric_value']):.1f}"
            )
        if len(critical) > 5:
            lines.append(f"  _...and {len(critical) - 5} more_")

    if warning:
        lines.append(f"\n🟡 *WARNING* ({len(warning)} stations)")
        for a in warning[:3]:
            lines.append(
                f"  • `{a['station_id']}` — {a['anomaly_type']}: "
                f"{float(a['metric_value']):.1f}"
            )

    message = "\n".join(lines)
    url = f"https://api.telegram.org/bot{settings.telegram_token}/sendMessage"

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                url,
                json={
                    "chat_id": settings.telegram_chat_id,
                    "text": message,
                    "parse_mode": "Markdown",
                },
            )
            resp.raise_for_status()
            logger.info("Telegram alert sent: %s anomalies", len(anomalies))
            return True
    except Exception as e:
        logger.error("Telegram send failed: %s", e)
        return False
