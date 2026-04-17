Bắt đầu với kiến trúc Phase 3 trước.Phase 3 có 4 phần chính: FastAPI, Anomaly Detection, Telegram Alert, và Superset. Đi vào từng phần:

---

## Cấu trúc thư mục bổ sung

```
telecom-quality-monitor/
├── ...phase1+2...
├── api/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py
│   ├── config.py
│   ├── database.py
│   ├── models.py           # SQLAlchemy models
│   ├── schemas.py          # Pydantic response schemas
│   ├── routers/
│   │   ├── kpi.py
│   │   ├── anomaly.py
│   │   └── station.py
│   └── services/
│       ├── anomaly_detector.py
│       └── telegram_notifier.py
└── superset/
    └── docker-compose-superset.yml
```

---

## Task 1 — FastAPI: Setup & Database

`api/config.py`:
```python
import os
from functools import lru_cache
from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    pg_host:         str = "postgres"
    pg_port:         int = 5432
    pg_user:         str = "telecom"
    pg_password:     str = "telecom123"
    pg_db:           str = "telecom_dw"
    telegram_token:  str = ""
    telegram_chat_id: str = ""

    @property
    def database_url(self) -> str:
        return (f"postgresql+asyncpg://{self.pg_user}:{self.pg_password}"
                f"@{self.pg_host}:{self.pg_port}/{self.pg_db}")

    class Config:
        env_file = ".env"

@lru_cache
def get_settings() -> Settings:
    return Settings()
```

`api/database.py`:
```python
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker, DeclarativeBase
from config import get_settings

settings = get_settings()
engine   = create_async_engine(settings.database_url, echo=False, pool_size=10)
AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

class Base(DeclarativeBase):
    pass

async def get_db():
    async with AsyncSessionLocal() as session:
        yield session
```

`api/schemas.py`:
```python
from pydantic import BaseModel
from datetime import datetime, date
from typing import Optional

class KpiSummaryResponse(BaseModel):
    station_id:        str
    province:          str
    network_type:      str
    region_name:       str
    date_day:          date
    hour_of_day:       int
    traffic_period:    str
    event_count:       int
    avg_latency_ms:    float
    max_latency_ms:    float
    p95_latency_ms:    float
    avg_packet_loss_pct: float
    avg_throughput_mbps: float
    avg_connected_users: float
    pct_normal:        float
    pct_degraded:      float

class StationResponse(BaseModel):
    station_id:   str
    province:     str
    network_type: str
    region_code:  str
    region_name:  str

class AnomalyResponse(BaseModel):
    station_id:    str
    province:      str
    detected_at:   datetime
    anomaly_type:  str     # "high_latency" | "packet_loss" | "low_throughput"
    metric_value:  float
    threshold:     float
    severity:      str     # "WARNING" | "CRITICAL"

class HealthResponse(BaseModel):
    status:  str
    version: str = "1.0.0"
    db:      str
```

---

## Task 2 — FastAPI: Routers

`api/routers/kpi.py`:
```python
from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import text
from datetime import date, timedelta
from typing import Optional
from database import get_db
from schemas import KpiSummaryResponse

router = APIRouter(prefix="/kpi", tags=["KPI"])

@router.get("/summary", response_model=list[KpiSummaryResponse])
async def get_kpi_summary(
    from_date:    date = Query(default_factory=lambda: date.today() - timedelta(days=1)),
    to_date:      date = Query(default_factory=date.today),
    province:     Optional[str] = None,
    network_type: Optional[str] = None,
    limit:        int  = Query(default=100, le=1000),
    db: AsyncSession = Depends(get_db),
):
    """Lấy KPI summary theo khoảng thời gian, có thể filter theo tỉnh/loại mạng."""
    filters = ["f.date_day BETWEEN :from_date AND :to_date"]
    params  = {"from_date": from_date, "to_date": to_date, "limit": limit}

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
    days:       int = Query(default=7, le=30),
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
```

`api/routers/station.py`:
```python
from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import text
from typing import Optional
from database import get_db
from schemas import StationResponse

router = APIRouter(prefix="/stations", tags=["Stations"])

@router.get("/", response_model=list[StationResponse])
async def list_stations(
    province:     Optional[str] = None,
    network_type: Optional[str] = None,
    db: AsyncSession = Depends(get_db),
):
    filters = ["1=1"]
    params  = {}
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
```

---

## Task 3 — Anomaly Detection + Telegram Alert

`api/services/anomaly_detector.py`:
```python
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import text

@dataclass
class AnomalyRule:
    name:      str
    metric:    str
    warning:   float
    critical:  float
    window_h:  int = 1      # nhìn lại N giờ

RULES = [
    AnomalyRule("high_latency",    "avg_latency_ms",      warning=80,   critical=150),
    AnomalyRule("packet_loss",     "avg_packet_loss_pct", warning=1.5,  critical=3.0),
    AnomalyRule("low_throughput",  "avg_throughput_mbps", warning=20.0, critical=10.0),
]

async def detect_anomalies(db: AsyncSession) -> list[dict]:
    """
    Chạy tất cả rules trên dữ liệu giờ gần nhất.
    Trả về list anomaly events đã được phân loại severity.
    """
    anomalies = []

    for rule in RULES:
        # Threshold logic: low_throughput thì cảnh báo khi giá trị THẤP
        is_low_threshold = "low" in rule.name

        if is_low_threshold:
            severity_expr = f"""
                CASE
                    WHEN {rule.metric} <= :critical THEN 'CRITICAL'
                    WHEN {rule.metric} <= :warning  THEN 'WARNING'
                END
            """
            filter_expr = f"{rule.metric} <= :warning"
        else:
            severity_expr = f"""
                CASE
                    WHEN {rule.metric} >= :critical THEN 'CRITICAL'
                    WHEN {rule.metric} >= :warning  THEN 'WARNING'
                END
            """
            filter_expr = f"{rule.metric} >= :warning"

        sql = text(f"""
            SELECT
                station_id,
                province,
                NOW()               AS detected_at,
                :anomaly_type       AS anomaly_type,
                {rule.metric}       AS metric_value,
                :warning            AS threshold,
                {severity_expr}     AS severity
            FROM gold.fact_kpi
            WHERE date_day >= CURRENT_DATE - 1
              AND hour_of_day = EXTRACT(HOUR FROM NOW() - INTERVAL '1 hour')
              AND {filter_expr}
            ORDER BY {rule.metric} {'ASC' if is_low_threshold else 'DESC'}
            LIMIT 20
        """)

        result = await db.execute(sql, {
            "anomaly_type": rule.name,
            "warning":      rule.warning,
            "critical":     rule.critical,
        })
        anomalies.extend([dict(row._mapping) for row in result])

    return anomalies
```

`api/services/telegram_notifier.py`:
```python
import httpx
import logging
from config import get_settings

logger   = logging.getLogger(__name__)
settings = get_settings()

SEVERITY_EMOJI = {"CRITICAL": "🔴", "WARNING": "🟡"}

async def send_anomaly_alert(anomalies: list[dict]) -> bool:
    """Gom nhóm anomalies và gửi một tin nhắn duy nhất tránh spam."""
    if not anomalies or not settings.telegram_token:
        return False

    # Group theo severity
    critical = [a for a in anomalies if a["severity"] == "CRITICAL"]
    warning  = [a for a in anomalies if a["severity"] == "WARNING"]

    lines = ["*Telecom Quality Alert*\n"]

    if critical:
        lines.append(f"🔴 *CRITICAL* ({len(critical)} stations)")
        for a in critical[:5]:  # top 5
            lines.append(
                f"  • `{a['station_id']}` — {a['anomaly_type']}: "
                f"{a['metric_value']:.1f}"
            )
        if len(critical) > 5:
            lines.append(f"  _...and {len(critical)-5} more_")

    if warning:
        lines.append(f"\n🟡 *WARNING* ({len(warning)} stations)")
        for a in warning[:3]:
            lines.append(
                f"  • `{a['station_id']}` — {a['anomaly_type']}: "
                f"{a['metric_value']:.1f}"
            )

    message = "\n".join(lines)
    url     = f"https://api.telegram.org/bot{settings.telegram_token}/sendMessage"

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(url, json={
                "chat_id":    settings.telegram_chat_id,
                "text":       message,
                "parse_mode": "Markdown",
            })
            resp.raise_for_status()
            logger.info(f"Telegram alert sent: {len(anomalies)} anomalies")
            return True
    except Exception as e:
        logger.error(f"Telegram send failed: {e}")
        return False
```

`api/routers/anomaly.py`:
```python
from fastapi import APIRouter, Depends, BackgroundTasks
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

    # Chỉ alert nếu có ít nhất 1 CRITICAL
    has_critical = any(a["severity"] == "CRITICAL" for a in anomalies)
    if has_critical:
        background_tasks.add_task(send_anomaly_alert, anomalies)

    return anomalies


@router.post("/test-alert")
async def test_alert():
    """Endpoint để test Telegram alert đang hoạt động."""
    from services.telegram_notifier import send_anomaly_alert
    ok = await send_anomaly_alert([{
        "station_id":   "BTS_HN_001",
        "province":     "Ha Noi",
        "detected_at":  "2025-04-14T10:00:00",
        "anomaly_type": "high_latency",
        "metric_value": 250.5,
        "threshold":    150.0,
        "severity":     "CRITICAL",
    }])
    return {"sent": ok}
```

---

## Task 4 — FastAPI: Main App

`api/main.py`:
```python
from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from database import engine, Base
from routers import kpi, station, anomaly
from schemas import HealthResponse
from config import get_settings

settings = get_settings()

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Tạo tables nếu chưa có (dùng cho anomaly_log nếu cần)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield
    await engine.dispose()

app = FastAPI(
    title="Telecom Quality Monitor API",
    description="API giám sát chất lượng mạng viễn thông — Phase 3",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],    # restrict trong production
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(kpi.router)
app.include_router(station.router)
app.include_router(anomaly.router)

@app.get("/health", response_model=HealthResponse, tags=["System"])
async def health():
    from database import engine
    try:
        async with engine.connect() as conn:
            await conn.execute(__import__("sqlalchemy").text("SELECT 1"))
        db_status = "ok"
    except Exception:
        db_status = "error"
    return HealthResponse(status="ok", db=db_status)
```

`api/requirements.txt`:
```
fastapi==0.109.0
uvicorn[standard]==0.27.0
sqlalchemy[asyncio]==2.0.25
asyncpg==0.29.0
pydantic-settings==2.1.0
httpx==0.26.0
```

`api/Dockerfile`:
```dockerfile
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--reload"]
```

---

## Task 5 — Superset: Cấu hình & Các Charts chính

Superset dùng trực tiếp qua Docker, kết nối vào PostgreSQL Gold layer.

`superset/docker-compose-superset.yml`:
```yaml
version: "3.8"
services:
  superset:
    image: apache/superset:3.1.0
    ports:
      - "8088:8088"
    environment:
      SUPERSET_SECRET_KEY: "change-this-in-production-32chars"
      SQLALCHEMY_DATABASE_URI: "postgresql+psycopg2://telecom:telecom123@postgres:5432/telecom_dw"
    depends_on: [postgres]
    networks:
      - telecom-net
    command: >
      bash -c "
        superset db upgrade &&
        superset fab create-admin
          --username admin --password admin
          --firstname Admin --lastname User
          --email admin@example.com &&
        superset init &&
        superset run -h 0.0.0.0 -p 8088
      "

networks:
  telecom-net:
    external: true
```

Sau khi Superset chạy, vào `http://localhost:8088` và tạo database connection:

```
Settings → Database Connections → + Database
SQLAlchemy URI: postgresql+psycopg2://telecom:telecom123@postgres:5432/telecom_dw
Display name: Telecom Gold DW
```

Sau đó tạo **4 charts quan trọng** cho dashboard:

**Chart 1 — Latency heatmap theo giờ × trạm:**
```sql
SELECT
    station_id,
    hour_of_day,
    ROUND(AVG(avg_latency_ms)::numeric, 1) AS latency
FROM gold.fact_kpi
WHERE date_day >= CURRENT_DATE - 7
GROUP BY station_id, hour_of_day
ORDER BY station_id, hour_of_day
```
→ Chart type: `Heatmap`, Rows: `station_id`, Columns: `hour_of_day`, Metric: `latency`

**Chart 2 — Time-series latency + packet loss:**
```sql
SELECT
    date_day + (hour_of_day || ' hour')::interval AS ts,
    network_type,
    ROUND(AVG(avg_latency_ms)::numeric, 2)      AS avg_latency,
    ROUND(AVG(avg_packet_loss_pct)::numeric, 3) AS avg_pkt_loss
FROM gold.fact_kpi
WHERE date_day >= CURRENT_DATE - 3
GROUP BY 1, 2
ORDER BY 1
```
→ Chart type: `Mixed Chart` (Line + Bar), x-axis: `ts`, group by: `network_type`

**Chart 3 — Pie chart trạng thái chất lượng:**
```sql
SELECT
    CASE
        WHEN AVG(pct_degraded) >= 10 THEN 'Degraded (>=10%)'
        WHEN AVG(pct_degraded) >= 3  THEN 'Warning (3-10%)'
        ELSE 'Normal (<3%)'
    END AS quality_tier,
    COUNT(DISTINCT station_id) AS station_count
FROM gold.fact_kpi
WHERE date_day = CURRENT_DATE - 1
GROUP BY quality_tier
```
→ Chart type: `Pie Chart`

**Chart 4 — Bảng Top 10 trạm tệ nhất:**
```sql
SELECT
    station_id,
    province,
    network_type,
    ROUND(AVG(avg_latency_ms)::numeric, 1)      AS avg_latency,
    ROUND(MAX(max_latency_ms)::numeric, 1)      AS peak_latency,
    ROUND(AVG(avg_packet_loss_pct)::numeric, 2) AS avg_pkt_loss,
    ROUND(AVG(pct_degraded)::numeric, 1)        AS pct_degraded
FROM gold.fact_kpi
WHERE date_day >= CURRENT_DATE - 1
GROUP BY station_id, province, network_type
ORDER BY avg_latency DESC
LIMIT 10
```
→ Chart type: `Table` với conditional formatting: `avg_latency > 80` → đỏ

Gom 4 charts vào một Dashboard tên `Telecom Network Quality`, thêm filter `Date Range` và `Province` dùng chung cho tất cả charts.

---

## Task 6 — Docker Compose: bổ sung api service

Thêm vào `docker-compose.yml`:
```yaml
  api:
    build: ./api
    ports:
      - "8000:8000"
    depends_on: [postgres]
    environment:
      PG_HOST:           postgres
      PG_USER:           telecom
      PG_PASSWORD:       telecom123
      PG_DB:             telecom_dw
      TELEGRAM_TOKEN:    "${TELEGRAM_TOKEN}"
      TELEGRAM_CHAT_ID:  "${TELEGRAM_CHAT_ID}"
    restart: unless-stopped
```

`.env` (thêm vào file có sẵn):
```
TELEGRAM_TOKEN=your_bot_token_from_botfather
TELEGRAM_CHAT_ID=your_chat_id
```

---

## Kiểm tra toàn bộ Phase 3

```bash
# 1. Build và start api service
docker compose up -d api

# 2. Swagger UI — xem tất cả endpoints
open http://localhost:8000/docs

# 3. Test các endpoint chính
curl "http://localhost:8000/health"
curl "http://localhost:8000/kpi/summary?from_date=2025-04-13&to_date=2025-04-14"
curl "http://localhost:8000/kpi/degraded?threshold_pct=5"
curl "http://localhost:8000/anomalies/"
curl -X POST "http://localhost:8000/anomalies/test-alert"

# 4. Start Superset
docker compose -f superset/docker-compose-superset.yml up -d
open http://localhost:8088  # admin/admin

# 5. Verify Airflow DAG cũng trigger anomaly check
# Trong medallion_pipeline.py thêm task sau dbt_test:
# check_anomalies >> notify_success
```

---

Phase 3 hoàn thành khi:
- `http://localhost:8000/docs` hiển thị đầy đủ Swagger UI
- `http://localhost:8088` có dashboard với 4 charts đang hiển thị data thực
- Telegram nhận được tin nhắn khi gọi `/anomalies/test-alert`

Muốn đi tiếp Phase 4 (README, architecture doc, GitHub repo chuẩn CV) không?