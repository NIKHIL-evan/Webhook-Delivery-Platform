from fastapi import APIRouter, Depends, Response
from app.core.redis_client import redis_client
from app.core.database import get_db
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import text
import time
from datetime import datetime, timezone

router = APIRouter(tags=["observability"])

@router.get("/health/details")
async def detailed_health(
    response: Response,
    db: AsyncSession = Depends(get_db)
):
    health_status = {
        "status": "healthy",
        "postgres": "unknown",
        "redis": "unknown",
        "worker_loop": "unknown",
        "retry_loop": "unknown"
    }

    postgres_status = "down"
    redis_status = "down"
    workers_status = "down"
    retry_scheduler_status = "down"

    try:
        await db.execute(text("SELECT 1"))
        postgres_status = "up"
        health_status["postgres"] = postgres_status
    except Exception:
        health_status["postgres"] = "down"

    try:
        await redis_client.ping()
        redis_status = "up"
        health_status["redis"] = redis_status
    except Exception:
        health_status["redis"] = "down"

    if redis_status == "up":
        # Check any delivery worker
        worker_last_seen = await redis_client.get("worker:delivery-1:last_seen")
        if worker_last_seen is not None and time.time() - float(worker_last_seen) <= 30:
            workers_status = "up"
            health_status["worker_loop"] = "up"

        retry_scheduler_last_seen = await redis_client.get("retry_scheduler:last_seen")
        if retry_scheduler_last_seen is not None and time.time() - float(retry_scheduler_last_seen) <= 30:
            retry_scheduler_status = "up"
            health_status["retry_loop"] = "up"

    if postgres_status == "down" or redis_status == "down":
        health_status["status"] = "unhealthy"
    elif workers_status == "down" or retry_scheduler_status == "down":
        health_status["status"] = "degraded"
    else:
        health_status["status"] = "healthy"

    response.status_code = 503 if health_status["status"] == "unhealthy" else 200
    health_status["timestamp"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    return health_status