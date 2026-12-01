import asyncio
import os

import structlog
from prometheus_client import start_http_server

from app.core.metrics import (
    REDIS_CONSUMER_GROUP_PENDING,
    REDIS_DEFERRED_ZSET_SIZE,
    REDIS_STREAM_LENGTH,
)
from app.core.redis_client import redis_client

structlog.configure(
    processors=[
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.JSONRenderer(),
    ]
)
base_logger = structlog.get_logger()

POLL_INTERVAL_S = 5
STREAMS = ("webhook_events", "webhook_retry", "webhook_dlq")
DEFERRED_ZSET_KEY = "deferred"
CONSUMER_GROUPS = (
    ("webhook_events", "delivery_workers"),
    ("webhook_events", "ingestion_workers"),
    ("webhook_results", "results_ingestion_workers"),
)


async def collect_once() -> None:
    """Fetch Redis stream lengths, deferred ZSET size, and XPENDING counts in one pipeline round-trip."""
    async with redis_client.pipeline(transaction=False) as pipe:
        for stream in STREAMS:
            pipe.xlen(stream)
        pipe.zcard(DEFERRED_ZSET_KEY)
        for stream, group in CONSUMER_GROUPS:
            pipe.xpending(stream, group)
        results = await pipe.execute(raise_on_error=False)

    stream_results = results[: len(STREAMS)]
    zset_result = results[len(STREAMS)]
    pending_results = results[len(STREAMS) + 1 :]

    for res in (*stream_results, zset_result):
        if isinstance(res, Exception):
            raise res

    for stream, length in zip(STREAMS, stream_results, strict=True):
        REDIS_STREAM_LENGTH.labels(stream=stream).set(length)
    REDIS_DEFERRED_ZSET_SIZE.set(zset_result)

    for (stream, group), pending_info in zip(CONSUMER_GROUPS, pending_results, strict=True):
        pending_count = 0 if isinstance(pending_info, Exception) else int(pending_info["pending"])
        REDIS_CONSUMER_GROUP_PENDING.labels(stream=stream, group=group).set(pending_count)


async def collector_loop() -> None:
    """Periodically poll Redis and publish queue depth gauges."""
    base_logger.info("starting_redis_metrics_collector", poll_interval_s=POLL_INTERVAL_S)
    while True:
        try:
            await collect_once()
        except Exception as exc:  # noqa: BLE001
            base_logger.error("metrics_collection_failed", error=str(exc))
        await asyncio.sleep(POLL_INTERVAL_S)


async def main() -> None:
    metrics_port = int(os.getenv("METRICS_PORT", "9101"))
    start_http_server(metrics_port)
    base_logger.info("metrics_http_server_started", port=metrics_port)
    await collector_loop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nShutdown sequence complete safely. Exiting.")
