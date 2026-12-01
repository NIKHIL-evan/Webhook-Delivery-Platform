import os
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Response
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    REGISTRY,
    CollectorRegistry,
    Counter,
    Histogram,
    generate_latest,
    multiprocess,
)
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.core.redis_client import redis_client
from app.core.telemetry import request_trace_id
from app.routers import endpoints, events, attempts, tenants, generate_key, observability

HTTP_REQUESTS_TOTAL = Counter(
    "http_requests_total",
    "Total HTTP requests processed by FastAPI",
    labelnames=["method", "path", "status"],
)

HTTP_REQUEST_DURATION_SECONDS = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency in seconds",
    labelnames=["method", "path", "status"],
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)


class PrometheusMiddleware:
    """Pure ASGI middleware recording HTTP request count and duration."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope.get("path") == "/metrics":
            await self.app(scope, receive, send)
            return

        start_time = time.perf_counter()
        status_code = 500

        async def send_wrapper(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            duration = time.perf_counter() - start_time
            route = scope.get("route")
            path_label = route.path if route is not None and hasattr(route, "path") else "unmatched"
            method = scope.get("method", "UNKNOWN")
            status_label = str(status_code)
            HTTP_REQUESTS_TOTAL.labels(method=method, path=path_label, status=status_label).inc()
            HTTP_REQUEST_DURATION_SECONDS.labels(method=method, path=path_label, status=status_label).observe(duration)


class TraceMiddleware:
    """Pure ASGI middleware: gives every HTTP request a trace ID.

    Same behavior as the old BaseHTTPMiddleware version (contextvar + X-Trace-ID
    response header), but the app runs in the SAME task: no extra tasks, no
    internal response pipe, no repacking. Round 2 / Task 3.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app  # the next layer, remembered once at startup

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        # Startup/shutdown ("lifespan") and websockets pass through untouched.
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        trace_id = str(uuid.uuid4())
        token = request_trace_id.set(trace_id)
        trace_header = (b"x-trace-id", trace_id.encode("latin-1"))

        # Closure: remembers `send` and `trace_header`; adds the header
        # to the first response piece (status + headers) as it goes out.
        async def send_with_trace(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = list(message.get("headers", []))
                headers.append(trace_header)
                message = {**message, "headers": headers}
            await send(message)

        try:
            await self.app(scope, receive, send_with_trace)
        finally:
            request_trace_id.reset(token)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # create redis stream and worker group
    try:
        await redis_client.xgroup_create(
            name="webhook_events",
            groupname="delivery_workers",
            id=0,
            mkstream=True
        )
    except Exception as e:
        if "BUSYGROUP" not in str(e):
            raise

    yield

    if os.getenv("PROMETHEUS_MULTIPROC_DIR"):
        multiprocess.mark_process_dead(os.getpid())


app = FastAPI(lifespan=lifespan)
app.add_middleware(TraceMiddleware)
app.add_middleware(PrometheusMiddleware)
app.include_router(endpoints.router)
app.include_router(events.router)
app.include_router(attempts.router)
app.include_router(tenants.router)
app.include_router(generate_key.router)
app.include_router(observability.router)


@app.get("/metrics", include_in_schema=False)
async def metrics_endpoint() -> Response:
    """Expose Prometheus metrics (aggregated across Uvicorn workers when multiprocess is enabled)."""
    if os.getenv("PROMETHEUS_MULTIPROC_DIR"):
        registry = CollectorRegistry()
        multiprocess.MultiProcessCollector(registry)
        data = generate_latest(registry)
    else:
        data = generate_latest(REGISTRY)
    return Response(content=data, media_type=CONTENT_TYPE_LATEST)