#!/usr/bin/env python3
"""Export Prometheus range metrics and k6 summary into a benchmark report and JSON artifact."""

from __future__ import annotations

import argparse
from datetime import UTC, datetime
import json
import math
import os
from pathlib import Path
from typing import Any
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import urlopen

DEFAULT_PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "http://localhost:9090")
STEP = "5s"

QUERIES: list[tuple[str, str, str, str]] = [
    # (section, key, label/unit, PromQL)
    ("API Ingestion", "api_rps_by_status", "req/s", "sum by (status) (rate(http_requests_total[15s]))"),
    (
        "API Ingestion",
        "api_latency_p95_s",
        "s",
        "histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket[15s])))",
    ),
    (
        "API Ingestion",
        "api_latency_p99_s",
        "s",
        "histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket[15s])))",
    ),
    ("Delivery Workers", "delivery_rps_by_status", "req/s", "sum by (status) (rate(webhook_deliveries_total[15s]))"),
    (
        "Delivery Workers",
        "delivery_latency_p50_s",
        "s",
        "histogram_quantile(0.50, sum by (le) (rate(webhook_delivery_duration_seconds_bucket[15s])))",
    ),
    (
        "Delivery Workers",
        "delivery_latency_p95_s",
        "s",
        "histogram_quantile(0.95, sum by (le) (rate(webhook_delivery_duration_seconds_bucket[15s])))",
    ),
    (
        "Delivery Workers",
        "delivery_latency_p99_s",
        "s",
        "histogram_quantile(0.99, sum by (le) (rate(webhook_delivery_duration_seconds_bucket[15s])))",
    ),
    ("Delivery Workers", "worker_in_flight_requests", "count", "sum(worker_in_flight_requests)"),
    ("Delivery Workers", "worker_open_circuit_breakers", "count", "sum(worker_open_circuit_breakers)"),
    ("Delivery Workers", "webhook_dlq_rps_by_reason", "msg/s", "sum by (reason) (rate(webhook_dlq_total[15s]))"),
    (
        "Redis Engine & Queues",
        "redis_cpu_pct",
        "%",
        "(rate(redis_cpu_user_seconds_total[15s]) + rate(redis_cpu_sys_seconds_total[15s])) * 100",
    ),
    ("Redis Engine & Queues", "redis_commands_per_sec", "ops/s", "rate(redis_commands_processed_total[15s])"),
    ("Redis Engine & Queues", "redis_connected_clients", "count", "redis_connected_clients"),
    ("Redis Engine & Queues", "redis_blocked_clients", "count", "redis_blocked_clients"),
    ("Redis Engine & Queues", "redis_stream_length", "msgs", "redis_stream_length"),
    ("Redis Engine & Queues", "redis_consumer_group_pending", "msgs", "redis_consumer_group_pending"),
    (
        "Host Resources",
        "host_cpu_total_pct",
        "%",
        '100 - (avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[15s])) * 100)',
    ),
    ("Host Resources", "host_cpu_user_pct", "%", 'avg by (instance) (rate(node_cpu_seconds_total{mode="user"}[15s])) * 100'),
    ("Host Resources", "host_cpu_system_pct", "%", 'avg by (instance) (rate(node_cpu_seconds_total{mode="system"}[15s])) * 100'),
    ("Host Resources", "host_cpu_iowait_pct", "%", 'avg by (instance) (rate(node_cpu_seconds_total{mode="iowait"}[15s])) * 100'),
    ("Host Resources", "host_used_ram_bytes", "bytes", "node_memory_MemTotal_bytes - node_memory_MemAvailable_bytes"),
    ("Host Resources", "host_tcp_established", "sockets", "node_netstat_Tcp_CurrEstab"),
    ("Host Resources", "host_tcp_time_wait", "sockets", "node_sockstat_TCP_tw"),
    ("Host Resources", "host_allocated_fds", "fds", "node_filefd_allocated"),
]


def query_prometheus_range(prometheus_url: str, query: str, start: float, end: float, step: str = STEP) -> list[dict[str, Any]]:
    """Execute a Prometheus query_range call and return its result series list."""
    params = urlencode({"query": query, "start": start, "end": end, "step": step})
    url = f"{prometheus_url.rstrip('/')}/api/v1/query_range?{params}"
    with urlopen(url, timeout=15) as resp:  # noqa: S310
        payload = json.loads(resp.read().decode("utf-8"))
    if payload.get("status") != "success":
        raise RuntimeError(f"Prometheus query failed for {query!r}: {payload}")
    return payload.get("data", {}).get("result", [])


def format_labels(metric_labels: dict[str, str]) -> str:
    """Format Prometheus label dict into a compact sorted string."""
    filtered = {k: v for k, v in metric_labels.items() if k != "__name__"}
    if not filtered:
        return "total"
    return ", ".join(f"{k}={filtered[k]}" for k in sorted(filtered))


def summarize_series(values: list[list[Any]]) -> dict[str, float | int | None]:
    """Compute min, avg, max, and end statistics over finite sample values."""
    numeric: list[float] = []
    for _, raw_val in values:
        try:
            val = float(raw_val)
        except (TypeError, ValueError):
            continue
        if math.isfinite(val):
            numeric.append(val)

    if not numeric:
        return {"samples": 0, "min": None, "avg": None, "max": None, "end": None}

    return {
        "samples": len(numeric),
        "min": min(numeric),
        "avg": sum(numeric) / len(numeric),
        "max": max(numeric),
        "end": numeric[-1],
    }


def parse_k6_summary(path: Path | None) -> dict[str, Any] | None:
    """Extract key throughput, drop, error, and latency stats from k6 --summary-export JSON."""
    if path is None or not path.exists():
        return None

    with path.open("r", encoding="utf-8") as fh:
        raw = json.load(fh)

    metrics = raw.get("metrics", {})
    http_reqs = metrics.get("http_reqs", {})
    duration = metrics.get("http_req_duration", {})
    failed = metrics.get("http_req_failed", {})
    dropped = metrics.get("dropped_iterations", {})
    iterations = metrics.get("iterations", {})

    error_rate = failed.get("value")
    if error_rate is None:
        error_rate = failed.get("rate")

    return {
        "total_requests": http_reqs.get("count", 0),
        "actual_rps": http_reqs.get("rate", 0.0),
        "iterations": iterations.get("count", 0),
        "dropped_iterations": dropped.get("count", 0),
        "error_rate_pct": (float(error_rate) * 100.0) if error_rate is not None else 0.0,
        "failed_requests": failed.get("passes", 0),
        "latency_ms": {
            "avg": duration.get("avg"),
            "med": duration.get("med"),
            "p90": duration.get("p(90)"),
            "p95": duration.get("p(95)"),
            "p99": duration.get("p(99)"),
            "max": duration.get("max"),
        },
    }


def fmt_num(val: float | None, unit: str) -> str:
    """Format numeric stats cleanly for the Markdown table."""
    if val is None:
        return "n/a"
    if unit == "bytes":
        return f"{val / (1024 ** 3):.2f} GiB"
    if unit == "s":
        return f"{val * 1000:.2f} ms"
    if unit in {"count", "msgs", "sockets", "fds"}:
        return f"{val:.0f}" if abs(val - round(val)) < 1e-6 else f"{val:.2f}"
    return f"{val:.2f}"


def render_markdown(report: dict[str, Any]) -> str:
    """Render a compact Markdown summary from the structured benchmark report."""
    lines: list[str] = []
    meta = report["meta"]
    lines.append(f"# Benchmark Report ({meta['timestamp_utc']})")
    if meta["note"]:
        lines.append(f"- **Config**: `{meta['note']}`")
    lines.append(
        f"- **Window**: `{meta['start']}` → `{meta['end']}` "
        f"({meta['duration_s']:.0f}s, Prometheus step `{meta['step']}`)"
    )

    k6 = report.get("k6")
    if k6:
        lat = k6["latency_ms"]
        lines.append("")
        lines.append("## k6 Load Generator Summary")
        lines.append("| Metric | Value |")
        lines.append("|---|---|")
        lines.append(f"| Total Requests | {k6['total_requests']} |")
        lines.append(f"| Actual RPS | {k6['actual_rps']:.2f} req/s |")
        lines.append(f"| Dropped Iterations | {k6['dropped_iterations']} |")
        lines.append(f"| Error Rate | {k6['error_rate_pct']:.3f}% ({k6['failed_requests']} failed) |")
        lines.append(f"| Latency avg / p95 / p99 | {fmt_num(lat['avg'], 'ms')} / {fmt_num(lat['p95'], 'ms')} / {fmt_num(lat['p99'], 'ms')} ms |")

    lines.append("")
    lines.append("## Prometheus Metrics")
    current_section = ""
    for item in report["prometheus"].values():
        if item["section"] != current_section:
            current_section = item["section"]
            lines.append("")
            lines.append(f"### {current_section}")
            lines.append("| Metric | Series | Min | Avg | Max | End |")
            lines.append("|---|---|---|---|---|---|")
        unit = item["unit"]
        series_map = item["series"]
        if not series_map:
            lines.append(f"| `{item['key']}` | _no data_ | n/a | n/a | n/a | n/a |")
            continue
        for series_name, stats in series_map.items():
            lines.append(
                f"| `{item['key']}` | `{series_name}` | "
                f"{fmt_num(stats['min'], unit)} | {fmt_num(stats['avg'], unit)} | "
                f"{fmt_num(stats['max'], unit)} | {fmt_num(stats['end'], unit)} |"
            )

    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="Export Prometheus & k6 benchmark metrics.")
    parser.add_argument("--start", type=float, required=True, help="Benchmark start Unix timestamp")
    parser.add_argument("--end", type=float, required=True, help="Benchmark end Unix timestamp")
    parser.add_argument("--k6-summary", type=Path, default=None, help="Path to k6 --summary-export JSON")
    parser.add_argument("--note", type=str, default="", help="Configuration note for this run")
    parser.add_argument("--prometheus-url", type=str, default=DEFAULT_PROMETHEUS_URL, help="Prometheus base URL")
    parser.add_argument("--output-dir", type=Path, default=Path("benchmarks"), help="Output directory for JSON files")
    args = parser.parse_args()

    if args.end < args.start:
        raise SystemExit("--end must be greater than or equal to --start")

    prom_results: dict[str, Any] = {}
    for section, key, unit, promql in QUERIES:
        try:
            raw_series = query_prometheus_range(args.prometheus_url, promql, args.start, args.end)
        except (URLError, RuntimeError, TimeoutError) as exc:
            prom_results[key] = {"section": section, "key": key, "unit": unit, "query": promql, "error": str(exc), "series": {}}
            continue

        series_stats: dict[str, Any] = {}
        for entry in raw_series:
            label_key = format_labels(entry.get("metric", {}))
            series_stats[label_key] = summarize_series(entry.get("values", []))
        prom_results[key] = {"section": section, "key": key, "unit": unit, "query": promql, "series": series_stats}

    now_utc = datetime.now(UTC)
    report: dict[str, Any] = {
        "meta": {
            "timestamp_utc": now_utc.isoformat(),
            "start": args.start,
            "end": args.end,
            "duration_s": args.end - args.start,
            "step": STEP,
            "note": args.note,
            "prometheus_url": args.prometheus_url,
        },
        "k6": parse_k6_summary(args.k6_summary),
        "prometheus": prom_results,
    }

    args.output_dir.mkdir(parents=True, exist_ok=True)
    out_file = args.output_dir / f"run_{now_utc.strftime('%Y%m%d_%H%M%S')}.json"
    with out_file.open("w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2, allow_nan=False)

    print(render_markdown(report))
    print(f"\nSaved benchmark JSON: {out_file}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
