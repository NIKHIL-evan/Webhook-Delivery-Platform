## Tech Stack & Commands
- Python managed with `uv` (always use `uv run ...` instead of raw `python` or `pip`).
- Linter: `uv run ruff check .`
- Infrastructure: `docker compose` (Redis, Prometheus, Grafana).

## Architecture Guardrails
- Delivery worker (`app/workers/delivery_worker.py`) uses `uvloop` and `aiohttp`. Keep `process_message` strictly non-blocking with zero extra network I/O on the hot path.
- Observability uses a Pull model: worker exposes `/metrics` on `:9100`, standalone `metrics_collector.py` exposes Redis stats on `:9101`.
- Never commit `.env` files or secrets.

## Working Rules
- Only modify files explicitly requested for the current task.
- After editing Python files, run `uv run ruff check`. After editing Docker files, run `docker compose config`.
