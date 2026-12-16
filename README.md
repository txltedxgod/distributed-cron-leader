# distributed-cron-leader

[English](README.md) · [Українська](README.uk.md)

Simulated single-process leader election (`InMemoryLeaseBackend` with fencing tokens) and cron scheduler with per-minute slot deduplication exposed via **FastAPI**.

---

## Architecture & Scope

- **Leader Election (`cron/election.py`)**: `InMemoryLeaseBackend` using `threading.Lock` and monotonically increasing fencing tokens (single-process simulation, not backed by external Redis/etcd).
- **Scheduler (`cron/scheduler.py`)**: Cron job registration, per-minute execution slot deduplication, and approximate interval stepping (`parse_next_run`).
- **REST API (`cron/api.py`)**: Endpoints for cluster status, lease acquisition, job scheduling, and execution triggers.

## Quick Start

```bash
pip install -r requirements.txt
uvicorn cron.api:app --host 0.0.0.0 --port 8000
```

### Docker Compose

```bash
docker compose up --build
```

## Testing & Linting

```bash
pip install -r requirements.txt pytest ruff httpx
ruff check .
pytest -v tests/
```

## License

[MIT](LICENSE)
