# distributed-cron-leader

[English](README.md) · [Українська](README.uk.md)

[![CI](https://github.com/txltedxgod/distributed-cron-leader/actions/workflows/ci.yml/badge.svg)](https://github.com/txltedxgod/distributed-cron-leader/actions/workflows/ci.yml)
![License: MIT](https://img.shields.io/badge/License-MIT-3DA639.svg)

Simulated single-process leader election (`InMemoryLeaseBackend` with fencing tokens) and cron scheduler with per-minute slot deduplication exposed via **FastAPI**.

## Highlights

- **Focused Python codebase** — structured around `.ruff_cache/ (0.17.5, CACHEDIR.TAG)`.
- **Automated verification** — includes local checks and GitHub Actions CI.
- **HTTP API** — exposes `7` documented route(s) including `GET /healthz`.

---

## Architecture

```mermaid
flowchart LR
    CLI[Client / HTTP] --> API[FastAPI / App Entrypoint]
    API --> SVC[Core Logic & Storage]
```

## Project layout

```text
.ruff_cache/ (0.17.5, CACHEDIR.TAG)
Dockerfile
cron/ (__init__.py, api.py, election.py, leader.py...)
docker-compose.yml
pyproject.toml
requirements.txt
tests/ (test_api.py, test_cron.py, test_election.py)
```

## Quick start

```bash
pip install -r requirements.txt
uvicorn cron.api:app --host 0.0.0.0 --port 8000
```

### Docker Compose

```bash
docker compose up --build
```

## API endpoints

- `GET /healthz`
- `GET /api/v1/cluster/status`
- `POST /api/v1/jobs`
- `GET /api/v1/jobs`
- `POST /api/v1/jobs/{name}/trigger`
- `GET /api/v1/jobs/{name}/history`
- `DELETE /api/v1/jobs/{name}`

## Testing

```bash
ruff check .
pytest -v tests/
```

## License

[MIT](LICENSE)
