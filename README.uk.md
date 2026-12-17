# distributed-cron-leader

[English](README.md) · [Українська](README.uk.md)

[![CI](https://github.com/txltedxgod/distributed-cron-leader/actions/workflows/ci.yml/badge.svg)](https://github.com/txltedxgod/distributed-cron-leader/actions/workflows/ci.yml)
![License: MIT](https://img.shields.io/badge/License-MIT-3DA639.svg)

Симуляція вибору лідера кластера в одному процесі (`InMemoryLeaseBackend` із fencing-токенами) та планувальник cron із дедуплікацією хвилинних слотів поверх **FastAPI**.

## Ключові особливості

- **Чітка структура на Python** — основні компоненти зосереджені в `.ruff_cache/ (0.17.5, CACHEDIR.TAG)`.
- **Автоматична перевірка** — локальні тести та GitHub Actions CI.
- **HTTP API** — надає `7` маршрутів, зокрема `GET /healthz`.

---

## Архітектура

```mermaid
flowchart LR
    CLI[Клієнт / HTTP] --> API[FastAPI / Точка входу]
    API --> SVC[Основна логіка та сховище]
```

## Структура проєкту

```text
.ruff_cache/ (0.17.5, CACHEDIR.TAG)
Dockerfile
cron/ (__init__.py, api.py, election.py, leader.py...)
docker-compose.yml
pyproject.toml
requirements.txt
tests/ (test_api.py, test_cron.py, test_election.py)
```

## Швидкий старт

```bash
pip install -r requirements.txt
uvicorn cron.api:app --host 0.0.0.0 --port 8000
```

### Docker Compose

```bash
docker compose up --build
```

## Ендпоїнти API

- `GET /healthz`
- `GET /api/v1/cluster/status`
- `POST /api/v1/jobs`
- `GET /api/v1/jobs`
- `POST /api/v1/jobs/{name}/trigger`
- `GET /api/v1/jobs/{name}/history`
- `DELETE /api/v1/jobs/{name}`

## Тестування

```bash
ruff check .
pytest -v tests/
```

## Ліцензія

[MIT](LICENSE)
