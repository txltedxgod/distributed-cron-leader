# distributed-cron-leader

[English](README.md) · [Українська](README.uk.md)

Симуляція вибору лідера кластера в одному процесі (`InMemoryLeaseBackend` із fencing-токенами) та планувальник cron із дедуплікацією хвилинних слотів поверх **FastAPI**.

---

## Архітектура та межі реалізації

- **Вибір лідера (`cron/election.py`)**: `InMemoryLeaseBackend` на базі `threading.Lock` і монотонно зростаючих fencing-токенів (локальна симуляція без зовнішнього Redis або etcd).
- **Планувальник (`cron/scheduler.py`)**: Реєстрація cron-завдань, дедуплікація запусків за хвилинними слотами та спрощений розрахунок наступного запуску (`parse_next_run`).
- **REST API (`cron/api.py`)**: Ендпоїнти для статусу кластера, отримання лізу, планування та запуску завдань.

## Швидкий старт

```bash
pip install -r requirements.txt
uvicorn cron.api:app --host 0.0.0.0 --port 8000
```

### Docker Compose

```bash
docker compose up --build
```

## Тестування та лінтинг

```bash
pip install -r requirements.txt pytest ruff httpx
ruff check .
pytest -v tests/
```

## Ліцензія

[MIT](LICENSE)
