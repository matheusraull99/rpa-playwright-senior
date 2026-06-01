# RPA Playwright — Nível Senior

Plataforma de **orquestração de RPA Playwright em produção**: FastAPI recebe jobs, Redis Streams enfileira, workers async paralelos executam Playwright em isolated contexts, métricas expostas pra Prometheus.

É a arquitetura que coloca dezenas de robôs Playwright em produção com SLA.

## Evolução de senioridade

| Nível | Foco | Tem |
|---|---|---|
| Junior | Script linear | `print()`, sem framework |
| Pleno  | Code review-ready | Page Object, structlog, screenshots, pytest |
| **Senior** | **Produção em escala** | **FastAPI, Redis Streams, async workers, retry, healthcheck, Prometheus, Docker** |

## Arquitetura

```
       ┌──────────────┐         ┌──────────────┐
HTTP ──►   FastAPI    ├──XADD──►│Redis Streams │
       └──────┬───────┘         └──────┬───────┘
              │                        │
              │ persiste                │ XREADGROUP
              ▼                        ▼
       ┌────────────┐        ┌───────────────────┐
       │  SQLite    │        │ Workers async     │
       │  (history) │        │ (asyncio.gather)  │
       └────────────┘        └────────┬──────────┘
                                      │ Playwright
                                      ▼
                              ┌────────────────┐
                              │  Browser Pool  │ (1 context por job)
                              └────────────────┘
                                      │
                                      ▼
                              ┌────────────────┐
                              │ Prometheus     │ /metrics
                              └────────────────┘
```

## Stack

- **Python 3.11**
- **FastAPI** + uvicorn
- **Playwright async API** (não sync — workers I/O-bound em paralelo)
- **Redis Streams** (consumer group, idempotência, DLQ)
- **SQLite** via aiosqlite (histórico durável)
- **tenacity** (retry exponencial)
- **prometheus-client** (métricas)
- **structlog** (logs JSON)
- **Docker Compose** (Redis + app)

## Como rodar

```bash
docker compose up -d redis
pip install -r requirements.txt
playwright install chromium

# Terminal 1: API
uvicorn src.api.main:app --reload --port 8000

# Terminal 2: worker
python -m src.workers.runner

# Enfileirar job:
curl -X POST http://localhost:8000/api/jobs \
  -H "Content-Type: application/json" \
  -d '{"bot":"sauce_demo","payload":{"user":"standard_user"}}'

# Métricas:
curl http://localhost:8000/metrics
```

## API REST

| Método | Endpoint | Descrição |
|---|---|---|
| POST | `/api/jobs` | Enfileira novo job |
| GET  | `/api/jobs/{id}` | Status (QUEUED, RUNNING, OK, FAILED) |
| GET  | `/api/jobs` | Lista jobs (paginado) |
| POST | `/api/jobs/{id}/retry` | Re-enfileira falhado |
| GET  | `/health` | Healthcheck (testa Redis) |
| GET  | `/metrics` | Prometheus |

## Garantias

- **At-least-once**: `xack` só depois de gravar resultado em SQLite
- **Idempotência**: hash `sha256(bot|payload)` previne duplicate em retry HTTP
- **Concorrência controlada**: `Semaphore(N)` limita N workers Playwright paralelos
- **Dead Letter Queue**: após 3 retries, vai pra `jobs:dlq` com motivo
- **Graceful shutdown**: SIGTERM drena fila atual antes de fechar

## Métricas Prometheus

- `rpa_jobs_total{bot, status}` — counter (queued/running/ok/fail)
- `rpa_job_duration_seconds_bucket{bot}` — histogram
- `rpa_workers_active` — gauge
- `rpa_queue_depth` — gauge (lag)
- `rpa_browser_pool_size` — gauge

## Decisões técnicas

- **Async API > Sync**: workers Playwright passam 95% do tempo aguardando IO (página, network). Async permite N workers no mesmo processo sem overhead de threading.
- **1 BrowserContext por job, não 1 Browser**: criar `Browser` custa ~1s; criar `Context` custa ~50ms. Pool reutiliza Browser, isola Context.
- **Redis Streams > Celery/RQ**: PEL (Pending Entries List) dá retry recovery automático sem precisar de result backend.
- **SQLite, não Postgres**: pra ≤ 100k jobs/dia, SQLite com WAL é 10x mais simples e tem 90% das garantias. Pra escalar, trocar `src/core/db.py` (3 funções).
- **uvicorn em vez de gunicorn**: 1 processo async com asyncio aguenta 10k req/s — gunicorn workers seria overkill.

## Estrutura

```
src/
├── api/main.py              FastAPI + endpoints
├── core/
│   ├── config.py
│   ├── db.py                aiosqlite helpers
│   ├── browser_pool.py      Pool de Browser + new context per job
│   └── healing.py
├── workers/
│   └── runner.py            asyncio loop consumindo Redis Streams
├── bots/
│   └── sauce_demo.py        Bot Playwright async
└── tests/
    ├── test_api.py          httpx async + pytest-asyncio
    └── test_idempotency.py
```
