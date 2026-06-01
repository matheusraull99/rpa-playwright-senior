"""FastAPI: recebe jobs, enfileira em Redis, expõe métricas."""
import hashlib
import json
import uuid
from contextlib import asynccontextmanager
from typing import Any

import redis.asyncio as redis
import structlog
from fastapi import FastAPI, HTTPException
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from pydantic import BaseModel, Field
from starlette.responses import Response

from ..core import db
from ..core.config import settings

log = structlog.get_logger()

m_jobs = Counter("rpa_jobs_total", "jobs", ["bot", "status"])
m_lag = Gauge("rpa_queue_depth", "lag da fila")


@asynccontextmanager
async def lifespan(app: FastAPI):
    await db.init_db()
    app.state.redis = redis.from_url(settings.redis_url, decode_responses=True)
    log.info("api_started", redis=settings.redis_url, db=settings.db_path)
    yield
    await app.state.redis.aclose()


app = FastAPI(title="RPA Orchestrator (Senior)", lifespan=lifespan)


class CreateJob(BaseModel):
    bot: str = Field(min_length=1, max_length=60)
    payload: dict[str, Any] = Field(default_factory=dict)


def _idem_key(bot: str, payload: dict) -> str:
    raw = bot + json.dumps(payload, sort_keys=True)
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


@app.post("/api/jobs", status_code=201)
async def create_job(req: CreateJob):
    r = app.state.redis
    key = _idem_key(req.bot, req.payload)

    # idempotência: mesmo bot+payload em 1h não duplica
    if not await r.set(f"idem:{key}", "1", nx=True, ex=3600):
        log.info("duplicate_ignored", idem_key=key)
        return {"status": "duplicate", "idem_key": key}

    job_id = uuid.uuid4().hex
    await db.insert_job(job_id, req.bot, req.payload)
    await r.xadd(settings.stream_name, {
        "job_id": job_id, "bot": req.bot, "payload": json.dumps(req.payload), "idem_key": key,
    })
    m_jobs.labels(bot=req.bot, status="queued").inc()
    log.info("job_enqueued", job_id=job_id, bot=req.bot)
    return {"job_id": job_id, "status": "QUEUED"}


@app.get("/api/jobs/{job_id}")
async def get_job(job_id: str):
    job = await db.get_job(job_id)
    if not job:
        raise HTTPException(404, "Job não encontrado")
    return job


@app.get("/api/jobs")
async def list_jobs(status: str | None = None, limit: int = 50):
    return await db.list_jobs(status=status, limit=min(limit, 200))


@app.post("/api/jobs/{job_id}/retry")
async def retry_job(job_id: str):
    job = await db.get_job(job_id)
    if not job:
        raise HTTPException(404, "Job não encontrado")
    if job["status"] != "FAILED":
        raise HTTPException(400, f"Status atual {job['status']} não permite retry")
    await app.state.redis.xadd(settings.stream_name, {
        "job_id": job_id, "bot": job["bot"], "payload": job["payload"] or "{}", "idem_key": "retry"
    })
    await db.mark_done(job_id, "QUEUED")
    return {"job_id": job_id, "status": "QUEUED"}


@app.get("/health")
async def health():
    try:
        await app.state.redis.ping()
        return {"redis": "ok"}
    except Exception as e:
        raise HTTPException(503, f"redis down: {e}")


@app.get("/metrics")
async def metrics():
    try:
        m_lag.set(await app.state.redis.xlen(settings.stream_name))
    except Exception:
        pass
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
