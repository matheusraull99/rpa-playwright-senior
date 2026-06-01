"""Worker async: consome Redis Streams + executa Playwright bots."""
import asyncio
import json
import signal
import time
from importlib import import_module

import redis.asyncio as redis
import structlog
from prometheus_client import Counter, Histogram, start_http_server
from tenacity import retry, stop_after_attempt, wait_exponential

from ..core import db
from ..core.config import settings

log = structlog.get_logger()

BOTS = {
    "sauce_demo": "src.bots.sauce_demo:executar",
}

m_done = Counter("rpa_jobs_total", "jobs", ["bot", "status"])
m_dur = Histogram("rpa_job_duration_seconds", "duracao", ["bot"])


def resolve(action: str):
    mod_path, fn = BOTS[action].split(":")
    return getattr(import_module(mod_path), fn)


async def ensure_group(r):
    try:
        await r.xgroup_create(settings.stream_name, settings.consumer_group, id="0", mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e): raise


@retry(stop=stop_after_attempt(2), wait=wait_exponential(min=1, max=10))
async def run_bot(bot_name: str, payload: dict):
    fn = resolve(bot_name)
    return await fn(payload)


async def handle(msg_id: str, fields: dict, r):
    job_id = fields["job_id"]; bot = fields["bot"]
    payload = json.loads(fields.get("payload", "{}"))

    await db.mark_running(job_id)
    t0 = time.perf_counter()
    try:
        await run_bot(bot, payload)
        await db.mark_done(job_id, "OK")
        await r.xack(settings.stream_name, settings.consumer_group, msg_id)
        m_done.labels(bot=bot, status="ok").inc()
        log.info("job_ok", job_id=job_id, bot=bot)
    except Exception as exc:
        retries = int(await r.hincrby(f"retries:{msg_id}", "n", 1))
        if retries >= settings.max_retries:
            await db.mark_done(job_id, "FAILED", type(exc).__name__, str(exc))
            await r.xadd(settings.dlq_name, {**fields, "error": str(exc), "retries": retries})
            await r.xack(settings.stream_name, settings.consumer_group, msg_id)
            m_done.labels(bot=bot, status="fail").inc()
            log.error("job_dlq", job_id=job_id, bot=bot, error=str(exc))
        else:
            log.warning("job_retry", job_id=job_id, attempt=retries, error=str(exc))
    finally:
        m_dur.labels(bot=bot).observe(time.perf_counter() - t0)


async def consume_loop(consumer: str, sem: asyncio.Semaphore, r):
    while True:
        async with sem:
            resp = await r.xreadgroup(
                settings.consumer_group, consumer,
                {settings.stream_name: ">"}, count=1, block=5000,
            )
            if not resp:
                # autoclaim de msgs travadas
                stale = await r.xautoclaim(
                    settings.stream_name, settings.consumer_group, consumer,
                    min_idle_time=settings.visibility_ms, count=5,
                )
                for msg_id, fields in stale[1]:
                    await handle(msg_id, fields, r)
                continue
            for _stream, msgs in resp:
                for msg_id, fields in msgs:
                    await handle(msg_id, fields, r)


async def main():
    await db.init_db()
    start_http_server(9101)  # /metrics na 9101
    r = redis.from_url(settings.redis_url, decode_responses=True)
    await ensure_group(r)

    sem = asyncio.Semaphore(settings.max_workers)
    consumers = [
        asyncio.create_task(consume_loop(f"worker-{i}", sem, r))
        for i in range(settings.max_workers)
    ]

    loop = asyncio.get_event_loop()
    stop_event = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try: loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError: pass  # Windows
    await stop_event.wait()

    log.info("draining_workers")
    for c in consumers: c.cancel()
    await asyncio.gather(*consumers, return_exceptions=True)
    await r.aclose()


if __name__ == "__main__":
    asyncio.run(main())
