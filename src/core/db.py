"""SQLite via aiosqlite — histórico de jobs."""
import json
from datetime import datetime
from typing import Any

import aiosqlite

from .config import settings


SCHEMA = """
CREATE TABLE IF NOT EXISTS rpa_jobs (
  id TEXT PRIMARY KEY,
  bot TEXT NOT NULL,
  payload TEXT,
  status TEXT NOT NULL,
  attempts INTEGER DEFAULT 0,
  error_type TEXT,
  error_message TEXT,
  created_at TEXT NOT NULL,
  started_at TEXT,
  finished_at TEXT
);
CREATE INDEX IF NOT EXISTS ix_jobs_status ON rpa_jobs(status);
CREATE INDEX IF NOT EXISTS ix_jobs_bot ON rpa_jobs(bot);
"""


async def init_db() -> None:
    async with aiosqlite.connect(settings.db_path) as db:
        await db.executescript(SCHEMA)
        await db.commit()


async def insert_job(job_id: str, bot: str, payload: dict) -> None:
    async with aiosqlite.connect(settings.db_path) as db:
        await db.execute(
            "INSERT INTO rpa_jobs (id, bot, payload, status, created_at) VALUES (?, ?, ?, 'QUEUED', ?)",
            (job_id, bot, json.dumps(payload), datetime.utcnow().isoformat()),
        )
        await db.commit()


async def mark_running(job_id: str) -> None:
    async with aiosqlite.connect(settings.db_path) as db:
        await db.execute(
            "UPDATE rpa_jobs SET status='RUNNING', attempts=attempts+1, started_at=? WHERE id=?",
            (datetime.utcnow().isoformat(), job_id),
        )
        await db.commit()


async def mark_done(job_id: str, status: str, error_type: str | None = None, error_msg: str | None = None) -> None:
    async with aiosqlite.connect(settings.db_path) as db:
        await db.execute(
            "UPDATE rpa_jobs SET status=?, finished_at=?, error_type=?, error_message=? WHERE id=?",
            (status, datetime.utcnow().isoformat(), error_type, error_msg, job_id),
        )
        await db.commit()


async def get_job(job_id: str) -> dict[str, Any] | None:
    async with aiosqlite.connect(settings.db_path) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM rpa_jobs WHERE id=?", (job_id,)) as c:
            row = await c.fetchone()
            return dict(row) if row else None


async def list_jobs(status: str | None = None, limit: int = 50) -> list[dict]:
    sql = "SELECT * FROM rpa_jobs"
    params: tuple = ()
    if status:
        sql += " WHERE status=?"; params = (status,)
    sql += " ORDER BY created_at DESC LIMIT ?"; params = params + (limit,)
    async with aiosqlite.connect(settings.db_path) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(sql, params) as c:
            return [dict(r) for r in await c.fetchall()]
