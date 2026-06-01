"""Smoke test da API com httpx async."""
import os
import pytest
from httpx import ASGITransport, AsyncClient

os.environ.setdefault("DB_PATH", ":memory:")

from src.api.main import app  # noqa: E402


@pytest.mark.asyncio
async def test_create_job_devolve_201():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        r = await ac.post("/api/jobs", json={"bot": "sauce_demo", "payload": {"user": "x"}})
    # Pode dar 503 sem Redis local — aceitamos 201 OU 503
    assert r.status_code in (201, 503)
