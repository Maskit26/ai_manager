import asyncio

import httpx
from sqlalchemy.exc import SQLAlchemyError

from ai_seller_core.api import health as health_api
from ai_seller_core.main import app


def test_health_endpoint_returns_ok() -> None:
    async def request_health() -> httpx.Response:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://test",
        ) as client:
            return await client.get("/health")

    response = asyncio.run(request_health())
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_readiness_returns_ready_when_postgresql_is_available(monkeypatch) -> None:
    async def postgresql_ok() -> str:
        return "ok"

    monkeypatch.setattr(health_api, "_check_postgresql", postgresql_ok)

    async def request_readiness() -> httpx.Response:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://test",
        ) as client:
            return await client.get("/ready")

    response = asyncio.run(request_readiness())
    assert response.status_code == 200
    assert response.json() == {"status": "ready", "checks": {"postgresql": "ok"}}


def test_readiness_returns_503_when_postgresql_is_unavailable(monkeypatch) -> None:
    async def postgresql_unavailable() -> str:
        return "unavailable"

    monkeypatch.setattr(health_api, "_check_postgresql", postgresql_unavailable)

    async def request_readiness() -> httpx.Response:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://test",
        ) as client:
            return await client.get("/ready")

    response = asyncio.run(request_readiness())
    assert response.status_code == 503
    assert response.json() == {"status": "not_ready", "checks": {"postgresql": "unavailable"}}


def test_postgresql_probe_executes_a_ping_query(monkeypatch) -> None:
    class SessionStub:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

        async def execute(self, statement):
            assert str(statement) == "SELECT 1"

    session = SessionStub()
    monkeypatch.setattr(health_api, "get_session_factory", lambda: lambda: session)

    assert asyncio.run(health_api._check_postgresql()) == "ok"


def test_postgresql_probe_reports_database_errors_as_unavailable(monkeypatch) -> None:
    class FailingSession:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

        async def execute(self, _statement):
            raise SQLAlchemyError("database unavailable")

    monkeypatch.setattr(
        health_api,
        "get_session_factory",
        lambda: lambda: FailingSession(),
    )

    assert asyncio.run(health_api._check_postgresql()) == "unavailable"
