import asyncio
from typing import Literal

from fastapi import APIRouter, Request, Response
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from ai_seller_core.persistence.base import get_session_factory

router = APIRouter(tags=["health"])
CheckStatus = Literal["ok", "unavailable", "not_configured"]
READINESS_TIMEOUT_SECONDS = 2.0


@router.get(
    "/health",
    summary="Проверка liveness",
    description=(
        "Проверяет, что API-процесс запущен и отвечает; доступность зависимостей не проверяется. "
        'Входные данные не требуются. Ответ: `{"status":"ok"}`.'
    ),
)
async def health() -> dict[str, str]:
    return {"status": "ok"}


async def _check_postgresql() -> CheckStatus:
    try:
        async with asyncio.timeout(READINESS_TIMEOUT_SECONDS):
            async with get_session_factory()() as session:
                await session.execute(text("SELECT 1"))
    except (SQLAlchemyError, TimeoutError):
        return "unavailable"
    return "ok"


@router.get(
    "/ready",
    summary="Проверка readiness",
    description=(
        "Проверяет PostgreSQL запросом `SELECT 1`. "
        "Вход: параметры и тело запроса не требуются. При сбое проверки возвращается HTTP 503."
    ),
)
async def readiness(request: Request, response: Response) -> dict[str, object]:
    checks = {"postgresql": await _check_postgresql()}
    is_ready = checks["postgresql"] == "ok"
    if not is_ready:
        response.status_code = 503
    return {
        "status": "ready" if is_ready else "not_ready",
        "checks": checks,
    }
