import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager, suppress

import httpx
from fastapi import FastAPI
from pydantic import ValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import Request
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from ai_seller_core.api.auth import validate_public_keyring, validate_signing_key
from ai_seller_core.api.error_handlers import (
    handle_http_error,
    register_exception_handlers,
)
from ai_seller_core.api.health import router as health_router
from ai_seller_core.api.v1.realtime import RealtimeHub, RealtimePoller
from ai_seller_core.api.v1.router import router as v1_router
from ai_seller_core.core.config import get_settings
from ai_seller_core.core.logging import configure_logging
from ai_seller_core.core.max_api import MAX_API_BASE_URL, MAX_API_TIMEOUT_SECONDS
from ai_seller_core.persistence.base import database_lifespan, get_session_factory
from ai_seller_core.persistence.meilisearch import search_index_lifespan

logger = logging.getLogger(__name__)
MAX_JSON_BODY_BYTES = 2 * 1024 * 1024


async def _stop_background_task(task: asyncio.Task[None]) -> None:
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task


class JsonBodyLimitMiddleware:
    def __init__(self, app: ASGIApp, *, max_body_bytes: int) -> None:
        self.app = app
        self.max_body_bytes = max_body_bytes

    async def __call__(
        self,
        scope: Scope,
        receive: Receive,
        send: Send,
    ) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        content_type = next(
            (
                value.split(b";", 1)[0].strip().lower()
                for name, value in scope.get("headers", [])
                if name.lower() == b"content-type"
            ),
            b"",
        )
        if content_type != b"application/json" and not content_type.endswith(b"+json"):
            await self.app(scope, receive, send)
            return

        content_length = next(
            (
                value
                for name, value in scope.get("headers", [])
                if name.lower() == b"content-length"
            ),
            None,
        )
        if content_length is not None:
            try:
                if int(content_length) > self.max_body_bytes:
                    await self._reject(scope, receive, send)
                    return
            except ValueError:
                pass

        buffered_messages: list[Message] = []
        body_size = 0
        while True:
            message = await receive()
            buffered_messages.append(message)
            if message["type"] != "http.request":
                break

            body_size += len(message.get("body", b""))
            if body_size > self.max_body_bytes:
                await self._reject(scope, receive, send)
                return
            if not message.get("more_body", False):
                break

        next_message = 0

        async def replay_receive() -> Message:
            nonlocal next_message
            if next_message < len(buffered_messages):
                message = buffered_messages[next_message]
                next_message += 1
                return message
            return await receive()

        await self.app(scope, replay_receive, send)

    async def _reject(
        self,
        scope: Scope,
        receive: Receive,
        send: Send,
    ) -> None:
        response = await handle_http_error(
            Request(scope, receive=receive),
            StarletteHTTPException(status_code=413),
        )
        await response(scope, receive, send)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    configure_logging("api", settings)
    try:
        validate_public_keyring(settings)
        validate_signing_key(settings)
        async with AsyncExitStack() as stack:
            await stack.enter_async_context(database_lifespan(settings))
            app.state.settings = settings
            app.state.search_index = await stack.enter_async_context(
                search_index_lifespan(settings)
            )
            app.state.max_api_client = await stack.enter_async_context(
                httpx.AsyncClient(
                    base_url=MAX_API_BASE_URL,
                    timeout=MAX_API_TIMEOUT_SECONDS,
                )
            )
            hub = RealtimeHub()
            app.state.realtime_hub = hub
            poller_task = asyncio.create_task(
                RealtimePoller(
                    hub,
                    get_session_factory(),
                    interval_seconds=settings.job_poll_interval_seconds,
                ).run()
            )
            stack.push_async_callback(_stop_background_task, poller_task)
            logger.info("API application started")
            yield
    except Exception:
        logger.exception("API application startup or shutdown failed")
        raise
    else:
        logger.info("API application stopped")


def create_app() -> FastAPI:
    try:
        settings = get_settings()
    except ValidationError:
        configure_logging("api")
        logger.exception("API configuration validation failed")
        raise
    app = FastAPI(
        title=settings.app_name,
        description=(
            "Максимальный размер тела JSON-запроса — 2 MiB "
            "(2 097 152 байта). Лимит не применяется к multipart/form-data."
        ),
        lifespan=lifespan,
        debug=False,
        openapi_tags=[
            {"name": "health", "description": "Состояние и готовность сервиса."},
            {"name": "catalog", "description": "Источники каталога и загрузка прайсов частями."},
            {
                "name": "account",
                "description": "Контекст текущего аккаунта и управление участниками.",
            },
            {
                "name": "onboarding",
                "description": "Создание аккаунтов через доверенное межсерверное взаимодействие.",
            },
            {
                "name": "projects",
                "description": "Управление проектами и их жизненным циклом с изоляцией данных.",
            },
            {"name": "agents", "description": "Управление черновиками и релизами агентов."},
            {
                "name": "billing",
                "description": "Биллинг аккаунта, подписки и использование ресурсов.",
            },
            {
                "name": "LLM",
                "description": (
                    "Каталог языковых моделей и получение списка моделей настроенного провайдера."
                ),
            },
        ],
    )
    register_exception_handlers(app)
    app.add_middleware(JsonBodyLimitMiddleware, max_body_bytes=MAX_JSON_BODY_BYTES)
    app.include_router(health_router)
    app.include_router(v1_router)
    return app


app = create_app()
