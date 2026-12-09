import asyncio
from contextlib import asynccontextmanager
from decimal import Decimal

import httpx
import pytest
from fastapi import FastAPI
from pydantic import SecretStr

from ai_seller_core.api.v1 import llm
from ai_seller_core.api.v1.router import router as v1_router
from ai_seller_core.core.config import get_settings
from ai_seller_core.persistence.base import get_session
from ai_seller_core.persistence.billing_models import LlmModel


class _ScalarsResult:
    def __init__(self, models: list[LlmModel]) -> None:
        self._models = models

    def all(self) -> list[LlmModel]:
        return self._models


class _MemorySession:
    def __init__(self, models: list[LlmModel]) -> None:
        self.models = models

    @asynccontextmanager
    async def begin(self):
        yield

    async def scalars(self, _statement):
        return _ScalarsResult(self.models)

    def add(self, model: LlmModel) -> None:
        self.models.append(model)

    async def flush(self) -> None:
        return None


def _create_app(session: _MemorySession, settings) -> FastAPI:
    app = FastAPI()
    app.include_router(v1_router)
    app.dependency_overrides[get_settings] = lambda: settings

    async def override_session():
        yield session

    app.dependency_overrides[get_session] = override_session
    return app


def test_platform_admin_sync_activates_all_provider_models(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    platform_key = "platform-admin-test-key"
    settings = get_settings().model_copy(
        update={"platform_admin_api_key": SecretStr(platform_key)}
    )
    existing_model = LlmModel(
        model_id="GigaChat-2",
        version=1,
        name="Old name",
        is_active=False,
        input_price_per_1k=Decimal("0.12"),
        output_price_per_1k=Decimal("0.34"),
        capabilities={"tools": True},
    )
    session = _MemorySession([existing_model])

    async def list_provider_models() -> list[dict[str, str]]:
        return [
            {"id": "GigaChat-2", "name": "GigaChat-2"},
            {"id": "GigaChat-3-Lightning", "name": "GigaChat-3-Lightning"},
            {"id": "Embeddings-2", "name": "Embeddings-2"},
        ]

    monkeypatch.setattr(llm, "get_settings", lambda: settings)
    monkeypatch.setattr(llm, "_list_configured_provider_models", list_provider_models)
    app = _create_app(session, settings)

    async def send_requests() -> tuple[int, httpx.Response]:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            unauthorized = await client.post("/api/v1/llm/models/sync")
            response = await client.post(
                "/api/v1/llm/models/sync",
                headers={"Authorization": f"Bearer {platform_key}"},
            )
        return unauthorized.status_code, response

    unauthorized_status, response = asyncio.run(send_requests())

    assert unauthorized_status == 401
    assert response.status_code == 200
    body = response.json()
    assert body["created_count"] == 2
    assert body["activated_count"] == 1
    assert {item["model_id"] for item in body["items"]} == {
        "GigaChat-2",
        "GigaChat-3-Lightning",
        "Embeddings-2",
    }

    rows_by_id = {model.model_id: model for model in session.models}
    assert existing_model.is_active is True
    assert existing_model.input_price_per_1k == Decimal("0.12")
    assert existing_model.output_price_per_1k == Decimal("0.34")
    assert rows_by_id["GigaChat-3-Lightning"].input_price_per_1k == Decimal("0")
    assert rows_by_id["GigaChat-3-Lightning"].output_price_per_1k == Decimal("0")
    assert rows_by_id["Embeddings-2"].capabilities == {"embeddings": True}
