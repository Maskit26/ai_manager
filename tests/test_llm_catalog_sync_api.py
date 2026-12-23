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


def test_platform_admin_sync_keeps_unpriced_models_inactive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    platform_key = "platform-admin-test-key"
    settings = get_settings().model_copy(update={"platform_admin_api_key": SecretStr(platform_key)})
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
            {
                "id": "GigaChat-3-Lightning",
                "name": "GigaChat-3-Lightning",
                "provider_metadata": {
                    "context_length": 8192,
                    "supported_parameters": ["tools", "temperature"],
                    "pricing": {"input": "0", "output": "0"},
                },
            },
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
    assert body["activated_count"] == 0
    assert {item["model_id"] for item in body["items"]} == {
        "GigaChat-2",
        "GigaChat-3-Lightning",
        "Embeddings-2",
    }

    rows_by_id = {model.model_id: model for model in session.models}
    assert existing_model.is_active is False
    assert existing_model.input_price_per_1k == Decimal("0.12")
    assert existing_model.output_price_per_1k == Decimal("0.34")
    assert rows_by_id["GigaChat-3-Lightning"].input_price_per_1k == Decimal("-1")
    assert rows_by_id["GigaChat-3-Lightning"].output_price_per_1k == Decimal("-1")
    assert rows_by_id["GigaChat-3-Lightning"].is_active is False
    assert rows_by_id["GigaChat-3-Lightning"].capabilities == {
        "context_window_tokens": 8192,
        "tools": True,
        "temperature": True,
    }
    assert rows_by_id["Embeddings-2"].capabilities == {"embeddings": True}


def test_platform_admin_pricing_uses_zero_and_unset_sentinels(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    platform_key = "platform-admin-test-key"
    settings = get_settings().model_copy(update={"platform_admin_api_key": SecretStr(platform_key)})
    model = LlmModel(
        model_id="GigaChat-2",
        version=1,
        name="GigaChat-2",
        is_active=False,
        input_price_per_1k=Decimal("-1"),
        output_price_per_1k=Decimal("-1"),
        capabilities={},
        provider_metadata={},
    )
    session = _MemorySession([model])
    monkeypatch.setattr(llm, "get_settings", lambda: settings)
    app = _create_app(session, settings)

    async def update_prices() -> tuple[httpx.Response, httpx.Response]:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            free = await client.put(
                "/api/v1/llm/admin/models/pricing",
                headers={"Authorization": f"Bearer {platform_key}"},
                json={
                    "model_id": "GigaChat-2",
                    "input_price_per_1k": 0,
                    "output_price_per_1k": 0,
                },
            )
            unset = await client.put(
                "/api/v1/llm/admin/models/pricing",
                headers={"Authorization": f"Bearer {platform_key}"},
                json={
                    "model_id": "GigaChat-2",
                    "input_price_per_1k": -1,
                    "output_price_per_1k": -1,
                },
            )
        return free, unset

    free_response, unset_response = asyncio.run(update_prices())

    assert free_response.status_code == 200
    assert unset_response.status_code == 200
    assert free_response.json()["is_active"] is True
    assert session.models[1].version == 2
    assert session.models[1].is_active is False
    assert session.models[2].version == 3
    assert session.models[2].is_active is False
    assert session.models[2].input_price_per_1k == Decimal("-1")
    assert session.models[2].output_price_per_1k == Decimal("-1")


def test_platform_admin_can_read_catalog_and_update_capabilities(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    platform_key = "platform-admin-test-key"
    settings = get_settings().model_copy(update={"platform_admin_api_key": SecretStr(platform_key)})
    model = LlmModel(
        model_id="GigaChat-2",
        version=1,
        name="GigaChat-2",
        is_active=False,
        input_price_per_1k=Decimal("-1"),
        output_price_per_1k=Decimal("-1"),
        capabilities={"tools": True},
        provider_metadata={"object": "model"},
    )
    session = _MemorySession([model])
    monkeypatch.setattr(llm, "get_settings", lambda: settings)
    app = _create_app(session, settings)

    async def read_and_update() -> tuple[httpx.Response, httpx.Response]:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            headers = {"Authorization": f"Bearer {platform_key}"}
            catalog = await client.get("/api/v1/llm/admin/models", headers=headers)
            update = await client.patch(
                "/api/v1/llm/admin/models/capabilities",
                headers=headers,
                json={
                    "model_id": "GigaChat-2",
                    "capabilities": {
                        "tools": None,
                        "temperature": False,
                        "context_window_tokens": 100,
                    },
                },
            )
        return catalog, update

    catalog_response, update_response = asyncio.run(read_and_update())

    assert catalog_response.status_code == 200
    assert catalog_response.json()["items"][0]["provider_metadata"] == {"object": "model"}
    assert update_response.status_code == 200
    assert model.capabilities == {
        "temperature": False,
        "context_window_tokens": 100,
    }
