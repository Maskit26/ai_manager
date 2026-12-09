from __future__ import annotations

import httpx
import pytest
from fastapi import FastAPI
from pydantic import SecretStr

from ai_seller_core.api.v1 import llm
from ai_seller_core.api.v1.router import router as v1_router
from ai_seller_core.core.config import get_settings
from ai_seller_core.dialog.openai_compatible_provider import OpenAICompatibleProvider


@pytest.mark.anyio
async def test_provider_model_discovery_is_platform_admin_only(monkeypatch):
    platform_key = "platform-admin-test-key-with-more-than-32-characters"
    settings = get_settings().model_copy(
        update={
            "platform_admin_api_key": SecretStr(platform_key),
            "llm_base_url": "https://llm.example/v1/",
            "llm_api_key": SecretStr("server-secret"),
        }
    )
    monkeypatch.setattr(llm, "get_settings", lambda: settings)

    async def list_models(self):
        return [{"id": "provider-model", "name": "Provider model"}]

    monkeypatch.setattr(OpenAICompatibleProvider, "list_models", list_models)

    app = FastAPI()
    app.include_router(v1_router)
    app.dependency_overrides[get_settings] = lambda: settings
    path = "/api/v1/llm/provider-models"

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    ) as client:
        unauthenticated = await client.get(path)
        tenant_credential = await client.get(
            path,
            headers={"Authorization": "Bearer tenant-credential"},
        )
        platform_admin = await client.get(
            path,
            headers={"Authorization": f"Bearer {platform_key}"},
        )

    assert unauthenticated.status_code == 401
    assert tenant_credential.status_code == 401
    assert platform_admin.status_code == 200
    assert platform_admin.json() == {
        "items": [{"model_id": "provider-model", "name": "Provider model"}]
    }
    assert "server-secret" not in platform_admin.text
