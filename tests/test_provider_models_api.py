from __future__ import annotations

from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from pydantic import SecretStr

from ai_seller_core.api.v1 import billing


@pytest.mark.anyio
async def test_provider_models_endpoint_returns_catalog_without_credentials(monkeypatch):
    settings = SimpleNamespace(
        llm_base_url="https://llm.example/v1/",
        llm_api_key=SecretStr("server-secret"),
        llm_auth_url=None,
        llm_auth_scope=None,
        llm_timeout_seconds=10.0,
    )
    monkeypatch.setattr(billing, "get_settings", lambda: settings)

    class _Provider:
        def __init__(self, **kwargs):
            assert kwargs["base_url"] == "https://llm.example/v1/"
            assert kwargs["api_key"] == settings.llm_api_key

        async def list_models(self):
            return [{"id": "model-a", "name": "Model A"}]

    monkeypatch.setattr(billing, "OpenAICompatibleProvider", _Provider)

    response = await billing.list_provider_models(_principal=None)

    assert response.model_dump() == {
        "items": [{"model_id": "model-a", "name": "Model A"}]
    }
    assert "server-secret" not in repr(response.model_dump())


@pytest.mark.anyio
async def test_provider_models_endpoint_requires_server_configuration(monkeypatch):
    settings = SimpleNamespace(llm_base_url=None, llm_api_key=None)
    monkeypatch.setattr(billing, "get_settings", lambda: settings)

    with pytest.raises(HTTPException) as exc_info:
        await billing.list_provider_models(_principal=None)

    assert exc_info.value.status_code == 503
