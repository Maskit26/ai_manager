from __future__ import annotations

from fastapi import FastAPI

from ai_seller_core.api.v1.router import router as v1_router


def test_llm_endpoints_share_dedicated_swagger_tag():
    app = FastAPI()
    app.include_router(v1_router)

    paths = app.openapi()["paths"]

    assert paths["/api/v1/llm/models"]["get"]["tags"] == ["LLM"]
    assert paths["/api/v1/llm/provider-models"]["get"]["tags"] == ["LLM"]
    assert set(paths["/api/v1/billing/usage"]["get"]["tags"]) == {"billing", "LLM"}
    assert "/api/v1/billing/models" not in paths
