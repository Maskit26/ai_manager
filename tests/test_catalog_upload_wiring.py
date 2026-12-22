import asyncio
import re

import httpx

from ai_seller_core.core.config import Settings
from ai_seller_core.jobs.cli import BACKGROUND_QUEUES, build_handlers
from ai_seller_core.main import app
from ai_seller_core.persistence.base import database_lifespan


def test_catalog_upload_handlers_registered_in_both_profiles(tmp_path):
    assert "knowledge_documents" in BACKGROUND_QUEUES

    async def verify():
        cfg = Settings().model_copy(
            update={"catalog_upload_storage_root": str(tmp_path / "private")}
        )
        async with database_lifespan(cfg), httpx.AsyncClient() as client:
            for profile in ("development", "production"):
                handlers = build_handlers(
                    settings=cfg.model_copy(update={"app_env": profile}),
                    worker_id="catalog-test",
                    max_api_client=client,
                    llm_api_client=client,
                )
                for name in (
                    "knowledge_document_process",
                    "upload_verify",
                    "catalog_upload_verify",
                    "catalog_upload_preview",
                    "catalog_upload_cancel",
                ):
                    assert callable(handlers[name])

    asyncio.run(verify())


def test_public_operation_summaries_and_descriptions_are_russian():
    for path, methods in app.openapi()["paths"].items():
        for method, operation in methods.items():
            if method not in {"get", "post", "put", "patch", "delete", "head", "options"}:
                continue
            assert re.search(r"[А-Яа-яЁё]", operation.get("summary", "")), (path, method)
            description = operation.get("description")
            assert not description or re.search(r"[А-Яа-яЁё]", description), (path, method)
