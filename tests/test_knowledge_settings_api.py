from __future__ import annotations

import asyncio
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError
from sqlalchemy import insert, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ai_seller_core.api.auth import get_current_principal
from ai_seller_core.api.error_handlers import register_exception_handlers
from ai_seller_core.api.v1.router import router as v1_router
from ai_seller_core.core.config import Settings
from ai_seller_core.persistence.access_policy import AccountRole, Principal
from ai_seller_core.persistence.base import get_session
from ai_seller_core.persistence.models import (
    Account,
    KnowledgeGeneration,
    LlmModel,
    Project,
    ProjectKnowledgeSettings,
    User,
)

ROOT = Path(__file__).resolve().parents[1]
DATABASE_TUNNEL_PORT = 5433


def _upgrade_head(sync_connection, schema: str) -> None:
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "migrations"))
    dialect = sync_connection.dialect
    original_default_schema = dialect.default_schema_name
    dialect.default_schema_name = schema
    try:
        config.attributes["connection"] = sync_connection.execution_options(
            schema_translate_map={None: schema}
        )
        command.upgrade(config, "head")
    finally:
        dialect.default_schema_name = original_default_schema


def test_project_knowledge_settings_revision_and_capability_filter() -> None:
    try:
        database_url = make_url(
            Settings().database_url.get_secret_value()
        ).set(port=DATABASE_TUNNEL_PORT).render_as_string(hide_password=False)
    except ValidationError:
        pytest.skip("Configure DATABASE_URL for PostgreSQL knowledge settings tests")

    async def run() -> None:
        admin_engine = create_async_engine(database_url)
        schema = f"test_knowledge_settings_{uuid4().hex}"
        try:
            async with admin_engine.begin() as connection:
                await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
                await connection.execute(
                    text(
                        f'CREATE TABLE "{schema}".alembic_version '
                        "(version_num VARCHAR(32) NOT NULL, "
                        "CONSTRAINT alembic_version_pkc PRIMARY KEY (version_num))"
                    )
                )

            engine = create_async_engine(
                database_url,
                connect_args={"server_settings": {"search_path": f"{schema},public"}},
            )
            try:
                async with engine.begin() as connection:
                    await connection.run_sync(_upgrade_head, schema)

                session_factory = async_sessionmaker(engine, expire_on_commit=False)
                account_id = str(uuid4())
                project_id = str(uuid4())
                other_project_id = str(uuid4())
                user_id = str(uuid4())
                async with session_factory() as session, session.begin():
                    await session.execute(
                        insert(Account).values(id=account_id, status="active")
                    )
                    await session.execute(insert(User).values(id=user_id))
                    await session.execute(
                        insert(Project).values(
                            id=project_id,
                            account_id=account_id,
                            locale="en",
                            timezone="UTC",
                            settings={},
                            status="active",
                        )
                    )
                    await session.execute(
                        insert(Project).values(
                            id=other_project_id,
                            account_id=account_id,
                            locale="en",
                            timezone="UTC",
                            settings={},
                            status="active",
                        )
                    )
                    await session.execute(
                        insert(LlmModel),
                        [
                            {
                                "model_id": "embedding-model",
                                "version": 1,
                                "name": "Embedding model",
                                "is_active": True,
                                "input_price_per_1k": Decimal("0.001"),
                                "output_price_per_1k": Decimal("0.001"),
                                "capabilities": {
                                    "embeddings": True,
                                    "context_window_tokens": 100,
                                },
                                "provider_metadata": {},
                            },
                            {
                                "model_id": "chat-only-model",
                                "version": 1,
                                "name": "Chat model",
                                "is_active": True,
                                "input_price_per_1k": Decimal("0.001"),
                                "output_price_per_1k": Decimal("0.001"),
                                "capabilities": {},
                                "provider_metadata": {},
                            },
                        ],
                    )
                    generation_id = str(uuid4())
                    await session.execute(
                        insert(KnowledgeGeneration).values(
                            id=generation_id,
                            project_id=project_id,
                            model_id="embedding-model",
                            model_version=1,
                            dimension=2,
                            status="active",
                        )
                    )
                    with pytest.raises(IntegrityError):
                        async with session.begin_nested():
                            await session.execute(
                                insert(ProjectKnowledgeSettings).values(
                                    project_id=other_project_id,
                                    revision=1,
                                    embedding_model_id="embedding-model",
                                    active_generation_id=generation_id,
                                )
                            )

                principal = Principal(
                    user_id=user_id,
                    account_id=account_id,
                    role=AccountRole.ADMIN,
                    scopes=frozenset(
                        {"projects:read", "projects:write", "billing:read"}
                    ),
                )
                current_principal = [principal]
                app = FastAPI()
                register_exception_handlers(app)
                app.include_router(v1_router)

                async def override_session():
                    async with session_factory() as session:
                        yield session

                app.dependency_overrides[get_session] = override_session
                app.dependency_overrides[get_current_principal] = (
                    lambda: current_principal[0]
                )

                async with AsyncClient(
                    transport=ASGITransport(app=app),
                    base_url="http://test",
                ) as client:
                    path = f"/api/v1/projects/{project_id}/knowledge/settings"
                    initial = await client.get(path)
                    assert initial.status_code == 200
                    assert initial.json()["revision"] == 0
                    assert initial.json()["embedding_model_id"] is None
                    assert initial.headers["etag"] == '"0"'

                    current_principal[0] = Principal(
                        user_id=str(uuid4()),
                        account_id=str(uuid4()),
                        role=AccountRole.ADMIN,
                        scopes=frozenset({"projects:read", "projects:write"}),
                    )
                    isolated = await client.get(path)
                    assert isolated.status_code in {403, 404}
                    current_principal[0] = principal

                    models = await client.get(
                        "/api/v1/llm/models?capability=embeddings"
                    )
                    assert models.status_code == 200
                    assert [
                        item["model_id"] for item in models.json()["items"]
                    ] == ["embedding-model"]

                    updated = await client.patch(
                        path,
                        json={"embedding_model_id": "embedding-model"},
                        headers={
                            "If-Match": initial.headers["etag"],
                            "Idempotency-Key": "knowledge-settings-update",
                        },
                    )
                    assert updated.status_code == 200
                    assert updated.json()["revision"] == 1
                    assert updated.json()["embedding_model_id"] == "embedding-model"
                    assert updated.json()["active_generation_id"] is None
                    assert updated.headers["etag"] == '"1"'

                    replayed = await client.patch(
                        path,
                        json={"embedding_model_id": "embedding-model"},
                        headers={
                            "If-Match": initial.headers["etag"],
                            "Idempotency-Key": "knowledge-settings-update",
                        },
                    )
                    assert replayed.status_code == 200
                    assert replayed.json()["revision"] == 1

                    stale = await client.patch(
                        path,
                        json={"embedding_model_id": "chat-only-model"},
                        headers={
                            "If-Match": initial.headers["etag"],
                            "Idempotency-Key": "knowledge-settings-stale",
                        },
                    )
                    assert stale.status_code == 409

                    unsupported = await client.patch(
                        path,
                        json={"embedding_model_id": "chat-only-model"},
                        headers={
                            "If-Match": updated.headers["etag"],
                            "Idempotency-Key": "knowledge-settings-unsupported",
                        },
                    )
                    assert unsupported.status_code == 422
            finally:
                await engine.dispose()
        finally:
            async with admin_engine.begin() as connection:
                await connection.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            await admin_engine.dispose()

    asyncio.run(run())
