from __future__ import annotations

import asyncio
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from fastapi import FastAPI, HTTPException
from fastapi.security import SecurityScopes
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError
from sqlalchemy import func, insert, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ai_seller_core.api.auth import get_current_principal
from ai_seller_core.api.error_handlers import register_exception_handlers
from ai_seller_core.api.v1.router import router as v1_router
from ai_seller_core.core.config import Settings
from ai_seller_core.jobs import knowledge_reindex
from ai_seller_core.jobs.knowledge_reindex import (
    _cancel_generation,
)
from ai_seller_core.persistence.access_policy import (
    AccountRole,
    Principal,
    missing_scopes,
)
from ai_seller_core.persistence.base import get_session
from ai_seller_core.persistence.models import (
    Account,
    KbChunk,
    KbDocument,
    KnowledgeGeneration,
    LlmModel,
    Project,
    ProjectKnowledgeSettings,
    User,
)

ROOT = Path(__file__).resolve().parents[1]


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


def test_project_knowledge_settings_revision_and_capability_filter(monkeypatch) -> None:
    try:
        database_url = Settings().database_url.get_secret_value()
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
                connect_args={"server_settings": {"search_path": schema}},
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
                    await session.execute(insert(Account).values(id=account_id, status="active"))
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

                from datetime import UTC, datetime, timedelta

                from ai_seller_core.persistence.models import Subscription, TariffPlan

                async with session_factory() as session, session.begin():
                    plan_id = str(uuid4())
                    features = {"knowledge_base_enabled": True, "llm_calls_enabled": True}
                    session.add(
                        TariffPlan(
                            id=plan_id,
                            code=plan_id,
                            version=1,
                            name="Knowledge API test",
                            is_active=True,
                            included_agents=1,
                            max_agents=3,
                            features=features,
                            limits={},
                        )
                    )
                    await session.flush()
                    session.add(
                        Subscription(
                            account_id=account_id,
                            tariff_plan_id=plan_id,
                            status="active",
                            current_period_start=datetime.now(UTC) - timedelta(days=1),
                            current_period_end=datetime.now(UTC) + timedelta(days=30),
                            snapshot={
                                "schema_version": 1,
                                "features": features,
                                "limits": {},
                                "included_agents": 1,
                                "max_agents": 3,
                            },
                        )
                    )

                principal = Principal(
                    user_id=user_id,
                    account_id=account_id,
                    role=AccountRole.ADMIN,
                    scopes=frozenset({"projects:read", "projects:write", "billing:read"}),
                )
                current_principal = [principal]
                app = FastAPI()
                register_exception_handlers(app)
                app.include_router(v1_router)

                async def override_session():
                    async with session_factory() as session:
                        yield session

                app.dependency_overrides[get_session] = override_session

                async def override_principal(
                    security_scopes: SecurityScopes,
                ) -> Principal:
                    principal = current_principal[0]
                    if missing_scopes(principal, security_scopes.scopes):
                        raise HTTPException(status_code=403, detail="Missing scope")
                    return principal

                app.dependency_overrides[get_current_principal] = override_principal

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

                    read_only = Principal(
                        user_id=user_id,
                        account_id=account_id,
                        role=AccountRole.ADMIN,
                        scopes=frozenset({"projects:read"}),
                    )
                    current_principal[0] = read_only
                    forbidden_update = await client.patch(
                        path,
                        json={
                            "embedding_model_id": "embedding-model",
                            "embedding_model_version": 1,
                        },
                        headers={
                            "If-Match": initial.headers["etag"],
                            "Idempotency-Key": "knowledge-settings-read-only",
                        },
                    )
                    assert forbidden_update.status_code == 403
                    current_principal[0] = principal

                    missing_precondition = await client.patch(
                        path,
                        json={"embedding_model_id": "embedding-model"},
                        headers={"Idempotency-Key": "knowledge-settings-no-etag"},
                    )
                    assert missing_precondition.status_code == 428

                    current_principal[0] = Principal(
                        user_id=str(uuid4()),
                        account_id=str(uuid4()),
                        role=AccountRole.ADMIN,
                        scopes=frozenset({"projects:read", "projects:write"}),
                    )
                    isolated_update = await client.patch(
                        path,
                        json={
                            "embedding_model_id": "embedding-model",
                            "embedding_model_version": 1,
                        },
                        headers={
                            "If-Match": initial.headers["etag"],
                            "Idempotency-Key": "knowledge-settings-cross-account",
                        },
                    )
                    assert isolated_update.status_code in {403, 404}
                    current_principal[0] = principal

                    models = await client.get("/api/v1/llm/models?capability=embeddings")
                    assert models.status_code == 200
                    assert [item["model_id"] for item in models.json()["items"]] == [
                        "embedding-model"
                    ]

                    updated = await client.patch(
                        path,
                        json={
                            "embedding_model_id": "embedding-model",
                            "embedding_model_version": 1,
                        },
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

                    stale_reindex = await client.post(
                        f"/api/v1/projects/{project_id}/knowledge/reindex",
                        headers={
                            "If-Match": initial.headers["etag"],
                            "Idempotency-Key": "knowledge-reindex-stale",
                        },
                        json=await _knowledge_confirmation(session_factory, project_id),
                    )
                    assert stale_reindex.status_code == 409

                    replayed = await client.patch(
                        path,
                        json={
                            "embedding_model_id": "embedding-model",
                            "embedding_model_version": 1,
                        },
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
                        json={
                            "embedding_model_id": "chat-only-model",
                            "embedding_model_version": 1,
                        },
                        headers={
                            "If-Match": updated.headers["etag"],
                            "Idempotency-Key": "knowledge-settings-unsupported",
                        },
                    )
                    assert unsupported.status_code == 422

                    no_documents = await client.post(
                        f"/api/v1/projects/{project_id}/knowledge/reindex",
                        headers={
                            "If-Match": updated.headers["etag"],
                            "Idempotency-Key": "knowledge-reindex-no-documents",
                        },
                        json=await _knowledge_confirmation(session_factory, project_id),
                    )
                    assert no_documents.status_code == 422
                    assert no_documents.json()["error"]["code"] == "knowledge_documents_required"

                    document_id = str(uuid4())
                    async with session_factory() as session, session.begin():
                        await session.execute(
                            insert(KbDocument).values(
                                id=document_id,
                                project_id=project_id,
                                source_key="source-1",
                                filename="source.txt",
                                title="Source",
                                content="A real knowledge document.",
                                version=1,
                                status="active",
                            )
                        )

                    unconfirmed = await client.post(
                        f"/api/v1/projects/{project_id}/knowledge/reindex",
                        headers={
                            "If-Match": updated.headers["etag"],
                            "Idempotency-Key": "unconfirmed-index",
                        },
                    )
                    assert unconfirmed.status_code == 422
                    stale_source = await client.post(
                        f"/api/v1/projects/{project_id}/knowledge/reindex",
                        headers={
                            "If-Match": updated.headers["etag"],
                            "Idempotency-Key": "stale-source",
                        },
                        json={"maximum_cost": "100", "source_revision": "0" * 64},
                    )
                    assert stale_source.status_code == 409
                    assert stale_source.json()["error"]["code"] == "knowledge_source_changed"

                    started = await client.post(
                        f"/api/v1/projects/{project_id}/knowledge/reindex",
                        headers={
                            "If-Match": updated.headers["etag"],
                            "Idempotency-Key": "knowledge-reindex-start",
                        },
                        json=await _knowledge_confirmation(session_factory, project_id),
                    )
                    assert started.status_code == 202
                    assert started.json()["status"] == "building"
                    assert started.json()["dimension"] is None
                    assert started.json()["total_chunks"] == 1

                    staged_generation_id = started.json()["id"]
                    generation_status = await client.get(
                        f"/api/v1/projects/{project_id}/knowledge/generations/"
                        f"{staged_generation_id}"
                    )
                    assert generation_status.status_code == 200
                    assert generation_status.json()["indexed_chunks"] == 0

                    current_principal[0] = Principal(
                        user_id=str(uuid4()),
                        account_id=str(uuid4()),
                        role=AccountRole.ADMIN,
                        scopes=frozenset({"projects:read", "projects:write"}),
                    )
                    isolated_generation = await client.get(
                        f"/api/v1/projects/{other_project_id}/knowledge/"
                        f"generations/{staged_generation_id}"
                    )
                    assert isolated_generation.status_code in {403, 404}
                    current_principal[0] = principal

                    cancelled = await client.post(
                        f"/api/v1/projects/{project_id}/knowledge/generations/"
                        f"{staged_generation_id}/cancel"
                    )
                    assert cancelled.status_code == 202
                    assert cancelled.json()["cancel_requested"] is True

                    await _cancel_generation(
                        session_factory,
                        project_id=project_id,
                        generation_id=staged_generation_id,
                        search_index=None,
                    )

                    async with session_factory() as session:
                        cancelled_generation = await session.get(
                            KnowledgeGeneration, staged_generation_id
                        )
                    assert cancelled_generation.status == "cancelled"

                    active_settings = await client.get(path)
                    assert active_settings.json()["active_generation_id"] is None

                    retried = await client.post(
                        f"/api/v1/projects/{project_id}/knowledge/reindex",
                        headers={
                            "If-Match": updated.headers["etag"],
                            "Idempotency-Key": "knowledge-reindex-retry",
                        },
                        json=await _knowledge_confirmation(session_factory, project_id),
                    )
                    assert retried.status_code == 202
                    candidate_generation_id = retried.json()["id"]
                    assert candidate_generation_id != staged_generation_id

                    async with session_factory() as session, session.begin():
                        await session.execute(
                            insert(ProjectKnowledgeSettings).values(
                                project_id=project_id,
                                revision=2,
                                embedding_model_id="embedding-model",
                                embedding_model_version=1,
                                active_generation_id=generation_id,
                                created_by=user_id,
                            )
                        )

                    async with session_factory() as session, session.begin():
                        document = await session.scalar(
                            select(KbDocument).where(KbDocument.project_id == project_id)
                        )
                        candidate = await session.get(KnowledgeGeneration, candidate_generation_id)
                        candidate.dimension = 2
                        candidate.total_chunks = candidate.indexed_chunks = 1
                        session.add(
                            KbChunk(
                                id=str(uuid4()),
                                project_id=project_id,
                                document_id=document.id,
                                generation_id=candidate_generation_id,
                                chunk_index=0,
                                content=document.content,
                                vector_id=str(uuid4()),
                            )
                        )
                    await knowledge_reindex._activate_generation(
                        session_factory,
                        project_id=project_id,
                        generation_id=candidate_generation_id,
                        requested_by=user_id,
                        search_index=None,
                    )

                    async with session_factory() as session:
                        old_generation = await session.get(KnowledgeGeneration, generation_id)
                        new_generation = await session.get(
                            KnowledgeGeneration, candidate_generation_id
                        )
                        latest_settings = await session.scalar(
                            select(ProjectKnowledgeSettings)
                            .where(ProjectKnowledgeSettings.project_id == project_id)
                            .order_by(ProjectKnowledgeSettings.revision.desc())
                            .limit(1)
                        )
                    assert old_generation.status == "retired"
                    assert new_generation.status == "active"
                    assert new_generation.dimension == 2
                    assert new_generation.indexed_chunks == 1
                    assert latest_settings.active_generation_id == candidate_generation_id
                    assert latest_settings.embedding_model_version == 1

                    latest_response = await client.get(path)
                    next_reindex = await client.post(
                        f"/api/v1/projects/{project_id}/knowledge/reindex",
                        headers={
                            "If-Match": latest_response.headers["etag"],
                            "Idempotency-Key": "knowledge-reindex-dimension-failure",
                        },
                        json=await _knowledge_confirmation(session_factory, project_id),
                    )
                    assert next_reindex.status_code == 202
                    failed_generation_id = next_reindex.json()["id"]
                    with pytest.raises(knowledge_reindex.KnowledgeReindexError) as error:
                        knowledge_reindex._validate_vectors(((0.1, 0.2), (0.2, 0.3)), 1)
                    await knowledge_reindex._fail_generation(
                        session_factory,
                        project_id=project_id,
                        generation_id=failed_generation_id,
                        error_code=error.value.code,
                        search_index=None,
                    )
                    async with session_factory() as session:
                        old_active_after_failure = await session.get(
                            KnowledgeGeneration, candidate_generation_id
                        )
                        failed_generation = await session.get(
                            KnowledgeGeneration, failed_generation_id
                        )
                        failed_chunks = await session.scalar(
                            select(func.count(KbChunk.id)).where(
                                KbChunk.project_id == project_id,
                                KbChunk.generation_id == failed_generation_id,
                            )
                        )
                    assert old_active_after_failure.status == "active"
                    assert failed_generation.status == "failed"
                    assert failed_generation.error_code == "embedding_result_count_mismatch"
                    assert failed_chunks == 0
            finally:
                await engine.dispose()
        finally:
            async with admin_engine.begin() as connection:
                await connection.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            await admin_engine.dispose()

    asyncio.run(run())


async def _knowledge_confirmation(factory, project_id):
    from ai_seller_core.persistence.knowledge_service import knowledge_source_revision

    async with factory() as session:
        return {
            "maximum_cost": "100",
            "source_revision": await knowledge_source_revision(session, project_id),
        }
