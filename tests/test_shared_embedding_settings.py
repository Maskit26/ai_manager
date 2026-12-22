"""Shared embedding selection and generation isolation in a disposable server schema."""

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from fastapi import FastAPI, HTTPException
from fastapi.security import SecurityScopes
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, insert, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from test_agent_release_model_settings import _published_config

from ai_seller_core.api.auth import get_current_principal
from ai_seller_core.api.error_handlers import register_exception_handlers
from ai_seller_core.api.v1.router import router
from ai_seller_core.core.config import Settings
from ai_seller_core.jobs.knowledge_reindex import (
    _activate_generation,
    _reindex_work_state,
    build_knowledge_reindex_handler,
)
from ai_seller_core.jobs.worker import Worker
from ai_seller_core.main import JsonBodyLimitMiddleware
from ai_seller_core.persistence.access_policy import AccountRole, Principal, missing_scopes
from ai_seller_core.persistence.base import get_session
from ai_seller_core.persistence.billing_models import UsageRecord
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogGeneration,
    CatalogSettings,
)
from ai_seller_core.persistence.models import (
    Account,
    AccountMembership,
    AgentDraft,
    AgentRelease,
    BackgroundJob,
    CatalogSource,
    KbDocument,
    KnowledgeGeneration,
    LlmModel,
    Product,
    Project,
    ProjectKnowledgeSettings,
    ProjectOperator,
    Subscription,
    TariffPlan,
    User,
)


def test_shared_agent_embedding_settings(tmp_path):
    async def verify():
        cfg = Settings().model_copy(
            update={
                "catalog_upload_storage_root": str(tmp_path / "private"),
                "catalog_parse_batch_rows": 2,
                "catalog_import_starts_per_hour": 100,
            }
        )
        schema = "test_shared_embedding_" + uuid4().hex
        engine = create_async_engine(
            cfg.database_url.get_secret_value(),
            pool_pre_ping=True,
            connect_args={
                "timeout": 10,
                "command_timeout": 45,
                "server_settings": {"search_path": schema},
            },
        )
        factory = async_sessionmaker(engine, expire_on_commit=False)
        migration = Config(str(Path(__file__).resolve().parents[1] / "alembic.ini"))
        migration.set_main_option(
            "script_location", str(Path(__file__).resolve().parents[1] / "migrations")
        )

        def upgrade(connection):
            migration.attributes["connection"] = connection
            command.upgrade(migration, "head")

        try:
            async with engine.begin() as connection:
                await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
                await connection.run_sync(upgrade)
            account, project, other, user, operator, membership, plan = [
                str(uuid4()) for _ in range(7)
            ]
            now = datetime.now(UTC)
            features = {
                "llm_calls_enabled": True,
                "catalog_import_enabled": True,
                "knowledge_base_enabled": True,
                "multi_channel_enabled": False,
            }
            quotas = {
                "max_projects": 10,
                "max_catalog_sources_per_project": 2,
                "max_products_per_project": 500000,
                "max_kb_documents_per_project": 10,
            }
            async with factory() as db, db.begin():
                await db.execute(insert(Account).values(id=account, status="active"))
                await db.execute(insert(User), [{"id": user}, {"id": operator}])
                await db.execute(
                    insert(Project),
                    [
                        {
                            "id": p,
                            "account_id": account,
                            "locale": "ru",
                            "timezone": "Europe/Samara",
                            "settings": {},
                            "status": "active",
                        }
                        for p in (project, other)
                    ],
                )
                await db.execute(
                    insert(AccountMembership).values(
                        id=membership,
                        account_id=account,
                        user_id=operator,
                        role="operator",
                        status="active",
                    )
                )
                await db.execute(
                    insert(ProjectOperator).values(
                        account_id=account,
                        project_id=project,
                        membership_id=membership,
                        status="active",
                    )
                )
                await db.execute(
                    insert(TariffPlan).values(
                        id=plan,
                        code=plan,
                        version=1,
                        name="Catalog test",
                        is_active=True,
                        included_agents=1,
                        max_agents=3,
                        features=features,
                        limits=quotas,
                    )
                )
                await db.execute(
                    insert(Subscription).values(
                        account_id=account,
                        tariff_plan_id=plan,
                        status="active",
                        current_period_start=now - timedelta(days=1),
                        current_period_end=now + timedelta(days=30),
                        snapshot={
                            "schema_version": 1,
                            "features": features,
                            "limits": quotas,
                            "included_agents": 1,
                            "max_agents": 3,
                        },
                    )
                )
            owner = Principal(
                user,
                account,
                AccountRole.OWNER,
                frozenset(
                    {
                        "projects:read",
                        "projects:write",
                        "dialogs:read",
                        "agents:read",
                        "agents:write",
                        "billing:read",
                    }
                ),
            )
            current = [owner]
            app = FastAPI()
            app.state.settings = cfg
            register_exception_handlers(app)
            app.include_router(router)
            app.add_middleware(JsonBodyLimitMiddleware, max_body_bytes=2 * 1024**2)

            async def session_override():
                async with factory() as db:
                    yield db

            async def principal_override(scopes: SecurityScopes):
                if missing_scopes(current[0], scopes.scopes):
                    raise HTTPException(403)
                return current[0]

            app.dependency_overrides[get_session] = session_override
            app.dependency_overrides[get_current_principal] = principal_override
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                base = f"/api/v1/projects/{project}"
                shared = base + "/agent/embedding-settings"
                legacy = base + "/knowledge/settings"

                async def patch(body, *, path=shared, etag=None, key=None):
                    state = await client.get(path)
                    return await client.patch(
                        path,
                        json=body,
                        headers={
                            "If-Match": etag or state.headers["etag"],
                            "Idempotency-Key": key or str(uuid4()),
                        },
                    )

                # GET is read-only. No models exist yet; explicit initialization saves null once.
                first = await client.get(shared)
                assert first.status_code == 200 and first.json()["revision"] == 0
                empty = await patch({}, path=f"/api/v1/projects/{other}/agent/embedding-settings")
                assert empty.status_code == 200, empty.text
                assert empty.json()["embedding_model_id"] is None
                assert empty.json()["revision"] == 1
                async with factory() as db, db.begin():
                    for mid, active, cap in [
                        ("00-chat", True, False),
                        ("00-string", True, "true"),
                        ("00-inactive", False, True),
                        ("a-embed", True, True),
                        ("z-embed", True, True),
                    ]:
                        db.add(
                            LlmModel(
                                model_id=mid,
                                version=1,
                                name=mid,
                                is_active=active,
                                input_price_per_1k=Decimal("0.001"),
                                output_price_per_1k=Decimal("0"),
                                capabilities={"embeddings": cap, "context_window_tokens": 100},
                                provider_metadata={},
                            )
                        )
                agent = await client.post(
                    base + "/agent", headers={"Idempotency-Key": "create-agent"}
                )
                assert agent.status_code == 201, agent.text
                selected = await client.get(shared)
                assert selected.json()["embedding_model_id"] == "a-embed", selected.text
                assert (
                    selected.json()["revision"] == 1 and selected.json()["selected_model_available"]
                )
                assert (await client.get(legacy)).json() == selected.json()
                candidates = await client.get("/api/v1/llm/models?capability=embeddings")
                assert [x["model_id"] for x in candidates.json()["items"]] == ["a-embed", "z-embed"]
                # Adding a lexically earlier model does not replace a persisted choice.
                async with factory() as db, db.begin():
                    db.add(
                        LlmModel(
                            model_id="000-new",
                            version=1,
                            name="new",
                            is_active=True,
                            input_price_per_1k=Decimal("0.001"),
                            output_price_per_1k=Decimal("0"),
                            capabilities={"embeddings": True, "context_window_tokens": 100},
                            provider_metadata={},
                        )
                    )
                assert (await client.get(shared)).json()["embedding_model_id"] == "a-embed"
                assert (
                    await patch({}, path=f"/api/v1/projects/{other}/agent/embedding-settings")
                ).json()["embedding_model_id"] is None
                # Agent config has no independent embedding selector and releases stay immutable.
                config = _published_config(model_id="00-chat")
                draft_state = await client.get(base + "/agent")
                bad_config = dict(
                    config, model_settings={"model_id": "00-chat", "embedding_model_id": "z-embed"}
                )
                rejected = await client.patch(
                    base + "/agent/draft",
                    json={"config": bad_config},
                    headers={
                        "If-Match": draft_state.headers["etag"],
                        "Idempotency-Key": "duplicate-selector",
                    },
                )
                assert rejected.status_code == 422, rejected.text
                saved = await client.patch(
                    base + "/agent/draft",
                    json={"config": config},
                    headers={
                        "If-Match": draft_state.headers["etag"],
                        "Idempotency-Key": "save-draft",
                    },
                )
                assert saved.status_code == 200, saved.text
                published = await client.post(
                    base + "/agent/publish", headers={"Idempotency-Key": "publish-agent"}
                )
                assert published.status_code == 201, published.text
                release_id = published.json()["id"]
                snapshot = published.json()["snapshot"]

                # Independent active generations may temporarily serve a previously selected pair.
                async with factory() as db, db.begin():
                    source = CatalogSource(
                        project_id=project, kind="csv", status="active", is_authoritative=True
                    )
                    db.add(source)
                    await db.flush()
                    db.add(
                        Product(
                            project_id=project,
                            source_id=source.id,
                            external_id="P",
                            name="Product",
                            attributes={},
                            status="active",
                        )
                    )
                    kg = KnowledgeGeneration(
                        project_id=project,
                        model_id="a-embed",
                        model_version=1,
                        status="active",
                        dimension=2,
                        total_chunks=1,
                        indexed_chunks=1,
                    )
                    cg = CatalogGeneration(
                        project_id=project,
                        model_id="a-embed",
                        model_version=1,
                        status="active",
                        dimension=2,
                        embedding_space="aembed1",
                        target_revision=1,
                        total_products=1,
                        indexed_products=1,
                    )
                    db.add_all([kg, cg])
                    await db.flush()
                    knowledge_id, catalog_id = kg.id, cg.id
                    db.add(
                        CatalogSettings(
                            project_id=project, source_id=source.id, active_generation_id=cg.id
                        )
                    )
                    db.add(
                        ProjectKnowledgeSettings(
                            project_id=project,
                            revision=2,
                            embedding_model_id="a-embed",
                            embedding_model_version=1,
                            active_generation_id=kg.id,
                            created_by=user,
                        )
                    )
                    doc = KbDocument(
                        project_id=project,
                        source_key="doc",
                        filename="doc.txt",
                        title="Doc",
                        content="Actual knowledge text.",
                        version=1,
                        status="active",
                    )
                    db.add(doc)
                    await db.flush()
                current_state = await client.get(shared)
                assert not current_state.json()["knowledge_reindex_required"]
                assert not current_state.json()["catalog_reindex_required"]
                wrong = await patch({"embedding_model_id": None, "embedding_model_version": 1})
                assert wrong.status_code == 422
                for mid in ["00-chat", "00-string", "00-inactive"]:
                    assert (
                        await patch({"embedding_model_id": mid, "embedding_model_version": 1})
                    ).status_code == 422
                chosen = await patch(
                    {"embedding_model_id": "z-embed", "embedding_model_version": 1}, key="choose-z"
                )
                assert chosen.status_code == 200 and chosen.json()["revision"] == 3, chosen.text
                assert chosen.json()["active_generation"]["model_id"] == "a-embed"
                assert chosen.json()["catalog_active_generation"]["model_id"] == "a-embed"
                assert (
                    chosen.json()["knowledge_reindex_required"]
                    and chosen.json()["catalog_reindex_required"]
                )
                assert (await client.get(legacy)).json()["embedding_model_id"] == "z-embed"
                assert (
                    await patch(
                        {"embedding_model_id": "a-embed", "embedding_model_version": 1}, etag='"2"'
                    )
                ).status_code == 409
                current[0] = Principal(
                    operator,
                    account,
                    AccountRole.OPERATOR,
                    frozenset({"projects:read", "projects:write"}),
                )
                forbidden = await client.patch(
                    shared,
                    json={"embedding_model_id": "z-embed", "embedding_model_version": 1},
                    headers={"If-Match": '"2"', "Idempotency-Key": "choose-z"},
                )
                assert forbidden.status_code == 403, forbidden.text
                current[0] = owner

                # Price previews neither bill nor enqueue; each domain counts only its own data.
                quote = await client.post(
                    shared + "/reindex/estimate", json={}, headers={"If-Match": '"3"'}
                )
                assert quote.status_code == 200, quote.text
                assert not quote.json()["price_is_fixed"]
                assert quote.json()["estimate_kind"] == "context_window_reserve_upper_bound"
                assert [x["items"] for x in quote.json()["items"]] == [1, 1]
                assert all(x["maximum_input_tokens"] == 100 for x in quote.json()["items"])
                assert (
                    await client.post(
                        shared + "/reindex/estimate", json={}, headers={"If-Match": '"2"'}
                    )
                ).status_code == 409
                async with factory() as db:
                    assert await db.scalar(select(func.count()).select_from(UsageRecord)) == 0
                    assert await db.scalar(select(func.count()).select_from(BackgroundJob)) == 0
                    assert (await db.get(AgentRelease, release_id)).snapshot == snapshot
                    draft = await db.scalar(
                        select(AgentDraft).where(AgentDraft.project_id == project)
                    )
                    assert "embedding_model_id" not in draft.config.get("model_settings", {})

                kb_headers = {"If-Match": '"3"', "Idempotency-Key": "kb-rebuild"}
                kb = await client.post(
                    base + "/knowledge/reindex",
                    headers=kb_headers,
                    json=await _knowledge_confirmation(factory, base + "/knowledge/reindex"),
                )
                assert kb.status_code == 202, kb.text
                cat_headers = {"If-Match": '"3"', "Idempotency-Key": "catalog-rebuild"}
                cat = await client.post(base + "/catalog/reindex", json={}, headers=cat_headers)
                assert cat.status_code == 202, cat.text
                assert cat.json()["execution_available"] and cat.json()["indexed_products"] == 0
                assert (
                    await client.post(base + "/catalog/reindex", json={}, headers=cat_headers)
                ).json()["id"] == cat.json()["id"]
                assert (
                    await client.post(
                        base + "/knowledge/reindex",
                        headers=kb_headers,
                        json=await _knowledge_confirmation(factory, base + "/knowledge/reindex"),
                    )
                ).json()["id"] == kb.json()["id"]
                cat_path = base + "/catalog/generations/" + cat.json()["id"]
                assert (await client.get(cat_path)).status_code == 200
                assert (await client.get(cat_path.replace(project, other))).status_code == 404
                assert (
                    await client.post(
                        base + "/catalog/reindex",
                        json={},
                        headers=cat_headers | {"Idempotency-Key": "catalog-duplicate"},
                    )
                ).status_code == 409

                # Real worker failure leaves both active generation pointers untouched.
                worker = Worker(
                    queue="knowledge_reindex",
                    settings=cfg,
                    session_factory=factory,
                    handlers={
                        "reindex_knowledge": build_knowledge_reindex_handler(
                            session_factory=factory,
                            embedding_provider_factory=None,
                            search_index=None,
                        )
                    },
                )
                job = await worker._claim()
                assert job.id == kb.json()["job_id"]
                await worker._execute(job)
                info = (await client.get(base + "/knowledge/generations/" + kb.json()["id"])).json()
                assert (
                    info["status"] == "failed" and info["error_code"] == "search_index_unavailable"
                )
                cancelled = await client.post(cat_path + "/cancel")
                assert cancelled.status_code == 202 and cancelled.json()["status"] == "cancelled", (
                    cancelled.text
                )
                info = (await client.get(shared)).json()
                assert info["active_generation_id"] == knowledge_id
                assert info["catalog_active_generation"]["id"] == catalog_id
                assert (await client.get(cat_path)).json()["status"] == "cancelled"

                # Version changes fence a KB build before another paid batch and at activation.
                next_kb = await client.post(
                    base + "/knowledge/reindex",
                    headers=kb_headers | {"Idempotency-Key": "kb-version-fence"},
                    json=await _knowledge_confirmation(factory, base + "/knowledge/reindex"),
                )
                assert next_kb.status_code == 202, next_kb.text
                next_id = next_kb.json()["id"]
                async with factory() as db, db.begin():
                    old = await db.scalar(
                        select(LlmModel).where(
                            LlmModel.model_id == "z-embed", LlmModel.version == 1
                        )
                    )
                    old.is_active = False
                    db.add(
                        LlmModel(
                            model_id="z-embed",
                            version=2,
                            name="Z2",
                            is_active=True,
                            input_price_per_1k=Decimal("0.002"),
                            output_price_per_1k=Decimal("0"),
                            capabilities={"embeddings": True, "context_window_tokens": 100},
                            provider_metadata={},
                        )
                    )
                    newgen = await db.get(KnowledgeGeneration, next_id)
                    newgen.dimension = 2
                    newgen.total_chunks = 0
                    newgen.indexed_chunks = 0
                assert not (await client.get(shared)).json()["selected_model_available"]
                changed = await patch(
                    {"embedding_model_id": "z-embed", "embedding_model_version": 2}
                )
                assert changed.status_code == 200 and changed.json()["revision"] == 4, changed.text
                assert (
                    await _reindex_work_state(factory, project_id=project, generation_id=next_id)
                    == "model_changed"
                )

                class CleanupOnlyIndex:
                    async def delete_knowledge_generation(self, **scope):
                        assert scope == {"project_id": project, "generation_id": next_id}

                await _activate_generation(
                    factory,
                    project_id=project,
                    generation_id=next_id,
                    requested_by=user,
                    search_index=CleanupOnlyIndex(),
                )
                async with factory() as db:
                    assert (await db.get(KnowledgeGeneration, next_id)).status == "failed"
                    assert (await db.get(KnowledgeGeneration, knowledge_id)).status == "active"
                    assert (await db.get(CatalogGeneration, catalog_id)).status == "active"
                    assert await db.scalar(select(func.count()).select_from(UsageRecord)) == 0

                # Explicit clearing is not an implicit request to select another default.
                cleared = await patch({"embedding_model_id": None, "embedding_model_version": None})
                assert cleared.status_code == 200 and cleared.json()["revision"] == 5
                assert (await patch({})).json()["embedding_model_id"] is None
                async with factory() as db:
                    before = await db.scalar(select(func.count()).select_from(BackgroundJob))
                # Concurrent editors share a single optimistic revision across both aliases.
                answers = await asyncio.gather(
                    patch(
                        {"embedding_model_id": "a-embed", "embedding_model_version": 1}, etag='"5"'
                    ),
                    patch(
                        {"embedding_model_id": "z-embed", "embedding_model_version": 2},
                        etag='"5"',
                        path=legacy,
                    ),
                )
                assert sorted(x.status_code for x in answers) == [200, 409]
                async with factory() as db:
                    assert (
                        await db.scalar(select(func.count()).select_from(BackgroundJob)) == before
                    )
                    assert (await db.get(AgentRelease, release_id)).snapshot == snapshot
                # PostgreSQL independently rejects half a model identity.
                async with factory() as db, db.begin():
                    with pytest.raises(IntegrityError):
                        async with db.begin_nested():
                            db.add(
                                ProjectKnowledgeSettings(
                                    project_id=other,
                                    revision=2,
                                    embedding_model_id="a-embed",
                                    embedding_model_version=None,
                                )
                            )
                            await db.flush()
        finally:
            async with engine.begin() as connection:
                await connection.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            await engine.dispose()

    asyncio.run(verify())


async def _knowledge_confirmation(factory, path):
    from ai_seller_core.persistence.knowledge_service import knowledge_source_revision

    project_id = str(path).split("/projects/", 1)[1].split("/", 1)[0]
    async with factory() as session:
        return {
            "maximum_cost": "100",
            "source_revision": await knowledge_source_revision(session, project_id),
        }
