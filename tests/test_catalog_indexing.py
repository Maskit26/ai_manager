"""Catalog execution against disposable server SQL schemas and real search indexes."""

import asyncio
import json
import os
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from fastapi.security import SecurityScopes
from pydantic import SecretStr
from sqlalchemy import func, insert, select, text, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ai_seller_core.api.v1.knowledge import _catalog_generation
from ai_seller_core.core.config import Settings
from ai_seller_core.dialog.embedding_provider import EmbeddingResult
from ai_seller_core.dialog.provider_errors import LLMProviderAmbiguousError
from ai_seller_core.jobs import catalog_indexing as indexing
from ai_seller_core.jobs.production_handlers import build_production_handlers
from ai_seller_core.jobs.repository import enqueue_job
from ai_seller_core.jobs.worker import Worker
from ai_seller_core.persistence.billing_models import DancoinReservation, UsageRecord
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogEmbeddingCache,
    CatalogGeneration,
    CatalogIndexOperation,
    CatalogSettings,
)
from ai_seller_core.persistence.meilisearch import (
    INDEX_ACTIONS,
    SEARCH_ACTIONS,
    MeilisearchIndex,
    search_index_lifespan,
)
from ai_seller_core.persistence.models import (
    Account,
    BackgroundJob,
    CatalogSource,
    DancoinBalance,
    LlmModel,
    Product,
    Project,
    ProjectKnowledgeSettings,
    Subscription,
    TariffPlan,
)
from ai_seller_core.persistence.search_index import SearchSubmissionAmbiguousError


def test_batches_count_actual_utf8_and_vector_json_bytes():
    docs = [{"name": "Товар", "_vectors": {"s": [0.123456789] * 16}} for _ in range(5)]
    limit = len(indexing.canonical(docs[:2]))
    batches = list(indexing.document_batches(docs, byte_limit=limit))
    assert [len(batch) for batch in batches] == [2, 2, 1]
    assert all(len(indexing.canonical(batch)) <= limit for batch in batches)
    assert len(list(indexing.document_batches(docs, count_limit=1))) == 5
    with pytest.raises(indexing.CatalogIndexingError, match="index_document_too_large"):
        list(indexing.document_batches(docs, byte_limit=2))


def test_catalog_generations_live(tmp_path, monkeypatch, knowledge_file_factory):
    """Set MEILISEARCH_TEST_MASTER_KEY_FILE to opt in to private engine integration."""
    credentials = os.environ.get("MEILISEARCH_TEST_MASTER_KEY_FILE")
    if not credentials:
        pytest.skip("Real Meilisearch admin credentials path is required")
    raw = Path(credentials).read_text(encoding="utf-8").strip()
    master = next(
        (
            line.split("=", 1)[1].strip().strip("\"'")
            for line in raw.splitlines()
            if line.startswith("MEILI_MASTER_KEY=")
        ),
        raw,
    )
    monkeypatch.setattr(indexing, "PAGE_SIZE", 2)

    async def verify():
        cfg = Settings()
        suffix = uuid4().hex
        schema = "test_catalog_indexing_" + suffix
        engine = create_async_engine(
            cfg.database_url.get_secret_value(),
            connect_args={
                "timeout": 10,
                "command_timeout": 45,
                "server_settings": {"search_path": schema},
            },
        )
        factory = async_sessionmaker(engine, expire_on_commit=False)
        root = Path(__file__).resolve().parents[1]
        migration = Config(str(root / "alembic.ini"))
        migration.set_main_option("script_location", str(root / "migrations"))

        def upgrade(connection):
            migration.attributes["connection"] = connection
            command.upgrade(migration, "head")
            command.downgrade(migration, "20270105_shared_embedding")
            command.upgrade(migration, "head")

        products_index, kb_index = "test_products_" + suffix, "test_knowledge_" + suffix
        cfg = cfg.model_copy(
            update={
                "meilisearch_index_products": products_index,
                "meilisearch_index_kb_chunks": kb_index,
            }
        )
        account, project, other, source, other_source, plan = [str(uuid4()) for _ in range(6)]
        ids = sorted(str(uuid4()) for _ in range(3))
        keys = []
        try:
            async with engine.begin() as conn:
                await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
                await conn.run_sync(upgrade)
            now = datetime.now(UTC)
            features = {
                "llm_calls_enabled": True,
                "catalog_import_enabled": True,
                "knowledge_base_enabled": True,
                "multi_channel_enabled": False,
            }
            async with factory() as db, db.begin():
                await db.execute(insert(Account).values(id=account, status="active"))
                await db.execute(
                    insert(Project),
                    [
                        {
                            "id": p,
                            "account_id": account,
                            "status": "active",
                            "locale": "ru",
                            "timezone": "Europe/Samara",
                            "settings": {},
                        }
                        for p in (project, other)
                    ],
                )
                await db.execute(
                    insert(TariffPlan).values(
                        id=plan,
                        code=plan,
                        version=1,
                        name="Index test",
                        is_active=True,
                        included_agents=1,
                        max_agents=3,
                        features=features,
                        limits={},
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
                            "limits": {},
                            "included_agents": 1,
                            "max_agents": 3,
                        },
                    )
                )
                await db.execute(
                    insert(DancoinBalance).values(
                        account_id=account,
                        purchased_balance=Decimal("10000"),
                    )
                )
                await db.execute(
                    insert(LlmModel),
                    [
                        {
                            "model_id": mid,
                            "version": version,
                            "name": mid,
                            "is_active": active,
                            "input_price_per_1k": Decimal("1"),
                            "output_price_per_1k": Decimal("0"),
                            "provider_metadata": {},
                            "capabilities": {"embeddings": True, "context_window_tokens": 8192},
                        }
                        for mid, version, active in [
                            ("test-embed", 1, False),
                            ("test-embed", 2, True),
                            ("other-embed", 1, True),
                        ]
                    ],
                )
                await db.execute(
                    insert(CatalogSource),
                    [
                        {
                            "id": s,
                            "project_id": p,
                            "kind": "csv",
                            "status": "active",
                            "is_authoritative": True,
                            "mapping": {},
                        }
                        for p, s in [(project, source), (other, other_source)]
                    ],
                )
                await db.execute(
                    insert(CatalogSettings),
                    [
                        {"project_id": p, "source_id": s, "catalog_revision": 2}
                        for p, s in [(project, source), (other, other_source)]
                    ],
                )
                await db.execute(
                    insert(ProjectKnowledgeSettings),
                    [
                        {
                            "project_id": p,
                            "revision": 1,
                            "embedding_model_id": "test-embed",
                            "embedding_model_version": 1,
                            "created_by": "index-test",
                        }
                        for p in (project, other)
                    ],
                )
                await db.execute(
                    insert(Product),
                    [
                        {
                            "id": pid,
                            "project_id": project,
                            "source_id": source,
                            "external_id": pid,
                            "name": "Product " + str(i),
                            "description": "A useful product",
                            "price": Decimal("100"),
                            "in_stock": True,
                            "status": "active",
                            "attributes": {"password": "never-send-this"},
                        }
                        for i, pid in enumerate(ids)
                    ]
                    + [
                        {
                            "id": str(uuid4()),
                            "project_id": other,
                            "source_id": other_source,
                            "external_id": "other",
                            "name": "Other tenant product",
                            "price": Decimal("5"),
                            "in_stock": True,
                            "status": "active",
                            "attributes": {},
                        }
                    ],
                )
            async with search_index_lifespan(cfg, admin_key=SecretStr(master)) as admin:
                try:
                    await admin.provision()
                    for mid, version, dim in [("test-embed", 1, 2), ("other-embed", 1, 3)]:
                        await admin.provision_space(
                            model_id=mid, model_version=version, dimension=dim, index=admin.products
                        )
                    for role, actions in [("read", SEARCH_ACTIONS), ("write", INDEX_ACTIONS)]:
                        keys.append(
                            await admin._request(
                                "POST",
                                "keys",
                                admin=True,
                                body={
                                    "name": "temporary-catalog-indexing-" + role + suffix,
                                    "actions": actions,
                                    "indexes": [products_index, kb_index],
                                    "expiresAt": None,
                                },
                            )
                        )
                    index = MeilisearchIndex(
                        admin.client,
                        cfg.model_copy(
                            update={
                                "meilisearch_search_api_key": SecretStr(keys[0]["key"]),
                                "meilisearch_api_key": SecretStr(keys[1]["key"]),
                            }
                        ),
                    )

                    class Provider:
                        calls = 0
                        texts = []
                        on_embed = None
                        ambiguous = False
                        invalid_dimension = False
                        model_id = "test-embed"

                        async def embed(self, *, texts):
                            self.calls += 1
                            self.texts.extend(texts)
                            assert engine.pool.checkedout() == 0
                            if self.on_embed:
                                callback, self.on_embed = self.on_embed, None
                                await callback()
                            if self.ambiguous:
                                raise LLMProviderAmbiguousError("test ambiguous outcome")
                            return EmbeddingResult(
                                vectors=tuple(
                                    (1.0,) if self.invalid_dimension else (1.0, 0.1) for _ in texts
                                ),
                                input_tokens=len(texts) * 3,
                            )

                    provider = Provider()
                    handlers = build_production_handlers(
                        worker_id="index-test",
                        lease_seconds=60,
                        max_api_client=admin.client,
                        session_factory=factory,
                        embedding_provider_factory=lambda _: provider,
                        knowledge_search_index=index,
                    )
                    assert {"catalog_sync_revision", "reindex_catalog"} <= handlers.keys()

                    async def run(p=project, *, rebuild=False, execute=True):
                        async with factory() as db, db.begin():
                            settings = await db.scalar(
                                select(CatalogSettings).where(
                                    CatalogSettings.project_id == p,
                                )
                            )
                            source_id = await db.scalar(
                                select(CatalogSource.id).where(
                                    CatalogSource.project_id == p,
                                    CatalogSource.is_authoritative.is_(True),
                                )
                            )
                            payload = {
                                "source_id": source_id,
                                "catalog_revision": settings.catalog_revision,
                            }
                            if rebuild:
                                generation = CatalogGeneration(
                                    project_id=p,
                                    model_id="test-embed",
                                    model_version=1,
                                    target_revision=settings.catalog_revision,
                                )
                                db.add(generation)
                                await db.flush()
                                payload["generation_id"] = generation.id
                            job = await enqueue_job(
                                db,
                                project_id=p,
                                queue="catalog_reindex" if rebuild else "catalog_sync",
                                kind="reindex_catalog" if rebuild else "catalog_sync_revision",
                                payload=payload,
                                idempotency_key=str(uuid4()),
                                correlation_id=str(uuid4()),
                            )
                            if rebuild:
                                generation.executor_job_id = job.id
                        worker = Worker(
                            queue=job.queue,
                            handlers=handlers,
                            settings=cfg,
                            session_factory=factory,
                            worker_id="index-test",
                        )
                        if execute:
                            claimed = await _claim_ready(worker)
                            while claimed is not None and claimed.id != job.id:
                                await worker._execute(claimed)
                                claimed = await _claim_ready(worker)
                            assert claimed.id == job.id
                            await worker._execute(claimed)
                        return worker, job.id

                    async def active(p=project):
                        async with factory() as db:
                            settings = await db.scalar(
                                select(CatalogSettings).where(
                                    CatalogSettings.project_id == p,
                                )
                            )
                            return (
                                await db.get(CatalogGeneration, settings.active_generation_id)
                                if settings.active_generation_id
                                else None
                            )

                    async def revision(**changes):
                        async with factory() as db, db.begin():
                            if changes:
                                await db.execute(
                                    update(Product)
                                    .where(Product.id == ids[0])
                                    .values(
                                        **changes,
                                        version=Product.version + 1,
                                    )
                                )
                            await db.execute(
                                update(CatalogSettings)
                                .where(
                                    CatalogSettings.project_id == project,
                                )
                                .values(catalog_revision=CatalogSettings.catalog_revision + 1)
                            )

                    await run()
                    first = await active()
                    assert first and first.status == "active" and first.indexed_products == 3
                    async with factory() as db:
                        displayed, owner_job = await _catalog_generation(db, project, first.id)
                        assert (
                            displayed.id == first.id and owner_job.kind == "catalog_sync_revision"
                        )
                    assert provider.calls == 2
                    assert all("never-send-this" not in value for value in provider.texts)
                    async with factory() as db:
                        usage = list((await db.scalars(select(UsageRecord))).all())
                        assert len(usage) == 2 and all(u.price_version == 2 for u in usage)
                        assert sum(u.input_tokens for u in usage) == 9
                        assert (
                            await db.scalar(select(func.count()).select_from(CatalogEmbeddingCache))
                            == 3
                        )

                    # Prices/availability only: replay vector cache, no paid calls.
                    await revision(price=Decimal("250"), in_stock=False)
                    await run()
                    second = await active()
                    assert second.id != first.id and provider.calls == 2
                    await run(other)
                    assert (await active(other)).total_products == 1 and provider.calls == 3
                    other_id = (await active(other)).id

                    # Durable receipt survives process cancellation and a new worker attempt.
                    await revision(description="Changed searchable description")
                    original = index.submit_catalog_operation
                    stopped = False

                    async def stop_after_receipt(factory, **kwargs):
                        nonlocal stopped
                        result = await original(factory, **kwargs)
                        async with factory() as db:
                            op = await db.get(CatalogIndexOperation, kwargs["operation_id"])
                        if op.kind == "upsert" and not stopped:
                            stopped = True
                            raise asyncio.CancelledError()
                        return result

                    index.submit_catalog_operation = stop_after_receipt
                    worker, job_id = await run(execute=False)
                    claimed = await _claim_ready(worker)
                    with pytest.raises(asyncio.CancelledError):
                        await worker._execute(claimed)
                    paid = provider.calls
                    assert (await active()).id == second.id
                    index.submit_catalog_operation = original
                    async with factory() as db, db.begin():
                        await db.execute(
                            update(BackgroundJob)
                            .where(BackgroundJob.id == job_id)
                            .values(lease_until=datetime.now(UTC) - timedelta(seconds=1))
                        )
                    claimed = await _claim_ready(worker)
                    assert claimed.attempts == 2
                    await worker._execute(claimed)
                    assert provider.calls == paid and (await active()).id != second.id

                    # A hard stop after cache claim but before reservation is safe to resume.
                    await revision(description="Crashed before reservation")
                    unreserved_operation = "catalog-embedding:" + str(uuid4())
                    async with factory() as db, db.begin():
                        product = await db.get(Product, ids[0])
                        prepared_text = indexing.product_text(product)
                        db.add(
                            CatalogEmbeddingCache(
                                project_id=project,
                                product_id=product.id,
                                cache_key=indexing.digest(
                                    [product.id, prepared_text, "test-embed", 1, 2, 1]
                                ),
                                search_text_hash=indexing.digest(prepared_text),
                                model_id="test-embed",
                                model_version=1,
                                dimension=2,
                                text_preparation_version=1,
                                status="calling",
                                operation_id=unreserved_operation,
                            )
                        )
                    paid = provider.calls
                    await run(rebuild=True)
                    assert provider.calls == paid + 1
                    async with factory() as db:
                        assert (
                            await db.scalar(
                                select(DancoinReservation).where(
                                    DancoinReservation.operation_id == unreserved_operation,
                                )
                            )
                            is None
                        )

                    # A stop after settlement cannot separate the charged usage from its vectors.
                    await revision(description="Stop immediately after paid settlement")
                    original_billed = indexing.run_billed_embedding_call
                    stopped_billing = False

                    async def stop_after_settlement(*args, **kwargs):
                        nonlocal stopped_billing
                        result = await original_billed(*args, **kwargs)
                        if not stopped_billing:
                            stopped_billing = True
                            raise asyncio.CancelledError()
                        return result

                    monkeypatch.setattr(
                        indexing, "run_billed_embedding_call", stop_after_settlement
                    )
                    worker, job_id = await run(execute=False)
                    with pytest.raises(asyncio.CancelledError):
                        await worker._execute(await _claim_ready(worker))
                    paid = provider.calls
                    monkeypatch.setattr(indexing, "run_billed_embedding_call", original_billed)
                    async with factory() as db, db.begin():
                        await db.execute(
                            update(BackgroundJob)
                            .where(BackgroundJob.id == job_id)
                            .values(lease_until=datetime.now(UTC) - timedelta(seconds=1))
                        )
                    await worker._execute(await _claim_ready(worker))
                    assert provider.calls == paid

                    # An accepted mutation with a lost receipt never becomes a blind resend.
                    await revision(description="Lost Meilisearch mutation receipt")
                    request = index._request
                    lost_receipt = False

                    async def lose_receipt(method, path, **kwargs):
                        nonlocal lost_receipt
                        result = await request(method, path, **kwargs)
                        if path == f"indexes/{products_index}/documents" and not lost_receipt:
                            lost_receipt = True
                            raise SearchSubmissionAmbiguousError("test lost receipt")
                        return result

                    old_active = (await active()).id
                    index._request = lose_receipt
                    await run(rebuild=True)
                    assert (await active()).id == old_active
                    calls = provider.calls
                    index._request = request
                    await run(rebuild=True)
                    assert (await active()).id != old_active and provider.calls == calls

                    # Definitively failed tasks retain the previous active generation.
                    prepare = indexing.prepare_operation
                    broke_task = False

                    async def invalid_vector_task(factory, adapter, generation, kind, payload, key):
                        nonlocal broke_task
                        if kind == "upsert" and not broke_task:
                            broke_task = True
                            payload["documents"][0]["_vectors"][generation.embedding_space] = [1.0]
                        return await prepare(factory, adapter, generation, kind, payload, key)

                    monkeypatch.setattr(indexing, "prepare_operation", invalid_vector_task)
                    old_active = (await active()).id
                    await run(rebuild=True)
                    assert (await active()).id == old_active
                    monkeypatch.setattr(indexing, "prepare_operation", prepare)
                    await run(rebuild=True)
                    assert (await active()).id != old_active and provider.calls == calls

                    # Queued cancellation performs no embedding and never switches the pointer.
                    old_active = (await active()).id
                    worker, job_id = await run(rebuild=True, execute=False)
                    async with factory() as db, db.begin():
                        generation = await db.scalar(
                            select(CatalogGeneration).where(
                                CatalogGeneration.executor_job_id == job_id,
                            )
                        )
                        generation.cancel_requested = True
                    await worker._execute(await _claim_ready(worker))
                    assert (await active()).id == old_active and provider.calls == calls

                    # Superseded queued revisions cannot write or incur embedding charges.
                    worker, _ = await run(execute=False)
                    await revision(price=Decimal("300"))
                    old_active = (await active()).id
                    await worker._execute(await _claim_ready(worker))
                    assert (await active()).id == old_active and provider.calls == calls
                    await run()

                    # Entitlements are checked on the actual billed path, before the provider.
                    await revision(description="Entitlement disabled")
                    async with factory() as db, db.begin():
                        subscription = await db.scalar(select(Subscription))
                        subscription.status = "parking"
                    await run(rebuild=True)
                    assert provider.calls == calls
                    async with factory() as db, db.begin():
                        subscription = await db.scalar(select(Subscription))
                        subscription.status = "active"
                    await run(rebuild=True)

                    # A known invalid vector response still settles actual usage once.
                    await revision(description="Provider returned wrong dimension")
                    old_active = (await active()).id
                    async with factory() as db:
                        usage_before = await db.scalar(
                            select(func.count()).select_from(UsageRecord)
                        )
                    provider.invalid_dimension = True
                    await run(rebuild=True)
                    paid = provider.calls
                    await run(rebuild=True)
                    assert (await active()).id == old_active and provider.calls == paid
                    async with factory() as db:
                        assert (
                            await db.scalar(select(func.count()).select_from(UsageRecord))
                            == usage_before + 1
                        )
                    provider.invalid_dimension = False

                    # Exhausted job retries terminate the generation instead of blocking reindex.
                    worker, job_id = await run(rebuild=True, execute=False)
                    async with factory() as db, db.begin():
                        await db.execute(
                            update(BackgroundJob)
                            .where(BackgroundJob.id == job_id)
                            .values(max_attempts=1)
                        )

                    async def transport_failure(_payload):
                        raise RuntimeError("test transient transport failure")

                    worker.handlers["reindex_catalog"] = transport_failure
                    await worker._execute(await _claim_ready(worker))
                    async with factory() as db:
                        generation = await db.scalar(
                            select(CatalogGeneration).where(
                                CatalogGeneration.executor_job_id == job_id,
                            )
                        )
                        assert generation.status == "failed"
                        assert generation.error_code == "indexing_attempts_exhausted"

                    # A revision committed during embedding is caught up before switching.
                    await revision(description="Concurrent update trigger")
                    provider.on_embed = lambda: revision(price=Decimal("333"))
                    await run(rebuild=True)
                    current = await active()
                    async with factory() as db:
                        settings = await db.scalar(
                            select(CatalogSettings).where(
                                CatalogSettings.project_id == project,
                            )
                        )
                        assert current.target_revision == settings.catalog_revision
                    calls = provider.calls

                    # Rebuild restores a lost project generation without embedding charges.
                    await index._delete(
                        index.products, indexing._scope(project, current.id, "product")
                    )
                    assert (
                        await index.catalog_fingerprint(
                            project_id=project, generation_id=current.id
                        )
                    )[0] == 0
                    await run(rebuild=True)
                    restored = await active()
                    assert restored.id != current.id and restored.total_products == 3
                    assert provider.calls == calls and (await active(other)).id == other_id

                    # Losing the entire shared index requires administrative reprovisioning.
                    # Runtime keys cannot create it. Both tenants then rebuild from paid cache.
                    await admin._wait(
                        await admin._request(
                            "DELETE",
                            f"indexes/{products_index}",
                            admin=True,
                        ),
                        admin=True,
                    )
                    await admin.provision()
                    for mid, dim in [("test-embed", 2), ("other-embed", 3)]:
                        await admin.provision_space(
                            model_id=mid, model_version=1, dimension=dim, index=products_index
                        )
                    await run(rebuild=True)
                    await run(other, rebuild=True)
                    restored = await active()
                    other_id = (await active(other)).id
                    assert restored.total_products == 3 and provider.calls == calls

                    # Ambiguous provider outcome is retained, never retried automatically.
                    await revision(description="Ambiguous provider request")
                    provider.ambiguous = True
                    await run(rebuild=True)
                    ambiguous_calls = provider.calls
                    await run(rebuild=True)
                    assert provider.calls == ambiguous_calls
                    assert (await active()).id == restored.id
                    async with factory() as db:
                        failures = list(
                            (
                                await db.scalars(
                                    select(CatalogGeneration).where(
                                        CatalogGeneration.status == "failed",
                                    )
                                )
                            ).all()
                        )
                        assert {g.error_code for g in failures} >= {
                            "embedding_ambiguous",
                            "embedding_reconciliation_required",
                        }
                        assert (
                            await db.scalar(
                                select(ProjectKnowledgeSettings).where(
                                    ProjectKnowledgeSettings.project_id == project,
                                )
                            )
                        ).revision == 1
                    # Empty authoritative source retires all product documents, never BZ.
                    async with factory() as db, db.begin():
                        await db.execute(
                            update(Product)
                            .where(Product.project_id == project)
                            .values(status="inactive")
                        )
                    await revision()
                    await run()
                    assert (await active()).total_products == 0
                    assert (await active(other)).id == other_id
                    async with factory() as db:
                        billed = (
                            await db.execute(
                                select(
                                    func.count(UsageRecord.id),
                                    func.coalesce(func.sum(UsageRecord.input_tokens), 0),
                                    func.coalesce(func.sum(UsageRecord.dancoin_cost), 0),
                                ).where(UsageRecord.metric == "embedding_calls")
                            )
                        ).one()
                    print(
                        "CATALOG_ACCEPTANCE "
                        + json.dumps(
                            {
                                "phase": "billed_fixture",
                                "provider": "deterministic",
                                "usage_records": billed[0],
                                "prompt_tokens": int(billed[1]),
                                "cost_dancoin": str(billed[2]),
                            }
                        )
                    )
                    # A project without a selected model gets keyword-only data, no paid calls.
                    keyword_project, keyword_source = str(uuid4()), str(uuid4())
                    calls = provider.calls
                    async with factory() as db, db.begin():
                        db.add(
                            Project(
                                id=keyword_project,
                                account_id=account,
                                status="active",
                                locale="ru",
                                timezone="Europe/Samara",
                                settings={},
                            )
                        )
                        await db.flush()
                        db.add(
                            CatalogSource(
                                id=keyword_source,
                                project_id=keyword_project,
                                kind="csv",
                                status="active",
                                is_authoritative=True,
                            )
                        )
                        await db.flush()
                        db.add(
                            CatalogSettings(
                                project_id=keyword_project,
                                source_id=keyword_source,
                                catalog_revision=2,
                            )
                        )
                        db.add(
                            Product(
                                project_id=keyword_project,
                                source_id=keyword_source,
                                external_id="keyword",
                                name="Keyword-only product",
                            )
                        )
                    manual_worker, manual_job = await run(
                        keyword_project,
                        rebuild=True,
                        execute=False,
                    )
                    await run(keyword_project)
                    assert await active(keyword_project) is None
                    async with factory() as db, db.begin():
                        generation = await db.scalar(
                            select(CatalogGeneration).where(
                                CatalogGeneration.executor_job_id == manual_job,
                            )
                        )
                        generation.cancel_requested = True
                    await manual_worker._execute(await _claim_ready(manual_worker))
                    await run(keyword_project)
                    assert (await active(keyword_project)).model_id is None
                    assert (await active(keyword_project)).indexed_products == 1
                    assert provider.calls == calls
                    await _verify_knowledge_lifecycle(
                        factory,
                        cfg,
                        index,
                        admin,
                        account,
                        project,
                        monkeypatch,
                        tmp_path,
                        knowledge_file_factory=knowledge_file_factory,
                    )
                    # Purge deletes paid cache across all generations, retaining billing facts.
                    from ai_seller_core.persistence.access_policy import AccountRole, Principal
                    from ai_seller_core.persistence.prices import request_catalog_reindex

                    async with factory() as db, db.begin():
                        rebuild = await request_catalog_reindex(
                            db,
                            principal=Principal(
                                "index-test",
                                account,
                                AccountRole.OWNER,
                                frozenset({"projects:read", "projects:write"}),
                            ),
                            project_id=keyword_project,
                            expected_revision=0,
                        )
                        assert rebuild["model_id"] is None and rebuild["model_version"] is None
                    rebuild_worker = Worker(
                        queue="catalog_reindex",
                        handlers=handlers,
                        settings=cfg,
                        session_factory=factory,
                        worker_id="keyword-rebuild",
                    )
                    claimed = await _claim_ready(rebuild_worker)
                    assert claimed and claimed.id == rebuild["job_id"]
                    await rebuild_worker._execute(claimed)
                    assert (await active(keyword_project)).id == rebuild["id"]
                    assert provider.calls == calls
                    from ai_seller_core.persistence.project_deletion import _delete_project_rows

                    await index.delete_project_documents(project)
                    async with factory() as db, db.begin():
                        archived = await db.get(Project, project)
                        archived.status = "archived"
                        await db.flush()
                        await _delete_project_rows(db, project)
                    async with factory() as db:
                        assert (
                            await db.scalar(
                                select(func.count())
                                .select_from(CatalogEmbeddingCache)
                                .where(
                                    CatalogEmbeddingCache.project_id == project,
                                )
                            )
                            == 0
                        )
                        assert (
                            await db.scalar(
                                select(func.count())
                                .select_from(UsageRecord)
                                .where(
                                    UsageRecord.project_id == project,
                                )
                            )
                            > 0
                        )
                        assert (await db.get(Project, project)).status == "archived"
                    assert (await active(other)).id == other_id
                    print("PASS: catalog generations, billing, cache, restart, catch-up, isolation")
                finally:
                    for name in (products_index, kb_index):
                        try:
                            response = await admin.client.delete(
                                f"indexes/{name}",
                                headers={"Authorization": "Bearer " + master},
                            )
                            if response.status_code == 404:
                                continue
                            response.raise_for_status()
                            await admin._wait(response.json(), admin=True)
                        except Exception as exc:
                            raise AssertionError("Temporary catalog index cleanup failed") from exc
                    for key in keys:
                        response = await admin.client.delete(
                            f"keys/{key['uid']}",
                            headers={"Authorization": "Bearer " + master},
                        )
                        assert response.status_code in {204, 404}
        finally:
            async with engine.begin() as conn:
                await conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            await engine.dispose()

    asyncio.run(verify())


async def _verify_knowledge_lifecycle(
    factory, cfg, index, admin, account, project, monkeypatch, tmp_path, knowledge_file_factory
):
    from ai_seller_core.jobs import knowledge_reindex as knowledge
    from ai_seller_core.persistence.catalog_models import (
        KbDocument,
        KnowledgeEmbeddingCache,
        KnowledgeGeneration,
    )
    from ai_seller_core.persistence.knowledge_service import (
        get_active_knowledge_settings,
    )
    from ai_seller_core.persistence.models import Agent, AgentTestSession, User

    actor = str(uuid4())
    cfg = cfg.model_copy(
        update={"catalog_upload_storage_root": str(tmp_path / "knowledge-upload-storage")}
    )
    from fastapi import FastAPI, HTTPException
    from httpx import ASGITransport, AsyncClient

    from ai_seller_core.api.auth import get_current_principal
    from ai_seller_core.api.error_handlers import register_exception_handlers
    from ai_seller_core.api.v1.router import router
    from ai_seller_core.jobs.catalog_upload import build_catalog_upload_handlers
    from ai_seller_core.persistence.access_policy import AccountRole, Principal, missing_scopes
    from ai_seller_core.persistence.base import get_session

    principal = Principal(
        actor, account, AccountRole.OWNER, frozenset({"projects:read", "projects:write"})
    )
    app = FastAPI()
    app.state.settings = cfg
    register_exception_handlers(app)
    app.include_router(router)

    async def session_override():
        async with factory() as db:
            yield db

    async def auth(scopes: SecurityScopes):
        if missing_scopes(principal, scopes.scopes):
            raise HTTPException(403)
        return principal

    app.dependency_overrides[get_session] = session_override
    app.dependency_overrides[get_current_principal] = auth

    async def api(method, path, **kwargs):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            return await client.request(method, path, **kwargs)

    source_key = "lifecycle-guide"
    first_document_id = None

    async def uploaded_document(content, replaces=None, *, process=True, filename="guide.txt"):
        import hashlib

        data = content if isinstance(content, bytes) else content.encode()
        uploads = f"/api/v1/projects/{project}/uploads"
        key = str(uuid4())
        created = await api(
            "POST",
            uploads,
            json={
                "filename": filename,
                "size_bytes": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
                "content_type": "application/octet-stream",
            },
            headers={"If-Match": '"0"', "Idempotency-Key": "create:" + key},
        )
        assert created.status_code == 201, created.text
        state = created.json()
        path = uploads + "/" + state["upload_id"]
        for number in range(1, state["total_parts"] + 1):
            chunk = data[(number - 1) * state["part_size"] : number * state["part_size"]]
            part = await api(
                "PUT",
                path + f"/parts/{number}",
                content=chunk,
                headers={
                    "Content-Type": "application/octet-stream",
                    "X-Part-SHA256": hashlib.sha256(chunk).hexdigest(),
                    "Idempotency-Key": f"part:{key}:{number}",
                },
            )
            assert part.status_code in {200, 201}, part.text
        current = await api("GET", path)
        completed = await api(
            "POST",
            path + "/complete",
            json={},
            headers={"If-Match": current.headers["etag"], "Idempotency-Key": "complete:" + key},
        )
        assert completed.status_code == 202, completed.text
        upload_worker = Worker(
            queue="catalog_upload",
            settings=cfg,
            session_factory=factory,
            handlers=build_catalog_upload_handlers(session_factory=factory, settings=cfg),
        )
        await upload_worker._execute(await _claim_ready(upload_worker))
        base = f"/api/v1/projects/{project}/knowledge/documents"
        body = {"upload_id": state["upload_id"]}
        version = 0
        if replaces:
            body["replaces_document_id"] = replaces
            version = (await api("GET", base + "/" + replaces)).json()["version"]
        attached = await api(
            "POST",
            base,
            json=body,
            headers={"If-Match": f'"{version}"', "Idempotency-Key": "attach:" + key},
        )
        assert attached.status_code == 202, attached.text
        async with factory() as db, db.begin():
            revision = (await get_active_knowledge_settings(db, project_id=project)).revision
        premature = await api(
            "POST",
            f"/api/v1/projects/{project}/agent/embedding-settings/reindex/estimate",
            json={"domains": ["knowledge"]},
            headers={"If-Match": f'"{revision}"'},
        )
        assert premature.status_code == 409, premature.text
        assert premature.json()["error"]["code"] == "knowledge_documents_processing"
        if not process:
            card = await api("GET", base + "/" + attached.json()["document_id"])
            assert card.json()["status"] == "processing", card.text
            return card.json()
        doc_worker = Worker(
            queue="knowledge_documents",
            settings=cfg,
            session_factory=factory,
            handlers={
                "knowledge_document_process": knowledge.build_knowledge_document_handler(
                    session_factory=factory, settings=cfg
                )
            },
        )
        await doc_worker._execute(await _claim_ready(doc_worker))
        card = await api("GET", base + "/" + attached.json()["document_id"])
        assert card.json()["status"] == "active", card.text
        return card.json()

    async with factory() as db:
        model_version = await db.scalar(
            select(LlmModel.version).where(
                LlmModel.model_id == "test-embed", LlmModel.is_active.is_(True)
            )
        )
    await admin.provision_space(
        model_id="test-embed", model_version=model_version, dimension=2, index=admin.knowledge
    )
    async with factory() as db, db.begin():
        await db.execute(insert(User).values(id=actor))
        knowledge_session_id = str(uuid4())
        agent_id = await db.scalar(select(Agent.id).where(Agent.project_id == project))
        if agent_id is None:
            agent_id = str(uuid4())
            await db.execute(insert(Agent).values(id=agent_id, project_id=project, status="draft"))
        await db.execute(
            insert(AgentTestSession).values(
                id=knowledge_session_id,
                project_id=project,
                agent_id=agent_id,
                created_by_user_id=actor,
            )
        )
        current = await get_active_knowledge_settings(db, project_id=project)
        db.add(
            ProjectKnowledgeSettings(
                project_id=project,
                revision=current.revision + 1,
                embedding_model_id="test-embed",
                embedding_model_version=model_version,
                created_by=actor,
                max_chunks=3,
                max_chunk_chars=800,
                token_budget=3000,
                relevance_threshold=0.8,
            )
        )
        original_catalog = await db.scalar(
            select(CatalogGeneration.id).where(
                CatalogGeneration.project_id == project, CatalogGeneration.status == "active"
            )
        )

    async def source(version, content):
        if version == 2:
            return (await uploaded_document(content, replaces=first_document_id))["id"]
        async with factory() as db, db.begin():
            doc = KbDocument(
                id=str(uuid4()),
                project_id=project,
                source_key=source_key,
                filename="guide.txt",
                version=version,
                status="active",
                content=content,
                source_metadata={},
            )
            db.add(doc)
            await db.flush()
            return doc.id

    class Provider:
        model_id = "test-embed"
        calls = 0
        on_embed = None
        ambiguous = False

        async def embed(self, *, texts):
            self.calls += 1
            assert engine_connections() == 0
            if self.on_embed is not None:
                callback, self.on_embed = self.on_embed, None
                await callback()
            if self.ambiguous:
                raise LLMProviderAmbiguousError("Injected ambiguous knowledge outcome")
            return EmbeddingResult(
                vectors=tuple((1.0, 0.1) for _ in texts), input_tokens=len(texts) * 3
            )

    def engine_connections():
        return factory.kw["bind"].pool.checkedout()

    provider = Provider()
    handlers = {
        "reindex_knowledge": knowledge.build_knowledge_reindex_handler(
            session_factory=factory,
            embedding_provider_factory=lambda _: provider,
            search_index=index,
        )
    }

    operation_jobs = {}

    async def request(budget="100", execute=True):
        async with factory() as db, db.begin():
            current = await get_active_knowledge_settings(db, project_id=project)
            revision = current.revision
        quote = await api(
            "POST",
            f"/api/v1/projects/{project}/agent/embedding-settings/reindex/estimate",
            json={"domains": ["knowledge"]},
            headers={"If-Match": f'"{revision}"'},
        )
        assert quote.status_code == 200, quote.text
        started = await api(
            "POST",
            f"/api/v1/projects/{project}/knowledge/reindex",
            json={"maximum_cost": budget, "source_revision": quote.json()["source_revision"]},
            headers={"If-Match": f'"{revision}"', "Idempotency-Key": str(uuid4())},
        )
        assert started.status_code == 202, started.text
        async with factory() as db, db.begin():
            job = await db.get(BackgroundJob, started.json()["job_id"])
            job.max_attempts = 10
            generation = await db.get(KnowledgeGeneration, started.json()["id"])
        operation_jobs[generation.id] = job.id
        worker = Worker(
            queue="knowledge_reindex",
            settings=cfg,
            session_factory=factory,
            handlers=handlers,
            worker_id="knowledge-lifecycle",
        )
        if execute:
            claimed = await _claim_ready(worker)
            assert claimed and claimed.id == job.id
            await worker._execute(claimed)
        return worker, job.id, generation.id

    async def status(generation_id):
        async with factory() as db:
            row = await db.get(KnowledgeGeneration, generation_id)
            value = row.status, row.error_code
        operation = await api("GET", f"/api/v1/operations/{operation_jobs[generation_id]}")
        assert operation.status_code == 200, operation.text
        if value[0] in {"failed", "cancelled"}:
            assert operation.json()["status"] == "failed", operation.text
        elif value[0] in {"active", "retired"}:
            assert operation.json()["status"] == "succeeded", operation.text
        return value

    async def active_knowledge():
        async with factory() as db, db.begin():
            return (
                await get_active_knowledge_settings(db, project_id=project)
            ).active_generation_id

    async def reclaim(worker, job_id):
        async with factory() as db, db.begin():
            await db.execute(
                update(BackgroundJob)
                .where(BackgroundJob.id == job_id)
                .values(
                    lease_until=datetime.now(UTC) - timedelta(seconds=1),
                    available_at=datetime.now(UTC),
                )
            )
        claimed = await _claim_ready(worker)
        assert claimed and claimed.id == job_id
        await worker._execute(claimed)

    uploaded = await uploaded_document(
        "\n\n".join(f"Knowledge paragraph {i} " + "readable content " * 60 for i in range(36))
    )
    source_key, first_document_id = uploaded["source_key"], uploaded["id"]
    assert provider.calls == 0  # Extraction and estimate do not authorize a paid call.
    original_billed = knowledge.run_billed_embedding_call
    interrupted = False

    async def stop_after_settlement(*args, **kwargs):
        nonlocal interrupted
        result = await original_billed(*args, **kwargs)
        if not interrupted:
            interrupted = True
            raise asyncio.CancelledError()
        return result

    monkeypatch.setattr(knowledge, "run_billed_embedding_call", stop_after_settlement)
    worker, job_id, first = await request(execute=False)
    with pytest.raises(asyncio.CancelledError):
        await worker._execute(await _claim_ready(worker))
    async with factory() as db:
        manifest = (await db.get(KnowledgeGeneration, first)).manifest
        assert manifest["sources"][0]["version"] == 1
        assert (
            await db.scalar(
                select(func.count())
                .select_from(KnowledgeEmbeddingCache)
                .where(
                    KnowledgeEmbeddingCache.project_id == project,
                    KnowledgeEmbeddingCache.status == "ready",
                )
            )
            > 0
        )
    async with factory() as db, db.begin():
        current = await get_active_knowledge_settings(db, project_id=project)
        db.add(
            ProjectKnowledgeSettings(
                project_id=project,
                revision=current.revision + 1,
                embedding_model_id=current.embedding_model_id,
                embedding_model_version=current.embedding_model_version,
                active_generation_id=current.active_generation_id,
                created_by=actor,
                max_chunks=4,
                max_chunk_chars=900,
                token_budget=3500,
                relevance_threshold=0.8,
            )
        )
    monkeypatch.setattr(knowledge, "run_billed_embedding_call", original_billed)
    original_upsert = index.upsert_knowledge_documents
    indexed_interrupt = False

    async def stop_after_search_receipt(**kwargs):
        nonlocal indexed_interrupt
        await original_upsert(**kwargs)
        if not indexed_interrupt:
            indexed_interrupt = True
            raise asyncio.CancelledError()

    monkeypatch.setattr(index, "upsert_knowledge_documents", stop_after_search_receipt)
    with pytest.raises(asyncio.CancelledError):
        await reclaim(worker, job_id)
    paid = provider.calls
    monkeypatch.setattr(index, "upsert_knowledge_documents", original_upsert)
    await reclaim(worker, job_id)
    assert provider.calls == paid
    assert await status(first) == ("active", None)
    assert await active_knowledge() == first
    async with factory() as db:
        row = await db.get(KnowledgeGeneration, first)
        assert row.manifest == manifest and row.indexed_chunks == row.total_chunks
        current = await get_active_knowledge_settings(db, project_id=project)
        assert (current.max_chunks, current.max_chunk_chars, current.token_budget) == (4, 900, 3500)
        used = await db.scalar(
            select(func.count())
            .select_from(UsageRecord)
            .where(
                UsageRecord.project_id == project,
                UsageRecord.idempotency_key.startswith("knowledge-reindex:"),
            )
        )
        assert used == len(manifest["embedding_batches"])
    _, _, reused = await request(budget="0")
    assert await status(reused) == ("active", None) and provider.calls == paid

    original_write = index.upsert_knowledge_documents

    async def unavailable_search(**kwargs):
        raise RuntimeError("Injected terminal knowledge transport failure")

    monkeypatch.setattr(index, "upsert_knowledge_documents", unavailable_search)
    failed_worker, failed_job, terminal = await request(budget="0", execute=False)
    async with factory() as db, db.begin():
        row = await db.get(BackgroundJob, failed_job)
        row.max_attempts = 1
    await failed_worker._execute(await _claim_ready(failed_worker))
    assert await status(terminal) == ("failed", "knowledge_indexing_attempts_exhausted")
    assert await active_knowledge() == reused and provider.calls == paid
    monkeypatch.setattr(index, "upsert_knowledge_documents", original_write)

    original_fingerprint = index.knowledge_fingerprint

    async def archive_after_verification(**kwargs):
        result = await original_fingerprint(**kwargs)
        async with factory() as db, db.begin():
            await db.execute(
                update(KbDocument).where(KbDocument.project_id == project).values(status="archived")
            )
        return result

    monkeypatch.setattr(index, "knowledge_fingerprint", archive_after_verification)
    _, _, late_archive = await request(budget="0")
    assert (await status(late_archive))[0] == "failed" and await active_knowledge() == reused
    monkeypatch.setattr(index, "knowledge_fingerprint", original_fingerprint)
    async with factory() as db, db.begin():
        await db.execute(
            update(KbDocument).where(KbDocument.project_id == project).values(status="active")
        )

    async def wrong_fingerprint(**kwargs):
        count, checksum = await original_fingerprint(**kwargs)
        return count + 1, checksum

    monkeypatch.setattr(index, "knowledge_fingerprint", wrong_fingerprint)
    _, _, incomplete = await request(budget="0")
    assert await status(incomplete) == ("failed", "index_completeness_mismatch")
    assert await active_knowledge() == reused and provider.calls == paid
    monkeypatch.setattr(index, "knowledge_fingerprint", original_fingerprint)

    await source(2, "Unique source version two with enough text for a fresh embedding.")

    async def replace_during_embedding():
        await source(3, "Concurrent replacement version three.")

    provider.on_embed = replace_during_embedding
    _, _, stale = await request()
    assert await status(stale) == ("failed", "knowledge_source_changed")
    assert await active_knowledge() == reused

    async def archive_during_embedding():
        async with factory() as db, db.begin():
            await db.execute(
                update(KbDocument).where(KbDocument.project_id == project).values(status="archived")
            )

    provider.on_embed = archive_during_embedding
    _, _, archived = await request()
    assert await status(archived) == ("failed", "knowledge_source_changed")
    assert await active_knowledge() == reused

    await source(4, "Cancellation source text four.")
    _, _, cancelled = await request(execute=False)

    async def cancel_during_embedding():
        async with factory() as db, db.begin():
            row = await db.get(KnowledgeGeneration, cancelled)
            row.cancel_requested = True

    provider.on_embed = cancel_during_embedding
    cancel_worker = Worker(
        queue="knowledge_reindex",
        settings=cfg,
        session_factory=factory,
        handlers=handlers,
        worker_id="knowledge-cancel",
    )
    await cancel_worker._execute(await _claim_ready(cancel_worker))
    assert (await status(cancelled))[0] == "cancelled" and await active_knowledge() == reused

    await source(5, "Budget constrained new source five.")
    paid = provider.calls
    _, _, limited = await request(budget="0")
    assert await status(limited) == ("failed", "knowledge_budget_exceeded")
    assert provider.calls == paid

    provider.ambiguous = True
    _, _, ambiguous = await request()
    paid = provider.calls
    assert await status(ambiguous) == ("failed", "embedding_outcome_unknown")
    _, _, duplicate = await request()
    assert await status(duplicate) == ("failed", "embedding_outcome_unknown")
    assert provider.calls == paid and await active_knowledge() == reused
    async with factory() as db:
        assert (
            await db.scalar(
                select(CatalogGeneration.id).where(
                    CatalogGeneration.project_id == project, CatalogGeneration.status == "active"
                )
            )
            == original_catalog
        )
    # Exercise erasure through the public API and the durable worker against real search.
    from ai_seller_core.persistence.catalog_models import (
        KbChunk,
        KnowledgeDocumentDeletion,
        KnowledgeEmbeddingCache,
        KnowledgeEmbeddingCacheSource,
    )
    from ai_seller_core.persistence.search_index import SearchIndexOperationError

    provider.ambiguous = False
    provider.on_embed = None
    base = f"/api/v1/projects/{project}/knowledge/documents"
    async with factory() as db:
        latest = await db.scalar(
            select(KbDocument)
            .where(KbDocument.project_id == project)
            .order_by(KbDocument.version.desc())
            .limit(1)
        )
        target_id, target_version, source_key = latest.id, latest.version, latest.source_key
        original = await db.scalar(
            select(KbDocument).where(
                KbDocument.project_id == project,
                KbDocument.source_key == source_key,
                KbDocument.version == 1,
            )
        )
        shared_text = original.content
        original_paths = [
            Path(cfg.catalog_upload_storage_root) / key
            for key in await db.scalars(
                select(KbDocument.storage_key).where(
                    KbDocument.project_id == project,
                    KbDocument.source_key == source_key,
                    KbDocument.storage_key.is_not(None),
                )
            )
        ]
        assert original_paths and all(path.is_file() for path in original_paths)
        source_ids = set(
            await db.scalars(
                select(KbDocument.id).where(
                    KbDocument.project_id == project,
                    KbDocument.source_key == source_key,
                )
            )
        )
    survivor = await uploaded_document(shared_text)
    survivor_id = survivor["id"]
    async with factory() as db:
        shared_keys = set(
            await db.scalars(
                select(KnowledgeEmbeddingCacheSource.cache_key).where(
                    KnowledgeEmbeddingCacheSource.project_id == project,
                    KnowledgeEmbeddingCacheSource.document_id == survivor_id,
                )
            )
        )
        assert shared_keys

    deletion_key = "delete:" + str(uuid4())
    stale = await api(
        "DELETE",
        base + "/" + target_id,
        headers={
            "If-Match": '"1"',
            "Idempotency-Key": "stale:" + str(uuid4()),
        },
    )
    assert stale.status_code == 409, stale.text
    async with factory() as db, db.begin():
        alien_account, alien_project = str(uuid4()), str(uuid4())
        await db.execute(insert(Account).values(id=alien_account, status="active"))
        await db.execute(
            insert(Project).values(
                id=alien_project,
                account_id=alien_account,
                locale="ru",
                timezone="UTC",
                settings={},
                status="active",
            )
        )
    alien = await api(
        "DELETE",
        f"/api/v1/projects/{alien_project}/knowledge/documents/{target_id}",
        headers={"If-Match": f'"{target_version}"', "Idempotency-Key": str(uuid4())},
    )
    assert alien.status_code == 404, alien.text

    async def erase(document_id, version, key=None):
        response = await api(
            "DELETE",
            base + "/" + document_id,
            headers={
                "If-Match": f'"{version}"',
                "Idempotency-Key": key or str(uuid4()),
            },
        )
        assert response.status_code == 202, response.text
        assert response.headers["location"].endswith(response.json()["operation_id"])
        return response.json()["operation_id"]

    deletion_job = await erase(target_id, target_version, deletion_key)
    for document_id in source_ids:
        assert (await api("GET", base + "/" + document_id)).status_code == 404
    listing = await api("GET", base)
    assert all(document_id not in listing.text for document_id in source_ids)
    assert (await api("GET", base + "/" + survivor_id)).status_code == 200
    from ai_seller_core.dialog.knowledge_search import build_knowledge_search_executor
    from ai_seller_core.dialog.runtime import ToolCall

    def forbidden_embedding(_):
        raise AssertionError("Deleted sources must not trigger a paid search embedding")

    tools = build_knowledge_search_executor(
        session_factory=factory, embedding_provider_factory=forbidden_embedding, search_index=index
    )
    assert await tools.execute(
        project_id=project,
        session_id=knowledge_session_id,
        allowed_names=["knowledge.search"],
        call=ToolCall("knowledge.search", {"query": "guide", "top_k": 1}, "deleted-source"),
    ) == {"chunks": [], "outcome": "no_relevant_data"}
    delete_worker = Worker(
        queue="knowledge_documents",
        settings=cfg,
        session_factory=factory,
        handlers={
            "knowledge_document_delete": knowledge.build_knowledge_document_delete_handler(
                session_factory=factory,
                settings=cfg,
                search_index=index,
            )
        },
        worker_id="knowledge-delete",
    )

    async def run_deletion(job_id):
        async with factory() as db, db.begin():
            row = await db.get(BackgroundJob, job_id)
            row.available_at = datetime.now(UTC) - timedelta(seconds=1)
        claimed = await _claim_ready(delete_worker)
        assert claimed and claimed.id == job_id
        await delete_worker._execute(claimed)
        response = await api("GET", "/api/v1/operations/" + job_id)
        assert response.status_code == 200, response.text
        return response.json()

    original_request = index._request

    async def offline_search(*args, **kwargs):
        raise SearchIndexOperationError("Search temporarily unavailable")

    monkeypatch.setattr(index, "_request", offline_search)
    try:
        waiting = await run_deletion(deletion_job)
        assert waiting["status"] == "queued", waiting
    finally:
        monkeypatch.setattr(index, "_request", original_request)
    async with factory() as db:
        assert await db.get(KbDocument, target_id) is not None
    assert all(path.is_file() for path in original_paths)
    finished = await run_deletion(deletion_job)
    assert finished["status"] == "succeeded", finished
    assert all(not path.parent.exists() for path in original_paths)
    async with factory() as db:
        assert not list(
            await db.scalars(select(KbDocument.id).where(KbDocument.id.in_(source_ids)))
        )
        assert not list(
            await db.scalars(select(KbChunk.id).where(KbChunk.document_id.in_(source_ids)))
        )
        assert not list(
            await db.scalars(
                select(KnowledgeEmbeddingCacheSource.cache_key).where(
                    KnowledgeEmbeddingCacheSource.document_id.in_(source_ids)
                )
            )
        )
        assert (
            set(
                await db.scalars(
                    select(KnowledgeEmbeddingCache.cache_key).where(
                        KnowledgeEmbeddingCache.project_id == project,
                        KnowledgeEmbeddingCache.cache_key.in_(shared_keys),
                        KnowledgeEmbeddingCache.status == "ready",
                    )
                )
            )
            == shared_keys
        )
        tombstone = await db.scalar(
            select(KnowledgeDocumentDeletion).where(
                KnowledgeDocumentDeletion.operation_id == deletion_job
            )
        )
        assert tombstone.status == "completed"
        assert all(set(item) == {"id", "version"} for item in tombstone.manifest["documents"])
    assert await erase(target_id, target_version, deletion_key) == deletion_job
    assert await erase(target_id, target_version) == deletion_job
    conflict = await api(
        "DELETE",
        base + "/" + survivor_id,
        headers={
            "If-Match": '"1"',
            "Idempotency-Key": deletion_key,
        },
    )
    assert conflict.status_code == 409, conflict.text
    paid = provider.calls
    _, _, survivor_generation = await request(budget="0")
    assert (await status(survivor_generation))[0] == "active"
    assert provider.calls == paid

    # A paid result returning after physical erasure must settle without resurrecting data.
    in_flight = await uploaded_document(
        "Delete during the external embedding request: unique text."
    )
    completed_deletions = []

    async def erase_during_embedding():
        operation = await erase(in_flight["id"], in_flight["version"])
        completed_deletions.append(await run_deletion(operation))

    provider.on_embed = erase_during_embedding
    _, _, erased_generation = await request()
    assert completed_deletions and completed_deletions[0]["status"] == "succeeded"
    assert await active_knowledge() == survivor_generation
    async with factory() as db:
        assert await db.get(KbDocument, in_flight["id"]) is None
        assert not list(
            await db.scalars(select(KbChunk.id).where(KbChunk.document_id == in_flight["id"]))
        )
        assert (await db.get(KnowledgeGeneration, erased_generation)).status == "cancelled"
    print(
        "PASS: knowledge deletion, all versions, offline retry, cache ownership, late paid result"
    )
    # Recover a late legacy search task even after its generation chunks have disappeared.
    from sqlalchemy import delete
    from sqlalchemy.exc import IntegrityError

    from ai_seller_core.persistence.catalog_pipeline_models import KnowledgeIndexOperation

    pending_source = await uploaded_document("Legacy staging projection awaiting erasure.")
    captured_write = {}
    original_upsert = index.upsert_knowledge_documents

    async def interrupt_search(**kwargs):
        await original_upsert(**kwargs)
        captured_write.update(kwargs)
        raise asyncio.CancelledError()

    monkeypatch.setattr(index, "upsert_knowledge_documents", interrupt_search)
    stage_worker, stage_job, stage = await request(execute=False)
    try:
        with pytest.raises(asyncio.CancelledError):
            await stage_worker._execute(await _claim_ready(stage_worker))
    finally:
        monkeypatch.setattr(index, "upsert_knowledge_documents", original_upsert)
    points = await index._request(
        "POST",
        f"indexes/{index.knowledge}/documents/fetch",
        body={
            "filter": f'project_id = "{project}" AND generation_id = "{stage}"',
            "limit": 1000,
        },
    )
    legacy_points = [
        point for point in points["results"] if point.get("document_id") == pending_source["id"]
    ]
    assert legacy_points
    for point in legacy_points:
        point.pop("document_id")
    await index._wait(
        await index._request("POST", f"indexes/{index.knowledge}/documents", body=legacy_points)
    )
    async with factory() as db, db.begin():
        await db.execute(
            delete(KbChunk).where(
                KbChunk.project_id == project,
                KbChunk.generation_id == stage,
                KbChunk.document_id == pending_source["id"],
            )
        )
        receipt = await db.scalar(
            select(KnowledgeIndexOperation)
            .where(
                KnowledgeIndexOperation.project_id == project,
                KnowledgeIndexOperation.generation_id == stage,
            )
            .limit(1)
        )
        old_generation = await db.get(KnowledgeGeneration, stage)
        old_generation.status = "retired"
        old_generation.completed_at = datetime.now(UTC)
        receipt_id, task_uid = receipt.id, receipt.task_uid
        assert task_uid is not None
        receipt.status, receipt.task_uid = "ambiguous", None

    replacement = await uploaded_document(
        "Replacement not yet extracted when deleted.", replaces=pending_source["id"], process=False
    )
    extraction_worker = Worker(
        queue="knowledge_documents",
        settings=cfg,
        session_factory=factory,
        handlers={
            "knowledge_document_process": knowledge.build_knowledge_document_handler(
                session_factory=factory, settings=cfg
            )
        },
        worker_id="late-extraction",
    )
    extraction_claim = await _claim_ready(extraction_worker)
    assert extraction_claim and extraction_claim.payload["document_id"] == replacement["id"]
    pending_delete = await erase(replacement["id"], replacement["version"])
    assert (await run_deletion(pending_delete))["status"] == "queued"
    async with factory() as db, db.begin():
        receipt = await db.get(KnowledgeIndexOperation, receipt_id)
        receipt.task_uid, receipt.status = task_uid, "enqueued"
    await extraction_worker._execute(extraction_claim)
    assert (await run_deletion(pending_delete))["status"] == "succeeded"
    assert await active_knowledge() == survivor_generation
    async with factory() as db:
        assert await db.get(KbDocument, pending_source["id"]) is None
        assert await db.get(KbDocument, replacement["id"]) is None
        assert (await db.get(BackgroundJob, stage_job)).status == "dead_letter"
        assert (await db.get(BackgroundJob, extraction_claim.id)).status == "dead_letter"
    remaining = await index._request(
        "POST",
        f"indexes/{index.knowledge}/documents/fetch",
        body={
            "filter": f'project_id = "{project}" AND generation_id = "{stage}"',
            "limit": 1000,
            "fields": ["id", "document_id"],
        },
    )
    assert remaining["results"]
    assert all(point.get("document_id") == survivor_id for point in remaining["results"])
    assert (
        await index.scoped_document_count(
            project_id=project, generation_id=survivor_generation, knowledge=True
        )
        > 0
    )
    with pytest.raises(SearchIndexOperationError):
        await original_upsert(**captured_write)
    with pytest.raises(IntegrityError):
        async with factory() as db, db.begin():
            db.add(
                KbDocument(
                    project_id=project,
                    source_key=pending_source["source_key"],
                    version=3,
                    status="active",
                    source_metadata={},
                )
            )
            await db.flush()
    print("PASS: deletion waits receipts, cleans legacy staging, fences late extraction/search")
    from test_knowledge_search import verify_knowledge_retrieval

    await verify_knowledge_retrieval(
        factory=factory,
        cfg=cfg,
        index=index,
        admin=admin,
        provider=provider,
        api=api,
        uploaded_document=uploaded_document,
        request=request,
        erase=erase,
        run_deletion=run_deletion,
        project=project,
        session_id=knowledge_session_id,
        monkeypatch=monkeypatch,
        knowledge_file_factory=knowledge_file_factory,
    )
    print("PASS: knowledge snapshots, resume, receipts, cache, sources, cancel, budget, ambiguity")


async def _claim_ready(worker):
    # Enqueued timestamps use the server clock. Poll like a real worker
    # when the client clock is slightly behind the database server.
    deadline = asyncio.get_running_loop().time() + 10
    claimed = await worker._claim()
    while claimed is None and asyncio.get_running_loop().time() < deadline:
        await asyncio.sleep(0.1)
        claimed = await worker._claim()
    assert claimed is not None, "Expected a queued job within ten seconds"
    return claimed
