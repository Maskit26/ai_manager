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
from pydantic import SecretStr
from sqlalchemy import func, insert, select, text, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ai_seller_core.api.v1.knowledge_settings import _catalog_generation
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


def test_catalog_generations_live(tmp_path, monkeypatch):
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
                            claimed = await worker._claim()
                            while claimed is not None and claimed.id != job.id:
                                await worker._execute(claimed)
                                claimed = await worker._claim()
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
                    claimed = await worker._claim()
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
                    claimed = await worker._claim()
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
                        await worker._execute(await worker._claim())
                    paid = provider.calls
                    monkeypatch.setattr(indexing, "run_billed_embedding_call", original_billed)
                    async with factory() as db, db.begin():
                        await db.execute(
                            update(BackgroundJob)
                            .where(BackgroundJob.id == job_id)
                            .values(lease_until=datetime.now(UTC) - timedelta(seconds=1))
                        )
                    await worker._execute(await worker._claim())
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
                    await worker._execute(await worker._claim())
                    assert (await active()).id == old_active and provider.calls == calls

                    # Superseded queued revisions cannot write or incur embedding charges.
                    worker, _ = await run(execute=False)
                    await revision(price=Decimal("300"))
                    old_active = (await active()).id
                    await worker._execute(await worker._claim())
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
                    await worker._execute(await worker._claim())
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
                    await manual_worker._execute(await manual_worker._claim())
                    await run(keyword_project)
                    assert (await active(keyword_project)).model_id is None
                    assert (await active(keyword_project)).indexed_products == 1
                    assert provider.calls == calls
                    # Purge deletes paid cache across all generations, retaining billing facts.
                    from ai_seller_core.persistence.access_policy import AccountRole, Principal
                    from ai_seller_core.persistence.catalog import request_catalog_reindex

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
                    claimed = await rebuild_worker._claim()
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
                            await admin._wait(
                                await admin._request(
                                    "DELETE",
                                    f"indexes/{name}",
                                    admin=True,
                                ),
                                admin=True,
                            )
                        except Exception:
                            raise AssertionError("Temporary catalog index cleanup failed") from None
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
