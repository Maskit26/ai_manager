"""Revision-fenced catalog generations using existing jobs, billing and search ledgers."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
from datetime import UTC, datetime
from uuid import uuid4

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert

from ai_seller_core.dialog.provider_errors import LLMProviderAmbiguousError, LLMProviderCallError
from ai_seller_core.dialog.provider_service import run_billed_embedding_call
from ai_seller_core.jobs.context import job_execution, require_job_lease
from ai_seller_core.jobs.repository import enqueue_job
from ai_seller_core.persistence.billing_models import DancoinReservation, LlmModel
from ai_seller_core.persistence.catalog import SEARCH_FIELDS, lock_catalog_sync_revision
from ai_seller_core.persistence.catalog_models import (
    CatalogImport,
    CatalogSource,
    Product,
    ProjectKnowledgeSettings,
)
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogEmbeddingCache,
    CatalogGeneration,
    CatalogIndexOperation,
    CatalogSettings,
)
from ai_seller_core.persistence.meilisearch import (
    MAX_BATCH_BYTES,
    _scope,
    embedding_space,
    scoped_document_id,
)
from ai_seller_core.persistence.models import BackgroundJob, Project
from ai_seller_core.persistence.safe_json import redact_sensitive_data

PAGE_SIZE = 32


class CatalogIndexingError(RuntimeError):
    pass


def canonical(value):
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode()


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def product_text(product):
    # Commercial values never enter the embedding input. Redact before hashing and billing.
    values = redact_sensitive_data(
        ["catalog-text-v1", *[getattr(product, f) for f in SEARCH_FIELDS]],
        mask_personal_data=True,
    )
    return canonical(values).decode()


def project_document(product, generation, vector, spaces=()):
    doc = {
        "id": scoped_document_id(product.project_id, generation.id, product.id),
        "project_id": product.project_id,
        "generation_id": generation.id,
        "product_id": product.id,
        "object_type": "product",
        "active": True,
        "source_revision": generation.target_revision,
        "product_version": product.version,
        "sku_normalized": (product.sku or "").casefold(),
        "name_sort": product.name.casefold(),
        **{field: getattr(product, field) for field in SEARCH_FIELDS},
        "currency": product.currency,
        "price": float(product.price) if product.price is not None else None,
        "in_stock": product.in_stock,
    }
    # Search data is untrusted, and should not become a second source of private data.
    doc = redact_sensitive_data(doc, mask_personal_data=True)
    if spaces:
        doc["_vectors"] = {name: None for name in spaces}
    if generation.model_id:
        doc.setdefault("_vectors", {})[generation.embedding_space] = vector
    doc["projection_hash"] = digest(doc)
    return doc


class DocumentBatchBuffer:
    def __init__(self, *, byte_limit=MAX_BATCH_BYTES, count_limit=1000):
        self.byte_limit, self.count_limit = byte_limit, count_limit
        self.batch, self.size = [], 2

    def append(self, doc):
        length = len(canonical(doc))
        if length + 2 > self.byte_limit:
            raise CatalogIndexingError("index_document_too_large")
        ready = None
        if self.batch and (
            len(self.batch) >= self.count_limit or self.size + length + 1 > self.byte_limit
        ):
            ready = self.finish()
        self.size += length + bool(self.batch)
        self.batch.append(doc)
        return ready

    def finish(self):
        batch, self.batch, self.size = self.batch, [], 2
        return batch


def document_batches(documents, *, byte_limit=MAX_BATCH_BYTES, count_limit=1000):
    buffer = DocumentBatchBuffer(byte_limit=byte_limit, count_limit=count_limit)
    for doc in documents:
        if ready := buffer.append(doc):
            yield ready
    if ready := buffer.finish():
        yield ready


async def fence(session, project_id):
    context = job_execution.get()
    if context is None:
        raise RuntimeError("Catalog indexing requires a trusted worker lease")
    project = await session.scalar(
        select(Project).where(Project.id == project_id).with_for_update(key_share=True)
    )
    if project is None or project.status != "active":
        raise CatalogIndexingError("project_not_active")
    await require_job_lease(session, project_id=project_id, context=context)
    return project


async def state(session, project_id, generation_id):
    await fence(session, project_id)
    generation = await session.scalar(
        select(CatalogGeneration)
        .where(
            CatalogGeneration.project_id == project_id,
            CatalogGeneration.id == generation_id,
        )
        .with_for_update()
    )
    if generation is None or generation.status != "building":
        raise CatalogIndexingError("generation_not_building")
    if generation.executor_job_id != job_execution.get().id:
        raise RuntimeError("Catalog generation execution owner changed")
    if generation.cancel_requested:
        raise CatalogIndexingError("generation_cancelled")
    if generation.model_id:
        current = await session.scalar(
            select(ProjectKnowledgeSettings)
            .where(
                ProjectKnowledgeSettings.project_id == project_id,
            )
            .order_by(ProjectKnowledgeSettings.revision.desc())
            .limit(1)
        )
        # A selected model change requires an explicit new rebuild; do not mix spaces.
        if current is None or (current.embedding_model_id, current.embedding_model_version) != (
            generation.model_id,
            generation.model_version,
        ):
            # Existing active catalog model remains usable until an explicit rebuild.
            active = await session.scalar(
                select(CatalogGeneration.id)
                .join(
                    CatalogSettings,
                    CatalogSettings.active_generation_id == CatalogGeneration.id,
                )
                .where(
                    CatalogSettings.project_id == project_id,
                    CatalogGeneration.model_id == generation.model_id,
                    CatalogGeneration.model_version == generation.model_version,
                )
            )
            owner = await session.get(BackgroundJob, job_execution.get().id)
            if active is None or owner.kind != "catalog_sync_revision":
                raise CatalogIndexingError("project_model_changed")
    return generation


def build_catalog_indexing_handlers(*, session_factory, embedding_provider_factory, search_index):
    async def handle(payload):
        project_id = payload["project_id"]
        context = job_execution.get()
        if context is None:
            raise RuntimeError("Catalog indexing requires a trusted worker lease")
        if search_index is not None:
            await cleanup_retired(session_factory, search_index, project_id)
        generation_id = payload.get("generation_id")
        async with session_factory() as session, session.begin():
            await fence(session, project_id)
            settings = await session.scalar(
                select(CatalogSettings)
                .where(
                    CatalogSettings.project_id == project_id,
                )
                .with_for_update()
            )
            if settings is None:
                return
            if generation_id is None:
                if (
                    await lock_catalog_sync_revision(
                        session,
                        project_id=project_id,
                        operation_id=context.id,
                    )
                    is None
                ):
                    await import_status(
                        session,
                        project_id,
                        payload.get("catalog_revision"),
                        settings.active_generation_id,
                        "superseded",
                    )
                    return
                completed = await session.scalar(
                    select(CatalogGeneration.id).where(
                        CatalogGeneration.project_id == project_id,
                        CatalogGeneration.executor_job_id == context.id,
                        CatalogGeneration.status == "active",
                    )
                )
                if completed:
                    return
                building = await session.scalar(
                    select(CatalogGeneration)
                    .where(
                        CatalogGeneration.project_id == project_id,
                        CatalogGeneration.status == "building",
                    )
                    .with_for_update()
                )
                if building is not None:
                    if building.executor_job_id == context.id:
                        generation_id = building.id
                    else:
                        owner = (
                            await session.get(BackgroundJob, building.executor_job_id)
                            if building.executor_job_id
                            else None
                        )
                        if owner and owner.status in {"pending", "processing", "retrying"}:
                            # The owner catches up to the latest revision before activation.
                            return
                        building.status = "failed"
                        building.error_code = "executor_unavailable"
                if generation_id is None:
                    active = (
                        await session.get(CatalogGeneration, settings.active_generation_id)
                        if settings.active_generation_id
                        else None
                    )
                    selected = await session.scalar(
                        select(ProjectKnowledgeSettings)
                        .where(
                            ProjectKnowledgeSettings.project_id == project_id,
                        )
                        .order_by(ProjectKnowledgeSettings.revision.desc())
                        .limit(1)
                    )
                    generation = CatalogGeneration(
                        project_id=project_id,
                        target_revision=settings.catalog_revision,
                        model_id=active.model_id
                        if active
                        else (selected.embedding_model_id if selected else None),
                        model_version=active.model_version
                        if active
                        else (selected.embedding_model_version if selected else None),
                        executor_job_id=context.id,
                    )
                    session.add(generation)
                    await session.flush()
                    generation_id = generation.id
            else:
                generation = await session.scalar(
                    select(CatalogGeneration)
                    .where(
                        CatalogGeneration.project_id == project_id,
                        CatalogGeneration.id == generation_id,
                    )
                    .with_for_update()
                )
                if generation is None or generation.status != "building":
                    return
                if generation.executor_job_id is None:
                    generation.executor_job_id = context.id
        try:
            if search_index is None:
                raise CatalogIndexingError("search_index_unavailable")
            await search_index.check()
            spaces = await search_index.catalog_vector_spaces()
            async with session_factory() as session, session.begin():
                generation = await state(session, project_id, generation_id)
            if generation.model_id:
                async with session_factory() as session:
                    model = await session.scalar(
                        select(LlmModel).where(
                            LlmModel.model_id == generation.model_id,
                            LlmModel.version == generation.model_version,
                        )
                    )
                    if model is None or model.capabilities.get("embeddings") is not True:
                        raise CatalogIndexingError("embedding_model_unavailable")
                dimension = await search_index.require_embedding_space(
                    model_id=generation.model_id,
                    model_version=generation.model_version,
                    index=search_index.products,
                )
                async with session_factory() as session, session.begin():
                    generation = await state(session, project_id, generation_id)
                    if generation.dimension is not None and generation.dimension != dimension:
                        raise CatalogIndexingError("embedding_dimension_changed")
                    generation.dimension = dimension
                    generation.embedding_space = embedding_space(
                        generation.model_id,
                        generation.model_version,
                        dimension,
                    )
            while True:
                # All old tasks must finish before deleting/rebuilding a revision in this scope.
                await drain_operations(session_factory, search_index, project_id, generation_id)
                async with session_factory() as session, session.begin():
                    generation = await state(session, project_id, generation_id)
                    settings = await session.scalar(
                        select(CatalogSettings).where(
                            CatalogSettings.project_id == project_id,
                        )
                    )
                    if generation.target_revision != settings.catalog_revision:
                        await import_status(
                            session,
                            project_id,
                            generation.target_revision,
                            generation.id,
                            "superseded",
                        )
                    generation.target_revision = settings.catalog_revision
                    generation.indexed_products = 0
                    source = await session.scalar(
                        select(CatalogSource.id).where(
                            CatalogSource.project_id == project_id,
                            CatalogSource.is_authoritative.is_(True),
                            CatalogSource.status == "active",
                        )
                    )
                    generation.total_products = await session.scalar(
                        select(func.count()).where(
                            Product.project_id == project_id,
                            Product.source_id == source,
                            Product.status == "active",
                        )
                    )
                    revision = generation.target_revision
                    await import_status(session, project_id, revision, generation.id, "processing")
                # Durable cleanup barrier also repairs a lost/partial search copy on retry.
                await prepare_operation(
                    session_factory,
                    search_index,
                    generation,
                    "cleanup",
                    {},
                    f"cleanup:{revision}:{context.attempt}",
                )
                await drain_operations(session_factory, search_index, project_id, generation_id)
                last_id = ""
                buffer = DocumentBatchBuffer()

                async def publish_batch(
                    batch, generation_snapshot=generation, revision_snapshot=revision
                ):
                    # Search transport batches are independent of paid embedding pages.
                    await prepare_operation(
                        session_factory,
                        search_index,
                        generation_snapshot,
                        "upsert",
                        {"documents": batch},
                        f"upsert:{revision_snapshot}:{context.attempt}:{digest(batch)}",
                    )
                    await drain_operations(session_factory, search_index, project_id, generation_id)
                    async with session_factory() as session, session.begin():
                        current = await state(session, project_id, generation_id)
                        current.indexed_products = min(
                            current.total_products, current.indexed_products + len(batch)
                        )

                while True:
                    async with session_factory() as session, session.begin():
                        generation = await state(session, project_id, generation_id)
                        products = list(
                            (
                                await session.scalars(
                                    select(Product)
                                    .where(
                                        Product.project_id == project_id,
                                        Product.source_id == source,
                                        Product.status == "active",
                                        Product.id > last_id,
                                    )
                                    .order_by(Product.id)
                                    .limit(PAGE_SIZE)
                                )
                            ).all()
                        )
                    if not products:
                        break
                    vectors = (
                        await vectors_for_products(
                            session_factory,
                            embedding_provider_factory,
                            generation,
                            products,
                        )
                        if generation.model_id
                        else [None] * len(products)
                    )
                    docs = [
                        project_document(p, generation, v, spaces)
                        for p, v in zip(products, vectors, strict=True)
                    ]
                    for doc in docs:
                        if batch := buffer.append(doc):
                            await publish_batch(batch)
                    last_id = products[-1].id
                if batch := buffer.finish():
                    await publish_batch(batch)
                expected = await expected_fingerprint(
                    session_factory,
                    project_id,
                    generation_id,
                    revision,
                    context.attempt,
                )
                actual = await search_index.catalog_fingerprint(
                    project_id=project_id,
                    generation_id=generation_id,
                )
                if actual != expected:
                    raise CatalogIndexingError("index_completeness_mismatch")
                async with session_factory() as session, session.begin():
                    generation = await state(session, project_id, generation_id)
                    settings = await session.scalar(
                        select(CatalogSettings)
                        .where(
                            CatalogSettings.project_id == project_id,
                        )
                        .with_for_update()
                    )
                    if settings.catalog_revision != revision:
                        continue
                    if actual[0] != generation.total_products:
                        raise CatalogIndexingError("index_completeness_mismatch")
                    old = (
                        await session.get(CatalogGeneration, settings.active_generation_id)
                        if settings.active_generation_id
                        else None
                    )
                    if old is not None:
                        old.status = "retired"
                        await session.flush()
                    generation.indexed_products = generation.total_products
                    generation.status = "active"
                    generation.completed_at = datetime.now(UTC)
                    settings.active_generation_id = generation.id
                    await import_status(session, project_id, revision, generation.id, "ready")
                await cleanup_retired(session_factory, search_index, project_id)
                return
        except CatalogIndexingError as error:
            await finish_failure(session_factory, project_id, generation_id, str(error))
        except LLMProviderAmbiguousError:
            await finish_failure(session_factory, project_id, generation_id, "embedding_ambiguous")
        except LLMProviderCallError:
            await finish_failure(session_factory, project_id, generation_id, "embedding_rejected")
        # Transport failures remain retryable jobs with their durable receipt/result.

    return {"catalog_sync_revision": handle, "reindex_catalog": handle}


async def vectors_for_products(factory, provider_factory, generation, products):
    texts = [product_text(p) for p in products]
    keys = [
        digest(
            [
                p.id,
                text,
                generation.model_id,
                generation.model_version,
                generation.dimension,
                generation.text_preparation_version,
            ]
        )
        for p, text in zip(products, texts, strict=True)
    ]
    async with factory() as session, session.begin():
        await state(session, generation.project_id, generation.id)
        await session.execute(
            insert(CatalogEmbeddingCache)
            .values(
                [
                    {
                        "project_id": generation.project_id,
                        "product_id": p.id,
                        "cache_key": key,
                        "search_text_hash": digest(text),
                        "model_id": generation.model_id,
                        "model_version": generation.model_version,
                        "dimension": generation.dimension,
                        "text_preparation_version": generation.text_preparation_version,
                        "status": "pending",
                    }
                    for p, key, text in zip(products, keys, texts, strict=True)
                ]
            )
            .on_conflict_do_nothing(constraint="uq_catalog_embedding_cache_key")
        )
        rows = list(
            (
                await session.scalars(
                    select(CatalogEmbeddingCache)
                    .where(
                        CatalogEmbeddingCache.project_id == generation.project_id,
                        CatalogEmbeddingCache.cache_key.in_(keys),
                    )
                    .order_by(CatalogEmbeddingCache.id)
                    .with_for_update()
                )
            ).all()
        )
        for row in rows:
            if row.status != "calling":
                continue
            reservation = await session.scalar(
                select(DancoinReservation).where(
                    DancoinReservation.operation_id == row.operation_id,
                )
            )
            # The pre-reserve guard below fences the old worker. Without a committed
            # reservation it could not have sent a provider request; released is definitive.
            if reservation is None or reservation.status == "released":
                row.status, row.operation_id = "pending", None
            else:
                raise CatalogIndexingError("embedding_reconciliation_required")
        if any(row.status == "invalid" for row in rows):
            raise CatalogIndexingError("embedding_result_invalid")
        missing = [row for row in rows if row.status == "pending"]
        provider = None
        if missing:
            if provider_factory is None:
                raise CatalogIndexingError("embedding_provider_unavailable")
            provider = provider_factory(generation.model_id)
        operation = "catalog-embedding:" + str(uuid4())
        for row in missing:
            row.status, row.operation_id = "calling", operation
        missing_keys = {row.cache_key for row in missing}
    if missing:
        # One batch identity is committed before the external call. Settlement and vectors
        # commit together; an interrupted/ambiguous call never becomes a paid retry.
        ordered_keys = [key for key in keys if key in missing_keys]

        async def persist(session, response):
            vectors = response.vectors
            valid = len(vectors) == len(ordered_keys) and not any(
                len(v) != generation.dimension
                or not any(v)
                or any(isinstance(x, bool) or not math.isfinite(x) for x in v)
                for v in vectors
            )
            for position, key in enumerate(ordered_keys):
                row = await session.scalar(
                    select(CatalogEmbeddingCache)
                    .where(
                        CatalogEmbeddingCache.project_id == generation.project_id,
                        CatalogEmbeddingCache.cache_key == key,
                        CatalogEmbeddingCache.operation_id == operation,
                    )
                    .with_for_update()
                )
                if row is None:
                    raise RuntimeError("Catalog embedding result fence changed")
                row.vector = list(vectors[position]) if valid else None
                row.status = "ready" if valid else "invalid"

        async def guard(session):
            await state(session, generation.project_id, generation.id)
            count = await session.scalar(
                select(func.count())
                .select_from(CatalogEmbeddingCache)
                .where(
                    CatalogEmbeddingCache.project_id == generation.project_id,
                    CatalogEmbeddingCache.operation_id == operation,
                    CatalogEmbeddingCache.status == "calling",
                )
            )
            if count != len(ordered_keys):
                raise CatalogIndexingError("embedding_claim_changed")

        provider_called = False

        class TrackedProvider:
            model_id = provider.model_id

            async def embed(self, *, texts):
                nonlocal provider_called
                provider_called = True
                return await provider.embed(texts=texts)

        try:
            await run_billed_embedding_call(
                factory,
                provider=TrackedProvider(),
                account_id=None,
                project_id=generation.project_id,
                operation_id=operation,
                model_id=generation.model_id,
                price_version=None,
                texts=[text for key, text in zip(keys, texts, strict=True) if key in missing_keys],
                persist_response=persist,
                before_reserve=guard,
            )
        except BaseException as error:
            if provider_called and not isinstance(error, LLMProviderCallError):
                raise
            # A failed preflight or definitive rejection cannot have paid vectors to recover.
            async with factory() as session, session.begin():
                rows = (
                    await session.scalars(
                        select(CatalogEmbeddingCache)
                        .where(
                            CatalogEmbeddingCache.project_id == generation.project_id,
                            CatalogEmbeddingCache.operation_id == operation,
                            CatalogEmbeddingCache.status == "calling",
                        )
                        .with_for_update()
                    )
                ).all()
                for row in rows:
                    row.status, row.operation_id = "pending", None
            if not provider_called and isinstance(error, Exception):
                raise CatalogIndexingError("embedding_preflight_failed") from None
            raise
    async with factory() as session:
        cached = {
            row.cache_key: row.vector
            for row in (
                await session.scalars(
                    select(CatalogEmbeddingCache).where(
                        CatalogEmbeddingCache.project_id == generation.project_id,
                        CatalogEmbeddingCache.cache_key.in_(keys),
                        CatalogEmbeddingCache.status == "ready",
                    ),
                )
            ).all()
        }
    if any(key not in cached for key in keys):
        raise CatalogIndexingError("embedding_result_invalid")
    return [cached[key] for key in keys]


async def prepare_operation(factory, index, generation, kind, payload, key):
    body = (
        payload["documents"]
        if kind == "upsert"
        else {
            "filter": _scope(generation.project_id, generation.id, "product"),
        }
    )
    async with factory() as session, session.begin():
        await state(session, generation.project_id, generation.id)
        await session.execute(
            insert(CatalogIndexOperation)
            .values(
                project_id=generation.project_id,
                generation_id=generation.id,
                operation_key=key,
                kind=kind,
                source_revision=generation.target_revision,
                index_name=index.products,
                payload=payload,
                request_hash=digest(body),
                status="pending",
            )
            .on_conflict_do_nothing(constraint="uq_catalog_index_operation")
        )


async def cleanup_retired(factory, index, project_id):
    """Retired scopes only; a crash leaves a durable task for the next execution."""
    async with factory() as session, session.begin():
        await fence(session, project_id)
        generations = list(
            (
                await session.scalars(
                    select(CatalogGeneration).where(
                        CatalogGeneration.project_id == project_id,
                        CatalogGeneration.status == "retired",
                    )
                )
            ).all()
        )
        for generation in generations:
            body = {"filter": _scope(project_id, generation.id, "product")}
            await session.execute(
                insert(CatalogIndexOperation)
                .values(
                    project_id=project_id,
                    generation_id=generation.id,
                    operation_key="retired-cleanup",
                    kind="cleanup",
                    source_revision=generation.target_revision,
                    index_name=index.products,
                    request_hash=digest(body),
                    payload={},
                    status="pending",
                )
                .on_conflict_do_nothing(constraint="uq_catalog_index_operation")
            )
    for generation in generations:
        while True:
            async with factory() as session, session.begin():
                await fence(session, project_id)
                operation = await session.scalar(
                    select(CatalogIndexOperation).where(
                        CatalogIndexOperation.project_id == project_id,
                        CatalogIndexOperation.generation_id == generation.id,
                        CatalogIndexOperation.operation_key == "retired-cleanup",
                    )
                )
            if operation.status in {"succeeded", "failed", "ambiguous"}:
                break
            if operation.task_uid is None:
                await index.submit_catalog_operation(
                    factory,
                    project_id=project_id,
                    operation_id=operation.id,
                )
            else:
                delay = (operation.available_at - datetime.now(UTC)).total_seconds()
                if delay > 0:
                    await asyncio.sleep(min(delay, 30))
                await index.poll_catalog_operation(
                    factory,
                    project_id=project_id,
                    operation_id=operation.id,
                )


async def drain_operations(factory, index, project_id, generation_id):
    while True:
        async with factory() as session, session.begin():
            await state(session, project_id, generation_id)
            operation = await session.scalar(
                select(CatalogIndexOperation)
                .where(
                    CatalogIndexOperation.project_id == project_id,
                    CatalogIndexOperation.generation_id == generation_id,
                    CatalogIndexOperation.status != "succeeded",
                )
                .order_by(CatalogIndexOperation.created_at, CatalogIndexOperation.id)
                .limit(1)
            )
        if operation is None:
            return
        if operation.status == "failed":
            raise CatalogIndexingError("index_task_failed")
        if operation.status == "ambiguous":
            # Unknown receipts cannot prove absence of a delayed write. Keep this generation
            # hidden; a new generation can safely use cached paid vectors to recover.
            raise CatalogIndexingError("index_reconciliation_required")
        if operation.task_uid is None:
            await index.submit_catalog_operation(
                factory,
                project_id=project_id,
                operation_id=operation.id,
            )
        else:
            delay = (operation.available_at - datetime.now(UTC)).total_seconds()
            if delay > 0:
                await asyncio.sleep(min(delay, 30))
            await index.poll_catalog_operation(
                factory,
                project_id=project_id,
                operation_id=operation.id,
            )


async def expected_fingerprint(factory, project_id, generation_id, revision, attempt):
    count, checksum, last = 0, 0, ""
    prefix = f"upsert:{revision}:{attempt}:"
    while True:
        async with factory() as session:
            operations = list(
                (
                    await session.scalars(
                        select(CatalogIndexOperation)
                        .where(
                            CatalogIndexOperation.project_id == project_id,
                            CatalogIndexOperation.generation_id == generation_id,
                            CatalogIndexOperation.operation_key.startswith(prefix),
                            CatalogIndexOperation.id > last,
                            CatalogIndexOperation.status == "succeeded",
                        )
                        .order_by(CatalogIndexOperation.id)
                        .limit(16)
                    )
                ).all()
            )
        if not operations:
            return count, checksum
        for operation in operations:
            for doc in operation.payload["documents"]:
                checksum ^= int(digest([doc["id"], doc["projection_hash"]]), 16)
                count += 1
        last = operations[-1].id


async def import_status(session, project_id, revision, generation_id, status, error=None):
    imports = list(
        (
            await session.scalars(
                select(CatalogImport)
                .where(
                    CatalogImport.project_id == project_id,
                    CatalogImport.statistics["catalog_revision"].as_integer() == revision,
                )
                .with_for_update()
            )
        ).all()
    )
    for record in imports:
        record.statistics = {
            **record.statistics,
            "indexing": {
                **record.statistics.get("indexing", {}),
                "generation_id": generation_id,
                "status": status,
                "error_code": error,
            },
        }


async def finish_failure(factory, project_id, generation_id, code):
    async with factory() as session, session.begin():
        await fence(session, project_id)
        generation = await session.scalar(
            select(CatalogGeneration)
            .where(
                CatalogGeneration.project_id == project_id,
                CatalogGeneration.id == generation_id,
            )
            .with_for_update()
        )
        if generation and generation.status == "building":
            generation.status = "cancelled" if code == "generation_cancelled" else "failed"
            generation.error_code = code
            generation.completed_at = datetime.now(UTC)
            await import_status(
                session,
                project_id,
                generation.target_revision,
                generation_id,
                generation.status,
                code,
            )
            await schedule_catchup(session, generation)


async def schedule_catchup(session, generation):
    """A failed manual rebuild must not swallow a concurrent import's sync intent."""
    owner = await session.get(BackgroundJob, generation.executor_job_id)
    if owner is None or owner.kind != "reindex_catalog":
        return
    settings = await session.scalar(
        select(CatalogSettings).where(
            CatalogSettings.project_id == generation.project_id,
        )
    )
    active = (
        await session.get(CatalogGeneration, settings.active_generation_id)
        if settings and settings.active_generation_id
        else None
    )
    if settings is None or (
        active is not None and active.target_revision >= settings.catalog_revision
    ):
        return
    source = await session.scalar(
        select(CatalogSource.id).where(
            CatalogSource.project_id == generation.project_id,
            CatalogSource.is_authoritative.is_(True),
            CatalogSource.status == "active",
        )
    )
    if source:
        await enqueue_job(
            session,
            project_id=generation.project_id,
            queue="catalog_sync",
            kind="catalog_sync_revision",
            payload={"source_id": source, "catalog_revision": settings.catalog_revision},
            idempotency_key=f"catalog-recover:{generation.id}:{settings.catalog_revision}",
            correlation_id=generation.id,
        )
